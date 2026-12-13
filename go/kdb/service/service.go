package service

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/codec"
	"github.com/limidus/kdb/go/kdb/config"
	"github.com/limidus/kdb/go/kdb/control"
	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/document"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/fsx"
	"github.com/limidus/kdb/go/kdb/index/stores"
	"github.com/limidus/kdb/go/kdb/memtune"
	"github.com/limidus/kdb/go/kdb/peersync"
	"github.com/limidus/kdb/go/kdb/policy"
	"github.com/limidus/kdb/go/kdb/recovery"
	"github.com/limidus/kdb/go/kdb/replication"
	"github.com/limidus/kdb/go/kdb/schema"
	"github.com/limidus/kdb/go/kdb/server"
	"github.com/limidus/kdb/go/kdb/storage/mem"
	"github.com/limidus/kdb/go/kdb/stream"
	"github.com/limidus/kdb/go/kdb/syncnode"
	"github.com/limidus/kdb/go/kdb/transaction"
	"github.com/limidus/kdb/go/kdb/transport/core"
	"github.com/limidus/kdb/go/kdb/version"
)

// KdbServiceMain is a skeleton service entrypoint mirroring dev.kdb.service.KdbServiceMain.
// Main is the kdb-service entrypoint, moved here verbatim from package main so that a build
// which links an out-of-tree transport - see RegisterGRPCListener - can reuse the whole service
// rather than reimplement its configuration, governance and drain handling. It exits the process
// on failure exactly as it always did.
func Main() {
	if code, ok := runSubcommand(os.Args[1:]); ok {
		os.Exit(code)
	}

	fs := flag.NewFlagSet("kdb-service", flag.ExitOnError)
	flagVals := config.DefaultServiceSettings()
	var configPath string
	var showVersion bool
	var peerConflictPolicy string
	var conflictWebhook, conflictWebhookSecret string
	var conflictWebhookInterval time.Duration
	var scrubInterval time.Duration
	var peerHTTPAddr string
	var streamAllowAnonymous bool
	var peerSpecs []string
	var peerCreateNamespaces bool
	var peerRetentionGrace time.Duration
	fs.DurationVar(&peerRetentionGrace, "peer-retention-grace", 7*24*time.Hour, "history truncation (history=none) keeps every commit a replication peer active within this long has not yet been seen to receive - both peers this node pushes to (--peer) and peers that fetch from it. A peer silent for longer stops holding history back and catches up by snapshot if it returns")
	fs.Func("peer", "an outbound replication peer, repeatable: name=cloud,addr=tcps://cloud:4242,namespaces=site/*|shared/*,mode=both|pull|push,interval=30s,user=u,password-env=VAR,create=true,catchup=replay|squash|auto,catchup-ns=pattern:route - this node keeps the matching namespaces in sync with it (see docs/kdb-distributed-plan.md; a namespace whose catch-up policy refuses squash, PUT /v1/ns/{ns}/catchup, is always replayed). KDB_PEERS holds the same, ';'-separated", func(v string) error {
		peerSpecs = append(peerSpecs, v)
		return nil
	})
	fs.BoolVar(&peerCreateNamespaces, "peer-create-namespaces", false, "let a peer that pushes over sync protocol v2 create a namespace this node does not hold yet (a literal name it is authorized to sync); off, a push into an unknown namespace is refused")
	var expireField string
	var expireGrace, expireInterval time.Duration
	fs.StringVar(&expireField, "expire-field", "", "document expiry (kdb-spec-layer16 §9.5): the top-level field (or dotted path) holding each document's expiry timestamp as an RFC 3339 string or epoch milliseconds. Documents whose timestamp has passed are hidden from reads at head and deleted by a periodic sweep; empty (default) disables expiry")
	var controlOpen bool
	var peerOpen bool
	var certAuth, certMap string
	fs.StringVar(&certAuth, "cert-auth", "off", "what a verified client certificate means at the handshake (needs --rbac and --tls-client-auth): off (credentials decide), principal (the certificate names the user; a token, if sent, must name the same one), require-match (a mapped certificate and credentials naming the same user)")
	fs.StringVar(&certMap, "cert-map", "", "JSON file mapping client certificates to RBAC users and denying others: {\"principals\":[{\"sha256\":\"<hex>\",\"user\":\"u\"},{\"san\":\"name\",\"user\":\"u\"}],\"deny\":[\"<hex>\"]}. A denied certificate is refused whatever else is presented. Reloaded on SIGHUP and when the file changes (polled every 2s); a reload that fails to parse is logged and the previous map stays. A connection whose certificate a reload denies, or no longer maps to its user, is closed")
	fs.BoolVar(&peerOpen, "peer-open", false, "serve --peer-addr/--peer-http on a non-loopback address without --rbac. Without --rbac any caller can pull and push every commit, so by default peer sync refuses to start anywhere but loopback")
	fs.BoolVar(&controlOpen, "control-open", false, "serve --control-addr on a non-loopback address without --rbac. Without --rbac the control plane cannot tell one caller from another, so by default it refuses to start anywhere but loopback")
	var expireNamespaces string
	fs.StringVar(&expireNamespaces, "expire-namespaces", "", "comma-separated namespaces or patterns (peersync syntax, e.g. qtask/*) that also get the --expire-field policy when they are opened on demand. Empty (default): expiry applies to --namespace alone, since it deletes data")
	fs.DurationVar(&expireGrace, "expire-grace", 0, "how long a document stays readable past its --expire-field timestamp before it counts as expired")
	fs.DurationVar(&expireInterval, "expire-interval", time.Duration(policy.DefaultSweepIntervalMillis)*time.Millisecond, "how often the expiry sweeper scans head and deletes expired documents (batches of at most 500 per commit, message \"expiry sweep\")")
	fs.StringVar(&peerConflictPolicy, "peer-conflict-policy", "strict", "how the peer-sync listener resolves a same-document divergence pushed by a peer: strict (report a conflict, never silently resolve - default) or last-write (later timestamp wins symmetrically on every node)")
	fs.StringVar(&conflictWebhook, "conflict-webhook", "", "URL to POST conflicts to when a namespace's resolution chain hands them to a resolver authority (and names this node, or no node). Each is retried until answered with 2xx")
	fs.StringVar(&conflictWebhookSecret, "conflict-webhook-secret", os.Getenv("KDB_CONFLICT_WEBHOOK_SECRET"), "HMAC-SHA256 key signing each conflict webhook body (X-KDB-Signature: sha256=<hex>); defaults to $KDB_CONFLICT_WEBHOOK_SECRET")
	fs.DurationVar(&conflictWebhookInterval, "conflict-webhook-interval", 10*time.Second, "how often undelivered conflicts are retried to --conflict-webhook")
	fs.StringVar(&peerHTTPAddr, "peer-http", "", "also serve peer sync over WebSocket on this HTTP address (host:port), at /kdb/sync - what an application mounts syncnode.Node.Handler for. Peers dial ws://host:port/kdb/sync; a bearer token rides the upgrade request (token-env= on the peer spec). Plain HTTP: terminate TLS in front of it")
	fs.DurationVar(&scrubInterval, "scrub-interval", 0, "how often to scrub every namespace: re-read and verify every live document against its content hash, repairing damaged ones from the --peer nodes by content hash (they need not be trusted). Reads every body, so scale it to the data - daily is typical. 0 disables; POST /v1/ns/{ns}/scrub runs one on demand")
	fs.BoolVar(&streamAllowAnonymous, "stream-allow-anonymous", false, "accept stream (--stream-addr) subscribers without credentials, as every subscriber was before the stream handshake authenticated. Under --rbac this lets anyone read every commit in the namespace; without --rbac credentials are not checked anyway, so this changes nothing")
	gcHeadroom := 25
	if v, err := strconv.Atoi(os.Getenv("KDB_GC_HEADROOM_PERCENT")); err == nil {
		gcHeadroom = v
	}
	fs.IntVar(&gcHeadroom, "gc-headroom-percent", gcHeadroom, "garbage-collector headroom above the live heap, as a percentage of it (default 25; $KDB_GC_HEADROOM_PERCENT). The Go default lets the heap grow to twice its live size between collections, which on a large dataset is a gigabyte of garbage per gigabyte of data; once the live heap passes 256 MiB the collector is paced to live + this headroom instead (at least 128 MiB, at most 2 GiB). 0 disables it and leaves the runtime default; an explicit GOGC environment variable always wins")
	fs.StringVar(&configPath, "config", "", "JSON config file (see go/kdb/config's ServiceFile for the shape) - precedence is config file < KDB_* environment variables < explicitly-set flags")
	fs.StringVar(&flagVals.DataDir, "data-dir", flagVals.DataDir, "filesystem data root")
	fs.BoolVar(&flagVals.Memory, "memory", flagVals.Memory, "use in-memory runtime")
	fs.StringVar(&flagVals.Namespace, "namespace", flagVals.Namespace, "default namespace")
	fs.StringVar(&flagVals.SQLAddr, "sql-addr", flagVals.SQLAddr, "SQL wire listen address (empty to disable)")
	fs.StringVar(&flagVals.PeerAddr, "peer-addr", flagVals.PeerAddr, "peer sync (Mode 3 full-peer) wire listen address (empty to disable)")
	fs.StringVar(&flagVals.StreamAddr, "stream-addr", flagVals.StreamAddr, "stream (Mode 1 read-only / Mode 2 write-back) wire listen address (empty to disable)")
	fs.StringVar(&flagVals.WSAddr, "ws-addr", flagVals.WSAddr, "WebSocket SQL-wire listen address, ws:// or wss:// (empty to disable) - the only transport a browser can open")
	fs.StringVar(&flagVals.GRPCAddr, "grpc-addr", flagVals.GRPCAddr, "gRPC SQL-wire listen address, grpc:// or grpcs:// (empty to disable) - requires the kdb-service-grpc build")
	fs.BoolVar(&flagVals.RBAC, "rbac", flagVals.RBAC, "enable RBAC. With --data-dir the user/role registry is durable under it: bootstrap users with `kdb-service user create|role|assign|list` while the service is stopped. Without --data-dir it is in-memory and starts empty")
	fs.IntVar(&flagVals.MemoryBudgetMB, "memory-budget-mb", flagVals.MemoryBudgetMB, "memory budget that admission control governs against: operations reserve their estimated memory cost before running, and are refused with a typed, retryable error once the budget is committed, rather than the process being OOM-killed with no signal to the client. 0 (default) auto-detects - the cgroup/container memory limit where there is one, else 75% of host RAM - so governance is on by default; -1 disables it entirely; a positive value is an explicit budget in MiB. With Component 48's accounting this can be set at the container's real --memory limit, unlike the deprecated --memory-limit-mb it replaces")
	fs.IntVar(&flagVals.MemoryLimitMB, "memory-limit-mb", flagVals.MemoryLimitMB, "DEPRECATED alias for --memory-budget-mb, retained for existing configs. Its old meaning is preserved: an explicit 0 disables governance (whereas --memory-budget-mb 0 auto-detects). The old guidance to set this to only 60-80% of the container limit no longer applies - it was a workaround for the reactive sampler this replaces")
	fs.IntVar(&flagVals.MemoryReserveMB, "memory-reserve-mb", flagVals.MemoryReserveMB, "rescue reserve held back from the grant system and released on entry to the Critical pressure zone, so in-flight commits can finish, storage can be flushed, and typed rejections can be written instead of the process dying partway through (kdb-spec-layer13 Component 48 §5.6)")
	fs.IntVar(&flagVals.CacheMB, "cache-mb", flagVals.CacheMB, "the storage engine's in-memory cache pool in MiB - document versions, SSTable blocks, delta frames, memtables and commit operations - shared by every namespace this process opens. 0 (default) sizes it from the machine the way Cassandra sizes its caches: an eighth of the cgroup/container memory limit where there is one, else of host RAM (half of a Cassandra-sized heap), capped at 4 GiB and never below 64 MiB. Embedded runtimes keep their own 64 MiB default")
	fs.IntVar(&flagVals.MaxConnections, "max-connections", flagVals.MaxConnections, "cap on concurrently-accepted connections per listener; connections past the cap are closed at accept time. Each accepted connection costs a goroutine stack and a frame buffer whether or not it sends anything, none of which admission control can see - 0 means unlimited (kdb-spec-layer13 Component 49 §6.5)")
	fs.IntVar(&flagVals.MaxResultRows, "max-result-rows", flagVals.MaxResultRows, "most rows one SQL reply may carry (default 10000). A larger result fails with RESOURCE_EXHAUSTED instead of being silently cut short; raise it for applications that read whole collections. It also sizes the memory admission control reserves per query, so it interacts with --memory-budget-mb")
	fs.IntVar(&flagVals.ScanRowBudget, "scan-row-budget", flagVals.ScanRowBudget, "maximum rows a single scan may examine (not merely return) before it is aborted with RESOURCE_EXHAUSTED; shrinks automatically as memory pressure rises. 0 means unlimited (kdb-spec-layer13 Component 48 §5.2)")
	fs.DurationVar(&flagVals.AbortAfter, "abort-after", flagVals.AbortAfter, "if memory pressure (see --memory-budget-mb) stays tripped for at least this long with no recovery, perform an orderly shutdown (stop accepting new work, flush/seal storage, exit 75) instead of staying up indefinitely rejecting writes - see kdb-spec-layer13 Component 50. Requires a process supervisor (Docker --restart=on-failure, systemd Restart=on-failure) to actually restart the service; this process never restarts itself. 0 disables (default) - this should be rare enough in practice that leaving it off is a reasonable default until you have evidence otherwise")
	fs.StringVar(&flagVals.TLSCert, "tls-cert", flagVals.TLSCert, "PEM certificate file - set together with --tls-key to require TLS on the SQL/peer-sync/stream listeners (each --*-addr's scheme is upgraded from tcp:// to tcps:// automatically)")
	fs.StringVar(&flagVals.TLSKey, "tls-key", flagVals.TLSKey, "PEM private key file, paired with --tls-cert")
	fs.StringVar(&flagVals.TLSCA, "tls-ca", flagVals.TLSCA, "PEM CA bundle to verify client certificates against - required by --tls-client-auth, optional (accept-but-don't-require) otherwise")
	fs.BoolVar(&flagVals.TLSClientAuth, "tls-client-auth", flagVals.TLSClientAuth, "require and verify a client certificate on every TLS connection (mTLS) - requires --tls-ca")
	fs.StringVar(&flagVals.AdminAddr, "admin-addr", flagVals.AdminAddr, "operational HTTP endpoint (host:port) serving /healthz, /readyz, /metrics (Prometheus), /debug/vars, /debug/pprof - plain HTTP with no auth, so bind it to localhost or a private interface, never the public network (empty to disable)")
	fs.DurationVar(&flagVals.DrainTimeout, "drain-timeout", flagVals.DrainTimeout, "on SIGTERM/SIGINT, how long to wait for already-admitted writes to finish before closing storage anyway - new writes are rejected immediately either way, and storage stays crash-consistent even when the deadline is hit (the WAL/delta replay path covers whatever didn't get flushed)")
	fs.DurationVar(&flagVals.MaintenanceInterval, "maintenance-interval", flagVals.MaintenanceInterval, "how often to consider a background maintenance pass per namespace - checkpoint, reclaim delta segments past the retention window (history=none), compact the blob store. Ticks with nothing to do are cheap, and a pass waits for a moment with no write in flight (bounded, so sustained load cannot starve it). 0 reclaims only at close")
	fs.DurationVar(&flagVals.AttachmentUploadGrace, "attachment-upload-grace", flagVals.AttachmentUploadGrace, "how long a finished attachment upload that no commit references yet is kept before maintenance may collect it - the longest a client may take between uploading an attachment and committing it")
	fs.DurationVar(&flagVals.MaintenanceSweep, "maintenance-sweep", flagVals.MaintenanceSweep, "how long the maintenance loop may go without a pass while a namespace is idle - retention expires by wall clock with no commit involved, so this is what catches a window that aged out of a namespace nobody is writing to")
	fs.IntVar(&flagVals.DocumentValueMaxKB, "document-value-max-kb", flagVals.DocumentValueMaxKB, "turn document values on and cap each at this many KiB (at most 256; 0: off). Marks every namespace opened, after which older builds must not open it")
	fs.IntVar(&flagVals.AttachmentDeltaStepMB, "attachment-delta-step-mb", flagVals.AttachmentDeltaStepMB, "how many MiB one maintenance pass reads diffing replaced attachment versions into deltas; a larger version is diffed over several passes (0: 4096)")
	fs.BoolVar(&flagVals.AttachmentDeltas, "attachment-deltas", flagVals.AttachmentDeltas, "re-store a replaced attachment version as a delta against its successor when that saves space; false keeps every version as the original file, whole, and maintenance turns deltas already stored back into whole files")
	fs.BoolVar(&flagVals.SqlAutoCommit, "sql-autocommit", flagVals.SqlAutoCommit, "commit a SQL write outside a transaction in the request that carries it (a session starts in autocommit; SET AUTOCOMMIT = OFF is manual mode); false makes every write wait for COMMIT or the client's own TX_COMMIT. Explicit transactions are unaffected")
	fs.BoolVar(&flagVals.DocumentCopies, "document-copies", flagVals.DocumentCopies, "trade disk for read CPU: give document versions in bulk commits (16 KiB or more of other bodies in the same commit, rather than 64 KiB) a by-value copy, so a read finds the document alone instead of decompressing its commit. Off by default. Switchable on restart: the next open re-files existing versions in the background, and turning it off gives the copies' disk back as the blob store merges")
	fs.IntVar(&flagVals.MaintenanceMaxDefer, "maintenance-max-defer", flagVals.MaintenanceMaxDefer, "how many consecutive ticks write load may postpone a due maintenance pass before it runs anyway; -1 never forces one through, which risks a busy server never reclaiming")
	fs.StringVar(&flagVals.ControlAddr, "control-addr", flagVals.ControlAddr, "control-plane HTTP listen address (host:port) serving the JSON control API and, unless --control-ui=false, the embedded control UI: namespaces, commit history, per-commit diffs, schema, and the resolved configuration with provenance. Unlike --admin-addr it authenticates every request against the same auth engine the wire listeners use; without --rbac that engine accepts any credentials, so a non-loopback address is refused unless --control-open (empty to disable). With --rbac, issue clients revocable access tokens: kdb-service token create")
	fs.BoolVar(&flagVals.ControlWrite, "control-write", flagVals.ControlWrite, "allow the control plane's mutating endpoints. Off by default: turning the control plane on is not, by itself, a decision to let a browser write to the database. Nothing mutating is implemented yet, so today this only decides whether such a request is refused as forbidden or reported as not-yet-built")
	fs.BoolVar(&flagVals.ControlMCP, "control-mcp", flagVals.ControlMCP, "serve the control API as Model Context Protocol tools at /mcp on --control-addr, so an AI assistant (for example Claude) can operate the database: query and inspect data, benchmark queries, read performance data, trace stored procedures, take backups, and administer users. Every tool call is authenticated and authorized with the caller's own credentials, and tools that change something still need --control-write. Off by default")
	fs.BoolVar(&flagVals.ControlUI, "control-ui", flagVals.ControlUI, "serve the embedded single-page control UI on --control-addr; false leaves the JSON API alone on that listener")
	fs.StringVar(&flagVals.ControlBackupDir, "control-backup-dir", flagVals.ControlBackupDir, "directory the control plane writes backups to (empty disables backups through it). Keep it off the data volume: a backup that shares a disk with the thing it is backing up is not a backup")
	fs.StringVar(&flagVals.ControlStagingDir, "control-staging-dir", flagVals.ControlStagingDir, "directory the control plane restores backups into for inspection (empty disables staged restores). A staged copy is opened read-only alongside the live namespace so it can be browsed before it is trusted; keep this off the data volume, since a restore is most needed exactly when that volume is the problem")
	fs.BoolVar(&flagVals.ControlPromote, "control-promote", flagVals.ControlPromote, "let the control plane promote a staged restore over the live namespace. Off by default, and separately from --control-write, because it is the one control-plane operation that ends with this process exiting: the restored copy is staged inside the data directory, the intent is recorded, and the next startup installs it before opening the data root. Exit 75 is the supervisor contract (Docker --restart=on-failure, systemd Restart=on-failure) - without a supervisor the service stays down until someone starts it. The namespace being replaced is moved aside under superseded/, never deleted")
	fs.BoolVar(&flagVals.ControlSettingsPersist, "control-settings-persist", flagVals.ControlSettingsPersist, "let a setting changed through the control plane also be written back to the --config file. Off by default: in a GitOps-managed deployment that file belongs to a deployment tool, and a server rewriting it is a surprise rather than a feature. A change applied without this is still reported under /v1/settings/drift, so nothing is silently lost on the next restart")
	fs.StringVar(&flagVals.LogLevel, "log-level", flagVals.LogLevel, "minimum log level: debug, info, warn, error")
	fs.StringVar(&flagVals.LogFormat, "log-format", flagVals.LogFormat, "log output format: text or json")
	fs.StringVar(&flagVals.Durability, "durability", flagVals.Durability, "how much of the write-out a commit waits for: sync (default - an acknowledged write is fsynced; concurrent commits share the fsync via group commit, so this is no longer a physical sync per write), async (acknowledged once queued in memory - a crash can lose whatever had not been flushed), or memory (nothing is written to the delta log at all; everything is lost on restart - tests and throwaway workloads only)")
	fs.IntVar(&flagVals.AsyncSyncIntervalMS, "async-sync-interval-ms", flagVals.AsyncSyncIntervalMS, "background sync period under --durability=async; ignored otherwise")
	fs.StringVar(&flagVals.Compression, "compression", flagVals.Compression, "codec for newly-written delta frames and SSTable blocks: zstd (default) or none. Each frame records its own codec, so changing this leaves already-written segments readable")
	fs.StringVar(&flagVals.SyncMode, "sync-mode", flagVals.SyncMode, "physical sync primitive: full (fsync; F_FULLFSYNC on macOS) or fast (fdatasync on Linux - forces data through the drive cache like fsync, so it survives power loss, and with --preallocate-segments it commits no metadata; F_BARRIERFSYNC on macOS - survives process and OS crashes, but power loss can lose what the drive cache held). Default fast on Linux, full elsewhere")
	fs.BoolVar(&flagVals.CoalesceWrites, "coalesce-writes", flagVals.CoalesceWrites, "commit the single-document last-write-wins writes (upsert, replace, delete) waiting at a namespace's write gate together, several per commit - the way past one commit per write under concurrent writers. A commit never holds two writes to one document. With it on, a document committed beside 4 KiB or more of others gets a by-value copy, so reading it does not decompress the batch (the next open re-files existing versions in the background when the switch changes). On by default; --coalesce-writes=false makes every write its own commit again")
	fs.BoolVar(&flagVals.PreallocateSegments, "preallocate-segments", flagVals.PreallocateSegments, "create each new delta segment at its full size (zeroed), so appends never grow the file and a durable commit's sync has no size metadata to commit - with --sync-mode fast on Linux, about 2x the durable writes on one connection. Costs one segment of disk (64 MiB by default) per open namespace up front. Default on on Linux, off elsewhere; =false to turn off")
	fs.BoolVar(&showVersion, "version", false, "print version and exit")
	_ = fs.Parse(os.Args[1:])

	if showVersion {
		fmt.Println(version.String())
		return
	}

	// Phase 2.6: file < env < flags. Flag values only win where the operator actually typed
	// them - fs.Visit only sees explicitly-set flags, so untouched flag defaults can't mask the
	// config file or environment.
	var fileCfg *config.ServiceFile
	var err error
	if configPath != "" {
		fileCfg, err = config.LoadServiceFile(configPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(2)
		}
	}
	explicitFlags := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { explicitFlags[f.Name] = true })
	cfg, err := config.ResolveService(fileCfg, os.LookupEnv, func(name string) bool { return explicitFlags[name] }, flagVals)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(2)
	}
	// This binary does not link the gRPC listener, and must not pretend otherwise. gRPC lives in
	// its own module so its dependencies stay out of the embedded and gomobile builds
	// (docs/kdb-spec-layer17-multi-namespace-runtime.md §3.2), which means the only honest
	// response to being asked for a listener that is not compiled in is to refuse. Ignoring the
	// setting would leave an operator believing a port was open that never was.
	if cfg.GRPCAddr != "" && !GRPCLinked() {
		fmt.Fprintf(os.Stderr,
			"Error: --grpc-addr=%s: this build has no gRPC listener linked in.\n"+
				"Run kdb-service-grpc, which is the same service with the gRPC transport compiled in.\n",
			cfg.GRPCAddr)
		os.Exit(2)
	}

	dataDir, memory, namespace := cfg.DataDir, cfg.Memory, cfg.Namespace
	sqlAddr, peerAddr, streamAddr, adminAddr := cfg.SQLAddr, cfg.PeerAddr, cfg.StreamAddr, cfg.AdminAddr
	grpcAddr := cfg.GRPCAddr
	wsAddr := cfg.WSAddr
	rbac, abortAfter, drainTimeout := cfg.RBAC, cfg.AbortAfter, cfg.DrainTimeout
	controlAddr := cfg.ControlAddr

	logger, logLevel, err := buildLogger(cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(2)
	}
	slog.SetDefault(logger)

	if dataDir == "" && !memory {
		memory = true
	}
	if dataDir != "" && memory {
		fmt.Fprintln(os.Stderr, "use either --data-dir or --memory")
		os.Exit(2)
	}

	tlsSettings, err := tlsSettingsFromFlags(cfg.TLSCert, cfg.TLSKey, cfg.TLSCA, cfg.TLSClientAuth)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(2)
	}
	if err := checkPeerListeners(peerAddr, peerHTTPAddr, rbac, peerOpen); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(2)
	}
	certPolicy, err := certPolicyFromFlags(certAuth, certMap, rbac, cfg.TLSClientAuth)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(2)
	}
	if tlsSettings != nil {
		sqlAddr = secureScheme(sqlAddr)
		peerAddr = secureScheme(peerAddr)
		streamAddr = secureScheme(streamAddr)
		wsAddr = secureScheme(wsAddr)
	}

	if tuner := memtune.Start(memtune.Options{HeadroomPercent: gcHeadroom}); tuner.Active() {
		defer tuner.Stop()
		slog.Info("garbage-collector pacing follows the live heap", "headroom_percent", gcHeadroom,
			"note", "GOGC stays at the runtime default below 256 MiB live; set GOGC or --gc-headroom-percent=0 to opt out")
	}

	// restartRequested carries a control-plane request to shut down and be restarted, which today
	// only promotion makes. Buffered by one: a second request while the first is in flight is
	// refused rather than queued, since the process is already on its way out.
	restartRequested := make(chan string, 1)

	// A promotion staged by a previous run of this process is applied here: before the data root
	// is opened, which is the only moment nothing holds its lock. See recovery/promote.go - the
	// live namespace is moved aside rather than deleted, and a failure is recorded and cleared
	// rather than retried, so a bad request cannot turn into a boot loop.
	if dataDir != "" {
		if outcome, perr := recovery.ApplyPromotion(dataDir, nil); outcome != nil {
			if perr != nil || outcome.State != "promoted" {
				slog.Error("the staged promotion was not applied; the live namespace is unchanged",
					"namespace", outcome.Namespace, "error", outcome.Error, "detail", perr)
			} else {
				slog.Warn("promoted a restored namespace over the live one",
					"namespace", outcome.Namespace, "commits", outcome.Commits,
					"superseded", outcome.Superseded, "requested_by", outcome.RequestedBy,
					"note", "the replaced namespace is kept under "+recovery.SupersededDir+
						"/ until it is removed by hand")
			}
		} else if perr != nil {
			// An unreadable intent must not be ignored: the operator is expecting a promotion.
			fmt.Fprintf(os.Stderr, "Error: %v\n", perr)
			os.Exit(1)
		}
	}

	// Held from here because the control plane is handed it at listener construction, well before
	// the loops themselves are started further down.
	maintenance := newMaintenanceRegistry()
	// Built here for the same reason the maintenance registry is: the control listener is handed
	// it at construction, before the namespaces it will reopen are all registered.
	reopener := newNamespaceReopener(nil, cfg.DrainTimeout)

	var rt *embed.EmbeddedKdbRuntime
	// secondary holds the namespaces this process serves *besides* the primary one. Only the
	// control plane sees them: the wire, peer-sync and stream listeners are per-namespace by
	// construction and still serve --namespace alone. Opening them through one embed.Host is what
	// makes that possible at all - the data root's lock is per-root, so a second OpenFileRuntime
	// over the same root would simply be refused (docs/kdb-spec-layer17 §1).
	secondary := map[string]*server.KdbServerRuntime{}
	var host *embed.Host
	// What the storage cache pool was sized to, and how (memory mode has none), for the startup
	// line.
	var cachePoolBytes int64
	cachePoolSource := "none (in-memory namespace)"

	if memory {
		catalog := embed.CatalogFromNamespace(namespace)
		rt, err = embed.OpenMemoryRuntime(catalog, namespace, schema.None())
	} else {
		// ResolveService already validated both names, so these cannot fail here.
		durability, _ := config.ParseDurability(cfg.Durability)
		compression, _ := config.ParseCompression(cfg.Compression)
		syncMode, _ := config.ParseSyncMode(cfg.SyncMode)
		opts := embed.FileRuntimeOptionsFromEnv()
		// Assign the four fields this config owns rather than replacing the
		// struct. FileRuntimeOptionsFromEnv has already populated Storage from
		// the environment, and a wholesale `opts.Storage = StorageOptions{...}`
		// silently discarded every one of those: KDB_HISTORY_STRATEGY,
		// KDB_HISTORY_MODE, KDB_RETAIN_DURATION, KDB_RETAIN_COMMITS,
		// KDB_DOCUMENT_CACHE_BYTES, KDB_COMMIT_OPS_BYTES,
		// KDB_HISTORY_TREE_CACHE_BYTES, the checkpoint switch and the graph
		// settings. Every one of them reached the embedded runtime and none of
		// them reached the service, with no error to say so.
		opts.Storage.Durability = durability
		opts.Storage.Compression = &compression
		opts.Storage.AsyncSyncIntervalMillis = int64(cfg.AsyncSyncIntervalMS)
		opts.Storage.SyncMode = syncMode
		opts.Storage.PreallocateSegments = cfg.PreallocateSegments
		opts.Storage.AttachmentUploadGrace = cfg.AttachmentUploadGrace
		opts.Storage.AttachmentDeltaStepBytes = int64(cfg.AttachmentDeltaStepMB) << 20
		opts.Storage.DisableAttachmentDeltas = !cfg.AttachmentDeltas
		opts.Storage.DocumentCopies = cfg.DocumentCopies
		opts.Storage.CoalescedWrites = cfg.CoalesceWrites
		opts.DocumentValueMaxBytes = cfg.DocumentValueMaxKB << 10
		var nodeID codec.UUID
		if nodeID, err = embed.LoadOrCreateNodeID(dataDir); err != nil {
			fmt.Fprintf(os.Stderr, "Error: node identity: %v\n", err)
			os.Exit(1)
		}
		server.SetProcessNodeID(nodeID)
		// The cache pool is the host's: every namespace this process opens draws from it. The
		// namespace's own MemoryBudgetBytes stays zero, which means "a share of the pool" rather
		// than a fixed size (see Host.Namespace).
		hostOpts := opts
		hostOpts.Storage.MemoryBudgetBytes, cachePoolSource = server.CachePoolBytes(cfg.CacheMB)
		cachePoolBytes = hostOpts.Storage.MemoryBudgetBytes
		host, err = embed.OpenFileHost(dataDir, hostOpts)
		if err == nil {
			rt, err = host.NamespaceWithOptions(
				embed.CatalogFromNamespace(namespace), namespace, schema.None(), opts.Storage)
		}
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	if host != nil {
		defer host.Close()
	}

	srv := server.NewKdbServerRuntime(rt)
	// How long each wire request takes, for the control plane's Performance view.
	srv.Operations = server.NewOpStats()
	srv.SetMaxResultRows(cfg.MaxResultRows)
	srv.SetSqlAutoCommit(cfg.SqlAutoCommit)
	srv.CoalesceWrites = cfg.CoalesceWrites

	switch peerConflictPolicy {
	case "", "strict":
		// default: report same-document divergence, never silently resolve
	case "last-write":
		srv.PeerSyncConflictPolicy = transaction.ConflictPolicyLastWrite
	default:
		fmt.Fprintf(os.Stderr, "Error: unknown --peer-conflict-policy %q (want strict or last-write)\n", peerConflictPolicy)
		os.Exit(2)
	}
	srv.PeerCreateOnPush = peerCreateNamespaces

	// Resource governance. Unlike every previous release this is on unless explicitly turned
	// off: the mechanism that keeps sustained write load from ending in an OOM kill was
	// previously inert in every deployment that did not know to ask for it by name.
	memoryLimitStatus := "disabled (--memory-budget-mb=-1)"
	// Kept beyond the block below so the control plane can report the budget actually in force,
	// and say whether the process detected it or an operator named it. Zero means governance is
	// off, which is a different thing from a budget of zero.
	effectiveBudgetBytes := uint64(0)
	budgetSource := ""
	if cfg.MemoryBudgetMB >= 0 {
		var budgetBytes uint64
		source := "explicit"
		if cfg.MemoryBudgetMB == 0 {
			budgetBytes = server.DetectMemoryBudgetBytes()
			source = "auto-detected"
		} else {
			budgetBytes = uint64(cfg.MemoryBudgetMB) * 1024 * 1024
		}
		if budgetBytes == 0 {
			memoryLimitStatus = "disabled (no cgroup limit and no readable host memory to auto-detect from)"
		} else {
			reserveBytes := int64(cfg.MemoryReserveMB) * 1024 * 1024
			srv.SetMemoryBudget(budgetBytes, 0.85, reserveBytes, int64(cfg.ScanRowBudget))
			// Warm the cost estimator with what a previous run learned. The value is for rare,
			// expensive scan shapes (executed once an hour, they would otherwise relearn from
			// scratch after every restart); write costs are compiled-in calibration and hot
			// shapes relearn in milliseconds regardless. Restore treats the file as a
			// discounted prior and silently ignores anything malformed or stale - a bad cost
			// file must never stop the server (P4, crash-only).
			if dataDir != "" {
				loadCostModelState(srv, filepath.Join(dataDir, costModelStateFile))
			}
			// Make the GC spend CPU before admission has to start refusing work - the first
			// response to a rising heap should be collecting harder, not shedding requests.
			goMemLimit := server.ApplyGoMemoryLimit(budgetBytes)
			// Report the reserve the admission system actually holds, not the configured
			// value - NewAdmission clamps it to a quarter of the budget.
			memoryLimitStatus = fmt.Sprintf("%dMB %s (zones at 70/85/93%%, reserve %dMB, GOMEMLIMIT %dMB)",
				budgetBytes/(1024*1024), source, srv.Admission().RescueReserveBytes()/(1024*1024), goMemLimit/(1024*1024))
			effectiveBudgetBytes, budgetSource = budgetBytes, source
		}
	}
	srv.MaxConnections = cfg.MaxConnections

	if expireField != "" {
		if expireGrace < 0 || expireInterval <= 0 {
			fmt.Fprintln(os.Stderr, "Error: --expire-grace must be >= 0 and --expire-interval > 0")
			os.Exit(2)
		}
		srv.SetDocumentExpiry(&policy.DocumentExpiryPolicy{
			FieldPath:           expireField,
			GraceMillis:         expireGrace.Milliseconds(),
			SweepIntervalMillis: expireInterval.Milliseconds(),
		})
	}

	// Index registry (kdb-spec-layer16 Components 67/68/69): loads any persisted full-text,
	// vector, hash and btree indexes, rebuilds stale ones, and wires them to the SQL planner
	// and to SEARCH. Without this the server still answers every query by full scan, so a
	// failure here is fatal rather than silent - a half-indexed server returns wrong answers.
	if _, err := srv.OpenIndexes(stores.Options{}); err != nil {
		fmt.Fprintf(os.Stderr, "Error: opening indexes: %v\n", err)
		os.Exit(1)
	}

	srv.CertPolicy = certPolicy
	stopCertMapWatch := watchCertMap(certPolicy, certMap)
	defer stopCertMapWatch()
	rbacStatus := "disabled"
	// The registry the control plane administers users through. nil without --rbac: there is then
	// nothing to administer, and the control plane says so.
	var userAdmin control.UserAdmin
	if rbac {
		if dataDir != "" {
			// Durable registry (Phase 2.7): users/roles live in the reserved _system/users and
			// _system/roles namespaces under --data-dir, persisted through the same delta-log
			// machinery as data namespaces. Bootstrap users with `kdb-service user create`
			// (service stopped - the data-dir lock enforces that) before first start.
			reg, err := embed.OpenFileAuthRegistry(dataDir)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Error: rbac registry: %v\n", err)
				os.Exit(1)
			}
			defer reg.Close()
			srv.AuthEngine = auth.NewRegistryAuthEngine(reg.Store)
			userAdmin = reg.Store
			rbacStatus = "enabled (durable registry under --data-dir; bootstrap via `kdb-service user create`)"
		} else {
			usersDag, err := dag.NewInMemoryCommitDag(auth.UsersNamespace)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Error: rbac users dag: %v\n", err)
				os.Exit(1)
			}
			rolesDag, err := dag.NewInMemoryCommitDag(auth.RolesNamespace)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Error: rbac roles dag: %v\n", err)
				os.Exit(1)
			}
			store, err := auth.NewRegistryAuthStore(usersDag, rolesDag, mem.NewInMemoryStorageAdapter())
			if err != nil {
				fmt.Fprintf(os.Stderr, "Error: rbac registry: %v\n", err)
				os.Exit(1)
			}
			srv.AuthEngine = auth.NewRegistryAuthEngine(store)
			userAdmin = store
			rbacStatus = "enabled (in-memory registry - users vanish on restart; use --data-dir for durability)"
		}
	}

	// Every namespace this process writes to, behind one runtime each. The primary is served on
	// the wire as before; the others are reached through it - by a cross-namespace commit
	// (TX_COMMIT_MULTI), by a document read naming them, and by the control plane - and all of
	// those must meet the *same* KdbServerRuntime per namespace, because the write gate and the
	// cross-namespace ack barrier live there. Two runtimes over one namespace would be two
	// uncoordinated writers. See docs/kdb-cross-namespace-transactions-plan.md.
	var txnCoordinator *embed.TxnCoordinator
	if host != nil {
		txnCoordinator = host.Transactions()
	}
	nsSet := server.NewNamespaceSet(txnCoordinator)
	if err := nsSet.Add(srv); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	// Everything that makes this process a sync node - definitions in _kdb/meta, conflict
	// delivery to a resolver authority, the retention floor peers impose, the replicator, the peer
	// listener and scrub - lives in syncnode, which an application embedding KDB uses the same
	// way. Peers are parsed now so a filtered peer's projection is configured before any
	// namespace opens.
	if env, ok := os.LookupEnv("KDB_PEERS"); ok && len(peerSpecs) == 0 {
		peerSpecs = append(peerSpecs, env)
	}
	var peers []replication.PeerConfig
	if len(peerSpecs) > 0 {
		peers, err = replication.ParsePeers(strings.Join(peerSpecs, ";"))
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: --peer: %v\n", err)
			os.Exit(1)
		}
	}
	nodeCfg := syncnode.Config{
		Peers: peers, DataDir: dataDir, TLS: tlsSettings,
		PeerRetentionGrace: peerRetentionGrace, ScrubInterval: scrubInterval,
	}
	if conflictWebhook != "" {
		nodeCfg.ConflictWebhook = &server.ConflictWebhook{
			URL: conflictWebhook, Secret: conflictWebhookSecret, Interval: conflictWebhookInterval,
		}
	}
	node, err := syncnode.Open(host, nsSet, srv, nodeCfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	defer node.Close()

	if host != nil {
		nsSet.SetOpener(func(id string, create bool) (*server.KdbServerRuntime, error) {
			// A client-supplied id becomes a directory under the data root: validate it before
			// anything touches the filesystem.
			if err := embed.ValidateNamespaceID(id); err != nil {
				return nil, err
			}
			// Reads never create a namespace; only a commit, which is a write authorized
			// against that namespace, may.
			if !create && !embed.NamespaceExists(dataDir, id) {
				return nil, fmt.Errorf("%w: %s", server.ErrUnknownNamespace, id)
			}
			nsRT, err := host.Namespace(embed.CatalogFromNamespace(id), id, schema.None())
			if err != nil {
				return nil, err
			}
			sec := server.NewKdbServerRuntime(nsRT)
			sec.AuthEngine = srv.AuthEngine
			sec.CertPolicy = srv.CertPolicy
			sec.WriteTimeout = srv.WriteTimeout
			sec.CoalesceWrites = srv.CoalesceWrites
			// Commit notification, retention floor, projection configuration and the stored
			// definitions.
			node.Prepare(sec)
			// The same process budget as the primary, not none: otherwise a namespace reached
			// through the wire would bypass admission and the scan row budget altogether.
			sec.ShareGovernanceWith(srv)
			// Its own indexes, so CREATE INDEX, indexed lookups and SEARCH work on every
			// namespace the listener serves, not only --namespace. Document expiry stays with
			// --namespace alone - it deletes data, and the flag names one namespace's policy -
			// unless --expire-namespaces names this one too (a collection per namespace).
			if _, err := sec.OpenIndexes(stores.Options{}); err != nil {
				return nil, fmt.Errorf("opening indexes for %s: %w", id, err)
			}
			if p := srv.DocumentExpiry(); p != nil && namespaceMatchesAny(expireNamespaces, id) {
				// Its sweeper stops with the runtime (Release), like the primary's.
				sec.SetDocumentExpiry(p)
			}
			// A namespace opened on demand needs the same upkeep as one opened at startup: a
			// history=none collection that never ran maintenance would grow without bound.
			// Replaces (and stops) the loop of an earlier open of the same id, since the idle
			// closer may have closed it in between.
			if cfg.MaintenanceInterval > 0 && nsRT != nil {
				busySrv := sec
				maintenance.replace(id, embed.StartMaintenance(nsRT, embed.MaintenanceOptions{
					Interval: cfg.MaintenanceInterval,
					Sweep:    cfg.MaintenanceSweep,
					MaxDefer: cfg.MaintenanceMaxDefer,
					Busy:     func() bool { return busySrv.WriteQueueDepth() > 0 },
				}))
			}
			return sec, nil
		})
	}

	peerStatus := "disabled"
	streamStatus := "disabled"
	sqlStatus := "disabled"
	var sqlListener *server.Listener
	if sqlAddr != "" {
		sqlListener, err = server.ListenSqlWireTLS(sqlAddr, srv, tlsSettings)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: sql wire listen: %v\n", err)
			os.Exit(1)
		}
		defer sqlListener.Close()
		sqlStatus = fmt.Sprintf("enabled (%s)", sqlListener.Addr())
	}
	// The browser-reachable listener. Started alongside the TCP one rather than instead of it:
	// a deployment commonly serves native clients on raw TCP and browsers on WebSocket at the
	// same time, and both paths run the identical connection handler above the transport.
	wsStatus := "disabled"
	var wsListener *server.Listener
	if wsAddr != "" {
		wsListener, err = server.ListenSqlWireWSTLS(wsAddr, srv, tlsSettings)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: websocket listen: %v\n", err)
			os.Exit(1)
		}
		defer wsListener.Close()
		wsStatus = fmt.Sprintf("enabled (%s)", wsListener.Addr())
	}
	// The gRPC listener, when this build linked one in. Started and closed exactly like the
	// others: a gRPC deployment is not a different shape of service, only a different transport
	// under the same connection handling.
	grpcStatus := "disabled"
	var grpcListener GRPCListener
	if grpcAddr != "" {
		grpcListener, err = grpcListenerFactory(grpcAddr, srv, tlsSettings)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: grpc listen: %v\n", err)
			os.Exit(1)
		}
		defer grpcListener.Close()
		grpcStatus = fmt.Sprintf("enabled (%s)", grpcListener.Addr())
	}
	var peerListener *server.Listener
	if peerAddr != "" {
		peerListener, err = node.Listen(peerAddr)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: peer sync listen: %v\n", err)
			os.Exit(1)
		}
		peerStatus = fmt.Sprintf("enabled (%s)", peerListener.Addr())
	}
	var peerHTTP *http.Server
	if peerHTTPAddr != "" {
		ln, err := net.Listen("tcp", peerHTTPAddr)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: peer http listen: %v\n", err)
			os.Exit(1)
		}
		mux := http.NewServeMux()
		mux.Handle("/kdb/sync", node.Handler())
		peerHTTP = &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
		go func() { _ = peerHTTP.Serve(ln) }()
		defer peerHTTP.Close()
		ws := fmt.Sprintf("websocket ws://%s/kdb/sync", ln.Addr())
		if peerAddr == "" {
			peerStatus = "enabled (" + ws + ")"
		} else {
			peerStatus += ", " + ws
		}
	}
	var streamListener *server.Listener
	if streamAddr != "" {
		var hub *server.StreamHub
		hub, streamListener, err = server.ListenStreamTLS(streamAddr, srv, namespace, tlsSettings)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error: stream listen: %v\n", err)
			os.Exit(1)
		}
		defer streamListener.Close()
		hub.SetAllowAnonymous(streamAllowAnonymous)
		// The cross-write notification bridge (KdbServerRuntime.CommitListener's own doc
		// comment): without this, the stream hub would accept connections and handshakes but
		// never actually publish anything, since nothing would ever call hub.Publish.
		// Publish only wakes the subscribers; each is caught up from the DAG, so peer
		// fast-forwards and merges reach them as correctly as local commits do.
		srv.CommitListener = func(ns string, commit document.Commit) {
			hub.Publish(stream.PublishedCommit{CommitHash: commit.Hash})
		}
		streamStatus = fmt.Sprintf("enabled (%s)", streamListener.Addr())
	}
	abortStatus := "disabled"
	var watchdog *server.AbortWatchdog
	if abortAfter > 0 {
		var closers multiCloser
		if sqlListener != nil {
			closers = append(closers, sqlListener)
		}
		if peerListener != nil {
			closers = append(closers, peerListener)
		}
		if streamListener != nil {
			closers = append(closers, streamListener)
		}
		var listenerCloser io.Closer
		if len(closers) > 0 {
			listenerCloser = closers
		}
		watchdog = server.NewAbortWatchdog(srv, listenerCloser, abortAfter)
		watchdog.Start()
		abortStatus = abortAfter.String()
	}

	var admin *server.AdminServer
	adminStatus := "disabled"
	if adminAddr != "" {
		admin, err = server.NewAdminServer(adminAddr, srv)
		if err != nil {
			slog.Error("admin listen failed", "error", err)
			os.Exit(1)
		}
		defer admin.Close()
		adminStatus = fmt.Sprintf("enabled (%s)", admin.Addr())
	}

	var controlSrv *control.Server
	controlStatus := "disabled"
	if controlAddr != "" && !rbac && !controlOpen && !isLoopbackAddr(controlAddr) {
		fmt.Fprintf(os.Stderr, "Error: --control-addr %s is not a loopback address and --rbac is off, so the control plane "+
			"would accept any credentials from the network. Bind it to 127.0.0.1, enable --rbac (and use access tokens), "+
			"or pass --control-open to accept that knowingly\n", controlAddr)
		os.Exit(2)
	}
	if controlAddr != "" {
		// Every other namespace already under this data root, opened read-through for the control
		// plane. Discovery rather than configuration: an operator opening the UI wants to see what
		// the database actually holds, not the one namespace this process was told to listen for.
		if host != nil {
			existing, lerr := embed.ListNamespaces(dataDir)
			if lerr != nil {
				slog.Warn("could not list namespaces for the control plane", "error", lerr)
			}
			for _, id := range existing {
				if id == namespace {
					continue
				}
				// Through the set, so the control plane writes through the same runtime a
				// cross-namespace commit does. Reserved namespaces (the "_system" auth
				// registry) are never wire-reachable, so they stay outside it, opened as before.
				var nsRT *server.KdbServerRuntime
				var nerr error
				if strings.HasPrefix(id, "_") {
					var raw *embed.EmbeddedKdbRuntime
					if raw, nerr = host.Namespace(embed.CatalogFromNamespace(id), id, schema.None()); nerr == nil {
						nsRT = server.NewKdbServerRuntime(raw)
					}
				} else {
					nsRT, nerr = nsSet.Resolve(id, false)
				}
				if nerr != nil {
					// One unopenable namespace must not cost the operator the whole UI; it is
					// reported and skipped, and the rest are still browsable.
					slog.Warn("namespace not available to the control plane", "namespace", id, "error", nerr)
					continue
				}
				secondary[id] = nsRT
			}
		}
		// Describe re-runs the same precedence decision ResolveService just made, over the same
		// inputs, and keeps the provenance it discards - so the settings the control plane reports
		// are the ones this process is actually running on, attributed to the layer that set them.
		descriptors := config.Describe(fileCfg, os.LookupEnv, func(name string) bool { return explicitFlags[name] }, cfg)
		if effectiveBudgetBytes > 0 && budgetSource == "auto-detected" {
			// The budget is the one setting the process derives rather than reads. Reporting an
			// auto-detected budget as "default" would tell an operator nothing about the number
			// actually in force; MarkAutoDetected leaves an explicitly-named value alone.
			config.MarkAutoDetected(descriptors, "memory.budgetMB",
				int(effectiveBudgetBytes>>20), "detected from the cgroup or host memory limit")
		}
		descriptors = append(descriptors, config.EnvOnlyDescriptors(os.LookupEnv)...)

		all := map[string]*server.KdbServerRuntime{namespace: srv}
		for id, nsRT := range secondary {
			all[id] = nsRT
		}
		controlSrv, err = control.New(control.Options{
			Addr:        controlAddr,
			Runtime:     srv,
			Namespace:   namespace,
			Namespaces:  control.StaticNamespaces(all),
			Settings:    descriptors,
			AllowWrites: cfg.ControlWrite,
			Version:     version.Get().Version,
			ServeUI:     cfg.ControlUI,
			ServeMCP:    cfg.ControlMCP,
			Users:       userAdmin,
			// The live level holder, so log.level is adjustable without a restart.
			LogLevel:             logLevel,
			AllowSettingsPersist: cfg.ControlSettingsPersist,
			AllowPromotion:       cfg.ControlPromote,
			// Process lifecycle stays here rather than in the control package: a library that
			// called os.Exit could not be used from a test or an embedded host. The channel hands
			// the request to the shutdown path below, which is the same sequence a SIGTERM takes -
			// readiness off, drain, flush and seal - and then exits 75 for the supervisor.
			RequestRestart: func(reason string) error {
				select {
				case restartRequested <- reason:
					return nil
				default:
					return errors.New("a shutdown is already under way")
				}
			},
			// The file a persisted setting is written back to - the same one this process resolved
			// its settings from. Empty when no --config was given, which the control plane reports
			// rather than inventing a file nothing would read on the next startup.
			ConfigPath: configPath,
			BackupDir:  cfg.ControlBackupDir,
			StagingDir: cfg.ControlStagingDir,
			// The running maintenance loops, so their cadence is adjustable without a restart.
			Maintenance: maintenance,
			// Lets settings that are read at namespace-open be changed without restarting the
			// process, by reopening the namespace. Costs a brief unavailability, which the
			// outcome reports.
			Reopener: reopener,
			// Resolved when asked: the replicator starts after the control plane does.
			Replication: lazyReplication{node: node},
			Operations:  srv.Operations,
		})
		if err != nil {
			slog.Error("control listen failed", "error", err)
			os.Exit(1)
		}
		defer controlSrv.Close()

		// Chain rather than replace: the stream listener may already own CommitListener, and
		// stealing it would silently stop Mode 1/2 subscribers receiving anything.
		previous := srv.CommitListener
		srv.CommitListener = func(ns string, commit document.Commit) {
			if previous != nil {
				previous(ns, commit)
			}
			controlSrv.PublishCommit(ns, commit)
		}
		mode := "read-only"
		if cfg.ControlWrite {
			mode = "writes enabled"
		}
		controlStatus = fmt.Sprintf("enabled (%s, %s, %d namespace(s))",
			controlSrv.Addr(), mode, len(secondary)+1)
	}

	tlsStatus := "disabled (plaintext)"
	if tlsSettings != nil {
		tlsStatus = "enabled"
		if tlsSettings.RequireClientAuth {
			tlsStatus = "enabled (mTLS: client cert required)"
		}
	}
	// The background maintenance loop, one per open namespace. It is what keeps a long-running
	// history=none namespace bounded: without it a process reclaims only at close, which a
	// server that is killed rather than shut down never reaches. Started last, once every
	// namespace this process serves is open, and stopped first in the shutdown sequence below so
	// no pass is mid-truncation when storage closes.
	//
	// Busy is wired to the write gate rather than to CPU or disk: what a maintenance pass
	// actually contends with is commits, and queueDepth is exactly "is a commit in flight right
	// now". Deferral is bounded inside the scheduler, so a server under sustained load still
	// reclaims - see embed.MaintenanceOptions.
	// Every namespace this process serves is open by now, which is what the reopener needs before
	// it can be asked to close one.
	reopener.setHost(host)
	reopener.add(namespace, srv)
	for id, nsSrv := range secondary {
		reopener.add(id, nsSrv)
	}

	if cfg.MaintenanceInterval > 0 {
		start := func(id string, r *embed.EmbeddedKdbRuntime, busySrv *server.KdbServerRuntime) {
			maintenance.add(id, embed.StartMaintenance(r, embed.MaintenanceOptions{
				Interval: cfg.MaintenanceInterval,
				Sweep:    cfg.MaintenanceSweep,
				MaxDefer: cfg.MaintenanceMaxDefer,
				Busy:     func() bool { return busySrv.WriteQueueDepth() > 0 },
			}))
		}
		start(namespace, rt, srv)
		for id, nsSrv := range secondary {
			if nsRT := nsSrv.Runtime; nsRT != nil {
				start(id, nsRT, nsSrv)
			} else {
				slog.Debug("no maintenance loop for this namespace", "namespace", id)
			}
		}
	}

	// Outbound replication: one loop per configured peer, started last so every namespace it
	// might sync is open, and stopped first so no sync is mid-ingest while storage closes. Every
	// definition this process holds is applied first - its own recorded schema and indexes (which
	// is what makes a CREATE TABLE survive a restart) and whatever arrived from peers while it was
	// down.
	replicationStatus := "disabled"
	if err := node.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
	// A namespace restored from a backup that carried its definitions: adopt them once, so its
	// indexes and unique constraints come back without the application declaring them again.
	if dataDir != "" {
		adoptRestoredDefinitions(dataDir, namespace, node.Meta())
	}
	if admin != nil {
		// Read each time: a node started without peers gets its replicator when the first is added.
		admin.SetExtraMetrics(func(b *strings.Builder) {
			if r := node.Replicator(); r != nil {
				r.WriteMetrics(b)
			}
		})
	}
	replicator := node.Replicator()
	if replicator != nil {
		replicationStatus = fmt.Sprintf("%d peer(s)", len(replicator.Status()))
	}

	build := version.Get()
	slog.Info("KDB service started",
		"version", build.Version,
		// Full SHA, not the short form: this line is how a running service is traced back to
		// the exact source it was built from.
		"commit", build.Commit,
		"commit_dirty", build.Dirty,
		"build_date", build.BuildDate,
		"peer", peerStatus,
		"replication", replicationStatus,
		"stream", streamStatus,
		"sql", sqlStatus,
		"ws", wsStatus,
		"grpc", grpcStatus,
		"admin", adminStatus,
		"control", controlStatus,
		"tls", tlsStatus,
		"rbac", rbacStatus,
		"memory_limit", memoryLimitStatus,
		"cache_pool", cachePoolStatus(cachePoolBytes, cachePoolSource),
		"abort_after", abortStatus,
		"document_expiry", srv.ExpirySummary(),
		"maintenance", maintenanceStatus(cfg.MaintenanceInterval, len(maintenance.all())),
		"namespace", namespace,
	)
	if admin != nil {
		admin.SetReady(true, "")
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)

	// Two ways out, one shutdown sequence. A promotion asks to be restarted, which is the same
	// orderly shutdown a SIGTERM takes plus an exit code the supervisor acts on.
	var restartReason string
	select {
	case received := <-sig:
		slog.Info("shutdown signal received, draining",
			"signal", received.String(), "drain_timeout", drainTimeout.String())
	case restartReason = <-restartRequested:
		slog.Warn("restart requested, draining",
			"reason", restartReason, "drain_timeout", drainTimeout.String())
	}

	// Orderly shutdown (kdb-finish-up-plan Phase 2.4), in this order:
	// 1. Flip /readyz to 503 so load balancers stop sending new connections.
	// 2. Stop the abort watchdog so it doesn't race this deliberate exit (see
	//    AbortWatchdog.Stop's own doc comment).
	// 3. BeginDraining - every new write is rejected immediately with *UnavailableError.
	// 4. Close the data-plane listeners - no new connections at all.
	// 5. Wait (bounded by --drain-timeout) for already-admitted writes to finish.
	// 6. Release - flush and seal the delta segment, close storage.
	// Storage stays crash-consistent even if step 5 times out: replay covers the rest.
	if admin != nil {
		admin.SetReady(false, "draining")
	}
	// Replication first: a sync in flight is a writer, and Stop waits for it to finish. The
	// scrub loop likewise.
	node.StopSync()
	// Inbound peer sync likewise, and before BeginDraining: CloseInbound ends the sessions peers
	// have open - on the TCP peer listener and on the WebSocket endpoint (--peer-http) alike - and
	// waits for their handlers. A session left running past the drain had a push stored and then
	// refused - no longer harmful, since a checkpoint leaves out commits never logged, but not
	// quiescent either: it kept writing into the DAG while storage closed. The HTTP server is
	// closed first so no new session starts; its Close does not end the WebSocket sessions
	// themselves, which are hijacked connections.
	if peerHTTP != nil {
		_ = peerHTTP.Close()
	}
	node.CloseInbound()
	// Before anything else: a pass that is mid-truncation holds the invariant that makes
	// truncation safe (bodies flushed, checkpoint written, then segments deleted), and Stop waits
	// for it rather than cutting it short.
	for _, sched := range maintenance.all() {
		sched.Stop()
	}
	watchdog.Stop()
	srv.BeginDraining()
	if sqlListener != nil {
		_ = sqlListener.Close()
	}
	// The WebSocket and gRPC data-plane listeners too: they were left to the deferred closes,
	// which run only after Release, so browsers and gRPC clients kept connecting and querying
	// through the drain and into closed storage.
	if wsListener != nil {
		_ = wsListener.Close()
	}
	if grpcListener != nil {
		_ = grpcListener.Close()
	}
	if streamListener != nil {
		_ = streamListener.Close()
	}
	if srv.WaitForWritesToDrain(drainTimeout) {
		slog.Info("drain complete, closing storage")
	} else {
		slog.Warn("drain timeout hit with writes still in flight, closing storage anyway", "drain_timeout", drainTimeout.String())
	}
	if dataDir != "" {
		saveCostModelState(srv, filepath.Join(dataDir, costModelStateFile))
	}
	srv.Release()
	if host != nil {
		// Closed before exiting rather than left to the deferred close, which os.Exit skips: the
		// data root's lock has to be released before the restarted process tries to take it.
		_ = host.Close()
	}
	if restartReason != "" {
		slog.Warn("exiting 75 so the supervisor restarts this process", "reason", restartReason,
			"note", "without a supervisor (Docker --restart=on-failure, systemd "+
				"Restart=on-failure) this service stays down until it is started again")
		os.Exit(75)
	}
	slog.Info("shutdown complete")
}

// maintenanceRegistry hands the control plane the maintenance loops this process is running.
//
// A registry rather than the map itself because the control listener is bound before the loops
// are started - the listener needs every namespace open, and the loops want to be the last thing
// started and the first thing stopped. So the control plane holds this from the beginning and
// sees the loops appear when they do, and the mutex is what makes that safe: an HTTP handler
// reads it from its own goroutine while main is still filling it in.
type maintenanceRegistry struct {
	mu   sync.Mutex
	byNS map[string]*embed.MaintenanceScheduler
}

func newMaintenanceRegistry() *maintenanceRegistry {
	return &maintenanceRegistry{byNS: map[string]*embed.MaintenanceScheduler{}}
}

// replace registers sched for namespaceID, stopping the scheduler it supersedes.
func (m *maintenanceRegistry) replace(namespaceID string, sched *embed.MaintenanceScheduler) {
	if sched == nil {
		return
	}
	m.mu.Lock()
	old := m.byNS[namespaceID]
	m.byNS[namespaceID] = sched
	m.mu.Unlock()
	if old != nil {
		old.Stop()
	}
}

func (m *maintenanceRegistry) add(namespaceID string, sched *embed.MaintenanceScheduler) {
	if sched == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.byNS[namespaceID] = sched
}

// Schedulers implements control.MaintenanceSource. It copies, because the caller is another
// goroutine and the map keeps being written while the process starts up.
func (m *maintenanceRegistry) Schedulers() map[string]*embed.MaintenanceScheduler {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]*embed.MaintenanceScheduler, len(m.byNS))
	for ns, sched := range m.byNS {
		out[ns] = sched
	}
	return out
}

func (m *maintenanceRegistry) all() []*embed.MaintenanceScheduler {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*embed.MaintenanceScheduler, 0, len(m.byNS))
	for _, sched := range m.byNS {
		out = append(out, sched)
	}
	return out
}

// maintenanceStatus describes the background maintenance loop for the startup log line, in the
// same "off" / detail form the other subsystems there use.
func maintenanceStatus(interval time.Duration, started int) string {
	if interval <= 0 {
		return "off (namespaces reclaim only at close)"
	}
	if started == 0 {
		return "off (no namespace has anything to maintain)"
	}
	return fmt.Sprintf("every %s across %d namespace(s)", interval, started)
}

// costModelStateFile is where the learned cost-estimator state lives under --data-dir. It is a
// cache, not data: deleting it is always safe and merely costs relearning.
const costModelStateFile = "costmodel.json"

// costModelStateMaxAge caps how old a persisted cost state may be before it is ignored: a file
// from last month describes a workload and namespace scale that may no longer exist, and the
// structural estimator is a safer starting point than confidently-stale cells.
const costModelStateMaxAge = 7 * 24 * time.Hour

func loadCostModelState(srv *server.KdbServerRuntime, path string) {
	adm := srv.Admission()
	if adm == nil || adm.Costs() == nil {
		return
	}
	info, err := os.Stat(path)
	if err != nil {
		return // no prior state - the common first-boot case
	}
	if time.Since(info.ModTime()) > costModelStateMaxAge {
		slog.Info("ignoring stale cost model state", "path", path, "age", time.Since(info.ModTime()).String())
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	adm.Costs().RestoreState(data)
	slog.Info("cost model state restored", "path", path, "learned_cells", adm.Costs().LearnedCells())
}

func saveCostModelState(srv *server.KdbServerRuntime, path string) {
	adm := srv.Admission()
	if adm == nil || adm.Costs() == nil {
		return
	}
	data, err := adm.Costs().SnapshotState()
	if err != nil {
		return
	}
	// Write-then-rename so a crash mid-write leaves either the old state or none - never a
	// torn file (which RestoreState would discard anyway, but why make it).
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	if err := fsx.Rename(tmp, path); err != nil {
		return
	}
	slog.Info("cost model state saved", "path", path, "learned_cells", adm.Costs().LearnedCells())
}

// buildLogger constructs the process-wide slog.Logger from --log-level/--log-format
// (kdb-finish-up-plan Phase 2.5). Text is the default for a human watching a terminal; json for
// log pipelines.
// buildLogger constructs the process-wide logger and returns the level holder alongside it.
//
// The level lives in a *slog.LevelVar rather than being baked into the handler's options, which is
// what makes it adjustable while the process runs: the handler consults the var on every record.
// "Turn on debug logging for two minutes" is worth more than its cost, and a restart to get it is
// exactly when the thing you wanted to see stops happening.
//
// The format is not adjustable the same way - a handler is built once around it - which is why
// log.format is a restart setting and log.level is not.
func buildLogger(level, format string) (*slog.Logger, *slog.LevelVar, error) {
	lvl, err := config.ParseLogLevel(level)
	if err != nil {
		return nil, nil, err
	}
	holder := new(slog.LevelVar)
	holder.Set(lvl)
	opts := &slog.HandlerOptions{Level: holder}
	switch strings.ToLower(format) {
	case "text":
		return slog.New(slog.NewTextHandler(os.Stderr, opts)), holder, nil
	case "json":
		return slog.New(slog.NewJSONHandler(os.Stderr, opts)), holder, nil
	default:
		return nil, nil, fmt.Errorf("unknown --log-format %q (want text or json)", format)
	}
}

// tlsSettingsFromFlags turns --tls-cert/--tls-key/--tls-ca/--tls-client-auth into
// *core.TransportTlsSettings, or nil if TLS wasn't requested at all (--tls-cert and --tls-key
// both empty). It only validates the flag combination here - BuildTLSConfig (called from inside
// ListenSqlWireTLS/etc.) is what actually loads and validates the cert/key/CA files themselves,
// so a bad path surfaces as a listen error naming which listener failed, not a generic startup
// error before anything else has even been attempted.
func tlsSettingsFromFlags(certFile, keyFile, caFile string, requireClientAuth bool) (*core.TransportTlsSettings, error) {
	if certFile == "" && keyFile == "" && caFile == "" && !requireClientAuth {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, fmt.Errorf("--tls-cert and --tls-key must both be set to enable TLS")
	}
	if requireClientAuth && caFile == "" {
		return nil, fmt.Errorf("--tls-client-auth requires --tls-ca, to verify a presented client certificate against")
	}
	return &core.TransportTlsSettings{
		Enabled:           true,
		CertFile:          certFile,
		KeyFile:           keyFile,
		CAFile:            caFile,
		RequireClientAuth: requireClientAuth,
	}, nil
}

// secureScheme upgrades a tcp://... or kdb+tcp://... listen URI to tcps://.../kdb+tcps://...
// so operators don't have to remember to change --sql-addr/--peer-addr/--stream-addr's scheme
// themselves whenever --tls-cert is set - the URI's scheme is still what
// tcp.Transport.ListenBound actually checks (see kdb/transport/tcp's ParseURI), this just keeps
// that in sync with the flags automatically instead of leaving a plaintext-by-typo footgun.
func secureScheme(addr string) string {
	switch {
	case strings.HasPrefix(addr, "kdb+tcp://"):
		return "kdb+tcps://" + strings.TrimPrefix(addr, "kdb+tcp://")
	case strings.HasPrefix(addr, "tcp://"):
		return "tcps://" + strings.TrimPrefix(addr, "tcp://")
	case strings.HasPrefix(addr, "ws://"):
		return "wss://" + strings.TrimPrefix(addr, "ws://")
	default:
		return addr
	}
}

// multiCloser closes every listener in order, returning the first error encountered (closing
// the rest regardless) - AbortWatchdog takes a single io.Closer, but an abort must stop accepting
// on every listener that's actually running, not just whichever one happened to be wired first.
type multiCloser []io.Closer

func (m multiCloser) Close() error {
	var first error
	for _, c := range m {
		if err := c.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// lazyReplication hands the control plane the replicator once it exists.
type lazyReplication struct {
	node *syncnode.Node
}

func (l lazyReplication) Status() []replication.PeerStatus {
	if r := l.node.Replicator(); r != nil {
		return r.Status()
	}
	return nil
}

func (l lazyReplication) SyncNow(name string) (peersync.V2Result, error) {
	if r := l.node.Replicator(); r != nil {
		return r.SyncNow(name)
	}
	return peersync.V2Result{}, fmt.Errorf("no replication peers are configured")
}

// The peer changes go through the node, not the replicator: the node saves them, so they hold
// across a restart, and it makes the replicator when the first peer of a node started without
// any is added.
func (l lazyReplication) AddNamespaces(name string, namespaces ...string) error {
	return l.node.AddPeerNamespaces(name, namespaces...)
}

func (l lazyReplication) RemoveNamespaces(name string, namespaces ...string) error {
	return l.node.RemovePeerNamespaces(name, namespaces...)
}

func (l lazyReplication) AddPeer(spec string) (string, error) { return l.node.AddPeer(spec) }
func (l lazyReplication) RemovePeer(name string) error        { return l.node.RemovePeer(name) }
func (l lazyReplication) PeerOrigin(name string) string       { return l.node.PeerOrigin(name) }

func (l lazyReplication) FetchBodies(ns string, wanted map[codec.UUID]codec.Hash, treeHex string) (map[codec.UUID]document.Document, error) {
	if r := l.node.Replicator(); r != nil {
		return r.FetchBodies(ns, wanted, treeHex)
	}
	return nil, fmt.Errorf("no replication peers are configured")
}

func (l lazyReplication) Compare(name, ns string, local document.DocumentTree) (string, []document.TreeDifference, error) {
	if r := l.node.Replicator(); r != nil {
		return r.Compare(name, ns, local)
	}
	return "", nil, fmt.Errorf("no replication peers are configured")
}

func (l lazyReplication) OpenRepairSessionTo(name, ns string) (*peersync.RepairSession, error) {
	if r := l.node.Replicator(); r != nil {
		return r.OpenRepairSessionTo(name, ns)
	}
	return nil, fmt.Errorf("no replication peers are configured")
}

// cachePoolStatus is the startup line's account of the storage cache pool.
func cachePoolStatus(bytes int64, source string) string {
	if bytes <= 0 {
		return source
	}
	return fmt.Sprintf("%dMB %s", bytes>>20, source)
}
