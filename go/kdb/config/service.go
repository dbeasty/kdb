package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/limidus/kdb/go/kdb/server"
	"github.com/limidus/kdb/go/kdb/storage"
	storio "github.com/limidus/kdb/go/kdb/storage/io"
)

// ServiceSettings is kdb-service's fully-resolved effective configuration - one field per
// command-line flag. Zero value is not meaningful on its own; start from DefaultServiceSettings
// and overlay via ResolveService.
type ServiceSettings struct {
	DataDir    string
	Memory     bool
	Namespace  string
	SQLAddr    string
	PeerAddr   string
	StreamAddr string
	// WSAddr is the WebSocket SQL-wire listen address (ws:// or wss://). Empty disables it.
	//
	// Separate from SQLAddr rather than a scheme variant of it because a deployment commonly
	// wants both at once: native clients on raw TCP, browsers on WebSocket, same server.
	WSAddr string
	// GRPCAddr is the gRPC SQL-wire listen address (grpc:// or grpcs://). Empty - the default -
	// disables it, exactly as WSAddr does.
	//
	// The listener itself is NOT in this module. gRPC lives in its own Go module
	// (github.com/limidus/kdb/go/grpc) so that its transitive dependencies never reach the
	// embedded and gomobile builds, which will never open a socket - see
	// docs/kdb-spec-layer17-multi-namespace-runtime.md §3.2. The field lives here anyway because
	// config is data, a string costs nothing, and one config schema across both binaries is
	// worth more than the purity of splitting it.
	//
	// A binary with no gRPC listener linked in must REFUSE a non-empty value rather than ignore
	// it: a flag that quietly does nothing is worse than no flag. See kdb-service's main.
	GRPCAddr  string
	AdminAddr string
	RBAC      bool
	// MemoryBudgetMB is the memory budget the pressure zones and grant capacity are computed
	// against. Three-valued on purpose: -1 disables resource governance entirely, 0 (the
	// default) auto-detects via server.DetectMemoryBudgetBytes, and any positive value is an
	// explicit budget in MiB.
	//
	// Auto-detect is the default because the previous default - off - meant the one mechanism
	// standing between sustained write load and an OOM kill was inert unless an operator already
	// knew to ask for it. Nothing in the Dockerfile, the systemd unit, or these defaults turned
	// it on.
	MemoryBudgetMB int
	// MemoryLimitMB is the deprecated alias for MemoryBudgetMB (kdb-spec-layer13 §13). Retained
	// so existing configs keep working; when set, it supplies the budget, and its old "0 means
	// disabled" meaning is preserved by mapping an explicit 0 to -1.
	MemoryLimitMB int
	// MemoryReserveMB is the rescue reserve held back for the abort sequence (§5.6).
	MemoryReserveMB int
	// CacheMB is the storage engine's in-memory cache pool - document versions, the SSTable block
	// cache, the delta frame cache, memtables and commit operations - shared by every namespace the
	// process opens. 0 (default) sizes it from the machine as Cassandra sizes its caches: an eighth
	// of the memory the process may use (the cgroup limit where there is one, else host RAM),
	// at most 4 GiB and at least 64 MiB. A positive value is an explicit size in MiB.
	CacheMB int
	// MaxConnections caps concurrently-accepted connections per listener (§6.5); 0 is unlimited.
	MaxConnections int
	// ScanRowBudget caps rows examined per scan (§5.2), not merely rows returned.
	ScanRowBudget int
	// MaxResultRows bounds the rows one SQL reply may carry; a larger result is RESOURCE_EXHAUSTED.
	MaxResultRows int
	AbortAfter    time.Duration
	DrainTimeout  time.Duration
	// MaintenanceInterval is how often the background maintenance loop considers a pass over
	// each open namespace: checkpoint, reclaim delta segments past the retention window
	// (history=none only), and compact the blob store. 0 disables it, leaving a namespace to
	// reclaim only at close. The loop skips ticks with nothing to do and prefers moments when
	// no write is in flight - see embed.MaintenanceOptions.
	MaintenanceInterval time.Duration
	// MaintenanceSweep bounds how long the maintenance loop may go without a pass while a
	// namespace is idle. Retention is partly a function of wall-clock time, so "nothing has been
	// written" is not the same as "nothing can be reclaimed". 0 uses the embed default.
	MaintenanceSweep time.Duration
	// AttachmentUploadGrace is how long a finished attachment upload no commit references yet
	// is kept before maintenance may collect it: the longest a client may take between
	// uploading an attachment and committing it (embed.StorageOptions.AttachmentUploadGrace).
	AttachmentUploadGrace time.Duration
	// AttachmentDeltaStepMB bounds the work, in MiB read, one maintenance pass spends diffing
	// replaced attachment versions into deltas; a larger version is diffed over several passes
	// (embed.StorageOptions.AttachmentDeltaStepBytes). 0 uses the default, 4 GiB.
	AttachmentDeltaStepMB int
	// DocumentValueMaxKB turns document values on for every namespace this process opens and caps
	// each value (embed.FileRuntimeOptions.DocumentValueMaxBytes); 0 leaves them off.
	DocumentValueMaxKB int
	// AttachmentDeltas re-stores a replaced attachment version as a delta against its successor
	// when that is worth it. Off, every version is kept as the original file, whole
	// (embed.StorageOptions.DisableAttachmentDeltas). On by default.
	AttachmentDeltas bool
	// SqlAutoCommit has a SQL write outside a transaction committed by the request that carries
	// it, instead of by a TX_COMMIT of the client's own (server.KdbServerRuntime.SetSqlAutoCommit).
	// On by default.
	SqlAutoCommit bool
	// DocumentCopies trades disk for read CPU (embed.StorageOptions.DocumentCopies): on, document
	// versions in bulk commits get a second, by-value copy so a read need not decompress the commit.
	// Off by default; switchable on restart, the next open re-filing existing versions to match.
	DocumentCopies bool
	// MaintenanceMaxDefer is how many consecutive ticks write load may postpone a due
	// maintenance pass before it runs anyway. Negative never forces, which risks a busy server
	// never reclaiming; 0 uses the embed default.
	MaintenanceMaxDefer int
	// ControlAddr is the control-plane HTTP listen address (host:port). Empty - the default -
	// disables it, like every other listener here.
	//
	// Off by default and, when on, intended for a private interface: unlike AdminAddr it
	// authenticates every request, but the auth it authenticates against is still the static
	// "user:pass" bearer of kdb-auth-static until Component 41 lands. See
	// docs/kdb-control-ui-plan.md §10.
	ControlAddr string
	// ControlWrite opts the control plane into mutating endpoints. Read-only by default so that
	// enabling the control plane is not, by itself, a decision to let a browser write to the
	// database.
	ControlWrite bool
	// ControlUI serves the embedded single-page UI on the control listener. On by default, since
	// a control plane with no UI is only useful to a script, but separable for a deployment that
	// wants the API alone.
	ControlUI bool
	// ControlMCP serves the control API as Model Context Protocol tools at /mcp on the control
	// listener, so an AI assistant can operate the database. Off by default.
	ControlMCP bool
	// ControlSettingsPersist lets a setting changed through the control plane also be written back
	// to the config file. Off by default: that file belongs to whoever deploys, not to the server,
	// and a change applied without this is still reported as drift so nothing is silently lost.
	ControlSettingsPersist bool
	// ControlPromote lets the control plane promote a staged restore over the live namespace. Off
	// by default and separate from ControlWrite: it is the one control-plane operation that ends
	// with the process exiting for a supervisor to restart, so a deployment has to say it has one.
	ControlPromote bool
	// ControlBackupDir is where the control plane writes backups. Empty disables them.
	ControlBackupDir string
	// ControlStagingDir is where the control plane restores backups for inspection. Empty disables
	// staged restores.
	ControlStagingDir string
	TLSCert           string
	TLSKey            string
	TLSCA             string
	TLSClientAuth     bool
	LogLevel          string
	LogFormat         string

	// Storage-engine tunables. These reach storage.StorageEngineConfig via
	// embed.FileRuntimeOptions; before they existed the engine's Durability and
	// CompressionCodec were hardcoded at embed/file.go's construction site and
	// unreachable from any config surface, despite the engine already honoring
	// them.
	Durability          string
	AsyncSyncIntervalMS int
	Compression         string
	SyncMode            string
	// PreallocateSegments creates each new delta segment at its full size, zeroed, so appends
	// never grow the file and a sync has no file-size metadata to commit
	// (embed.StorageOptions.PreallocateSegments). With SyncMode fast on Linux, that is what turns
	// each sync into a data-only fdatasync. Costs one segment of disk (64 MiB by default) per
	// open namespace up front. On by default on Linux, off elsewhere - see defaultSyncPath.
	PreallocateSegments bool
	// CoalesceWrites commits the last-write-wins single-document writes queued at a namespace's
	// write gate together, several per commit (server.KdbServerRuntime.CoalesceWrites). On by
	// default since the read cost of a batch was removed (storage.CoalescedWritesBodyBytes).
	CoalesceWrites bool
}

// defaultSyncPath is the durable-write path kdb-service uses unless configured otherwise, per
// platform. On Linux it is fdatasync into preallocated segments: fdatasync still forces the data,
// and any metadata needed to read it back, through the drive cache - as power-loss-safe as fsync -
// and on a file whose size never changes it has no metadata left to commit, so a durable commit
// costs one data flush instead of a data flush plus a journal commit (2x durable writes on one
// connection, docs/kdb-basic-rw-performance-plan.md D1). That is the commit-log arrangement
// Cassandra uses (fixed-size segments its CommitLogSegmentManager creates up front) and the
// sync PostgreSQL defaults to on Linux. Elsewhere "fast" is weaker - on macOS it is
// F_BARRIERFSYNC, which leaves the drive cache unflushed - so other platforms keep full syncs
// into growing segments. Embedded runtimes are not affected: they keep their own zero-value
// defaults (full, no preallocation), because an embedded store with many small namespaces should
// not pay a segment of disk per namespace by default.
func defaultSyncPath() (syncMode string, preallocate bool) {
	if runtime.GOOS == "linux" {
		return "fast", true
	}
	return "full", false
}

// DefaultServiceSettings mirrors the flag defaults declared in cmd/kdb-service.
func DefaultServiceSettings() ServiceSettings {
	return ServiceSettings{
		Namespace: "demo/users",
		SQLAddr:   "tcp://127.0.0.1:9090?bind=true",
		// Peer sync and stream listeners are off by default: a default-bound fixed port makes a
		// second instance on the same host (staging, restore drill, tests) fail to start. Enable
		// them with --peer-addr / --stream-addr when the namespace actually syncs or streams.
		PeerAddr:   "",
		StreamAddr: "",
		// Off by default: a browser-reachable port is a deliberate exposure decision, not
		// something an operator should discover already listening.
		WSAddr:       "",
		GRPCAddr:     "",
		DrainTimeout: 30 * time.Second,
		// On by default: an unbounded delta log is the failure this reclaims, and a namespace
		// that has nothing to do costs three in-memory probes per tick to establish that.
		MaintenanceInterval: 5 * time.Minute,
		MaintenanceSweep:    30 * time.Minute,
		// Comfortably above any upload->commit gap a client takes; see AttachmentUploadGrace.
		AttachmentUploadGrace: time.Hour,
		AttachmentDeltas:      true,
		SqlAutoCommit:         true,
		CoalesceWrites:        true,
		MaintenanceMaxDefer:   6,
		// Off by default: a browser-reachable control plane is a deliberate exposure decision,
		// exactly as WSAddr is.
		ControlAddr:  "",
		ControlWrite: false,
		ControlUI:    true,
		// Off: the config file belongs to whoever deploys, not to the server.
		ControlSettingsPersist: false,
		ControlPromote:         false,
		LogLevel:               "info",
		LogFormat:              "text",
		// 0 = auto-detect the budget rather than run ungoverned - see MemoryBudgetMB.
		MemoryBudgetMB:  0,
		MemoryReserveMB: int(server.DefaultRescueReserveBytes >> 20),
		// 0 = size the cache pool from the machine - see CacheMB.
		CacheMB:        0,
		MaxConnections: server.DefaultMaxConnections,
		ScanRowBudget:  int(server.DefaultScanRowBudget),
		MaxResultRows:  server.DefaultMaxResultRows,
		// sync: an acknowledged write is on disk. Group commit (see
		// embed.commitLogWriter) amortizes the fsync across concurrent writers,
		// so this is the safe default without being the slow one it used to be.
		Durability:          "sync",
		AsyncSyncIntervalMS: 5,
		Compression:         "zstd",
		// Per platform - see defaultSyncPath: fdatasync into preallocated segments on Linux, full
		// syncs (F_FULLFSYNC on darwin) into growing segments elsewhere.
		SyncMode:            defaultSyncMode,
		PreallocateSegments: defaultPreallocate,
	}
}

var defaultSyncMode, defaultPreallocate = defaultSyncPath()

// ServiceFile is the JSON shape of a kdb-service config file (--config). Every field is
// optional - pointer fields distinguish "absent" from a real zero value, so a file can set
// exactly the fields it cares about and leave the rest to env/flags/defaults. Durations are Go
// duration strings ("30s", "2m"). Unknown fields are rejected, so a typo fails loudly at
// startup instead of silently configuring nothing.
type ServiceFile struct {
	DataDir                *string         `json:"dataDir"`
	Memory                 *bool           `json:"memory"`
	Namespace              *string         `json:"namespace"`
	SQLAddr                *string         `json:"sqlAddr"`
	PeerAddr               *string         `json:"peerAddr"`
	StreamAddr             *string         `json:"streamAddr"`
	WSAddr                 *string         `json:"wsAddr"`
	GRPCAddr               *string         `json:"grpcAddr"`
	AdminAddr              *string         `json:"adminAddr"`
	RBAC                   *bool           `json:"rbac"`
	MemoryBudgetMB         *int            `json:"memoryBudgetMb"`
	MemoryLimitMB          *int            `json:"memoryLimitMb"`
	MemoryReserveMB        *int            `json:"memoryReserveMb"`
	CacheMB                *int            `json:"cacheMb"`
	MaxConnections         *int            `json:"maxConnections"`
	ScanRowBudget          *int            `json:"scanRowBudget"`
	MaxResultRows          *int            `json:"maxResultRows"`
	AbortAfter             *string         `json:"abortAfter"`
	DrainTimeout           *string         `json:"drainTimeout"`
	MaintenanceInterval    *string         `json:"maintenanceInterval"`
	MaintenanceSweep       *string         `json:"maintenanceSweep"`
	MaintenanceMaxDefer    *int            `json:"maintenanceMaxDefer"`
	AttachmentUploadGrace  *string         `json:"attachmentUploadGrace"`
	AttachmentDeltaStepMB  *int            `json:"attachmentDeltaStepMb"`
	DocumentValueMaxKB     *int            `json:"documentValueMaxKb"`
	AttachmentDeltas       *bool           `json:"attachmentDeltas"`
	SqlAutoCommit          *bool           `json:"sqlAutoCommit"`
	DocumentCopies         *bool           `json:"documentCopies"`
	TLS                    *ServiceTLSFile `json:"tls"`
	LogLevel               *string         `json:"logLevel"`
	LogFormat              *string         `json:"logFormat"`
	ControlAddr            *string         `json:"controlAddr"`
	ControlWrite           *bool           `json:"controlWrite"`
	ControlUI              *bool           `json:"controlUi"`
	ControlMCP             *bool           `json:"controlMcp"`
	ControlSettingsPersist *bool           `json:"controlSettingsPersist"`
	ControlPromote         *bool           `json:"controlPromote"`
	ControlBackupDir       *string         `json:"controlBackupDir"`
	ControlStagingDir      *string         `json:"controlStagingDir"`

	Durability          *string `json:"durability"`
	AsyncSyncIntervalMS *int    `json:"asyncSyncIntervalMs"`
	Compression         *string `json:"compression"`
	SyncMode            *string `json:"syncMode"`
	PreallocateSegments *bool   `json:"preallocateSegments"`
	CoalesceWrites      *bool   `json:"coalesceWrites"`
}

// ServiceTLSFile is ServiceFile's nested TLS block, matching the --tls-* flags.
type ServiceTLSFile struct {
	CertFile   *string `json:"certFile"`
	KeyFile    *string `json:"keyFile"`
	CAFile     *string `json:"caFile"`
	ClientAuth *bool   `json:"clientAuth"`
}

// LoadServiceFile reads and parses a --config JSON file, rejecting unknown fields.
func LoadServiceFile(path string) (*ServiceFile, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config file: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var f ServiceFile
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("config file %s: %w", path, err)
	}
	// Decode stops after the first JSON value. Anything after it - a stray brace, a second
	// object pasted below the first - would otherwise be ignored without a word, and the
	// settings in it silently not applied.
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("config file %s: unexpected content after the top-level object", path)
	}
	return &f, nil
}

// ResolveService merges the four configuration sources in ascending precedence -
// defaults < config file < environment (KDB_*) < explicitly-set flags - and returns the
// effective settings (kdb-finish-up-plan Phase 2.6).
//
// file may be nil (no --config given). lookupEnv is os.LookupEnv in production, injectable for
// tests. flagWasSet reports whether the named flag (its flag.FlagSet name, e.g. "sql-addr") was
// present on the command line; flags holds every flag's parsed value. Flag values only override
// when explicitly set - otherwise a flag's default would always mask the file and environment,
// which is the standard trap this signature exists to avoid.
func ResolveService(file *ServiceFile, lookupEnv func(string) (string, bool), flagWasSet func(string) bool, flags ServiceSettings) (ServiceSettings, error) {
	// Both callbacks used to be dereferenced unconditionally, so a caller with no environment to
	// consult or no command line to have parsed - an embedded runtime, a test, anything
	// constructing settings programmatically - got a nil-pointer panic rather than the defaults it
	// was obviously asking for. Absent is a meaningful answer for both, and it is this function's
	// job to say so rather than every caller's to fabricate a no-op closure.
	if lookupEnv == nil {
		lookupEnv = func(string) (string, bool) { return "", false }
	}
	if flagWasSet == nil {
		flagWasSet = func(string) bool { return false }
	}
	s := DefaultServiceSettings()
	// Tracks whether the budget was named explicitly, and by which spelling. The deprecated
	// --memory-limit-mb only folds into the budget when the modern key was not also given, and
	// its historical "0 means disabled" reading has to survive the fold - see the reconciliation
	// after the flag layer below.
	var budgetSet, limitSet bool

	// Layer 2: config file.
	if file != nil {
		setIf(&s.DataDir, file.DataDir)
		setIf(&s.Memory, file.Memory)
		setIf(&s.Namespace, file.Namespace)
		setIf(&s.SQLAddr, file.SQLAddr)
		setIf(&s.PeerAddr, file.PeerAddr)
		setIf(&s.StreamAddr, file.StreamAddr)
		setIf(&s.WSAddr, file.WSAddr)
		setIf(&s.GRPCAddr, file.GRPCAddr)
		setIf(&s.AdminAddr, file.AdminAddr)
		setIf(&s.RBAC, file.RBAC)
		setIf(&s.MemoryBudgetMB, file.MemoryBudgetMB)
		setIf(&s.MemoryLimitMB, file.MemoryLimitMB)
		setIf(&s.MemoryReserveMB, file.MemoryReserveMB)
		setIf(&s.CacheMB, file.CacheMB)
		setIf(&s.MaxConnections, file.MaxConnections)
		setIf(&s.ScanRowBudget, file.ScanRowBudget)
		setIf(&s.MaxResultRows, file.MaxResultRows)
		budgetSet = budgetSet || file.MemoryBudgetMB != nil
		limitSet = limitSet || file.MemoryLimitMB != nil
		if err := setDurationIf(&s.AbortAfter, file.AbortAfter, "abortAfter"); err != nil {
			return s, err
		}
		if err := setDurationIf(&s.DrainTimeout, file.DrainTimeout, "drainTimeout"); err != nil {
			return s, err
		}
		if err := setDurationIf(&s.MaintenanceInterval, file.MaintenanceInterval, "maintenanceInterval"); err != nil {
			return s, err
		}
		if err := setDurationIf(&s.MaintenanceSweep, file.MaintenanceSweep, "maintenanceSweep"); err != nil {
			return s, err
		}
		if err := setDurationIf(&s.AttachmentUploadGrace, file.AttachmentUploadGrace, "attachmentUploadGrace"); err != nil {
			return s, err
		}
		setIf(&s.AttachmentDeltaStepMB, file.AttachmentDeltaStepMB)
		setIf(&s.DocumentValueMaxKB, file.DocumentValueMaxKB)
		setIf(&s.AttachmentDeltas, file.AttachmentDeltas)
		setIf(&s.SqlAutoCommit, file.SqlAutoCommit)
		setIf(&s.DocumentCopies, file.DocumentCopies)
		if file.MaintenanceMaxDefer != nil {
			s.MaintenanceMaxDefer = *file.MaintenanceMaxDefer
		}
		if file.TLS != nil {
			setIf(&s.TLSCert, file.TLS.CertFile)
			setIf(&s.TLSKey, file.TLS.KeyFile)
			setIf(&s.TLSCA, file.TLS.CAFile)
			setIf(&s.TLSClientAuth, file.TLS.ClientAuth)
		}
		setIf(&s.LogLevel, file.LogLevel)
		setIf(&s.LogFormat, file.LogFormat)
		setIf(&s.ControlAddr, file.ControlAddr)
		setIf(&s.ControlWrite, file.ControlWrite)
		setIf(&s.ControlUI, file.ControlUI)
		setIf(&s.ControlMCP, file.ControlMCP)
		setIf(&s.ControlSettingsPersist, file.ControlSettingsPersist)
		setIf(&s.ControlPromote, file.ControlPromote)
		setIf(&s.ControlBackupDir, file.ControlBackupDir)
		setIf(&s.ControlStagingDir, file.ControlStagingDir)
		setIf(&s.Durability, file.Durability)
		setIf(&s.AsyncSyncIntervalMS, file.AsyncSyncIntervalMS)
		setIf(&s.Compression, file.Compression)
		setIf(&s.SyncMode, file.SyncMode)
		setIf(&s.PreallocateSegments, file.PreallocateSegments)
		setIf(&s.CoalesceWrites, file.CoalesceWrites)
	}

	// Layer 3: environment.
	envErr := func(name, val string, err error) error {
		return fmt.Errorf("environment %s=%q: %v", name, val, err)
	}
	envString := func(name string, dst *string) {
		if v, ok := lookupEnv(name); ok {
			*dst = v
		}
	}
	envBool := func(name string, dst *bool) error {
		v, ok := lookupEnv(name)
		if !ok {
			return nil
		}
		b, err := strconv.ParseBool(v)
		if err != nil {
			return envErr(name, v, err)
		}
		*dst = b
		return nil
	}
	envInt := func(name string, dst *int) error {
		v, ok := lookupEnv(name)
		if !ok {
			return nil
		}
		n, err := strconv.Atoi(v)
		if err != nil {
			return envErr(name, v, err)
		}
		*dst = n
		return nil
	}
	envDuration := func(name string, dst *time.Duration) error {
		v, ok := lookupEnv(name)
		if !ok {
			return nil
		}
		d, err := time.ParseDuration(v)
		if err != nil {
			return envErr(name, v, err)
		}
		*dst = d
		return nil
	}
	envString("KDB_DATA_DIR", &s.DataDir)
	if err := envBool("KDB_MEMORY", &s.Memory); err != nil {
		return s, err
	}
	envString("KDB_NAMESPACE", &s.Namespace)
	envString("KDB_SQL_ADDR", &s.SQLAddr)
	envString("KDB_PEER_ADDR", &s.PeerAddr)
	envString("KDB_STREAM_ADDR", &s.StreamAddr)
	envString("KDB_WS_ADDR", &s.WSAddr)
	envString("KDB_GRPC_ADDR", &s.GRPCAddr)
	envString("KDB_ADMIN_ADDR", &s.AdminAddr)
	if err := envBool("KDB_RBAC", &s.RBAC); err != nil {
		return s, err
	}
	if err := envInt("KDB_MEMORY_BUDGET_MB", &s.MemoryBudgetMB); err != nil {
		return s, err
	}
	if _, ok := lookupEnv("KDB_MEMORY_BUDGET_MB"); ok {
		budgetSet = true
	}
	if err := envInt("KDB_MEMORY_LIMIT_MB", &s.MemoryLimitMB); err != nil {
		return s, err
	}
	if _, ok := lookupEnv("KDB_MEMORY_LIMIT_MB"); ok {
		limitSet = true
	}
	if err := envInt("KDB_MEMORY_RESERVE_MB", &s.MemoryReserveMB); err != nil {
		return s, err
	}
	if err := envInt("KDB_CACHE_MB", &s.CacheMB); err != nil {
		return s, err
	}
	if err := envInt("KDB_MAX_CONNECTIONS", &s.MaxConnections); err != nil {
		return s, err
	}
	if err := envInt("KDB_SCAN_ROW_BUDGET", &s.ScanRowBudget); err != nil {
		return s, err
	}
	if err := envInt("KDB_MAX_RESULT_ROWS", &s.MaxResultRows); err != nil {
		return s, err
	}
	if err := envDuration("KDB_ABORT_AFTER", &s.AbortAfter); err != nil {
		return s, err
	}
	if err := envDuration("KDB_DRAIN_TIMEOUT", &s.DrainTimeout); err != nil {
		return s, err
	}
	if err := envDuration("KDB_MAINTENANCE_INTERVAL", &s.MaintenanceInterval); err != nil {
		return s, err
	}
	if err := envDuration("KDB_MAINTENANCE_SWEEP", &s.MaintenanceSweep); err != nil {
		return s, err
	}
	if err := envDuration("KDB_ATTACHMENT_UPLOAD_GRACE", &s.AttachmentUploadGrace); err != nil {
		return s, err
	}
	if err := envInt("KDB_DOCUMENT_VALUE_MAX_KB", &s.DocumentValueMaxKB); err != nil {
		return s, err
	}
	if err := envInt("KDB_ATTACHMENT_DELTA_STEP_MB", &s.AttachmentDeltaStepMB); err != nil {
		return s, err
	}
	if err := envBool("KDB_SQL_AUTOCOMMIT", &s.SqlAutoCommit); err != nil {
		return s, err
	}
	if err := envBool("KDB_DOCUMENT_COPIES", &s.DocumentCopies); err != nil {
		return s, err
	}
	if err := envBool("KDB_ATTACHMENT_DELTAS", &s.AttachmentDeltas); err != nil {
		return s, err
	}
	if err := envInt("KDB_MAINTENANCE_MAX_DEFER", &s.MaintenanceMaxDefer); err != nil {
		return s, err
	}
	envString("KDB_TLS_CERT", &s.TLSCert)
	envString("KDB_TLS_KEY", &s.TLSKey)
	envString("KDB_TLS_CA", &s.TLSCA)
	if err := envBool("KDB_TLS_CLIENT_AUTH", &s.TLSClientAuth); err != nil {
		return s, err
	}
	envString("KDB_LOG_LEVEL", &s.LogLevel)
	envString("KDB_LOG_FORMAT", &s.LogFormat)
	envString("KDB_CONTROL_ADDR", &s.ControlAddr)
	if err := envBool("KDB_CONTROL_WRITE", &s.ControlWrite); err != nil {
		return s, err
	}
	if err := envBool("KDB_CONTROL_UI", &s.ControlUI); err != nil {
		return s, err
	}
	if err := envBool("KDB_CONTROL_MCP", &s.ControlMCP); err != nil {
		return s, err
	}
	if err := envBool("KDB_CONTROL_PROMOTE", &s.ControlPromote); err != nil {
		return s, err
	}
	if err := envBool("KDB_CONTROL_SETTINGS_PERSIST", &s.ControlSettingsPersist); err != nil {
		return s, err
	}
	envString("KDB_CONTROL_BACKUP_DIR", &s.ControlBackupDir)
	envString("KDB_CONTROL_STAGING_DIR", &s.ControlStagingDir)
	envString("KDB_DURABILITY", &s.Durability)
	if err := envInt("KDB_ASYNC_SYNC_INTERVAL_MS", &s.AsyncSyncIntervalMS); err != nil {
		return s, err
	}
	envString("KDB_COMPRESSION", &s.Compression)
	envString("KDB_SYNC_MODE", &s.SyncMode)
	if err := envBool("KDB_PREALLOCATE_SEGMENTS", &s.PreallocateSegments); err != nil {
		return s, err
	}
	if err := envBool("KDB_COALESCE_WRITES", &s.CoalesceWrites); err != nil {
		return s, err
	}

	// Layer 4: explicitly-set flags.
	flagOverrides := []struct {
		name  string
		apply func()
	}{
		{"data-dir", func() { s.DataDir = flags.DataDir }},
		{"memory", func() { s.Memory = flags.Memory }},
		{"namespace", func() { s.Namespace = flags.Namespace }},
		{"sql-addr", func() { s.SQLAddr = flags.SQLAddr }},
		{"peer-addr", func() { s.PeerAddr = flags.PeerAddr }},
		{"stream-addr", func() { s.StreamAddr = flags.StreamAddr }},
		{"ws-addr", func() { s.WSAddr = flags.WSAddr }},
		{"grpc-addr", func() { s.GRPCAddr = flags.GRPCAddr }},
		{"admin-addr", func() { s.AdminAddr = flags.AdminAddr }},
		{"rbac", func() { s.RBAC = flags.RBAC }},
		{"memory-budget-mb", func() { s.MemoryBudgetMB = flags.MemoryBudgetMB; budgetSet = true }},
		{"memory-limit-mb", func() { s.MemoryLimitMB = flags.MemoryLimitMB; limitSet = true }},
		{"memory-reserve-mb", func() { s.MemoryReserveMB = flags.MemoryReserveMB }},
		{"cache-mb", func() { s.CacheMB = flags.CacheMB }},
		{"max-connections", func() { s.MaxConnections = flags.MaxConnections }},
		{"scan-row-budget", func() { s.ScanRowBudget = flags.ScanRowBudget }},
		{"max-result-rows", func() { s.MaxResultRows = flags.MaxResultRows }},
		{"abort-after", func() { s.AbortAfter = flags.AbortAfter }},
		{"drain-timeout", func() { s.DrainTimeout = flags.DrainTimeout }},
		{"maintenance-interval", func() { s.MaintenanceInterval = flags.MaintenanceInterval }},
		{"maintenance-sweep", func() { s.MaintenanceSweep = flags.MaintenanceSweep }},
		{"attachment-upload-grace", func() { s.AttachmentUploadGrace = flags.AttachmentUploadGrace }},
		{"attachment-delta-step-mb", func() { s.AttachmentDeltaStepMB = flags.AttachmentDeltaStepMB }},
		{"document-value-max-kb", func() { s.DocumentValueMaxKB = flags.DocumentValueMaxKB }},
		{"attachment-deltas", func() { s.AttachmentDeltas = flags.AttachmentDeltas }},
		{"sql-autocommit", func() { s.SqlAutoCommit = flags.SqlAutoCommit }},
		{"document-copies", func() { s.DocumentCopies = flags.DocumentCopies }},
		{"maintenance-max-defer", func() { s.MaintenanceMaxDefer = flags.MaintenanceMaxDefer }},
		{"tls-cert", func() { s.TLSCert = flags.TLSCert }},
		{"tls-key", func() { s.TLSKey = flags.TLSKey }},
		{"tls-ca", func() { s.TLSCA = flags.TLSCA }},
		{"tls-client-auth", func() { s.TLSClientAuth = flags.TLSClientAuth }},
		{"control-addr", func() { s.ControlAddr = flags.ControlAddr }},
		{"control-write", func() { s.ControlWrite = flags.ControlWrite }},
		{"control-ui", func() { s.ControlUI = flags.ControlUI }},
		{"control-mcp", func() { s.ControlMCP = flags.ControlMCP }},
		{"control-settings-persist", func() { s.ControlSettingsPersist = flags.ControlSettingsPersist }},
		{"control-promote", func() { s.ControlPromote = flags.ControlPromote }},
		{"control-backup-dir", func() { s.ControlBackupDir = flags.ControlBackupDir }},
		{"control-staging-dir", func() { s.ControlStagingDir = flags.ControlStagingDir }},
		{"log-level", func() { s.LogLevel = flags.LogLevel }},
		{"log-format", func() { s.LogFormat = flags.LogFormat }},
		{"durability", func() { s.Durability = flags.Durability }},
		{"async-sync-interval-ms", func() { s.AsyncSyncIntervalMS = flags.AsyncSyncIntervalMS }},
		{"compression", func() { s.Compression = flags.Compression }},
		{"sync-mode", func() { s.SyncMode = flags.SyncMode }},
		{"preallocate-segments", func() { s.PreallocateSegments = flags.PreallocateSegments }},
		{"coalesce-writes", func() { s.CoalesceWrites = flags.CoalesceWrites }},
	}
	for _, o := range flagOverrides {
		if flagWasSet(o.name) {
			o.apply()
		}
	}
	// Reconcile the deprecated --memory-limit-mb with --memory-budget-mb. The modern key wins
	// when both are given; otherwise the old one supplies the budget, and its historical meaning
	// is preserved exactly: under the old flag 0 meant "no governance", so an explicit 0 folds to
	// -1 (disabled) rather than to the new 0, which now means "auto-detect". Someone who wrote 0
	// meant off, and a silent upgrade to "on, with a budget we picked" would be the kind of
	// surprise a deprecation alias exists to prevent.
	if limitSet && !budgetSet {
		if s.MemoryLimitMB <= 0 {
			s.MemoryBudgetMB = -1
		} else {
			s.MemoryBudgetMB = s.MemoryLimitMB
		}
	}
	if s.MemoryBudgetMB < -1 {
		return s, fmt.Errorf("memory-budget-mb must be -1 (disabled), 0 (auto-detect), or a positive size in MiB, got %d", s.MemoryBudgetMB)
	}
	if s.MemoryReserveMB < 0 {
		return s, fmt.Errorf("memory-reserve-mb must be >= 0, got %d", s.MemoryReserveMB)
	}
	if s.CacheMB < 0 {
		return s, fmt.Errorf("cache-mb must be 0 (size from the machine) or a positive size in MiB, got %d", s.CacheMB)
	}
	if s.MaxConnections < 0 {
		return s, fmt.Errorf("max-connections must be >= 0 (0 means unlimited), got %d", s.MaxConnections)
	}
	if s.MaxResultRows < 1 {
		return s, fmt.Errorf("max-result-rows must be >= 1, got %d", s.MaxResultRows)
	}
	if s.ScanRowBudget < 0 {
		return s, fmt.Errorf("scan-row-budget must be >= 0 (0 means unlimited), got %d", s.ScanRowBudget)
	}

	// Validated once, here, rather than at the point of use: a typo in a
	// durability or compression name should fail at startup with the name it
	// saw, not silently fall back to a default the operator didn't ask for.
	if _, err := ParseDurability(s.Durability); err != nil {
		return s, err
	}
	if _, err := ParseCompression(s.Compression); err != nil {
		return s, err
	}
	if _, err := ParseSyncMode(s.SyncMode); err != nil {
		return s, err
	}
	return s, nil
}

// ParseDurability maps a configured durability name onto the engine's enum.
//
//   - sync:   an acknowledged write is fsynced. Concurrent commits share the
//     fsync via group commit, so this no longer costs a physical sync per write.
//   - async:  acknowledged once the record is in memory and queued; a crash can
//     lose whatever had not been flushed yet.
//   - memory: nothing is written to the delta log at all. Everything is lost on
//     restart - for tests and throwaway workloads only.
func ParseDurability(name string) (storage.Durability, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "sync":
		return storage.DurabilitySync, nil
	case "async":
		return storage.DurabilityAsync, nil
	case "memory", "memory-only", "memory_only":
		return storage.DurabilityMemoryOnly, nil
	default:
		return 0, fmt.Errorf("unknown durability %q (want sync, async, or memory)", name)
	}
}

// ParseCompression maps a configured codec name onto the engine's enum. Since
// the v2 KDBP page format records the codec per frame, changing this affects
// only newly-written frames - previously-written segments stay readable.
func ParseCompression(name string) (storage.CompressionCodec, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "zstd":
		return storage.CompressionZSTD, nil
	case "none", "off":
		return storage.CompressionNone, nil
	default:
		return 0, fmt.Errorf("unknown compression codec %q (want zstd or none)", name)
	}
}

// ParseSyncMode maps a configured sync-mode name onto the IO layer's enum.
//
//   - full: a physical sync forces data to media (F_FULLFSYNC on darwin) -
//     survives power loss. ~4ms per sync on Apple SSDs.
//   - fast: a physical sync reaches the storage device but not necessarily
//     media (F_BARRIERFSYNC on darwin, fdatasync on linux) - survives process
//     and OS crashes; power loss can lose what the drive cache held. The
//     tradeoff SQLite and PostgreSQL default to on macOS.
func ParseSyncMode(name string) (storio.SyncMode, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "full":
		return storio.SyncModeFull, nil
	case "fast", "barrier":
		return storio.SyncModeFast, nil
	default:
		return 0, fmt.Errorf("unknown sync mode %q (want full or fast)", name)
	}
}

func setIf[T any](dst *T, src *T) {
	if src != nil {
		*dst = *src
	}
}

func setDurationIf(dst *time.Duration, src *string, field string) error {
	if src == nil {
		return nil
	}
	d, err := time.ParseDuration(*src)
	if err != nil {
		return fmt.Errorf("config file %s=%q: %v", field, *src, err)
	}
	*dst = d
	return nil
}
