package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/storage"
)

// This file implements docs/kdb-control-ui-plan.md §7.1/§7.2: a description of every service
// setting, its resolved value, and - the part that does not exist anywhere else - *where that
// value came from*.
//
// ResolveService already knows the precedence (file < env < explicitly-set flags) and already
// takes a flagWasSet predicate; it simply discards the provenance on the way out. Describe re-runs
// the same precedence rules over the same inputs and keeps it. The two must agree: the resolved
// Value on every descriptor is read from the ServiceSettings ResolveService returned, never
// recomputed here, so a divergence in the *value* is impossible by construction and only the
// Source attribution is this file's own responsibility.

// Source names where a setting's running value came from.
type Source string

const (
	SourceDefault    Source = "default"
	SourceConfigFile Source = "file"
	SourceEnv        Source = "env"
	SourceFlag       Source = "flag"
	// SourceAuto is a value the process derived at startup rather than read - today only the
	// memory budget, which auto-detects the cgroup limit (or 75% of host RAM) when left at 0.
	SourceAuto Source = "auto"
	// SourceRuntime is a value changed through the control plane since startup. Set by the
	// caller that applied the change, not by Describe.
	SourceRuntime Source = "runtime"
)

// Mutability says whether a setting can be changed on a running server, and at what cost. See
// the plan's §7.1 table - every class here is derived from what the code actually supports, not
// from what would be convenient.
type Mutability string

const (
	// MutabilityLive has a setter documented safe to call while serving traffic.
	MutabilityLive Mutability = "live"
	// MutabilityNewConnections takes effect only for connections or listeners created after the
	// change - e.g. MaxConnections, which is copied into the transport options at listener
	// construction (server/wire_listen.go, server/ws_listen.go).
	MutabilityNewConnections Mutability = "live-new-connections"
	// MutabilityNamespaceReopen needs the namespace closed and reopened, which embed.Host can do
	// without stopping the process.
	MutabilityNamespaceReopen Mutability = "namespace-reopen"
	// MutabilityRestart is startup-only.
	MutabilityRestart Mutability = "restart"
	// MutabilityImmutable disagrees with what is already on disk and is refused at open rather
	// than ignored - changing it is a migration (kdb-inspect migrate-history), not a setting.
	MutabilityImmutable Mutability = "immutable"
)

// Scope says what a setting applies to.
type Scope string

const (
	ScopeProcess   Scope = "process"
	ScopeNamespace Scope = "namespace"
	ScopeListener  Scope = "listener"
)

// SettingDescriptor is one setting as an operator needs to see it.
type SettingDescriptor struct {
	Key string `json:"key"`
	// Value is the resolved, running value. Read from the ServiceSettings that ResolveService
	// produced - never recomputed - so it cannot disagree with what the process is using.
	Value any `json:"value"`
	// Default is what the value would be with no file, no environment and no flags.
	Default any `json:"default"`
	// Source and SourceDetail say where Value came from, e.g. ("flag", "--memory-budget-mb") or
	// ("env", "KDB_WS_ADDR").
	Source       Source     `json:"source"`
	SourceDetail string     `json:"sourceDetail"`
	Scope        Scope      `json:"scope"`
	Mutability   Mutability `json:"mutability"`
	Unit         string     `json:"unit,omitempty"`
	// Sensitive marks a value that must be masked in responses and logs. Nothing in
	// ServiceSettings is sensitive today (TLS fields are paths, not key material), but the S3
	// credentials in the environment surface are - see EnvOnlyDescriptors.
	Sensitive bool   `json:"sensitive"`
	Help      string `json:"help"`
	// Warnings carries anything an operator would otherwise never learn - above all, a KDB_*
	// variable that was set and then silently discarded because it would not parse. See
	// EnvOnlyDescriptors.
	Warnings []string `json:"warnings,omitempty"`
}

// settingSpec is the static half of a descriptor: everything that does not depend on the values
// a particular process resolved.
type settingSpec struct {
	key        string
	flag       string
	env        string
	scope      Scope
	mutability Mutability
	unit       string
	help       string
	// value extracts this setting's value from a ServiceSettings.
	value func(ServiceSettings) any
	// inFile reports whether a config file set this setting.
	inFile func(*ServiceFile) bool
	// setInFile writes this setting's value into a ServiceFile, for a control plane started with
	// --control-settings-persist.
	//
	// Non-nil only for settings that can be changed on a running process: those are the only ones
	// PATCH /v1/settings accepts, so they are the only ones with anything to persist. A setting
	// with no writer is refused by SetInFile rather than silently skipped, and
	// TestEveryLiveSettingCanBePersisted keeps the two sets from drifting apart.
	setInFile func(*ServiceFile, any) error
}

// serviceSpecs describes every field of ServiceSettings. Adding a field to ServiceSettings
// without adding it here is caught by TestEverySettingIsDescribed.
func serviceSpecs() []settingSpec {
	str := func(get func(ServiceSettings) string) func(ServiceSettings) any {
		return func(s ServiceSettings) any { return get(s) }
	}
	num := func(get func(ServiceSettings) int) func(ServiceSettings) any {
		return func(s ServiceSettings) any { return get(s) }
	}
	dur := func(get func(ServiceSettings) time.Duration) func(ServiceSettings) any {
		return func(s ServiceSettings) any { return get(s).String() }
	}
	yn := func(get func(ServiceSettings) bool) func(ServiceSettings) any {
		return func(s ServiceSettings) any { return get(s) }
	}
	return []settingSpec{
		{
			key: "storage.dataDir", flag: "data-dir", env: "KDB_DATA_DIR",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "filesystem data root",
			value:  str(func(s ServiceSettings) string { return s.DataDir }),
			inFile: func(f *ServiceFile) bool { return f.DataDir != nil },
		},
		{
			key: "storage.memory", flag: "memory", env: "KDB_MEMORY",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "use in-memory runtime (nothing is written to disk)",
			value:  yn(func(s ServiceSettings) bool { return s.Memory }),
			inFile: func(f *ServiceFile) bool { return f.Memory != nil },
		},
		{
			key: "namespace.default", flag: "namespace", env: "KDB_NAMESPACE",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "default namespace the data-plane listeners serve",
			value:  str(func(s ServiceSettings) string { return s.Namespace }),
			inFile: func(f *ServiceFile) bool { return f.Namespace != nil },
		},
		{
			key: "listener.sqlAddr", flag: "sql-addr", env: "KDB_SQL_ADDR",
			scope: ScopeListener, mutability: MutabilityRestart,
			help:   "SQL wire listen address (empty to disable)",
			value:  str(func(s ServiceSettings) string { return s.SQLAddr }),
			inFile: func(f *ServiceFile) bool { return f.SQLAddr != nil },
		},
		{
			key: "listener.peerAddr", flag: "peer-addr", env: "KDB_PEER_ADDR",
			scope: ScopeListener, mutability: MutabilityRestart,
			help:   "peer sync (Mode 3 full-peer) wire listen address (empty to disable)",
			value:  str(func(s ServiceSettings) string { return s.PeerAddr }),
			inFile: func(f *ServiceFile) bool { return f.PeerAddr != nil },
		},
		{
			key: "listener.streamAddr", flag: "stream-addr", env: "KDB_STREAM_ADDR",
			scope: ScopeListener, mutability: MutabilityRestart,
			help:   "stream (Mode 1 read-only / Mode 2 write-back) listen address (empty to disable)",
			value:  str(func(s ServiceSettings) string { return s.StreamAddr }),
			inFile: func(f *ServiceFile) bool { return f.StreamAddr != nil },
		},
		{
			key: "listener.wsAddr", flag: "ws-addr", env: "KDB_WS_ADDR",
			scope: ScopeListener, mutability: MutabilityRestart,
			help:   "WebSocket SQL-wire listen address - the only transport a browser can open",
			value:  str(func(s ServiceSettings) string { return s.WSAddr }),
			inFile: func(f *ServiceFile) bool { return f.WSAddr != nil },
		},
		{
			key: "listener.grpcAddr", flag: "grpc-addr", env: "KDB_GRPC_ADDR",
			scope: ScopeListener, mutability: MutabilityRestart,
			help:   "gRPC SQL-wire listen address - requires the kdb-service-grpc build",
			value:  str(func(s ServiceSettings) string { return s.GRPCAddr }),
			inFile: func(f *ServiceFile) bool { return f.GRPCAddr != nil },
		},
		{
			key: "listener.adminAddr", flag: "admin-addr", env: "KDB_ADMIN_ADDR",
			scope: ScopeListener, mutability: MutabilityRestart,
			help:   "operational HTTP endpoint serving /healthz, /readyz, /metrics, /debug/pprof - no auth, bind it privately",
			value:  str(func(s ServiceSettings) string { return s.AdminAddr }),
			inFile: func(f *ServiceFile) bool { return f.AdminAddr != nil },
		},
		{
			key: "auth.rbac", flag: "rbac", env: "KDB_RBAC",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "enable RBAC (durable user/role registry under --data-dir, in-memory without it; bootstrap with `kdb-service user create`)",
			value:  yn(func(s ServiceSettings) bool { return s.RBAC }),
			inFile: func(f *ServiceFile) bool { return f.RBAC != nil },
		},
		{
			key: "memory.budgetMB", flag: "memory-budget-mb", env: "KDB_MEMORY_BUDGET_MB",
			scope: ScopeProcess, mutability: MutabilityLive, unit: "MiB",
			help:      "memory budget admission control governs against; 0 auto-detects the cgroup/container limit, -1 disables governance",
			value:     num(func(s ServiceSettings) int { return s.MemoryBudgetMB }),
			inFile:    func(f *ServiceFile) bool { return f.MemoryBudgetMB != nil },
			setInFile: setIntInFile(func(f *ServiceFile, n int) { f.MemoryBudgetMB = &n }, -1),
		},
		{
			key: "memory.limitMB", flag: "memory-limit-mb", env: "KDB_MEMORY_LIMIT_MB",
			scope: ScopeProcess, mutability: MutabilityLive, unit: "MiB",
			help:   "DEPRECATED alias for memory.budgetMB, retained for existing configs; an explicit 0 disables governance",
			value:  num(func(s ServiceSettings) int { return s.MemoryLimitMB }),
			inFile: func(f *ServiceFile) bool { return f.MemoryLimitMB != nil },
			// Persistable for the same reason it is described at all: it is a real field of real
			// config files. A patch never reaches this - the control plane has no live setter for a
			// deprecated alias, and refuses it - but leaving the writer out would make "live and
			// file-backed implies persistable" an invariant with an exception, and the exception
			// would be the thing that rots.
			setInFile: setIntInFile(func(f *ServiceFile, n int) { f.MemoryLimitMB = &n }, 0),
		},
		{
			key: "memory.reserveMB", flag: "memory-reserve-mb", env: "KDB_MEMORY_RESERVE_MB",
			scope: ScopeProcess, mutability: MutabilityLive, unit: "MiB",
			help:      "rescue reserve held back from the grant system and released on entry to the Critical pressure zone",
			value:     num(func(s ServiceSettings) int { return s.MemoryReserveMB }),
			inFile:    func(f *ServiceFile) bool { return f.MemoryReserveMB != nil },
			setInFile: setIntInFile(func(f *ServiceFile, n int) { f.MemoryReserveMB = &n }, 0),
		},
		{
			key: "memory.cacheMB", flag: "cache-mb", env: "KDB_CACHE_MB",
			scope: ScopeProcess, mutability: MutabilityRestart, unit: "MiB",
			help:   "the storage engine's in-memory cache pool, shared by every namespace; 0 sizes it from the machine (an eighth of the cgroup limit or host RAM, 64 MiB to 4 GiB)",
			value:  num(func(s ServiceSettings) int { return s.CacheMB }),
			inFile: func(f *ServiceFile) bool { return f.CacheMB != nil },
		},
		{
			key: "governance.maxConnections", flag: "max-connections", env: "KDB_MAX_CONNECTIONS",
			scope: ScopeListener, mutability: MutabilityNewConnections,
			help:   "cap on concurrently-accepted connections per listener; 0 is unlimited. Copied into transport options at listener construction, so a change reaches only listeners created afterwards",
			value:  num(func(s ServiceSettings) int { return s.MaxConnections }),
			inFile: func(f *ServiceFile) bool { return f.MaxConnections != nil },
		},
		{
			key: "governance.scanRowBudget", flag: "scan-row-budget", env: "KDB_SCAN_ROW_BUDGET",
			scope: ScopeProcess, mutability: MutabilityLive, unit: "rows",
			help:      "maximum rows a single scan may examine (not merely return) before RESOURCE_EXHAUSTED; shrinks as memory pressure rises. 0 is unlimited",
			value:     num(func(s ServiceSettings) int { return s.ScanRowBudget }),
			inFile:    func(f *ServiceFile) bool { return f.ScanRowBudget != nil },
			setInFile: setIntInFile(func(f *ServiceFile, n int) { f.ScanRowBudget = &n }, 0),
		},
		{
			key: "governance.maxResultRows", flag: "max-result-rows", env: "KDB_MAX_RESULT_ROWS",
			scope: ScopeProcess, mutability: MutabilityRestart, unit: "rows",
			help:      "most rows one SQL reply may carry; a larger result fails with RESOURCE_EXHAUSTED rather than being cut short. Raise it for applications that read whole collections; it also sizes the memory admission control reserves per query",
			value:     num(func(s ServiceSettings) int { return s.MaxResultRows }),
			inFile:    func(f *ServiceFile) bool { return f.MaxResultRows != nil },
			setInFile: setIntInFile(func(f *ServiceFile, n int) { f.MaxResultRows = &n }, 1),
		},
		{
			key: "governance.abortAfter", flag: "abort-after", env: "KDB_ABORT_AFTER",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "if memory pressure stays tripped this long with no recovery, shut down orderly and exit 75. Requires a process supervisor. 0 disables",
			value:  dur(func(s ServiceSettings) time.Duration { return s.AbortAfter }),
			inFile: func(f *ServiceFile) bool { return f.AbortAfter != nil },
		},
		{
			key: "governance.drainTimeout", flag: "drain-timeout", env: "KDB_DRAIN_TIMEOUT",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "on SIGTERM/SIGINT, how long to wait for admitted writes to finish before closing storage anyway",
			value:  dur(func(s ServiceSettings) time.Duration { return s.DrainTimeout }),
			inFile: func(f *ServiceFile) bool { return f.DrainTimeout != nil },
		},
		{
			key: "governance.maintenanceInterval", flag: "maintenance-interval", env: "KDB_MAINTENANCE_INTERVAL",
			scope: ScopeProcess, mutability: MutabilityLive,
			help:   "how often to consider a background maintenance pass per namespace - checkpoint, reclaim delta segments past the retention window under history=none, and compact the blob store. Ticks with nothing to do cost three in-memory probes; passes wait for a moment with no write in flight, bounded so sustained load cannot starve them. 0 reclaims only at close",
			value:  dur(func(s ServiceSettings) time.Duration { return s.MaintenanceInterval }),
			inFile: func(f *ServiceFile) bool { return f.MaintenanceInterval != nil },
		},
		{
			key: "governance.maintenanceSweep", flag: "maintenance-sweep", env: "KDB_MAINTENANCE_SWEEP",
			scope: ScopeProcess, mutability: MutabilityLive,
			help:   "how long the maintenance loop may go without a pass while a namespace is idle. Retention expires by wall clock with no commit involved, so this is what catches a window that aged out of a namespace nobody is writing to",
			value:  dur(func(s ServiceSettings) time.Duration { return s.MaintenanceSweep }),
			inFile: func(f *ServiceFile) bool { return f.MaintenanceSweep != nil },
		},
		{
			key: "governance.attachmentUploadGrace", flag: "attachment-upload-grace", env: "KDB_ATTACHMENT_UPLOAD_GRACE",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "how long a finished attachment upload that no commit references yet is kept before maintenance may collect it - the longest a client may take between uploading an attachment and committing it. Applies to namespaces opened after it is set",
			value:  dur(func(s ServiceSettings) time.Duration { return s.AttachmentUploadGrace }),
			inFile: func(f *ServiceFile) bool { return f.AttachmentUploadGrace != nil },
		},
		{
			key: "governance.attachmentDeltaStepMB", flag: "attachment-delta-step-mb", env: "KDB_ATTACHMENT_DELTA_STEP_MB",
			scope: ScopeProcess, mutability: MutabilityRestart, unit: "MiB",
			help:   "how much one maintenance pass reads diffing replaced attachment versions into deltas; a larger version is diffed over several passes, so no pass runs long. 0 uses the default, 4096. Applies to namespaces opened after it is set",
			value:  num(func(s ServiceSettings) int { return s.AttachmentDeltaStepMB }),
			inFile: func(f *ServiceFile) bool { return f.AttachmentDeltaStepMB != nil },
		},
		{
			key: "storage.documentValueMaxKB", flag: "document-value-max-kb", env: "KDB_DOCUMENT_VALUE_MAX_KB",
			scope: ScopeProcess, mutability: MutabilityRestart, unit: "KiB",
			help:   "turn document values on - a small opaque byte string stored with each document, in its content hash, read and written with it - and cap each at this many KiB (at most 256). 0 leaves them off. Turning them on marks every namespace this process opens, after which builds older than this one must not open it: they would drop the values",
			value:  num(func(s ServiceSettings) int { return s.DocumentValueMaxKB }),
			inFile: func(f *ServiceFile) bool { return f.DocumentValueMaxKB != nil },
		},
		{
			key: "governance.attachmentDeltas", flag: "attachment-deltas", env: "KDB_ATTACHMENT_DELTAS",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "re-store a replaced attachment version as a delta against its successor when that saves space. Off, every version is kept as the original file, whole, and maintenance turns deltas already stored back into whole files. Applies to namespaces opened after it is set",
			value:  yn(func(s ServiceSettings) bool { return s.AttachmentDeltas }),
			inFile: func(f *ServiceFile) bool { return f.AttachmentDeltas != nil },
		},
		{
			key: "governance.sqlAutoCommit", flag: "sql-autocommit", env: "KDB_SQL_AUTOCOMMIT",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "commit a SQL write outside a transaction in the request that carries it: a session starts in autocommit, and SET AUTOCOMMIT = OFF is manual mode. Off, every write waits for COMMIT or the client's own TX_COMMIT whatever the session's mode, as before the option existed, and SET AUTOCOMMIT = ON is refused. Explicit transactions (BEGIN ... COMMIT) are unaffected either way",
			value:  yn(func(s ServiceSettings) bool { return s.SqlAutoCommit }),
			inFile: func(f *ServiceFile) bool { return f.SqlAutoCommit != nil },
		},
		{
			key: "storage.documentCopies", flag: "document-copies", env: "KDB_DOCUMENT_COPIES",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "trade disk for read CPU: document versions in bulk commits get a by-value copy, so a read need not decompress the commit. Takes effect on restart; the next open re-files existing versions in the background, and turning it off gives the copies' disk back as the blob store merges",
			value:  yn(func(s ServiceSettings) bool { return s.DocumentCopies }),
			inFile: func(f *ServiceFile) bool { return f.DocumentCopies != nil },
		},
		{
			key: "governance.maintenanceMaxDefer", flag: "maintenance-max-defer", env: "KDB_MAINTENANCE_MAX_DEFER",
			scope: ScopeProcess, mutability: MutabilityLive, unit: "ticks",
			help:      "how many consecutive ticks write load may postpone a due maintenance pass before it runs anyway. The busiest server is the one whose log grows fastest, so this bound is what stops load starving reclamation; -1 never forces and risks exactly that",
			value:     num(func(s ServiceSettings) int { return s.MaintenanceMaxDefer }),
			inFile:    func(f *ServiceFile) bool { return f.MaintenanceMaxDefer != nil },
			setInFile: setIntInFile(func(f *ServiceFile, n int) { f.MaintenanceMaxDefer = &n }, -1),
		},
		{
			key: "tls.certFile", flag: "tls-cert", env: "KDB_TLS_CERT",
			scope: ScopeListener, mutability: MutabilityNewConnections,
			help:   "PEM certificate file - set with tls.keyFile to require TLS on the data-plane listeners",
			value:  str(func(s ServiceSettings) string { return s.TLSCert }),
			inFile: func(f *ServiceFile) bool { return f.TLS != nil && f.TLS.CertFile != nil },
		},
		{
			key: "tls.keyFile", flag: "tls-key", env: "KDB_TLS_KEY",
			scope: ScopeListener, mutability: MutabilityNewConnections,
			help:   "PEM private key file, paired with tls.certFile",
			value:  str(func(s ServiceSettings) string { return s.TLSKey }),
			inFile: func(f *ServiceFile) bool { return f.TLS != nil && f.TLS.KeyFile != nil },
		},
		{
			key: "tls.caFile", flag: "tls-ca", env: "KDB_TLS_CA",
			scope: ScopeListener, mutability: MutabilityNewConnections,
			help:   "PEM CA bundle to verify client certificates against",
			value:  str(func(s ServiceSettings) string { return s.TLSCA }),
			inFile: func(f *ServiceFile) bool { return f.TLS != nil && f.TLS.CAFile != nil },
		},
		{
			key: "tls.clientAuth", flag: "tls-client-auth", env: "KDB_TLS_CLIENT_AUTH",
			scope: ScopeListener, mutability: MutabilityNewConnections,
			help:   "require and verify a client certificate on every TLS connection (mTLS); requires tls.caFile",
			value:  yn(func(s ServiceSettings) bool { return s.TLSClientAuth }),
			inFile: func(f *ServiceFile) bool { return f.TLS != nil && f.TLS.ClientAuth != nil },
		},
		{
			key: "control.addr", flag: "control-addr", env: "KDB_CONTROL_ADDR",
			scope: ScopeListener, mutability: MutabilityRestart,
			help:   "control-plane HTTP listen address serving the JSON API and the control UI (empty to disable). Authenticates every request, unlike the admin endpoint",
			value:  str(func(s ServiceSettings) string { return s.ControlAddr }),
			inFile: func(f *ServiceFile) bool { return f.ControlAddr != nil },
		},
		{
			key: "control.write", flag: "control-write", env: "KDB_CONTROL_WRITE",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "allow the control plane's mutating endpoints. Off by default: enabling the control plane is not by itself a decision to let a browser write to the database",
			value:  yn(func(s ServiceSettings) bool { return s.ControlWrite }),
			inFile: func(f *ServiceFile) bool { return f.ControlWrite != nil },
		},
		{
			key: "control.ui", flag: "control-ui", env: "KDB_CONTROL_UI",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "serve the embedded single-page control UI on the control listener",
			value:  yn(func(s ServiceSettings) bool { return s.ControlUI }),
			inFile: func(f *ServiceFile) bool { return f.ControlUI != nil },
		},
		{
			key: "control.mcp", flag: "control-mcp", env: "KDB_CONTROL_MCP",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "serve the control API as Model Context Protocol tools at /mcp on the control listener, so an AI assistant can operate the database with the caller's own credentials. Off by default",
			value:  yn(func(s ServiceSettings) bool { return s.ControlMCP }),
			inFile: func(f *ServiceFile) bool { return f.ControlMCP != nil },
		},
		{
			key: "control.settingsPersist", flag: "control-settings-persist", env: "KDB_CONTROL_SETTINGS_PERSIST",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "allow a setting changed through the control plane to be written back to the config file. Off by default: that file belongs to whoever deploys, not to the server",
			value:  yn(func(s ServiceSettings) bool { return s.ControlSettingsPersist }),
			inFile: func(f *ServiceFile) bool { return f.ControlSettingsPersist != nil },
		},
		{
			key: "control.promote", flag: "control-promote", env: "KDB_CONTROL_PROMOTE",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "let the control plane promote a staged restore over the live namespace. It ends with this process exiting 75 for a supervisor to restart it, which is why it is asked for separately from control.write",
			value:  yn(func(s ServiceSettings) bool { return s.ControlPromote }),
			inFile: func(f *ServiceFile) bool { return f.ControlPromote != nil },
		},
		{
			key: "control.backupDir", flag: "control-backup-dir", env: "KDB_CONTROL_BACKUP_DIR",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "directory the control plane writes backups to (empty disables them). Keep it off the data volume: a backup sharing a disk with its source is not a backup",
			value:  str(func(s ServiceSettings) string { return s.ControlBackupDir }),
			inFile: func(f *ServiceFile) bool { return f.ControlBackupDir != nil },
		},
		{
			key: "control.stagingDir", flag: "control-staging-dir", env: "KDB_CONTROL_STAGING_DIR",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "directory the control plane restores backups into for inspection (empty disables staged restores). Keep it off the data volume: a restore is most needed exactly when that volume is the problem",
			value:  str(func(s ServiceSettings) string { return s.ControlStagingDir }),
			inFile: func(f *ServiceFile) bool { return f.ControlStagingDir != nil },
		},
		{
			key: "log.level", flag: "log-level", env: "KDB_LOG_LEVEL",
			scope: ScopeProcess, mutability: MutabilityLive,
			help:   "minimum log level: debug, info, warn, error",
			value:  str(func(s ServiceSettings) string { return s.LogLevel }),
			inFile: func(f *ServiceFile) bool { return f.LogLevel != nil },
			setInFile: func(f *ServiceFile, v any) error {
				name, ok := v.(string)
				if !ok {
					return fmt.Errorf("log.level must be a string, got %T", v)
				}
				// Validated on the way in as well as on the way out: what goes in the file has to
				// be something the next startup will accept, or persisting a setting is how the
				// server stops booting.
				if _, err := ParseLogLevel(name); err != nil {
					return err
				}
				name = strings.ToLower(strings.TrimSpace(name))
				f.LogLevel = &name
				return nil
			},
		},
		{
			key: "log.format", flag: "log-format", env: "KDB_LOG_FORMAT",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "log output format: text or json (the handler is built once at startup)",
			value:  str(func(s ServiceSettings) string { return s.LogFormat }),
			inFile: func(f *ServiceFile) bool { return f.LogFormat != nil },
		},
		{
			key: "storage.durability", flag: "durability", env: "KDB_DURABILITY",
			scope: ScopeNamespace, mutability: MutabilityRestart,
			help:   "how much of the write-out a commit waits for: sync, async, or memory. Deliberately not live-mutable - see the plan's §7.3",
			value:  str(func(s ServiceSettings) string { return s.Durability }),
			inFile: func(f *ServiceFile) bool { return f.Durability != nil },
		},
		{
			key: "storage.asyncSyncIntervalMS", flag: "async-sync-interval-ms", env: "KDB_ASYNC_SYNC_INTERVAL_MS",
			scope: ScopeNamespace, mutability: MutabilityRestart, unit: "ms",
			help:   "background sync period under durability=async; ignored otherwise",
			value:  num(func(s ServiceSettings) int { return s.AsyncSyncIntervalMS }),
			inFile: func(f *ServiceFile) bool { return f.AsyncSyncIntervalMS != nil },
		},
		{
			key: "storage.compression", flag: "compression", env: "KDB_COMPRESSION",
			scope: ScopeNamespace, mutability: MutabilityRestart,
			help:   "codec for newly-written delta frames and SSTable blocks: zstd or none. Each frame records its own codec, so changing this leaves existing segments readable",
			value:  str(func(s ServiceSettings) string { return s.Compression }),
			inFile: func(f *ServiceFile) bool { return f.Compression != nil },
		},
		{
			key: "storage.syncMode", flag: "sync-mode", env: "KDB_SYNC_MODE",
			scope: ScopeNamespace, mutability: MutabilityRestart,
			help:   "physical sync primitive: full (fsync; F_FULLFSYNC on macOS) or fast (fdatasync on Linux - as power-loss-safe as fsync, and with preallocated segments a data-only sync; F_BARRIERFSYNC on macOS - survives process/OS crash, power loss can lose the drive cache). Default fast on Linux, full elsewhere",
			value:  str(func(s ServiceSettings) string { return s.SyncMode }),
			inFile: func(f *ServiceFile) bool { return f.SyncMode != nil },
		},
		{
			key: "storage.preallocateSegments", flag: "preallocate-segments", env: "KDB_PREALLOCATE_SEGMENTS",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "create each new delta segment at its full size (zeroed) so appends never grow the file and a sync commits no size metadata. Costs one segment of disk (64 MiB by default) per open namespace up front. Default on on Linux, off elsewhere; applies to segments created after a restart",
			value:  yn(func(s ServiceSettings) bool { return s.PreallocateSegments }),
			inFile: func(f *ServiceFile) bool { return f.PreallocateSegments != nil },
		},
		{
			key: "storage.coalesceWrites", flag: "coalesce-writes", env: "KDB_COALESCE_WRITES",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help:   "commit the single-document last-write-wins writes (upsert, replace, delete) waiting at a namespace's write gate together, several per commit: past the one-commit-per-write rate limit under concurrency. Never two writes to one document in a commit. On by default; --coalesce-writes=false makes every write its own commit again",
			value:  yn(func(s ServiceSettings) bool { return s.CoalesceWrites }),
			inFile: func(f *ServiceFile) bool { return f.CoalesceWrites != nil },
		},
	}
}

// Describe returns one SettingDescriptor per service setting, attributing each resolved value to
// the layer that supplied it.
//
// The inputs are exactly ResolveService's, plus the ServiceSettings it returned: this re-runs the
// precedence decision, it does not re-run the resolution. lookupEnv and flagWasSet may be nil,
// which is read as "no environment" and "no flag was set" respectively - the shape a test or an
// embedded caller that never parsed a command line has.
func Describe(file *ServiceFile, lookupEnv func(string) (string, bool), flagWasSet func(string) bool, resolved ServiceSettings) []SettingDescriptor {
	if lookupEnv == nil {
		lookupEnv = func(string) (string, bool) { return "", false }
	}
	if flagWasSet == nil {
		flagWasSet = func(string) bool { return false }
	}
	defaults := DefaultServiceSettings()
	specs := serviceSpecs()
	out := make([]SettingDescriptor, 0, len(specs))
	for _, spec := range specs {
		d := SettingDescriptor{
			Key:        spec.key,
			Value:      spec.value(resolved),
			Default:    spec.value(defaults),
			Scope:      spec.scope,
			Mutability: spec.mutability,
			Unit:       spec.unit,
			Help:       spec.help,
		}
		// The same order ResolveService applies, read backwards: the last layer to write a value
		// is the one that owns it.
		switch {
		case flagWasSet(spec.flag):
			d.Source, d.SourceDetail = SourceFlag, "--"+spec.flag
		case envIsSet(lookupEnv, spec.env):
			d.Source, d.SourceDetail = SourceEnv, spec.env
		case file != nil && spec.inFile(file):
			d.Source, d.SourceDetail = SourceConfigFile, "config file"
		default:
			d.Source, d.SourceDetail = SourceDefault, "built-in default"
		}
		out = append(out, d)
	}
	return out
}

// MarkAutoDetected re-attributes a setting whose value the process derived rather than read. The
// memory budget is the only one today: left at 0 it means "auto-detect", and reporting that as
// "default" would tell an operator nothing about the number actually in force.
//
// actual is the value that was detected, in the descriptor's own unit.
func MarkAutoDetected(descriptors []SettingDescriptor, key string, actual any, detail string) {
	for i := range descriptors {
		if descriptors[i].Key != key {
			continue
		}
		if descriptors[i].Source != SourceDefault {
			// An operator named a value explicitly; auto-detection did not decide this.
			return
		}
		descriptors[i].Source, descriptors[i].SourceDetail = SourceAuto, detail
		descriptors[i].Value = actual
		return
	}
}

func envIsSet(lookupEnv func(string) (string, bool), name string) bool {
	if name == "" {
		return false
	}
	_, ok := lookupEnv(name)
	return ok
}

// envOnlySpec describes one of the KDB_* variables that reach the engine through
// embed.FileRuntimeOptionsFromEnv and have no flag and no config-file field (plan §2.4b).
type envOnlySpec struct {
	key        string
	env        string
	scope      Scope
	mutability Mutability
	unit       string
	sensitive  bool
	help       string
	// parse validates a set value and returns the effective value plus an error describing why a
	// value was discarded. Every one of these variables is read leniently by the engine - an
	// unparseable value silently becomes the default - so this is the only place the fact that a
	// value was thrown away can be surfaced at all.
	parse func(raw string) (any, error)
}

func envOnlySpecs() []envOnlySpec {
	bytes := func(raw string) (any, error) {
		n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil || n < 0 {
			return int64(0), fmt.Errorf("not a non-negative byte count")
		}
		return n, nil
	}
	count := func(raw string) (any, error) {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || n < 0 {
			return 0, fmt.Errorf("not a non-negative count")
		}
		return n, nil
	}
	onOff := func(raw string) (any, error) {
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "on", "true", "yes", "1":
			return true, nil
		case "off", "false", "no", "0", "":
			return false, nil
		}
		// envBool treats everything unrecognised as off, without saying so.
		return false, fmt.Errorf("not one of on/true/yes/1 or off/false/no/0")
	}
	return []envOnlySpec{
		{
			key: "history.strategy", env: "KDB_HISTORY_STRATEGY",
			scope: ScopeNamespace, mutability: MutabilityImmutable,
			help: "how this namespace serves reads at historical commits. Refused at open if it disagrees with what the namespace was built as - changing it is a migration (kdb-inspect migrate-history), not a setting",
			parse: func(raw string) (any, error) {
				s, err := storage.ParseHistoryStrategy(strings.ToLower(strings.TrimSpace(raw)))
				if err != nil {
					return nil, err
				}
				return fmt.Sprint(s), nil
			},
		},
		{
			key: "history.mode", env: "KDB_HISTORY_MODE",
			scope: ScopeNamespace, mutability: MutabilityImmutable,
			help: "full keeps every commit forever; none keeps the live dataset plus retain.duration/retain.commits and reclaims the rest. Refused at open if it disagrees with what the namespace was built as - today changing it is a migration (kdb-inspect migrate-history --history-mode), not a setting",
			parse: func(raw string) (any, error) {
				m, err := storage.ParseHistoryMode(strings.ToLower(strings.TrimSpace(raw)))
				if err != nil {
					return nil, err
				}
				return fmt.Sprint(m), nil
			},
		},
		{
			key: "reclaim.mode", env: "KDB_RECLAIM_MODE",
			scope: ScopeNamespace, mutability: MutabilityLive,
			help: "how eagerly this namespace acts on what its retention window has released. manual never reclaims on its own and waits for an explicit compaction - which is what makes switching a namespace to history=none reversible, at the cost of unbounded disk until somebody acts; immediate reclaims as soon as a segment is sealed and does not defer to load; balanced (the default) reclaims every few minutes when there is something to do; lazy trades disk for quiet. Separate from history.mode on purpose: the mode says what may be reclaimed, this says whether anything is",
			parse: func(raw string) (any, error) {
				m, err := storage.ParseReclaimMode(strings.ToLower(strings.TrimSpace(raw)))
				if err != nil {
					return nil, err
				}
				return fmt.Sprint(m), nil
			},
		},
		{
			key: "retain.duration", env: "KDB_RETAIN_DURATION",
			scope: ScopeNamespace, mutability: MutabilityLive,
			help: "how far back a history=none namespace keeps commits (24h, 7d, 0 for nothing). A floor enforced at sealed-segment granularity, never a ceiling, so real retention overshoots by up to one segment. Ignored under history=full. Live via EmbeddedKdbRuntime.SetRetentionWindow - and note that shortening it makes already-written segments eligible on the next pass",
			parse: func(raw string) (any, error) {
				d, err := storage.ParseRetentionDuration(strings.TrimSpace(raw))
				if err != nil {
					return nil, err
				}
				return d.String(), nil
			},
		},
		{
			key: "retain.commits", env: "KDB_RETAIN_COMMITS",
			scope: ScopeNamespace, mutability: MutabilityLive, unit: "commits",
			help:  "how many recent commits a history=none namespace keeps regardless of age. Approximated at segment granularity (1000 commits per segment, minimum one), and it only ever over-retains. Ignored under history=full",
			parse: count,
		},
		{
			key: "cache.documentBytes", env: "KDB_DOCUMENT_CACHE_BYTES",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen, unit: "bytes",
			help:  "bytes of document versions kept resident before the oldest are evicted. 0 takes the document cache's share of the hot-tier budget",
			parse: bytes,
		},
		{
			key: "cache.boundedLiveBodies", env: "KDB_BOUNDED_LIVE_BODIES",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen,
			help:  "let live document versions be evicted from memory once their commit is logged, so live data need not fit in memory (default on; off keeps every live version resident)",
			parse: onOff,
		},
		{
			key: "cache.commitOpsBytes", env: "KDB_COMMIT_OPS_BYTES",
			scope: ScopeNamespace, mutability: MutabilityLive, unit: "bytes",
			help:  "bytes of commit operations the DAG keeps resident. 0 takes a quarter of the hot-tier budget. Live via InMemoryCommitDag.SetOperationsBudget",
			parse: bytes,
		},
		{
			key: "cache.historyTreeBytes", env: "KDB_HISTORY_TREE_CACHE_BYTES",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen, unit: "bytes",
			help:  "bytes of historical document trees kept resident. 0 takes a quarter of the hot-tier budget. The current tree is not subject to it",
			parse: bytes,
		},
		{
			key: "storage.checkpoints", env: "KDB_CHECKPOINTS",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen,
			help:  "off disables the checkpoint that lets the next open skip the delta log; every open then replays it in full",
			parse: onOff,
		},
		{
			key: "graph.ancestryPruning", env: "KDB_ANCESTRY_PRUNING",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen,
			help:  "give every commit a generation number so ancestry walks can stop descending early. Costs 8 bytes per resident commit",
			parse: onOff,
		},
		{
			key: "graph.file", env: "KDB_GRAPH_FILE",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen,
			help:  "map the commit graph from segment files (ns/<namespace>/graph/) instead of holding it in the heap (default on; off holds it in the heap). The files are a rebuildable cache; Linux and macOS only, ignored elsewhere",
			parse: onOff,
		},
		{
			key: "tree.file", env: "KDB_TREE_FILE",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen,
			help:  "page the live document tree's cold records to mapped segment files (ns/<namespace>/tree/) so its heap does not grow with the namespace (default on; off holds it in the heap). The files are a rebuildable cache; Linux and macOS only, ignored elsewhere",
			parse: onOff,
		},
		{
			key: "tree.residentBytes", env: "KDB_TREE_RESIDENT_BYTES",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen, unit: "bytes",
			help:  "bytes of recently written tree records kept in memory before the live tree is written out to a new segment (default 64 MB). Ignored when tree.file is off",
			parse: bytes,
		},
		{
			key: "graph.rebuildCommits", env: "KDB_GRAPH_REBUILD_COMMITS",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen, unit: "commits",
			help:  "how many commits may accumulate in memory before they are flushed to a new graph segment (default 50000, ~20 MB). Checked on every commit; the flush runs in the background. Ignored when graph.file is off",
			parse: count,
		},
		{
			key: "graph.memory", env: "KDB_GRAPH_MEMORY",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen,
			help: "how commits are held in memory: kdb (default) as fixed-width records the garbage collector does not scan - the graph files' own format; go as a Go map of commit structs, as before. graph.file requires kdb and overrides go",
			parse: func(raw string) (any, error) {
				m, err := dag.ParseGraphMemory(raw)
				if err != nil {
					return nil, err
				}
				return string(m), nil
			},
		},
		{
			key: "graph.chunkBytes", env: "KDB_GRAPH_CHUNK_BYTES",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen, unit: "bytes",
			help:  "size of a full chunk of in-memory commit records (default 1 MiB). A namespace's first chunk starts at 4 KiB and doubles to this, so it is the allocation step for large namespaces; lower it to cut the overshoot where memory is tight. Ignored when graph.memory is go",
			parse: bytes,
		},
		{
			key: "graph.maxSegments", env: "KDB_GRAPH_MAX_SEGMENTS",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen, unit: "segments",
			help:  "how many graph segment files may accumulate before the smallest are merged even if no size tier is full (default 16). Segments are merged size-tiered regardless; this only bounds their number. Ignored when graph.file is off",
			parse: count,
		},
		{
			key: "history.anchorInterval", env: "KDB_HISTORY_ANCHOR_INTERVAL",
			scope: ScopeNamespace, mutability: MutabilityNamespaceReopen, unit: "commits",
			help:  "how many commits apart materialized document trees are written, bounding what a cold historical read has to fold. 0 disables anchors",
			parse: count,
		},
		{
			key: "s3.accessKeyID", env: "KDB_S3_ACCESS_KEY_ID",
			scope: ScopeProcess, mutability: MutabilityRestart, sensitive: true,
			help: "S3 replica tier access key",
		},
		{
			key: "s3.secretAccessKey", env: "KDB_S3_SECRET_ACCESS_KEY",
			scope: ScopeProcess, mutability: MutabilityRestart, sensitive: true,
			help: "S3 replica tier secret key",
		},
		{
			key: "s3.bucket", env: "KDB_S3_BUCKET",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help: "S3 replica tier bucket",
		},
		{
			key: "s3.endpoint", env: "KDB_S3_ENDPOINT",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help: "S3 replica tier endpoint (LocalStack, MinIO, or AWS)",
		},
		{
			key: "s3.region", env: "KDB_S3_REGION",
			scope: ScopeProcess, mutability: MutabilityRestart,
			help: "S3 replica tier region",
		},
	}
}

// EnvOnlyDescriptors describes the KDB_* variables that reach the storage engine directly and
// appear in no flag and no config file (plan §2.4b).
//
// The engine reads all of these leniently: an unparseable value is discarded and the default used,
// with no error and no log line. That is a deliberate choice there - for KDB_HISTORY_MODE the
// other reading "starts deleting segments" - and this does not change it. It only stops the fact
// being invisible: a variable that was set and thrown away comes back with the value the engine
// will actually use and a Warning saying what was ignored and why.
func EnvOnlyDescriptors(lookupEnv func(string) (string, bool)) []SettingDescriptor {
	if lookupEnv == nil {
		lookupEnv = func(name string) (string, bool) { return os.LookupEnv(name) }
	}
	specs := envOnlySpecs()
	out := make([]SettingDescriptor, 0, len(specs))
	for _, spec := range specs {
		d := SettingDescriptor{
			Key:          spec.key,
			Scope:        spec.scope,
			Mutability:   spec.mutability,
			Unit:         spec.unit,
			Sensitive:    spec.sensitive,
			Help:         spec.help,
			Source:       SourceDefault,
			SourceDetail: "built-in default",
		}
		raw, ok := lookupEnv(spec.env)
		switch {
		case !ok:
			// Left unset. Value stays nil rather than guessing at the engine's internal default,
			// which is derived from the hot-tier budget for most of these and is not a constant.
		case spec.parse == nil:
			d.Source, d.SourceDetail = SourceEnv, spec.env
			d.Value = raw
		default:
			effective, err := spec.parse(raw)
			if err != nil {
				d.Warnings = append(d.Warnings, fmt.Sprintf(
					"%s was set to %q and ignored (%v); the engine is using its default instead",
					spec.env, raw, err))
			} else {
				d.Source, d.SourceDetail = SourceEnv, spec.env
				d.Value = effective
			}
		}
		if d.Sensitive && d.Value != nil {
			d.Value = "********"
		}
		out = append(out, d)
	}
	return out
}

// Redact returns a copy of d safe to log or return over the wire.
func (d SettingDescriptor) Redact() SettingDescriptor {
	if d.Sensitive && d.Value != nil {
		d.Value = "********"
	}
	return d
}

// ParseLogLevel maps a log-level name onto slog's levels.
//
// Exported so the control plane validates a level change exactly as startup validates the flag -
// one parser, so "warn" cannot be accepted in one place and rejected in the other.
func ParseLogLevel(name string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("unknown log level %q (want debug, info, warn, or error)", name)
	}
}
