package control

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// The control API as Model Context Protocol tools, so an AI assistant can operate the database.
//
// Every tool is a thin name over one route of this package's own API, and a tool call is served
// by handing that route an in-process request carrying the caller's own Authorization header. So
// there is one implementation of authentication, authorization, the --control-write gate and
// every validation rule, and a tool cannot do anything its caller could not do with curl.
//
// What is deliberately not offered as a tool: restoring the whole database to a restore point,
// promoting a staged restore, draining the server, reverting history, compacting history, and
// setting a user's password. Each either cannot be undone or carries a secret; the UI asks a
// person to type a confirmation for the first group, and an assistant relaying a typed
// confirmation is not the same safeguard. They remain available through the UI and the HTTP API.
//
// Transport: MCP's Streamable HTTP, in its simplest conforming form - each POST carries one
// JSON-RPC message and is answered with one JSON body. The server never initiates a message, so
// there is no stream to open and GET answers 405, as the specification allows.

const mcpProtocolVersion = "2025-06-18"

var mcpSupportedVersions = map[string]bool{"2025-06-18": true, "2025-03-26": true, "2024-11-05": true}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// mcpCall is the API request a tool call turns into.
type mcpCall struct {
	method string
	path   string
	body   any
	// note is appended to the tool's result, for something the route's own answer cannot say.
	note string
}

type mcpTool struct {
	name        string
	description string
	// props is the input schema's properties; required names the mandatory ones.
	props    map[string]any
	required []string
	// write marks a tool that changes something; destructive, one whose change discards data.
	write       bool
	destructive bool
	build       func(s *Server, a mcpArgs) (mcpCall, error)
}

type mcpArgs map[string]any

func (a mcpArgs) str(key string) string {
	switch v := a[key].(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	}
	return ""
}

func (a mcpArgs) need(key string) (string, error) {
	if v := a.str(key); v != "" {
		return v, nil
	}
	return "", fmt.Errorf("%q is required", key)
}

// ns is the namespace a tool acts on: the one named, or this server's default.
func (a mcpArgs) ns(s *Server, suffix string) string {
	ns := a.str("namespace")
	if ns == "" {
		ns = s.defaultNamespace()
	}
	return "/v1/ns/" + url.PathEscape(ns) + suffix
}

// query appends the named arguments that were given as a query string.
func (a mcpArgs) query(path string, keys ...string) string {
	q := url.Values{}
	for _, k := range keys {
		if v := a.str(k); v != "" {
			q.Set(k, v)
		}
	}
	if len(q) == 0 {
		return path
	}
	return path + "?" + q.Encode()
}

// pick copies the named arguments that were given into a request body.
func (a mcpArgs) pick(keys ...string) map[string]any {
	out := map[string]any{}
	for _, k := range keys {
		if v, ok := a[k]; ok && v != nil {
			out[k] = v
		}
	}
	return out
}

var (
	pString = map[string]any{"type": "string"}
	pNS     = map[string]any{"type": "string", "description": "Namespace id, e.g. app/orders. Omit for the server's default namespace."}
	pAt     = map[string]any{"type": "string", "description": "Read at a past revision: a commit hash, head~N, or tag:name. Omit for the current state."}
)

func desc(d string) map[string]any    { return map[string]any{"type": "string", "description": d} }
func intProp(d string) map[string]any { return map[string]any{"type": "integer", "description": d} }

func mcpGet(path func(*Server, mcpArgs) (string, error)) func(*Server, mcpArgs) (mcpCall, error) {
	return func(s *Server, a mcpArgs) (mcpCall, error) {
		p, err := path(s, a)
		return mcpCall{method: http.MethodGet, path: p}, err
	}
}

func fixed(path string) func(*Server, mcpArgs) (string, error) {
	return func(*Server, mcpArgs) (string, error) { return path, nil }
}

func nsGet(suffix string, queryKeys ...string) func(*Server, mcpArgs) (mcpCall, error) {
	return mcpGet(func(s *Server, a mcpArgs) (string, error) { return a.query(a.ns(s, suffix), queryKeys...), nil })
}

var mcpTools = []mcpTool{
	// --- orientation ---------------------------------------------------------------------------
	{name: "kdb_whoami", description: "Who these credentials are, their roles, and whether this control plane allows writes and user administration. Call this first.",
		build: mcpGet(fixed("/v1/auth/whoami"))},
	{name: "kdb_health", description: "Server version, uptime, memory zone, and whether it is draining or read-only.",
		build: mcpGet(fixed("/v1/health"))},
	{name: "kdb_list_namespaces", description: "Every namespace this server has open, and which is the default.",
		build: mcpGet(fixed("/v1/namespaces"))},
	{name: "kdb_namespace_status", description: "One namespace's head commit, branches and document statistics.",
		props: map[string]any{"namespace": pNS}, build: nsGet("/status")},
	{name: "kdb_schema", description: "A namespace's schema (tables and columns), if it has one.",
		props: map[string]any{"namespace": pNS}, build: nsGet("/schema")},
	{name: "kdb_indexes", description: "A namespace's indexes and their state.",
		props: map[string]any{"namespace": pNS}, build: nsGet("/indexes")},
	{name: "kdb_settings", description: "The server's resolved configuration, with where each value came from and whether it can be changed live.",
		build: mcpGet(fixed("/v1/settings"))},

	// --- data and queries ----------------------------------------------------------------------
	{name: "kdb_query", description: "Run a read-only SQL statement (SELECT, or EXPLAIN SELECT to see the access path without the rows). Returns rows, the plan chosen, rows examined and server-side elapsed time. Cannot change data.",
		props: map[string]any{"namespace": pNS, "sql": desc("The SELECT statement. Use ? for positional parameters."),
			"params": map[string]any{"type": "array", "description": "Values for the ? placeholders, in order."},
			"at":     pAt, "limit": intProp("Most rows to return (default 500, max 2000).")},
		required: []string{"sql"},
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			body := a.pick("sql", "params", "at", "limit")
			body["readOnly"] = true
			return mcpCall{method: http.MethodPost, path: a.ns(s, "/sql"), body: body}, nil
		}},
	{name: "kdb_execute", description: "Run a SQL statement that changes data or schema (INSERT, UPDATE, DELETE, CREATE TABLE, CREATE/DROP INDEX). It commits immediately as one transaction. Refused unless the server was started with --control-write and the credentials hold a write grant.",
		props: map[string]any{"namespace": pNS, "sql": pString,
			"params": map[string]any{"type": "array", "description": "Values for the ? placeholders, in order."}},
		required: []string{"sql"}, write: true, destructive: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			return mcpCall{method: http.MethodPost, path: a.ns(s, "/sql"), body: a.pick("sql", "params")}, nil
		}},
	{name: "kdb_benchmark_query", description: "Run one SELECT repeatedly on the server and report min, mean, p50, p95, p99 and max latency, plus the plan and rows examined. Use it to compare a query before and after adding an index.",
		props: map[string]any{"namespace": pNS, "sql": pString,
			"params": map[string]any{"type": "array"}, "at": pAt,
			"runs": intProp("How many times to run it (default 20, max 200; stops at a 10 second budget).")},
		required: []string{"sql"},
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			return mcpCall{method: http.MethodPost, path: a.ns(s, "/sql/bench"), body: a.pick("sql", "params", "at", "runs")}, nil
		}},
	{name: "kdb_list_documents", description: "Page through a namespace's documents: ids with a short preview of each body.",
		props: map[string]any{"namespace": pNS, "limit": intProp("Page size (default 50, max 500)."),
			"cursor": desc("The nextCursor from the previous page."), "at": pAt},
		build: nsGet("/docs", "limit", "cursor", "at")},
	{name: "kdb_get_document", description: "One document's full body and content hash.",
		props:    map[string]any{"namespace": pNS, "id": desc("The document id (a UUID)."), "at": pAt},
		required: []string{"id"},
		build: mcpGet(func(s *Server, a mcpArgs) (string, error) {
			id, err := a.need("id")
			return a.query(a.ns(s, "/docs/"+url.PathEscape(id)), "at"), err
		})},
	{name: "kdb_document_history", description: "Every commit that changed one document, newest first.",
		props:    map[string]any{"namespace": pNS, "id": desc("The document id (a UUID).")},
		required: []string{"id"},
		build: mcpGet(func(s *Server, a mcpArgs) (string, error) {
			id, err := a.need("id")
			return a.ns(s, "/docs/"+url.PathEscape(id)+"/history"), err
		})},
	{name: "kdb_put_document", description: "Write one document. By default the body is merged over the stored document; replace=true makes it the whole document. Pass ifContentHash (from kdb_get_document) to write only if nobody else changed it since.",
		props: map[string]any{"namespace": pNS, "id": desc("The document id (a UUID)."),
			"body":          map[string]any{"type": "object", "description": "The document, as a JSON object."},
			"ifContentHash": pString, "ifAbsent": map[string]any{"type": "boolean"}, "replace": map[string]any{"type": "boolean"}},
		required: []string{"id", "body"}, write: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			id, err := a.need("id")
			return mcpCall{method: http.MethodPut, path: a.ns(s, "/docs/"+url.PathEscape(id)),
				body: a.pick("body", "ifContentHash", "ifAbsent", "replace")}, err
		}},
	{name: "kdb_delete_document", description: "Delete one document. The deletion is a commit; earlier versions stay in history.",
		props:    map[string]any{"namespace": pNS, "id": desc("The document id (a UUID)."), "ifContentHash": pString},
		required: []string{"id"}, write: true, destructive: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			id, err := a.need("id")
			return mcpCall{method: http.MethodDelete, path: a.ns(s, "/docs/"+url.PathEscape(id)), body: a.pick("ifContentHash")}, err
		}},

	// --- history -------------------------------------------------------------------------------
	{name: "kdb_log", description: "A namespace's commit history, newest first.",
		props: map[string]any{"namespace": pNS, "limit": intProp("Commits to return (default 50, max 500)."),
			"from": desc("Start from this revision instead of head.")},
		build: nsGet("/log", "limit", "from")},
	{name: "kdb_commit_diff", description: "What one commit changed: the documents it added, modified and removed.",
		props:    map[string]any{"namespace": pNS, "commit": desc("A commit hash, head~N, or tag:name.")},
		required: []string{"commit"},
		build: mcpGet(func(s *Server, a mcpArgs) (string, error) {
			c, err := a.need("commit")
			return a.ns(s, "/commits/"+url.PathEscape(c)+"/diff"), err
		})},

	// --- performance ---------------------------------------------------------------------------
	{name: "kdb_performance", description: "One sample of process health (heap, memory, goroutines, GC, allocation volume); under \"wire\", what application clients have been doing since the process started - per kind of request (select, write, commit, get, upsert...) the count, errors, mean, p50/p95/p99 and max latency, and the slowest recent requests with their SQL; and the statements recently run through the control plane.",
		build: mcpGet(fixed("/v1/ops/perf"))},
	{name: "kdb_write_path_metrics", description: "Write-path stage latencies (lock wait, durability sync, tree rebuild) with what each being slow means.",
		build: mcpGet(fixed("/v1/ops/metrics"))},
	{name: "kdb_locks", description: "Which documents are locked or leased right now, and by which session.",
		build: mcpGet(fixed("/v1/ops/locks"))},

	// --- recovery and backup -------------------------------------------------------------------
	{name: "kdb_integrity", description: "The last integrity verification result for a namespace.",
		props: map[string]any{"namespace": pNS}, build: nsGet("/integrity")},
	{name: "kdb_verify_integrity", description: "Verify a namespace now: re-read its log and check it. L1 checks frames; L2 (default) also checks content hashes. Reads only.",
		props: map[string]any{"namespace": pNS, "level": map[string]any{"type": "string", "enum": []string{"L1", "L2"}}},
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			return mcpCall{method: http.MethodPost, path: a.ns(s, "/integrity/verify"), body: a.pick("level")}, nil
		}},
	{name: "kdb_list_backups", description: "A namespace's backups in the server's backup directory.",
		props: map[string]any{"namespace": pNS}, build: nsGet("/backups")},
	{name: "kdb_create_backup", description: "Back up one namespace now, while it serves. Pass baseBackupId for an incremental backup against an earlier one. To back up the whole database, save a restore point first, then call this for each namespace.",
		props: map[string]any{"namespace": pNS, "baseBackupId": pString}, write: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			return mcpCall{method: http.MethodPost, path: a.ns(s, "/backups"), body: a.pick("baseBackupId")}, nil
		}},
	{name: "kdb_verify_backup", description: "Re-read every object of a backup and check it against the manifest. An unverified backup is a guess.",
		props:    map[string]any{"namespace": pNS, "backupId": pString},
		required: []string{"backupId"},
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			id, err := a.need("backupId")
			return mcpCall{method: http.MethodPost, path: a.ns(s, "/backups/"+url.PathEscape(id)+"/verify")}, err
		}},
	{name: "kdb_backup_database", description: "Back up the whole database - every namespace as of one instant, under one id - while it is being served, without pausing writers. Refuses with too_busy if writes never pause long enough to find an instant. The result says how to restore it.",
		write: true, build: func(*Server, mcpArgs) (mcpCall, error) {
			return mcpCall{method: http.MethodPost, path: "/v1/backups/database"}, nil
		}},
	{name: "kdb_list_database_backups", description: "The whole-database backups in the backup directory, newest first, with the namespaces each holds.",
		build: mcpGet(fixed("/v1/backups/database"))},
	{name: "kdb_verify_database_backup", description: "Re-read every object of a whole-database backup and check it against its manifests.",
		props: map[string]any{"backupId": pString}, required: []string{"backupId"},
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			id, err := a.need("backupId")
			return mcpCall{method: http.MethodPost, path: "/v1/backups/database/" + url.PathEscape(id) + "/verify"}, err
		}},
	{name: "kdb_list_restore_points", description: "Restore points: instants named across every namespace at once.",
		build: mcpGet(fixed("/v1/restore-points"))},
	{name: "kdb_create_restore_point", description: "Name the current instant in every namespace, so the whole database can later be read at, or put back to, this point. (Putting it back is not available as a tool; a person does that in the UI.)",
		props:    map[string]any{"name": desc("A short name, e.g. before-migration."), "message": pString},
		required: []string{"name"}, write: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			return mcpCall{method: http.MethodPost, path: "/v1/restore-points", body: a.pick("name", "message")}, nil
		}},

	// --- replication ---------------------------------------------------------------------------
	{name: "kdb_peers", description: "Every replication peer: address, mode, namespaces, last success, failures, and per-namespace progress.",
		build: mcpGet(fixed("/v1/peers"))},
	{name: "kdb_sync_peer", description: "Sync with one peer now and report what moved.",
		props: map[string]any{"peer": desc("The peer's name, from kdb_peers.")}, required: []string{"peer"}, write: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			p, err := a.need("peer")
			return mcpCall{method: http.MethodPost, path: "/v1/peers/" + url.PathEscape(p) + "/sync"}, err
		}},
	{name: "kdb_add_peer", description: "Start replicating to (or from) another KDB node that was not configured at startup. It syncs at once and is saved, so it survives a restart. A password or token is never passed here: name the environment variable of the service process that holds it.",
		props: map[string]any{"name": desc("A short name for the peer, e.g. standby."),
			"addr":        desc("The other node's peer-sync listener: tcp://host:port or tcps://host:port."),
			"namespaces":  map[string]any{"type": "array", "items": pString, "description": "Namespace ids or patterns to copy, e.g. [\"app/orders\"] or [\"app/*\"]."},
			"mode":        map[string]any{"type": "string", "enum": []string{"push", "pull", "both"}, "description": "push: this node to the peer. pull: the peer to this node. both (default)."},
			"interval":    desc("How often to sync when nothing triggers one, e.g. 30s (the default)."),
			"user":        pString,
			"passwordEnv": desc("Name of the environment variable holding the password."),
			"tokenEnv":    desc("Name of the environment variable holding a bearer token."),
			"create":      map[string]any{"type": "boolean", "description": "Let a pull create a namespace this node does not hold yet."},
			"bootstrap":   map[string]any{"type": "string", "enum": []string{"history", "snapshot"}}},
		required: []string{"name", "addr", "namespaces"}, write: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			return mcpCall{method: http.MethodPost, path: "/v1/peers",
				body: a.pick("name", "addr", "namespaces", "mode", "interval", "user", "passwordEnv", "tokenEnv", "create", "bootstrap")}, nil
		}},
	{name: "kdb_remove_peer", description: "Stop replicating with a peer that was added while the service ran. What was copied stays on both nodes. A peer named in the service's own configuration cannot be removed here.",
		props: map[string]any{"peer": desc("The peer's name, from kdb_peers.")}, required: []string{"peer"}, write: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			p, err := a.need("peer")
			return mcpCall{method: http.MethodDelete, path: "/v1/peers/" + url.PathEscape(p)}, err
		}},
	{name: "kdb_replicate_namespace", description: "Start copying a namespace to an existing peer (stop=true stops it). The change is saved and survives a restart.",
		props: map[string]any{"peer": pString, "namespace": desc("Namespace id or pattern, e.g. app/orders or app/*."),
			"stop": map[string]any{"type": "boolean"}},
		required: []string{"peer", "namespace"}, write: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			p, err := a.need("peer")
			if err != nil {
				return mcpCall{}, err
			}
			ns, err := a.need("namespace")
			method := http.MethodPut
			if stop, _ := a["stop"].(bool); stop {
				method = http.MethodDelete
			}
			return mcpCall{method: method, path: "/v1/peers/" + url.PathEscape(p) + "/namespaces/" + url.PathEscape(ns)}, err
		}},
	{name: "kdb_conflicts", description: "A namespace's open replication conflicts.",
		props: map[string]any{"namespace": pNS}, build: nsGet("/conflicts")},

	// --- stored procedures ---------------------------------------------------------------------
	{name: "kdb_list_procedures", description: "A namespace's stored conflict-resolution procedures, each with its source hash.",
		props: map[string]any{"namespace": pNS}, build: nsGet("/procedures")},
	{name: "kdb_get_procedure", description: "One stored procedure's JavaScript source.",
		props: map[string]any{"namespace": pNS, "name": pString}, required: []string{"name"},
		build: mcpGet(func(s *Server, a mcpArgs) (string, error) {
			n, err := a.need("name")
			return a.ns(s, "/procedures/"+url.PathEscape(n)), err
		})},
	{name: "kdb_trace_procedure", description: "Trial-run a conflict procedure against a sample conflict and see everything it did: the argument it received (including the computed list of differing fields), each kdb.get and kdb.query with its result and timing, kdb.log output, the value returned, and how the server reads that as a decision. Nothing is written and the decision is not applied. Give name for a stored procedure, or source to try new code (source needs a write grant).",
		props: map[string]any{"namespace": pNS, "name": pString,
			"source":   desc("JavaScript defining function main(conflict) that returns one of {take:'local'|'remote'}, {doc:{...}}, {fork:{keep:'local'|'remote'}}, {delete:true}, {defer:true}."),
			"mode":     map[string]any{"type": "string", "enum": []string{"read", "pure"}, "description": "read (default): may call kdb.get, kdb.query, kdb.log. pure: as inside a merge, no kdb object."},
			"docId":    pString,
			"base":     map[string]any{"type": "object", "description": "The document both sides last agreed on; omit if it did not exist."},
			"local":    map[string]any{"type": "object", "description": "{doc, nodeId, commit, timestampMicros}; doc null means this side deleted it."},
			"remote":   map[string]any{"type": "object", "description": "{doc, nodeId, commit, timestampMicros}; doc null means this side deleted it."},
			"steps":    map[string]any{"type": "boolean", "description": "Also record every statement as it runs: its line, its source text, and the variables whose values changed. Use this to see why a procedure took the branch it did."},
			"maxSteps": map[string]any{"type": "integer", "description": "How many steps to keep (default 500, at most 5000)."}},
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			return mcpCall{method: http.MethodPost, path: a.ns(s, "/procedures/trace"),
				body: a.pick("name", "source", "mode", "docId", "base", "local", "remote", "steps", "maxSteps")}, nil
		}},

	// --- users, roles, tokens ------------------------------------------------------------------
	{name: "kdb_list_users", description: "Every user with their roles and number of active access tokens.",
		build: mcpGet(fixed("/v1/auth/users"))},
	{name: "kdb_create_user", description: "Create a user with the given roles. No password passes through this tool: the user is created with a random one that is not returned. Give them access with kdb_create_token, or have an administrator set a password in the UI.",
		props: map[string]any{"id": desc("User id: letters, digits and . _ - @"),
			"roles": map[string]any{"type": "array", "items": pString, "description": "Existing role names."}},
		required: []string{"id"}, write: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			raw := make([]byte, 32)
			if _, err := rand.Read(raw); err != nil {
				return mcpCall{}, err
			}
			body := a.pick("id", "roles")
			body["password"] = base64.RawURLEncoding.EncodeToString(raw)
			return mcpCall{method: http.MethodPost, path: "/v1/auth/users", body: body,
				note: "The user has a random password that was not returned. Issue an access token with kdb_create_token, or set a password in the control UI."}, nil
		}},
	{name: "kdb_delete_user", description: "Remove a user and revoke their access tokens. Connections they already have open last until closed.",
		props: map[string]any{"id": pString}, required: []string{"id"}, write: true, destructive: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			id, err := a.need("id")
			return mcpCall{method: http.MethodDelete, path: "/v1/auth/users/" + url.PathEscape(id)}, err
		}},
	{name: "kdb_set_user_role", description: "Assign a role to a user, or revoke it with revoke=true.",
		props:    map[string]any{"id": pString, "role": pString, "revoke": map[string]any{"type": "boolean"}},
		required: []string{"id", "role"}, write: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			id, err := a.need("id")
			if err != nil {
				return mcpCall{}, err
			}
			role, err := a.need("role")
			method := http.MethodPut
			if revoke, _ := a["revoke"].(bool); revoke {
				method = http.MethodDelete
			}
			return mcpCall{method: method, path: "/v1/auth/users/" + url.PathEscape(id) + "/roles/" + url.PathEscape(role)}, err
		}},
	{name: "kdb_list_roles", description: "Every role with its grants and the users holding it, and the grant kinds the server understands.",
		build: mcpGet(fixed("/v1/auth/roles"))},
	{name: "kdb_put_role", description: "Create a role, or replace an existing role's grants. A grant is kind:pattern, e.g. read:app/*, write:app/orders, admin:control, admin:users.",
		props:    map[string]any{"name": pString, "grants": map[string]any{"type": "array", "items": pString}},
		required: []string{"name", "grants"}, write: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			n, err := a.need("name")
			return mcpCall{method: http.MethodPut, path: "/v1/auth/roles/" + url.PathEscape(n), body: a.pick("grants")}, err
		}},
	{name: "kdb_delete_role", description: "Remove a role. Refused while any user still holds it.",
		props: map[string]any{"name": pString}, required: []string{"name"}, write: true, destructive: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			n, err := a.need("name")
			return mcpCall{method: http.MethodDelete, path: "/v1/auth/roles/" + url.PathEscape(n)}, err
		}},
	{name: "kdb_list_tokens", description: "Every access token: id, user, label, created, expires, and whether it is active, expired or revoked. Never the token itself.",
		build: mcpGet(fixed("/v1/auth/tokens"))},
	{name: "kdb_create_token", description: "Issue an access token for a user. The token is returned once and is a credential: give it to the person who asked and do not store or repeat it elsewhere.",
		props: map[string]any{"user": pString, "label": desc("Which client will hold it."),
			"ttlSeconds": intProp("Lifetime in seconds; 0 or omitted lasts until revoked.")},
		required: []string{"user"}, write: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			return mcpCall{method: http.MethodPost, path: "/v1/auth/tokens", body: a.pick("user", "label", "ttlSeconds")}, nil
		}},
	{name: "kdb_revoke_token", description: "Revoke an access token by id. Every later request presenting it is refused.",
		props: map[string]any{"tokenId": pString}, required: []string{"tokenId"}, write: true, destructive: true,
		build: func(s *Server, a mcpArgs) (mcpCall, error) {
			id, err := a.need("tokenId")
			return mcpCall{method: http.MethodDelete, path: "/v1/auth/tokens/" + url.PathEscape(id)}, err
		}},
}

func mcpToolList() []map[string]any {
	out := make([]map[string]any, 0, len(mcpTools))
	for _, t := range mcpTools {
		props := t.props
		if props == nil {
			props = map[string]any{}
		}
		schema := map[string]any{"type": "object", "properties": props}
		if len(t.required) > 0 {
			schema["required"] = t.required
		}
		out = append(out, map[string]any{
			"name": t.name, "description": t.description, "inputSchema": schema,
			"annotations": map[string]any{
				"readOnlyHint": !t.write, "destructiveHint": t.destructive, "openWorldHint": false,
			},
		})
	}
	return out
}

const mcpInstructions = "Tools for operating a KDB database server through its control plane. " +
	"Start with kdb_whoami to learn what these credentials may do, then kdb_list_namespaces. " +
	"Tools act on the default namespace unless \"namespace\" is given. Read tools are always " +
	"available; tools that change something are refused unless the server was started with " +
	"--control-write and the credentials hold the grant. Restoring the database to a restore " +
	"point, promoting a restore, draining, reverting history and setting passwords are not " +
	"offered here - ask the operator to do those in the control UI."

// handleMCP serves POST /mcp.
func (s *Server) handleMCP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed",
			"this MCP endpoint answers each POST with one JSON response and opens no stream")
		return
	}
	// Authenticated before anything is parsed: an unauthenticated caller learns nothing here,
	// not even the tool list.
	if _, ok := s.authenticate(w, r); !ok {
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2<<20))
	if err != nil {
		writeRPC(w, nil, nil, &rpcError{Code: -32700, Message: "could not read the request: " + err.Error()})
		return
	}
	var req rpcRequest
	if err := json.Unmarshal(raw, &req); err != nil || req.JSONRPC != "2.0" || req.Method == "" {
		writeRPC(w, nil, nil, &rpcError{Code: -32600, Message: "expected one JSON-RPC 2.0 request object"})
		return
	}
	if len(req.ID) == 0 {
		// A notification: nothing to answer.
		w.WriteHeader(http.StatusAccepted)
		return
	}
	switch req.Method {
	case "initialize":
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(req.Params, &p)
		version := mcpProtocolVersion
		if mcpSupportedVersions[p.ProtocolVersion] {
			version = p.ProtocolVersion
		}
		writeRPC(w, req.ID, map[string]any{
			"protocolVersion": version,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]any{"name": "kdb-control", "title": "KDB Control", "version": s.opts.Version},
			"instructions":    mcpInstructions,
		}, nil)
	case "ping":
		writeRPC(w, req.ID, map[string]any{}, nil)
	case "tools/list":
		writeRPC(w, req.ID, map[string]any{"tools": mcpToolList()}, nil)
	case "tools/call":
		s.mcpCallTool(w, r, req)
	default:
		writeRPC(w, req.ID, nil, &rpcError{Code: -32601, Message: "method not found: " + req.Method})
	}
}

func (s *Server) mcpCallTool(w http.ResponseWriter, r *http.Request, req rpcRequest) {
	var p struct {
		Name      string  `json:"name"`
		Arguments mcpArgs `json:"arguments"`
	}
	if err := json.Unmarshal(req.Params, &p); err != nil {
		writeRPC(w, req.ID, nil, &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()})
		return
	}
	var tool *mcpTool
	for i := range mcpTools {
		if mcpTools[i].name == p.Name {
			tool = &mcpTools[i]
		}
	}
	if tool == nil {
		writeRPC(w, req.ID, nil, &rpcError{Code: -32602, Message: "unknown tool: " + p.Name})
		return
	}
	if p.Arguments == nil {
		p.Arguments = mcpArgs{}
	}
	call, err := tool.build(s, p.Arguments)
	if err != nil {
		writeRPC(w, req.ID, toolResult(err.Error(), "", true), nil)
		return
	}
	var body io.Reader = http.NoBody
	if call.body != nil {
		encoded, err := json.Marshal(call.body)
		if err != nil {
			writeRPC(w, req.ID, toolResult("could not encode the request: "+err.Error(), "", true), nil)
			return
		}
		body = bytes.NewReader(encoded)
	}
	inner, err := http.NewRequestWithContext(r.Context(), call.method, call.path, body)
	if err != nil {
		writeRPC(w, req.ID, toolResult("could not build the request: "+err.Error(), "", true), nil)
		return
	}
	// The caller's own credential, and nothing else of theirs: the inner request is authorized
	// exactly as if they had sent it themselves.
	inner.Header.Set("Authorization", r.Header.Get("Authorization"))
	inner.Header.Set("Content-Type", "application/json")
	inner.Host = r.Host
	inner.RemoteAddr = r.RemoteAddr
	rec := &memoryResponse{header: http.Header{}, status: http.StatusOK}
	s.api.ServeHTTP(rec, inner)
	failed := rec.status >= 400
	note := call.note
	if failed {
		note = ""
	}
	writeRPC(w, req.ID, toolResult(strings.TrimSpace(rec.body.String()), note, failed), nil)
}

func toolResult(text, note string, isError bool) map[string]any {
	content := []map[string]any{{"type": "text", "text": text}}
	if note != "" {
		content = append(content, map[string]any{"type": "text", "text": note})
	}
	return map[string]any{"content": content, "isError": isError}
}

func writeRPC(w http.ResponseWriter, id json.RawMessage, result any, rpcErr *rpcError) {
	if id == nil {
		id = json.RawMessage("null")
	}
	resp := rpcResponse{JSONRPC: "2.0", ID: id, Error: rpcErr}
	if rpcErr == nil {
		resp.Result = result
	}
	// JSON-RPC carries its errors in the body; the HTTP exchange itself succeeded.
	writeJSON(w, http.StatusOK, resp)
}

// memoryResponse collects a handler's answer in memory.
type memoryResponse struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (m *memoryResponse) Header() http.Header         { return m.header }
func (m *memoryResponse) WriteHeader(status int)      { m.status = status }
func (m *memoryResponse) Write(p []byte) (int, error) { return m.body.Write(p) }
