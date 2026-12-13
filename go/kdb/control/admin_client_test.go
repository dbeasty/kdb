package control

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/limidus/kdb/go/kdb/auth"
	"github.com/limidus/kdb/go/kdb/dag"
	"github.com/limidus/kdb/go/kdb/embed"
	"github.com/limidus/kdb/go/kdb/peersync"
	"github.com/limidus/kdb/go/kdb/replication"
	"github.com/limidus/kdb/go/kdb/server"
	"github.com/limidus/kdb/go/kdb/storage/mem"
)

// call issues a request with the given credential and optional extra headers ("Name: value").
func call(t *testing.T, method, url, cred, body string, headers ...string) (int, string, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if cred != "" {
		req.Header.Set("Authorization", "Bearer "+cred)
	}
	for _, h := range headers {
		k, v, _ := strings.Cut(h, ": ")
		if k == "Host" {
			req.Host = v
		} else {
			req.Header.Set(k, v)
		}
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	return res.StatusCode, string(raw), m
}

func errCode(m map[string]any) string {
	e, _ := m["error"].(map[string]any)
	c, _ := e["code"].(string)
	return c
}

// rbacFixture is a control plane over a registry holding root (every grant this test needs) and
// viewer (the dashboard grant, and nothing that administers users).
func rbacFixture(t *testing.T, opts ...func(*Options)) (*Server, string, *auth.RegistryAuthStore) {
	t.Helper()
	usersDag, _ := dag.NewInMemoryCommitDag(auth.UsersNamespace)
	rolesDag, _ := dag.NewInMemoryCommitDag(auth.RolesNamespace)
	store, err := auth.NewRegistryAuthStore(usersDag, rolesDag, mem.NewInMemoryStorageAdapter())
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(store.CreateRole("superuser", []string{"admin:users", "admin:control", "read:demo/*", "write:demo/*"}))
	must(store.CreateRole("dashboard", []string{"admin:control", "read:demo/*"}))
	must(store.CreateUser("root", "root-password", []string{"superuser"}))
	must(store.CreateUser("viewer", "viewer-password", []string{"dashboard"}))
	all := append([]func(*Options){func(o *Options) { o.AllowWrites = true; o.Users = store }}, opts...)
	cs, base := newFixture(t, all...)
	cs.opts.Runtime.AuthEngine = auth.NewRegistryAuthEngine(store)
	return cs, base, store
}

const rootCred, viewerCred = "root:root-password", "viewer:viewer-password"

func TestUserAdministrationNeedsItsOwnGrant(t *testing.T) {
	_, base, _ := rbacFixture(t)
	// The dashboard grant reads the dashboard, and does not administer users.
	if status, _, _ := call(t, "GET", base+"/v1/health", viewerCred, ""); status != 200 {
		t.Fatalf("viewer reading health: got %d", status)
	}
	for _, c := range [][3]string{
		{"GET", "/v1/auth/users", ""}, {"GET", "/v1/auth/roles", ""}, {"GET", "/v1/auth/tokens", ""},
		{"POST", "/v1/auth/users", `{"id":"eve","password":"long-enough-pw"}`},
		{"POST", "/v1/auth/tokens", `{"user":"viewer"}`},
		{"PUT", "/v1/auth/roles/dashboard", `{"grants":["admin:users"]}`},
	} {
		if status, _, _ := call(t, c[0], base+c[1], viewerCred, c[2]); status != http.StatusForbidden {
			t.Errorf("%s %s as viewer: got %d, want 403", c[0], c[1], status)
		}
		if status, _, _ := call(t, c[0], base+c[1], "", c[2]); status != http.StatusUnauthorized {
			t.Errorf("%s %s with no credential: got %d, want 401", c[0], c[1], status)
		}
	}
	_, _, who := call(t, "GET", base+"/v1/auth/whoami", viewerCred, "")
	can, _ := who["can"].(map[string]any)
	if can["control"] != true || can["users"] != false {
		t.Fatalf("whoami for viewer: %v", who)
	}
}

func TestUserLifecycleTakesEffectWithoutRestart(t *testing.T) {
	_, base, _ := rbacFixture(t)
	status, _, m := call(t, "POST", base+"/v1/auth/users", rootCred, `{"id":"alice","password":"alice-password","roles":["dashboard"]}`)
	if status != http.StatusCreated {
		t.Fatalf("create: %d %v", status, m)
	}
	// The new user can sign in at once.
	if status, _, _ := call(t, "GET", base+"/v1/health", "alice:alice-password", ""); status != 200 {
		t.Fatalf("alice signing in: %d", status)
	}
	// Nothing that verifies a credential is ever sent to a client.
	_, raw, _ := call(t, "GET", base+"/v1/auth/users", rootCred, "")
	for _, secret := range []string{"passwordHash", "passwordSalt", "secretSha256"} {
		if strings.Contains(raw, secret) {
			t.Fatalf("user listing exposes %s: %s", secret, raw)
		}
	}
	if !strings.Contains(raw, `"alice"`) {
		t.Fatalf("alice missing from listing: %s", raw)
	}

	// A token authenticates, is listed without its secret, and stops working when revoked.
	status, _, m = call(t, "POST", base+"/v1/auth/tokens", rootCred, `{"user":"alice","label":"ci","ttlSeconds":3600}`)
	if status != http.StatusCreated {
		t.Fatalf("token create: %d %v", status, m)
	}
	token, _ := m["token"].(string)
	id := m["record"].(map[string]any)["tokenId"].(string)
	if status, _, _ := call(t, "GET", base+"/v1/health", token, ""); status != 200 {
		t.Fatalf("token did not authenticate: %d", status)
	}
	_, raw, _ = call(t, "GET", base+"/v1/auth/tokens", rootCred, "")
	if strings.Contains(raw, token) || strings.Contains(raw, "secretSha256") {
		t.Fatalf("token listing exposes a secret: %s", raw)
	}
	if status, _, _ := call(t, "DELETE", base+"/v1/auth/tokens/"+id, rootCred, ""); status != 200 {
		t.Fatalf("revoke: %d", status)
	}
	if status, _, _ := call(t, "GET", base+"/v1/health", token, ""); status != http.StatusUnauthorized {
		t.Fatalf("revoked token still works: %d", status)
	}

	// A new password replaces the old one.
	if status, _, m := call(t, "PUT", base+"/v1/auth/users/alice/password", rootCred, `{"password":"second-password"}`); status != 200 {
		t.Fatalf("set password: %d %v", status, m)
	}
	if status, _, _ := call(t, "GET", base+"/v1/health", "alice:alice-password", ""); status != http.StatusUnauthorized {
		t.Fatalf("old password still works: %d", status)
	}
	// Role changes apply to the next request.
	if status, _, _ := call(t, "DELETE", base+"/v1/auth/users/alice/roles/dashboard", rootCred, ""); status != 200 {
		t.Fatalf("revoke role: %d", status)
	}
	if status, _, _ := call(t, "GET", base+"/v1/health", "alice:second-password", ""); status != http.StatusForbidden {
		t.Fatalf("alice without the role: got %d, want 403", status)
	}
	if status, _, _ := call(t, "DELETE", base+"/v1/auth/users/alice", rootCred, ""); status != 200 {
		t.Fatalf("delete: %d", status)
	}
	if status, _, _ := call(t, "GET", base+"/v1/health", "alice:second-password", ""); status != http.StatusUnauthorized {
		t.Fatalf("deleted user still signs in: %d", status)
	}
}

func TestUserAdministrationRefusals(t *testing.T) {
	_, base, _ := rbacFixture(t)
	for _, c := range []struct {
		method, path, body string
		status             int
		code               string
	}{
		{"DELETE", "/v1/auth/users/root", "", 409, "self_lockout"},
		{"DELETE", "/v1/auth/users/root/roles/superuser", "", 409, "self_lockout"},
		{"PUT", "/v1/auth/roles/superuser", `{"grants":["admin:control"]}`, 409, "self_lockout"},
		{"DELETE", "/v1/auth/roles/dashboard", "", 409, "role_in_use"},
		{"PUT", "/v1/auth/roles/x", `{"grants":["frobnicate:demo/*"]}`, 400, "bad_grant"},
		{"PUT", "/v1/auth/roles/x", `{"grants":["read:"]}`, 400, "bad_grant"},
		{"POST", "/v1/auth/users", `{"id":"a:b","password":"long-enough-pw"}`, 400, "bad_request"},
		{"POST", "/v1/auth/users", `{"id":"bob","password":"short"}`, 400, "bad_request"},
		{"POST", "/v1/auth/users", `{"id":"bob","password":"kdbt_looks_like_a_token"}`, 400, "bad_request"},
		{"POST", "/v1/auth/users", `{"id":"bob","password":"long-enough-pw","roles":["nope"]}`, 404, "unknown_role"},
		{"POST", "/v1/auth/users", `{"id":"viewer","password":"long-enough-pw"}`, 409, "already_exists"},
		{"DELETE", "/v1/auth/users/ghost", "", 404, "not_found"},
		{"POST", "/v1/auth/tokens", `{"user":"ghost"}`, 404, "not_found"},
	} {
		status, _, m := call(t, c.method, base+c.path, rootCred, c.body)
		if status != c.status || errCode(m) != c.code {
			t.Errorf("%s %s %s: got %d %q, want %d %q", c.method, c.path, c.body, status, errCode(m), c.status, c.code)
		}
	}
	// Keeping the grant through the edit is allowed.
	if status, _, m := call(t, "PUT", base+"/v1/auth/roles/superuser", rootCred,
		`{"grants":["admin:users","admin:control","read:demo/*","write:demo/*","read:other/*"]}`); status != 200 {
		t.Fatalf("widening own role: %d %v", status, m)
	}
}

func TestUserAdministrationGates(t *testing.T) {
	_, base, _ := rbacFixture(t, func(o *Options) { o.AllowWrites = false })
	if status, _, _ := call(t, "GET", base+"/v1/auth/users", rootCred, ""); status != 200 {
		t.Fatalf("listing on a read-only control plane: %d", status)
	}
	status, _, m := call(t, "POST", base+"/v1/auth/users", rootCred, `{"id":"bob","password":"long-enough-pw"}`)
	if status != http.StatusForbidden || errCode(m) != "read_only" {
		t.Fatalf("create on a read-only control plane: %d %v", status, m)
	}
	// Without a registry there is nothing to administer, and the answer says why.
	_, plain := newFixture(t)
	status, _, m = call(t, "GET", plain+"/v1/auth/users", "anyone:anything", "")
	if status != http.StatusConflict || errCode(m) != "rbac_disabled" {
		t.Fatalf("users without --rbac: %d %v", status, m)
	}
}

func TestQueryTimingBenchmarkAndPerf(t *testing.T) {
	cs, base := newFixture(t, func(o *Options) { o.AllowWrites = true })
	seed(t, cs, `{"name":"a","n":1}`, `{"name":"b","n":2}`, `{"name":"c","n":3}`)
	ns := "/v1/ns/demo%2Fusers"
	status, _, m := call(t, "POST", base+ns+"/sql", "x:y", `{"sql":"SELECT * FROM users"}`)
	if status != 200 {
		t.Fatalf("select: %d %v", status, m)
	}
	if _, ok := m["elapsedMs"].(float64); !ok || m["rowCount"].(float64) != 3 {
		t.Fatalf("select should report elapsedMs and 3 rows: %v", m)
	}
	// readOnly refuses a write even where writes are allowed.
	status, _, m = call(t, "POST", base+ns+"/sql", "x:y", `{"sql":"DELETE FROM users","readOnly":true}`)
	if status != 400 || errCode(m) != "select_only" {
		t.Fatalf("read-only delete: %d %v", status, m)
	}
	status, _, m = call(t, "POST", base+ns+"/sql/bench", "x:y", `{"sql":"SELECT * FROM users","runs":7}`)
	if status != 200 {
		t.Fatalf("bench: %d %v", status, m)
	}
	lat, _ := m["latency"].(map[string]any)
	if m["runs"].(float64) != 7 || lat["count"].(float64) != 7 || lat["p50Ms"].(float64) > lat["maxMs"].(float64) {
		t.Fatalf("bench summary: %v", m)
	}
	status, _, m = call(t, "POST", base+ns+"/sql/bench", "x:y", `{"sql":"DELETE FROM users"}`)
	if status != 400 || errCode(m) != "select_only" {
		t.Fatalf("benchmarking a delete: %d %v", status, m)
	}
	if status, _, m := call(t, "POST", base+ns+"/sql", "x:y", `{"sql":"SELECT * FROM users"}`); status != 200 || m["rowCount"].(float64) != 3 {
		t.Fatalf("the refused deletes must have deleted nothing: %d %v", status, m)
	}

	status, _, m = call(t, "GET", base+"/v1/ops/perf", "x:y", "")
	if status != 200 {
		t.Fatalf("perf: %d %v", status, m)
	}
	proc, _ := m["process"].(map[string]any)
	q, _ := m["queries"].(map[string]any)
	if proc["goroutines"].(float64) < 1 || proc["heapLiveBytes"].(float64) < 1 {
		t.Fatalf("process sample: %v", proc)
	}
	// Three selects (one failed its read-only check before running), and one benchmark.
	if recent, _ := q["recent"].([]any); len(recent) != 3 {
		t.Fatalf("recent statements: got %d, want 3: %v", len(recent), q["recent"])
	}
}

func TestProcedureTrace(t *testing.T) {
	cs, base := newFixture(t)
	seed(t, cs, `{"name":"a"}`, `{"name":"b"}`)
	src := `function main(c) {
		kdb.log("fields: " + c.fields.map(function (f) { return f.path; }).join(","));
		var rows = kdb.query("SELECT * FROM users");
		kdb.log("rows: " + rows.length);
		return c.origins.remote.timestampMicros > c.origins.local.timestampMicros ? {take: "remote"} : {take: "local"};
	}`
	req, _ := json.Marshal(map[string]any{
		"source": src,
		"base":   map[string]any{"qty": 1},
		"local":  map[string]any{"doc": map[string]any{"qty": 2}, "timestampMicros": 10},
		"remote": map[string]any{"doc": map[string]any{"qty": 3}, "timestampMicros": 20},
	})
	status, raw, m := call(t, "POST", base+"/v1/ns/demo%2Fusers/procedures/trace", "x:y", string(req))
	if status != 200 || m["ok"] != true {
		t.Fatalf("trace: %d %s", status, raw)
	}
	dec, _ := m["decision"].(map[string]any)
	if dec["kind"] != "take" || dec["side"].(float64) != 1 {
		t.Fatalf("decision: %v", dec)
	}
	logs, _ := m["logs"].([]any)
	if len(logs) != 2 || logs[0] != "fields: /qty" || logs[1] != "rows: 2" {
		t.Fatalf("logs: %v", logs)
	}
	events, _ := m["events"].([]any)
	if len(events) != 1 || events[0].(map[string]any)["kind"] != "query" {
		t.Fatalf("events: %v", events)
	}
	if m["applied"] != false {
		t.Fatalf("a trace must say it applied nothing: %v", m["applied"])
	}

	// A thrown error and an unreadable decision are results of the trace, not failures of it.
	for body, kind := range map[string]string{
		`{"source":"function main(c) { throw new Error('boom'); }"}`: "runtime",
		`{"source":"function main(c) { return {take:'left'}; }"}`:    "decision",
		`{"source":"function main(c) { return ("}`:                   "compile",
	} {
		status, raw, m := call(t, "POST", base+"/v1/ns/demo%2Fusers/procedures/trace", "x:y", body)
		e, _ := m["error"].(map[string]any)
		if status != 200 || m["ok"] != false || e["kind"] != kind {
			t.Errorf("%s: got %d %s, want error kind %s", body, status, raw, kind)
		}
	}
	// Pure mode has no kdb object, exactly as inside a merge.
	status, raw, m = call(t, "POST", base+"/v1/ns/demo%2Fusers/procedures/trace", "x:y",
		`{"mode":"pure","source":"function main(c) { kdb.log('x'); return {defer:true}; }"}`)
	if status != 200 || m["ok"] != false {
		t.Fatalf("pure mode reaching kdb: %d %s", status, raw)
	}
}

// Running source of the caller's choosing needs the grant that would let them store it.
func TestTracingInlineSourceNeedsWrite(t *testing.T) {
	_, base, _ := rbacFixture(t)
	body := `{"source":"function main(c) { return {defer:true}; }"}`
	if status, _, _ := call(t, "POST", base+"/v1/ns/demo%2Fusers/procedures/trace", viewerCred, body); status != http.StatusForbidden {
		t.Fatalf("viewer tracing inline source: got %d, want 403", status)
	}
	if status, raw, _ := call(t, "POST", base+"/v1/ns/demo%2Fusers/procedures/trace", rootCred, body); status != 200 {
		t.Fatalf("root tracing inline source: %d %s", status, raw)
	}
}

func TestBrowserGuard(t *testing.T) {
	_, base := newFixture(t)
	host := strings.TrimPrefix(base, "http://")
	for _, c := range []struct {
		header string
		status int
		code   string
	}{
		{"Origin: http://" + host, 200, ""},
		{"Origin: http://evil.example", 403, "cross_origin"},
		{"Origin: null", 403, "cross_origin"},
		{"Host: evil.example:8080", 403, "bad_host"},
		{"Host: localhost:8080", 200, ""},
	} {
		status, _, m := call(t, "GET", base+"/v1/health", "x:y", "", c.header)
		if status != c.status || errCode(m) != c.code {
			t.Errorf("%s: got %d %q, want %d %q", c.header, status, errCode(m), c.status, c.code)
		}
	}
	// The page itself is guarded too: a rebinding page must not even load it.
	if status, _, _ := call(t, "GET", base+"/", "", "", "Host: evil.example"); status != 403 {
		t.Errorf("UI under a foreign host: got %d, want 403", status)
	}
}

func rpc(t *testing.T, base, cred, method, params string) (int, map[string]any) {
	t.Helper()
	body := `{"jsonrpc":"2.0","id":1,"method":"` + method + `"`
	if params != "" {
		body += `,"params":` + params
	}
	status, _, m := call(t, "POST", base+"/mcp", cred, body+"}")
	return status, m
}

func toolText(t *testing.T, m map[string]any) (string, bool) {
	t.Helper()
	res, _ := m["result"].(map[string]any)
	content, _ := res["content"].([]any)
	if len(content) == 0 {
		t.Fatalf("no tool content in %v", m)
	}
	text, _ := content[0].(map[string]any)["text"].(string)
	isErr, _ := res["isError"].(bool)
	return text, isErr
}

func TestMCP(t *testing.T) {
	// Off unless asked for.
	_, off := newFixture(t)
	if status, _ := rpc(t, off, "x:y", "tools/list", ""); status != http.StatusNotFound {
		t.Fatalf("MCP when not enabled: got %d, want 404", status)
	}

	// With the UI on as well, as kdb-service runs it: the two share a route table.
	cs, base := newFixture(t, func(o *Options) { o.ServeMCP = true; o.ServeUI = true })
	if status, _, _ := call(t, "GET", base+"/mcp", "x:y", ""); status != http.StatusMethodNotAllowed {
		t.Fatalf("GET /mcp: got %d, want 405", status)
	}
	seed(t, cs, `{"name":"a"}`, `{"name":"b"}`)
	if status, _ := rpc(t, base, "", "tools/list", ""); status != http.StatusUnauthorized {
		t.Fatalf("MCP without a credential: got %d, want 401", status)
	}
	status, m := rpc(t, base, "x:y", "initialize", `{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"0"}}`)
	res, _ := m["result"].(map[string]any)
	if status != 200 || res["protocolVersion"] != "2025-03-26" {
		t.Fatalf("initialize: %d %v", status, m)
	}
	if status, _, _ := call(t, "POST", base+"/mcp", "x:y", `{"jsonrpc":"2.0","method":"notifications/initialized"}`); status != http.StatusAccepted {
		t.Fatalf("notification: got %d, want 202", status)
	}
	_, m = rpc(t, base, "x:y", "tools/list", "")
	tools, _ := m["result"].(map[string]any)["tools"].([]any)
	if len(tools) != len(mcpTools) || len(tools) < 30 {
		t.Fatalf("tools/list returned %d tools", len(tools))
	}
	seen := map[string]bool{}
	for _, raw := range tools {
		tool := raw.(map[string]any)
		name := tool["name"].(string)
		if seen[name] || tool["description"] == "" || tool["inputSchema"].(map[string]any)["type"] != "object" {
			t.Errorf("tool %s is malformed or duplicated", name)
		}
		seen[name] = true
	}

	_, m = rpc(t, base, "x:y", "tools/call", `{"name":"kdb_query","arguments":{"sql":"SELECT * FROM users"}}`)
	text, isErr := toolText(t, m)
	if isErr || !strings.Contains(text, `"rowCount":2`) {
		t.Fatalf("kdb_query: %s", text)
	}
	// The query tool cannot write, whatever the server allows.
	_, m = rpc(t, base, "x:y", "tools/call", `{"name":"kdb_query","arguments":{"sql":"DELETE FROM users"}}`)
	if text, isErr := toolText(t, m); !isErr || !strings.Contains(text, "select_only") {
		t.Fatalf("kdb_query running a delete: %s", text)
	}
	// And the write tool is held by the same gate as the HTTP API: this server is read-only.
	_, m = rpc(t, base, "x:y", "tools/call", `{"name":"kdb_execute","arguments":{"sql":"DELETE FROM users"}}`)
	if text, isErr := toolText(t, m); !isErr || !strings.Contains(text, "read_only") {
		t.Fatalf("kdb_execute on a read-only control plane: %s", text)
	}
	_, m = rpc(t, base, "x:y", "tools/call", `{"name":"kdb_get_document","arguments":{}}`)
	if text, isErr := toolText(t, m); !isErr || !strings.Contains(text, "required") {
		t.Fatalf("missing argument: %s", text)
	}
	_, m = rpc(t, base, "x:y", "tools/call", `{"name":"nope","arguments":{}}`)
	if m["error"] == nil {
		t.Fatalf("unknown tool should be a protocol error: %v", m)
	}
	// Every read tool that needs no argument answers without error on a plain server.
	for _, tool := range mcpTools {
		if tool.write || len(tool.required) > 0 || strings.HasPrefix(tool.name, "kdb_list_users") ||
			tool.name == "kdb_list_roles" || tool.name == "kdb_list_tokens" || tool.name == "kdb_trace_procedure" ||
			tool.name == "kdb_list_backups" || tool.name == "kdb_list_database_backups" || tool.name == "kdb_verify_integrity" || tool.name == "kdb_integrity" {
			continue
		}
		_, m = rpc(t, base, "x:y", "tools/call", `{"name":"`+tool.name+`","arguments":{}}`)
		if text, isErr := toolText(t, m); isErr {
			t.Errorf("%s: %s", tool.name, text)
		}
	}
}

// A tool call is authorized as its caller: MCP is not a way around a missing grant.
func TestMCPToolsUseTheCallersGrants(t *testing.T) {
	_, base, _ := rbacFixture(t, func(o *Options) { o.ServeMCP = true })
	_, m := rpc(t, base, viewerCred, "tools/call", `{"name":"kdb_list_users","arguments":{}}`)
	if text, isErr := toolText(t, m); !isErr || !strings.Contains(text, "forbidden") {
		t.Fatalf("viewer listing users over MCP: %s", text)
	}
	_, m = rpc(t, base, rootCred, "tools/call", `{"name":"kdb_create_user","arguments":{"id":"carol","roles":["dashboard"]}}`)
	text, isErr := toolText(t, m)
	if isErr || strings.Contains(text, "password") {
		t.Fatalf("kdb_create_user: %s", text)
	}
	_, m = rpc(t, base, rootCred, "tools/call", `{"name":"kdb_list_users","arguments":{}}`)
	if text, _ := toolText(t, m); !strings.Contains(text, `"carol"`) {
		t.Fatalf("carol not created: %s", text)
	}
}

// fakePeers is a replicator with one peer whose namespace set can be edited.
type fakePeers struct{ namespaces []string }

func (f *fakePeers) Status() []replication.PeerStatus {
	return []replication.PeerStatus{{Name: "standby", Namespaces: f.namespaces}}
}
func (f *fakePeers) SyncNow(string) (peersync.V2Result, error) { return peersync.V2Result{}, nil }
func (f *fakePeers) AddNamespaces(_ string, ns ...string) error {
	f.namespaces = append(f.namespaces, ns...)
	return nil
}
func (f *fakePeers) RemoveNamespaces(string, ...string) error { f.namespaces = nil; return nil }

// editablePeers is fakePeers that can also take on and drop whole peers.
type editablePeers struct {
	fakePeers
	specs   []string
	removed []string
}

func (f *editablePeers) AddPeer(spec string) (string, error) {
	p, err := replication.ParsePeer(spec)
	if err != nil {
		return "", err
	}
	f.specs = append(f.specs, spec)
	return p.Name, nil
}
func (f *editablePeers) RemovePeer(name string) error {
	if name == "standby" {
		return errors.New("peer \"standby\" comes from the service's configuration")
	}
	f.removed = append(f.removed, name)
	return nil
}
func (f *editablePeers) PeerOrigin(name string) string {
	if name == "standby" {
		return "config"
	}
	return "runtime"
}

func TestPeersAreAddedAndRemovedOverHTTP(t *testing.T) {
	peers := &editablePeers{}
	_, base := newFixture(t, func(o *Options) { o.AllowWrites = true; o.Replication = peers })
	add := `{"name":"dr","addr":"tcps://dr.example:4242","namespaces":["demo/users","demo/*"],"mode":"push","passwordEnv":"KDB_DR_PASSWORD_UNSET","user":"repl"}`
	// The password is named by variable; one that is not set is refused by the replicator's own
	// parser, and nothing is added.
	if status, _, m := call(t, "POST", base+"/v1/peers", "x:y", add); status != 409 || errCode(m) != "peer_change_refused" {
		t.Fatalf("a peer whose password variable is unset: %d %v", status, m)
	}
	t.Setenv("KDB_DR_PASSWORD_UNSET", "s3cret-value")
	status, raw, m := call(t, "POST", base+"/v1/peers", "x:y", add)
	if status != 201 || m["peer"] != "dr" {
		t.Fatalf("add: %d %s", status, raw)
	}
	if len(peers.specs) != 1 || peers.specs[0] != "name=dr,addr=tcps://dr.example:4242,namespaces=demo/users|demo/*,mode=push,user=repl,password-env=KDB_DR_PASSWORD_UNSET" {
		t.Fatalf("spec handed to the replicator: %q", peers.specs)
	}
	if strings.Contains(raw, "s3cret-value") || strings.Contains(peers.specs[0], "s3cret-value") {
		t.Fatal("the password's value left the environment")
	}
	for _, bad := range []string{
		`{"name":"x","addr":"tcp://h:1"}`,
		`{"name":"x,mode=pull","addr":"tcp://h:1","namespaces":["a"]}`,
		`{"name":"x","addr":"tcp://h:1;name=y","namespaces":["a"]}`,
		`{"name":"x","addr":"tcp://h:1","namespaces":["a|b"]}`,
	} {
		if status, _, m := call(t, "POST", base+"/v1/peers", "x:y", bad); status != 400 {
			t.Fatalf("%s: %d %v", bad, status, m)
		}
	}
	if len(peers.specs) != 1 {
		t.Fatalf("a refused request reached the replicator: %q", peers.specs)
	}
	_, _, list := call(t, "GET", base+"/v1/peers", "x:y", "")
	if origins, _ := list["origins"].(map[string]any); origins["standby"] != "config" || list["editable"] != true {
		t.Fatalf("peer list: %v", list)
	}
	if status, _, m := call(t, "DELETE", base+"/v1/peers/standby", "x:y", ""); status != 409 {
		t.Fatalf("removing a configured peer: %d %v", status, m)
	}
	if status, _, _ := call(t, "DELETE", base+"/v1/peers/dr", "x:y", ""); status != 200 || len(peers.removed) != 1 {
		t.Fatalf("remove: %d %v", status, peers.removed)
	}
	_, ro := newFixture(t, func(o *Options) { o.Replication = peers })
	if status, _, m := call(t, "POST", ro+"/v1/peers", "x:y", add); status != 403 || errCode(m) != "read_only" {
		t.Fatalf("add on a read-only control plane: %d %v", status, m)
	}
	// A replicator that cannot change its peers says so.
	_, fixed := newFixture(t, func(o *Options) { o.AllowWrites = true; o.Replication = &fakePeers{} })
	if status, _, m := call(t, "POST", fixed+"/v1/peers", "x:y", add); status != 501 || errCode(m) != "peers_fixed" {
		t.Fatalf("add where peers are fixed: %d %v", status, m)
	}
}

func TestProcedureTraceSteps(t *testing.T) {
	_, base := newFixture(t)
	src := "function main(c) {\n  var newer = c.origins.remote.timestampMicros > c.origins.local.timestampMicros;\n  if (newer) {\n    return { take: \"remote\" };\n  }\n  return { take: \"local\" };\n}"
	req, _ := json.Marshal(map[string]any{
		"source": src, "mode": "pure", "steps": true,
		"local":  map[string]any{"doc": map[string]any{"qty": 2}, "timestampMicros": 10},
		"remote": map[string]any{"doc": map[string]any{"qty": 3}, "timestampMicros": 20},
	})
	status, raw, m := call(t, "POST", base+"/v1/ns/demo%2Fusers/procedures/trace", "x:y", string(req))
	if status != 200 || m["ok"] != true {
		t.Fatalf("trace: %d %s", status, raw)
	}
	steps, _ := m["steps"].([]any)
	var lines []float64
	for _, s := range steps {
		lines = append(lines, s.(map[string]any)["line"].(float64))
	}
	if len(lines) != 3 || lines[0] != 2 || lines[1] != 3 || lines[2] != 4 {
		t.Fatalf("lines stepped: %v (%s)", lines, raw)
	}
	if changed, _ := steps[1].(map[string]any)["changed"].(map[string]any); changed["newer"] != "true" {
		t.Fatalf("variables at the if: %v", steps[1])
	}
	if m["source"] != src || m["stepsTruncated"] != false {
		t.Fatalf("source or truncation missing: %v %v", m["source"], m["stepsTruncated"])
	}
	// Without steps the response carries none.
	req, _ = json.Marshal(map[string]any{"source": src, "mode": "pure",
		"local": map[string]any{"doc": map[string]any{}}, "remote": map[string]any{"doc": map[string]any{}}})
	if _, _, m := call(t, "POST", base+"/v1/ns/demo%2Fusers/procedures/trace", "x:y", string(req)); m["steps"] != nil {
		t.Fatalf("steps without asking: %v", m["steps"])
	}
}

func TestPerfReportsWireTraffic(t *testing.T) {
	_, base := newFixture(t)
	_, _, m := call(t, "GET", base+"/v1/ops/perf", "x:y", "")
	if wire, _ := m["wire"].(map[string]any); wire["recorded"] != false {
		t.Fatalf("a process that records nothing: %v", m["wire"])
	}
	// Before any statement has run the lists are empty, not null: the page reads their length.
	q, _ := m["queries"].(map[string]any)
	if _, ok := q["slowest"].([]any); !ok {
		t.Fatalf("slowest on an idle server: %#v", q["slowest"])
	}
	if _, ok := q["recent"].([]any); !ok {
		t.Fatalf("recent on an idle server: %#v", q["recent"])
	}
	stats := server.NewOpStats()
	_, base = newFixture(t, func(o *Options) { o.Operations = stats })
	_, raw, m := call(t, "GET", base+"/v1/ops/perf", "x:y", "")
	wire, _ := m["wire"].(map[string]any)
	if wire["recorded"] != true || wire["total"].(float64) != 0 {
		t.Fatalf("wire: %s", raw)
	}
}

func TestDatabaseBackupOverHTTP(t *testing.T) {
	_, base, rt := fileFixture(t)
	if _, err := embed.PutJSONDocument(rt, "demo/users", `{"name":"a"}`); err != nil {
		t.Fatal(err)
	}
	status, raw, m := call(t, "POST", base+"/v1/backups/database", "x:y", "")
	if status != 201 {
		t.Fatalf("database backup: %d %s", status, raw)
	}
	id, _ := m["backupId"].(string)
	entries, _ := m["namespaces"].([]any)
	if id == "" || len(entries) != 1 || !strings.Contains(m["restoreWith"].(string), "--database-backup-id "+id) {
		t.Fatalf("result: %s", raw)
	}
	_, _, list := call(t, "GET", base+"/v1/backups/database", "x:y", "")
	if rows, _ := list["backups"].([]any); len(rows) != 1 || rows[0].(map[string]any)["backupId"] != id {
		t.Fatalf("list: %v", list)
	}
	status, raw, v := call(t, "POST", base+"/v1/backups/database/"+id+"/verify", "x:y", "")
	if status != 200 || v["clean"] != true || v["objects"].(float64) < 1 {
		t.Fatalf("verify: %d %s", status, raw)
	}
	if status, _, m := call(t, "POST", base+"/v1/backups/database/nope/verify", "x:y", ""); status != 404 || errCode(m) != "unknown_backup" {
		t.Fatalf("verifying a backup that does not exist: %d %v", status, m)
	}
	_, ro, _ := fileFixture(t, func(o *Options) { o.AllowWrites = false })
	if status, _, m := call(t, "POST", ro+"/v1/backups/database", "x:y", ""); status != 403 || errCode(m) != "read_only" {
		t.Fatalf("on a read-only control plane: %d %v", status, m)
	}
	_, mem := newFixture(t, func(o *Options) { o.AllowWrites = true; o.BackupDir = t.TempDir() })
	if status, _, m := call(t, "POST", mem+"/v1/backups/database", "x:y", ""); status != 400 || errCode(m) != "not_file_backed" {
		t.Fatalf("an in-memory database: %d %v", status, m)
	}
}

func TestCopyNamespaceToPeer(t *testing.T) {
	peers := &fakePeers{}
	_, base := newFixture(t, func(o *Options) { o.AllowWrites = true; o.Replication = peers })
	path := base + "/v1/peers/standby/namespaces/"
	if status, _, m := call(t, "PUT", path+"demo%2Fusers", "x:y", ""); status != 200 || m["replicating"] != true {
		t.Fatalf("copy: %d %v", status, m)
	}
	// A namespace this server does not hold is refused rather than left to fail every sync.
	if status, _, m := call(t, "PUT", path+"demo%2Fnope", "x:y", ""); status != 404 || errCode(m) != "unknown_namespace" {
		t.Fatalf("copying an unknown namespace: %d %v", status, m)
	}
	// A pattern selects whatever exists, so it is accepted.
	if status, _, m := call(t, "PUT", path+"demo%2F*", "x:y", ""); status != 200 {
		t.Fatalf("copying a pattern: %d %v", status, m)
	}
	if len(peers.namespaces) != 2 {
		t.Fatalf("peer namespaces: %v", peers.namespaces)
	}
	if status, _, _ := call(t, "DELETE", path+"demo%2Fusers", "x:y", ""); status != 200 {
		t.Fatalf("stop: %d", status)
	}
	_, ro := newFixture(t, func(o *Options) { o.Replication = peers })
	if status, _, m := call(t, "PUT", ro+"/v1/peers/standby/namespaces/demo%2Fusers", "x:y", ""); status != 403 || errCode(m) != "read_only" {
		t.Fatalf("copy on a read-only control plane: %d %v", status, m)
	}
}
