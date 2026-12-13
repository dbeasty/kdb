# KDB admin client plan

Written 2026-12-12 against `origin/main` at `057f0d0e`.

## 1. What was asked for

One client an operator can use to:

1. administer the database: add and remove users, roles, access tokens;
2. look at data and run queries;
3. test queries and see performance data;
4. recover: integrity checks, backups, restores;
5. back up the database, migrate it, and copy data to another node;
6. trace through sample stored procedures;
7. be operable by Claude, as an MCP server.

## 2. What already exists

`kdb-service --control-addr` already serves a web client, the Control UI: one embedded HTML page
(`go/kdb/control/ui/index.html`) over a JSON API (`go/kdb/control`). It has these tabs:

| Tab | Covers |
|---|---|
| Data | browse, edit and delete documents, per-document history |
| SQL | run a statement, see rows, the access path and rows examined |
| Commits, Refs | history, diffs, branches, tags, compare, revert |
| Schema, Settings, Retention | schema and indexes, live settings, history mode |
| Ops | process state, locks, write-path latencies, drain |
| Recovery | integrity verify, backups, staged restore, promote, restore points |

So items 2 and 4 are built. The plan extends this client instead of starting a second one: the API
is already authenticated and tested, and a second client would need all of it again.

Gaps against the request:

| Asked for | State before this plan |
|---|---|
| Users, roles, tokens | CLI only (`kdb-service user ...`), and only with the service stopped |
| Query performance | plan and rows examined; no timing, no repeat runs, no history |
| Performance data | write-path stage latencies only |
| Copy to another node | API reports peers and can sync; no UI; peers and their namespaces fixed at startup |
| Whole-database backup | one namespace at a time |
| Migration | no guided path |
| Stored procedures | define, read and drop over the API; no way to run one outside a merge |
| Operable by Claude | no MCP surface |

## 3. Web client: is it a security risk?

A web client is the right choice here, with conditions. A desktop or CLI client would still need a
network API on the server, so the attack surface is the API either way; the browser adds two
specific risks, and both are closed in this plan.

What already holds:

- The page is served by the database process itself and loads nothing from anywhere else (enforced
  by a `Content-Security-Policy` header).
- Every API request is authenticated against the same auth engine as the wire protocol. The
  credential lives in `sessionStorage` (gone when the tab closes), never in a cookie, so a
  cross-site request cannot carry it.
- The listener refuses to start on a non-loopback address without `--rbac`.
- Writes need `--control-write`; promotion needs `--control-promote`.

What this plan adds:

- **Origin and Host checks** (audit finding M6, control plane part). A request whose `Origin` is not
  the control plane's own is refused. On a loopback listener, a `Host` that is not a loopback name
  is refused, which stops DNS rebinding against an RBAC-less local server.
- **A separate grant for user administration**, `admin:users`. Before, `admin:control` was the only
  admin grant, so anyone who could read the dashboard would also have been able to create users.
- **Self-lockout guards**: an administrator cannot delete their own account or remove the grant
  that lets them administer users.

What stays open, and how to deploy around it:

- The control listener is plain HTTP (audit M7). Keep it on loopback and reach it over an SSH tunnel,
  or put a TLS-terminating proxy in front of it. TLS on the listener itself is a follow-up.
- Open sessions are not cut when a user is removed (audit M9): a removed user's established wire
  connections last until they close. New connections and every control request are refused at once.

## 4. Work in this change

### 4.1 Access tab: users, roles, tokens

API, under `/v1/auth`, authorized as `admin:users`; changes also need `--control-write`:

| Route | Does |
|---|---|
| `GET /v1/auth/whoami` | who the caller is and what they may do (any authenticated caller) |
| `GET/POST /v1/auth/users`, `DELETE /v1/auth/users/{id}` | list, create, remove |
| `PUT /v1/auth/users/{id}/password` | set a new password |
| `PUT/DELETE /v1/auth/users/{id}/roles/{role}` | assign, revoke |
| `GET /v1/auth/roles`, `PUT/DELETE /v1/auth/roles/{name}` | list, create or replace grants, remove |
| `GET/POST /v1/auth/tokens`, `DELETE /v1/auth/tokens/{id}` | list, create (secret shown once), revoke |

Changes go through the live registry the service already holds, so they take effect on the next
request and need no downtime. Password hashes and token digests never leave the server. Without
`--rbac` there is no registry; the tab says so.

### 4.2 Query workbench

- Server-side elapsed time, documents read and bytes held, on every statement.
- **Explain**: runs `EXPLAIN` on the statement.
- **Benchmark**: `POST /v1/ns/{ns}/sql/bench` runs a `SELECT` up to 200 times on the server (10 s
  budget) and reports min, mean, p50, p95, p99, max. Timing on the server leaves the network out.
- Positional parameters, a per-tab query history with timings, CSV export of a result.

### 4.3 Performance tab

`GET /v1/ops/perf`: heap, total memory, goroutines, GC cycles, allocation volume (from
`runtime/metrics`, no stop-the-world), and the recent statements run through the control plane with
their latency summary. The tab samples it every two seconds and draws the trend. Wire-protocol
query latency is not recorded by the server today, and the tab says so.

### 4.4 Replication tab

Shows the existing peer, placement and conflict endpoints, with **Sync now**, and adds
`PUT/DELETE /v1/peers/{name}/namespaces/{ns}` so a namespace can be copied to an already-configured
peer while the service runs. The change lasts until restart; the tab says to add it to `--peer` to
keep it.

### 4.5 Backup of every namespace

Recovery gains **Back up every namespace**: it saves a restore point (one instant named across all
namespaces) and then backs each namespace up.

### 4.6 Procedures tab: trial runs with a trace

A stored procedure here is a conflict-resolution procedure: JavaScript defining `main(conflict)`,
run during a merge. `POST /v1/ns/{ns}/procedures/trace` runs one on its own against a conflict the
operator describes (base, local, remote, and when each side was written) and returns:

- the argument it was handed, including the computed list of differing fields;
- every `kdb.get` and `kdb.query` it made, in order, with the result and how long it took;
- its `kdb.log` output;
- what it returned, and how the server reads that as a decision (or why it cannot).

Nothing is written and the decision is not applied. The tab ships five sample procedures to start
from, lists the namespace's stored ones, and can store the edited source.

Running a stored procedure needs read on the namespace. Running source sent with the request
needs write, the grant that would let the caller store it, because it asks the server to execute
code of the caller's choosing. It does not need `--control-write`, since nothing is stored.

Not built: stepping line by line. The embedded JavaScript engine has no debugger interface; the
trace shows the procedure's effects and logs, not each statement.

### 4.7 MCP endpoint

`--control-mcp` (off by default) serves `POST /mcp` on the control listener: the control API as
Model Context Protocol tools, 44 of them, over MCP's Streamable HTTP transport.

- Each tool is one route of the control API. A tool call is dispatched in-process to that route
  with the caller's own `Authorization` header, so authentication, grants, the `--control-write`
  gate and all validation are the same code as for the UI. A tool cannot do what its caller could
  not do with `curl`.
- The endpoint authenticates before it parses anything; an unauthenticated caller does not get the
  tool list.
- `kdb_query` cannot write: it sets a read-only flag the SQL route enforces. Writing is a separate
  tool, `kdb_execute`.
- `kdb_create_user` takes no password. The user gets a random one that is not returned, so no
  password passes through a model's context; access is then granted with a token.
- Not offered as tools: restoring the database to a restore point, promoting a restore, draining,
  reverting, compacting history, setting a password. The UI asks a person to type a confirmation
  for these, and an assistant relaying one is not the same safeguard.

Connect Claude Code with:

    claude mcp add --transport http kdb http://127.0.0.1:<port>/mcp --header "Authorization: Bearer <token>"

Give the assistant a token for a user holding only the grants it should have.

### 4.8 Migration

The Replication tab carries the two supported procedures: backup and restore onto the new node, or
add the new node as a push peer and cut over when it has caught up.

## 5. How it was checked

- Go tests in `go/kdb/control/admin_client_test.go` cover each new route: grants, refusals,
  self-lockout, that no hash or token digest is ever returned, timing and benchmark, the trace, the
  browser guard, and MCP (including that a tool call is held to its caller's grants).
- Driven by hand in a browser against a real `kdb-service` with `--rbac`: created a user and a
  token, ran and benchmarked a query, traced a sample procedure, watched the Performance tab
  sample, and replicated a namespace to a second node.

Not checked: the UI's "Back up every namespace" button end to end (its confirmation dialog was not
driven; the per-namespace backup route it calls was), and MCP from a real Claude client (the
protocol was exercised with JSON-RPC requests).

## 6. Follow-ups, not in this change

1. **Add a new peer at runtime** from the client. The replicator's peer set is fixed at startup and a
   peer needs a credential, which today comes from an environment variable. Needs a design for
   where that secret is kept.
2. **One-object database backup while serving.** `backup.CreateDatabase` expects the data-root lock
   for a single instant across namespaces and cross-namespace transaction state; the running service
   holds that lock. Needs a quiesce point.
3. **TLS on the control listener** (audit M7).
4. **Wire-protocol query statistics**: a slow-query log and per-statement latency for traffic that
   does not come through the control plane.
5. **Finer control grants** (audit M4): separate grants for settings, drain, restore and promote.
6. **The registry namespaces are listed in the namespace picker** (`_system/users`, `_system/roles`;
   audit M5). They were before this change. They should be hidden from anyone without `admin:users`.
