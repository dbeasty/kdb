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

Not built in this change (see 6.4, which added it): stepping line by line. The embedded JavaScript engine has no debugger interface; the
trace shows the procedure's effects and logs, not each statement.

### 4.7 MCP endpoint

`--control-mcp` (off by default) serves `POST /mcp` on the control listener: the control API as
Model Context Protocol tools, 49 of them, over MCP's Streamable HTTP transport.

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

## 6. Second change: the four gaps the first left

The first change listed four things it did not do. This section is what was built for each.

### 6.1 Peers added and removed while the service runs

`POST /v1/peers` starts replicating with a node that was not named at startup; `DELETE
/v1/peers/{name}` stops. The Replication tab has "Add a peer" and, on a peer added that way, "Remove
peer".

- The replicator's peer set was fixed when it was made. It now takes `AddPeer` and `RemovePeer`
  while running; a node started with no peers gets its replicator when the first is added.
- Changes are saved to `<data-dir>/replication/runtime-peers.json` and applied on top of the
  configuration at the next start. So is a namespace added to, or removed from, any peer, which the
  first change made but lost on restart.
- What is saved is the peer in its `--peer` form. A password or token is named by the environment
  variable that holds it, exactly as with `--peer`; the secret is never sent to the control plane or
  written to disk.
- A peer the configuration names cannot be removed here: it would be back after a restart. The tab
  marks each peer "from configuration" or "added here".
- Not built: adding a filtered peer at runtime. Its projection namespace has to be configured
  before any namespace opens, which only startup does.

### 6.2 Latency of application traffic

The server now records every wire-protocol request: per kind (select, write, commit, rollback,
get, get_batch, upsert, search, history, lock, attachment) a count, an error count, the mean, the
maximum and a latency histogram; and the most recent 100 requests slower than 50 ms in full, with
the statement text for SQL. `GET /v1/ops/perf` returns it under `wire`, and the Performance tab
shows it with a live rate.

- Recording is a clock read and a few atomic adds: about 250 ns per request with 16 cores
  recording at once (`BenchmarkOpStatsRecord`). Only a slow request takes a lock.
- Percentiles come from a histogram whose buckets double in width, so each is good to within a
  factor of two. The mean and maximum are exact.
- The time is that spent handling the request in the server. It leaves out the network and time
  queued before dispatch, so it reads lower than a client's own measurement.
- Statement parameters are never recorded.
- Not built: a per-statement breakdown (which SELECT is slow on average), and a configurable slow
  threshold.

### 6.3 One consistent backup of the whole database, taken online

`POST /v1/backups/database` backs up every namespace as of one instant, under one id, while the
database is served. `GET` lists them and `POST .../{id}/verify` checks one. The Recovery tab's
"Whole database" card replaces the first change's "back up every namespace" loop. Restore with
`kdb-inspect restore --database-backup-id ID --from-backup DIR --out NEW_DATA_DIR`, which already
existed.

- No writer is paused. Each open namespace's head commit is read, the cross-namespace transaction
  state is copied, and each head is read again; if none moved, that is an instant they all shared.
  Otherwise it retries. Then each namespace is copied up to the frame holding its head, however long
  that takes, and later writes are left out.
- The first version read each namespace's newest log segment to find its end. Under about 400
  writes a second that never found a quiet instant and always refused. Reading heads takes
  microseconds, and the same test at about 840 writes a second succeeded three times out of three.
- A database written to with no gap at all still gets a refusal (`too_busy`) rather than a backup
  whose parts were never simultaneous.
- A namespace nothing has been written to is listed as skipped, not as a failure.

### 6.4 Stepping through a procedure

`POST .../procedures/trace` with `"steps": true` also returns every statement that ran, in order:
its line, its source text, and the variables whose values changed. The Procedures tab's "Step
through" shows the source with the statement about to run marked, the variables beside it, and
back, next, first, last, a slider and the arrow keys. Clicking a line jumps to the next time it
runs.

- The JavaScript engine has no debugger, so the run is recorded, not paused: the source is
  rewritten to report before each statement, run once to the end, and the record is walked
  afterwards. Stepping backward is therefore as easy as forward.
- The rewritten copy is only ever used for a stepped trial run. A real merge runs the source
  untouched.
- Limits: 500 steps kept by default, 5,000 at most (the run still finishes); values are cut to 160
  characters; at most 48 variable names are watched; functions are not listed. There are no
  breakpoints or conditional stops, and an expression cannot be evaluated at a step.
- A statement that is the unbraced body of an `if` or loop is not reported on its own; the `if` or
  loop is.

### 6.5 Also fixed

The Performance tab failed with "Cannot read properties of null" on a server where no statement
had yet been run through the control plane. The empty list is now `[]`.

### 6.6 How this change was checked

- Go tests for each: peers added and removed on a running replicator and over HTTP, saved peers
  applied over configuration, the latency recorder, the online backup (that it is of one instant,
  and that it succeeds with writers running flat out), stepping for every kind of statement, and
  the routes.
- Driven against two real `kdb-service` processes: a node started with no peers was given one in
  the browser, the data arrived on the other node, and the peer was still there after a restart;
  a load generator's traffic showed in the Performance tab; a database backup taken under load
  verified clean and restored with `kdb-inspect`; a sample procedure was stepped through.

Not checked: removing a peer and the add-peer dialog in the browser (the routes were, with curl and
tests); a peer whose password comes from an environment variable against a real RBAC node; the
database backup with more than one user namespace on a live server (the tests cover three).

## 7. Follow-ups, not in this change

1. **TLS on the control listener** (audit M7).
2. **Finer control grants** (audit M4): separate grants for settings, drain, restore and promote.
3. **The registry namespaces are listed in the namespace picker** (`_system/users`, `_system/roles`;
   audit M5). They should be hidden from anyone without `admin:users`.
4. **Per-statement latency**: which statement is slow on average, not only which requests were.
5. **Breakpoints and evaluating an expression at a step** in the procedure stepper.
6. **Filtered peers added at runtime.**
