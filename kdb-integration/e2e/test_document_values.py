"""E2e: document values - the passwordjar record shape - against real kdb-service processes.

A passwordjar record is encrypted JSON metadata plus a small encrypted value, under a 128-bit id
an HMAC produced, in a namespace with values on (--document-value-max-kb). These scenarios drive
that shape through the Go client (kdb-e2e-helper v* commands) end to end:

- one node: create-once, compare-and-set over JSON *and* value, keep/set/clear, batch and
  hashes-only reads, the size cap, a namespace without values, and survival across a clean
  restart and kill -9 under history = none;
- a cluster: values replicate across a writing mesh, to a snapshot joiner, through a value-only
  change and a value conflict, and are refused (never dropped) by a node with values off;
- a write-back projection: a value set or cleared on the projection reaches the source, and a
  JSON-only edit keeps the source's;
- --cert-map: per-device certificates map to users, and a deny written to the map takes effect
  without a restart (SIGHUP, and the file watch).
"""

from __future__ import annotations

import json
import os
import random
import signal
import subprocess
import tempfile
import time
from pathlib import Path

import pytest

from cluster_fixtures import Cluster, peers, tail
from server_fixtures import KdbServer, helper, make_tls_material, preserve_evidence

NS = "e2e/data"
VALUE_KB = 64


# -- helper wrappers ---------------------------------------------------------------------------

def _v(cmd: str, srv: KdbServer, *args: str, namespace: str | None = None, **kw) -> dict:
    r = helper(cmd, "--addr", srv.sql_addr, "--namespace", namespace or srv.namespace, *args, **kw)
    return json.loads(r.stdout)


def vput(srv: KdbServer, doc_id: str, body: dict | None = None, value: bytes | None = None,
         clear: bool = False, mode: str = "upsert", expect: str = "", **kw) -> dict:
    args = ["--doc-id", doc_id, "--mode", mode]
    if body is not None:
        args += ["--json", json.dumps(body)]
    if clear:
        args.append("--clear-value")
    if expect:
        args += ["--expect", expect]
    if value is None:
        return _v("vput", srv, *args, **kw)
    # Through a file: one argument is capped at 128 KiB on Linux, and a 64 KiB value as hex is
    # more than that.
    with tempfile.NamedTemporaryFile(prefix="kdb-e2e-value-") as f:
        f.write(value)
        f.flush()
        return _v("vput", srv, *args, "--value-file", f.name, **kw)


def vget(srv: KdbServer, doc_id: str, **kw) -> dict:
    return _v("vget", srv, "--doc-id", doc_id, **kw)


def vbatch(srv: KdbServer, ids: list[str], hashes_only: bool = False) -> dict:
    args = ["--ids", ",".join(ids)]
    if hashes_only:
        args.append("--hashes-only")
    return _v("vbatch", srv, *args)


def vload(srv: KdbServer, count: int, seed: int, value_bytes: int = 3072) -> dict[str, str]:
    out = _v("vload", srv, "--count", str(count), "--seed", str(seed),
             "--value-bytes", str(value_bytes), timeout=300)
    assert out["ok"], out
    return out["docs"]


def rand_id(rng: random.Random) -> str:
    return "%032x" % rng.getrandbits(128)


def snapshot_values(srv: KdbServer, ids: list[str]) -> dict[str, tuple[str, str]]:
    """{id: (content hash, value hex)} for ids, read in batches of 256 at one commit each."""
    out = {}
    for i in range(0, len(ids), 256):
        res = vbatch(srv, ids[i:i + 256])
        assert res["ok"], res
        for d in res["docs"]:
            out[d["id"]] = (d["hash"], d.get("value_hex", "")) if d["present"] else ("absent", "")
    return out


def values_node(**kw) -> KdbServer:
    kw.setdefault("extra_args", [])
    kw["extra_args"] = list(kw["extra_args"]) + ["--document-value-max-kb", str(VALUE_KB)]
    return KdbServer(**kw)


# -- one node ----------------------------------------------------------------------------------

@pytest.fixture
def vserver(request):
    srv = values_node().start()
    yield srv
    rep = getattr(request.node, "rep_call", None)
    if rep is not None and rep.failed:
        print("evidence at", preserve_evidence(request.node.name, [srv]))
    code = srv.stop()
    srv.cleanup()
    assert code == 0, f"unclean exit {code}:\n{srv.logs()}"


pytestmark = pytest.mark.server


def test_record_lifecycle_with_compare_and_set(vserver):
    rng = random.Random(7)
    doc = rand_id(rng)
    secret = os.urandom(3000)

    assert vput(vserver, doc, {"site": "a"}, secret, mode="create")["ok"]
    again = vput(vserver, doc, {"site": "b"}, b"x", mode="create")
    assert again["error"] == "precondition", again

    got = vget(vserver, doc)
    assert got["present"] and bytes.fromhex(got["value_hex"]) == secret
    assert got["json"] == {"site": "a"}
    h1 = got["hash"]

    # A value-only change moves the content hash: CAS covers the value.
    assert vput(vserver, doc, value=b"new-secret")["ok"]
    h2 = vget(vserver, doc)["hash"]
    assert h2 != h1
    stale = vput(vserver, doc, {"site": "c"}, b"lost", mode="replace-if", expect=h1)
    assert stale["error"] == "precondition" and stale["actual"] == h2, stale
    assert bytes.fromhex(vget(vserver, doc)["value_hex"]) == b"new-secret"

    # Replace keeps the value when the write names none; then clear it.
    assert vput(vserver, doc, {"site": "d"}, mode="replace-if", expect=h2)["ok"]
    got = vget(vserver, doc)
    assert got["json"] == {"site": "d"} and bytes.fromhex(got["value_hex"]) == b"new-secret"
    assert vput(vserver, doc, mode="replace-if", body={"site": "d"}, clear=True,
                expect=got["hash"])["ok"]
    assert vget(vserver, doc)["value_hex"] == ""


def test_batch_and_hashes_only_reads(vserver):
    rng = random.Random(8)
    ids = [rand_id(rng) for _ in range(50)] + ["0" * 32, "f" * 32]
    values = {d: os.urandom(rng.randint(1, 4096)) for d in ids}
    for d in ids:
        assert vput(vserver, d, {"d": d}, values[d], mode="create")["ok"]
    absent = rand_id(rng)

    res = vbatch(vserver, ids + [absent])
    assert res["ok"]
    by_id = {d["id"]: d for d in res["docs"]}
    assert not by_id[absent]["present"]
    for d in ids:
        assert by_id[d]["present"] and bytes.fromhex(by_id[d]["value_hex"]) == values[d]
        assert by_id[d]["hash"] == vget(vserver, d)["hash"]

    hashes = vbatch(vserver, ids + [absent], hashes_only=True)
    for d in hashes["docs"]:
        assert "value_hex" not in d and "json" not in d
        assert d["hash"] == by_id[d["id"]]["hash"]


def test_value_cap_and_namespace_without_values(vserver):
    doc = "%032x" % 1
    over = vput(vserver, doc, {}, b"\x01" * (VALUE_KB * 1024 + 1))
    assert over["error"] == "value_too_large", over
    assert not vget(vserver, doc)["present"], "a refused write must not land, even in part"
    assert vput(vserver, doc, {}, b"\x01" * (VALUE_KB * 1024))["ok"]

    plain = KdbServer().start()
    try:
        r = vput(plain, doc, {}, b"secret")
        assert not r["ok"] and r["error"] in ("value_too_large", "other"), r
        assert not vget(plain, doc).get("present")
    finally:
        assert plain.stop() == 0
        plain.cleanup()


@pytest.mark.destructive
@pytest.mark.parametrize("how", ["restart", "kill9"])
def test_values_survive_restart_under_history_none(monkeypatch, how):
    monkeypatch.setenv("KDB_HISTORY_MODE", "none")
    monkeypatch.setenv("KDB_RETAIN_DURATION", "0")
    srv = values_node(pin_ports=True, extra_args=["--maintenance-interval", "1s"]).start()
    try:
        written = vload(srv, 400, seed=11)
        # Churn so history = none actually drops old versions before the restart.
        rng = random.Random(12)
        for d in rng.sample(sorted(written), 100):
            v = os.urandom(2000)
            assert vput(srv, d, {"churn": True}, v)["ok"]
            written[d] = v.hex()
        time.sleep(2.5)
        if how == "kill9":
            srv.kill9()
        else:
            assert srv.stop() == 0
        srv.restart()
        got = snapshot_values(srv, sorted(written))
        bad = [d for d in written if got[d][1] != written[d]]
        assert not bad, f"{len(bad)} values wrong after {how}, e.g. {bad[:3]}"
    finally:
        srv.stop()
        srv.cleanup()


# -- cluster -----------------------------------------------------------------------------------

@pytest.fixture
def make_vcluster(request):
    clusters: list[Cluster] = []

    def _make(size: int, **kw) -> Cluster:
        kw["node_args"] = list(kw.get("node_args", [])) + [
            "--document-value-max-kb", str(VALUE_KB)]
        c = Cluster(size, **kw)
        clusters.append(c)
        return c.start()

    yield _make
    rep = getattr(request.node, "rep_call", None)
    if rep is not None and rep.failed:
        for k, c in enumerate(clusters):
            print("evidence at", preserve_evidence(f"{request.node.name}-{k}", c.nodes, c.diagnose()))
    problems = []
    for c in clusters:
        problems += c.shutdown()
    assert not problems, "unclean shutdown:\n" + "\n".join(problems)


def assert_same_values(c: Cluster, ids: list[str], expect: dict[str, str] | None = None) -> None:
    snaps = [snapshot_values(n, ids) for n in c.running()]
    for i, s in enumerate(snaps[1:], start=1):
        diff = [d for d in ids if s[d] != snaps[0][d]]
        assert not diff, f"n{i} differs from n0 on {len(diff)} docs, e.g. {diff[0]}: " \
                         f"{s[diff[0]]} vs {snaps[0][diff[0]]}"
    if expect is not None:
        wrong = [d for d, v in expect.items() if snaps[0][d][1] != v]
        assert not wrong, f"{len(wrong)} values differ from what was written, e.g. {wrong[:3]}"


@pytest.mark.cluster
def test_values_replicate_across_a_writing_mesh(make_vcluster):
    c = make_vcluster(3)
    expect: dict[str, str] = {}
    # Every node writes its own records at once (different seeds, so different ids).
    procs = [subprocess.Popen(
        [*_helper_cmd("vload", n), "--count", "150", "--seed", str(100 + i)],
        stdout=subprocess.PIPE, text=True) for i, n in enumerate(c.nodes)]
    for p in procs:
        out, _ = p.communicate(timeout=300)
        res = json.loads(out)
        assert res["ok"], res
        expect.update(res["docs"])

    # Then cross-node edits: a value set elsewhere, a value-only change, a clear.
    rng = random.Random(3)
    ids = sorted(expect)
    c.wait_converged(timeout=90)
    for k, d in enumerate(rng.sample(ids, 60)):
        node = c.nodes[k % 3]
        if k % 3 == 0:
            v = os.urandom(1500)
            assert vput(node, d, {"edited": k}, v)["ok"]
            expect[d] = v.hex()
        elif k % 3 == 1:
            v = os.urandom(10)
            assert vput(node, d, value=v)["ok"]
            expect[d] = v.hex()
        else:
            assert vput(node, d, clear=True)["ok"]
            expect[d] = ""
        time.sleep(0.05)
    c.wait_converged(timeout=90)
    assert_same_values(c, ids, expect)


def _helper_cmd(cmd: str, srv: KdbServer) -> list[str]:
    from server_fixtures import helper_bin
    return [helper_bin(), cmd, "--addr", srv.sql_addr, "--namespace", srv.namespace,
            "--timeout", "300s"]


@pytest.mark.cluster
@pytest.mark.parametrize("peer_spec", ["bootstrap=snapshot", ""])
def test_joiner_receives_values(make_vcluster, peer_spec):
    c = make_vcluster(2)
    expect = vload(c.nodes[0], 300, seed=21)
    c.wait_converged(timeout=60)
    joiner = c.add_node(peer_spec, peer_of=1)
    c.wait_converged(timeout=90)
    assert_same_values(c, sorted(expect), expect)
    assert joiner in c.running()


@pytest.mark.cluster
def test_concurrent_value_writes_to_one_record_converge(make_vcluster):
    """Two nodes change the same record's value (JSON identical) at once, repeatedly. Every
    node must settle on one value - the same one everywhere - never a mix of JSON from one side
    and the value from the other, and never a missing value."""
    c = make_vcluster(2, conflict_policy="last-write", interval="200ms")
    doc = "%032x" % 0xC0FFEE
    assert vput(c.nodes[0], doc, {"k": 1}, b"v0", mode="create")["ok"]
    c.wait_converged(timeout=30)
    written = {b"v0".hex()}
    for r in range(15):
        a, b = os.urandom(32), os.urandom(32)
        assert vput(c.nodes[0], doc, value=a)["ok"]
        assert vput(c.nodes[1], doc, value=b)["ok"]
        written |= {a.hex(), b.hex()}
        time.sleep(0.1)
    c.wait_converged(timeout=90)
    finals = {vget(n, doc)["value_hex"] for n in c.nodes}
    assert len(finals) == 1, finals
    assert finals.pop() in written


@pytest.mark.cluster
def test_node_with_values_off_refuses_rather_than_drops(make_vcluster):
    c = make_vcluster(1)
    expect = vload(c.nodes[0], 20, seed=31)
    # A plain node (no --document-value-max-kb) pulling from it must never hold the documents
    # without their values.
    plain = KdbServer(control=True, pin_ports=True).reserve_ports()
    plain.extra_args = ["--peer", f"name=n0,addr={c.nodes[0].peer_addr},interval=200ms"]
    plain.start()
    try:
        time.sleep(4)
        assert plain.proc.poll() is None, tail(plain.logs())
        got = snapshot_values(plain, sorted(expect))
        dropped = [d for d, (h, v) in got.items() if h != "absent" and v != expect[d]]
        assert not dropped, f"{len(dropped)} documents arrived without their value"
        st = peers(plain).get("peers") or []
        errs = " ".join(str((p.get("State") or {}).get("lastError")) for p in st)
        assert any(w in errs.lower() for w in ("value", "unsupported")), \
            f"expected a values refusal in the peer state, got: {errs}\n{tail(plain.logs())}"
        # The writing node is unharmed.
        assert snapshot_values(c.nodes[0], sorted(expect)) and c.nodes[0] in c.running()
    finally:
        plain.stop()
        plain.cleanup()


@pytest.mark.cluster
def test_writeback_projection_carries_values():
    import hashlib

    source = values_node().start()
    replica = None
    flt = "region = 'EU'"
    proj = source.namespace + ".projection-" + hashlib.sha256(flt.encode()).hexdigest()[:8]
    doc = rand_id(random.Random(41))
    try:
        assert vput(source, doc, {"region": "EU", "n": 1}, b"from-source")["ok"]
        replica = values_node(extra_args=[
            "--peer", f"name=src,addr={source.peer_addr},namespaces={source.namespace},"
                      f"interval=300ms,writeback=true,filter={flt}"]).start()

        def proj_value():
            try:
                got = vget(replica, doc, namespace=proj)
            except (AssertionError, ValueError):
                return None  # the projection namespace is not there before the first sync
            return got.get("value_hex") if got.get("present") else None

        def source_doc():
            got = vget(source, doc)
            return got["json"], bytes.fromhex(got["value_hex"])

        def wait_source(what, want):
            deadline = time.time() + 15
            while time.time() < deadline:
                if source_doc() == want:
                    return
                time.sleep(0.2)
            raise AssertionError(f"timed out waiting for {what}: source has {source_doc()}\n{tail(replica.logs())}")

        deadline = time.time() + 15
        while proj_value() != b"from-source".hex():
            assert time.time() < deadline, f"projection never got the value: {proj_value()}"
            time.sleep(0.2)

        secret = os.urandom(2000)
        assert vput(replica, doc, {"region": "EU", "n": 2}, secret, namespace=proj)["ok"]
        wait_source("a value set on the projection", ({"region": "EU", "n": 2}, secret))
        assert vput(replica, doc, {"region": "EU", "n": 3}, namespace=proj)["ok"]  # JSON only
        wait_source("a JSON-only edit, keeping the value", ({"region": "EU", "n": 3}, secret))
        assert vput(replica, doc, {"region": "EU", "n": 4}, clear=True, namespace=proj)["ok"]
        wait_source("a value cleared on the projection", ({"region": "EU", "n": 4}, b""))
    finally:
        for srv in (replica, source):
            if srv is None:
                continue
            try:
                srv.stop()
            finally:
                srv.cleanup()


# -- certificate map reload --------------------------------------------------------------------

def _client_cert(tmp: str, ca_cert: str, name: str) -> tuple[str, str, str]:
    key, csr, crt = (os.path.join(tmp, f"{name}.{e}") for e in ("key", "csr", "crt"))
    ca_key = os.path.join(os.path.dirname(ca_cert), "ca.key")
    run = lambda *a: subprocess.run(a, check=True, capture_output=True)  # noqa: E731
    run("openssl", "req", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", csr,
        "-subj", f"/CN={name}")
    ext = os.path.join(tmp, f"{name}.ext")
    Path(ext).write_text("extendedKeyUsage=clientAuth\n")
    run("openssl", "x509", "-req", "-in", csr, "-CA", ca_cert, "-CAkey", ca_key,
        "-CAcreateserial", "-out", crt, "-days", "1", "-extfile", ext)
    der = subprocess.run(["openssl", "x509", "-in", crt, "-outform", "DER"], check=True,
                         capture_output=True).stdout
    import hashlib
    return crt, key, hashlib.sha256(der).hexdigest()


@pytest.mark.parametrize("trigger", ["sighup", "file-watch"])
def test_cert_map_deny_takes_effect_without_restart(trigger):
    tmp = tempfile.mkdtemp(prefix="kdb-e2e-certmap-")
    tls = make_tls_material(tmp)
    laptop = _client_cert(tmp, tls.ca_cert, "laptop")
    phone = _client_cert(tmp, tls.ca_cert, "phone")
    cert_map = os.path.join(tmp, "cert-map.json")

    def write_map(deny: list[str]) -> None:
        body = {"principals": [{"sha256": laptop[2], "user": "laptop"},
                               {"sha256": phone[2], "user": "phone"}], "deny": deny}
        tmpf = cert_map + ".tmp"
        Path(tmpf).write_text(json.dumps(body))
        os.replace(tmpf, cert_map)

    write_map([])
    role = ("device", f"read:{NS},write:{NS}")
    srv = values_node(
        rbac=True, tls=tls, bootstrap_roles=[role],
        bootstrap_users=[("laptop", "unused-pw-1", "device"), ("phone", "unused-pw-2", "device")],
        extra_args=["--tls-client-auth", "--tls-ca", tls.ca_cert, "--cert-map", cert_map,
                    "--cert-auth", "principal"]).start()

    def as_device(cert, cmd, *args, check=True):
        r = helper(cmd, "--addr", srv.sql_addr, "--namespace", srv.namespace,
                   "--tls-ca", tls.ca_cert, "--tls-cert", cert[0], "--tls-key", cert[1],
                   *args, check=check)
        return r

    try:
        doc = "%032x" % 0xBEEF
        r = json.loads(as_device(phone, "vput", "--doc-id", doc, "--value-hex", "abcd").stdout)
        assert r["ok"], r
        assert json.loads(as_device(laptop, "vget", "--doc-id", doc).stdout)["value_hex"] == "abcd"

        write_map([phone[2]])
        if trigger == "sighup":
            srv.proc.send_signal(signal.SIGHUP)
        deadline = time.time() + 15
        refused = False
        while time.time() < deadline:
            r = as_device(phone, "vget", "--doc-id", doc, check=False)
            if r.returncode != 0 or '"ok": false' in r.stdout or '"ok":false' in r.stdout:
                refused = True
                break
            time.sleep(0.5)
        assert refused, f"the denied device still reads after {trigger}:\n{tail(srv.logs())}"
        # The other device is unaffected, and the service never restarted.
        assert json.loads(as_device(laptop, "vget", "--doc-id", doc).stdout)["value_hex"] == "abcd"
        assert srv.launches == 1 and srv.proc.poll() is None

        # A broken map is ignored: the old map (phone denied, laptop allowed) stays.
        Path(cert_map).write_text("{not json")
        if trigger == "sighup":
            srv.proc.send_signal(signal.SIGHUP)
        time.sleep(3)
        assert json.loads(as_device(laptop, "vget", "--doc-id", doc).stdout)["ok"]
        r = as_device(phone, "vget", "--doc-id", doc, check=False)
        assert r.returncode != 0 or '"ok": false' in r.stdout or '"ok":false' in r.stdout
    finally:
        srv.stop()
        srv.cleanup()
