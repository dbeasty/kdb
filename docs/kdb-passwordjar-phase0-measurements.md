# passwordjar Phase 0: KDB measurements (item 7)

Date: 2026-11-30. Requests: [passwordjar-requests.md](passwordjar-requests.md) item 7. Numbers only;
no code changed because of them.

## Method

- **Server.** `kdb-service` built from `feat/passwordjar-kdb-client` (after #364), one process,
  data directory on local APFS. It ran with:
  - `KDB_HISTORY_MODE=none`
  - `KDB_RETAIN_DURATION=0`
  - `--document-value-max-kb 64`
  - `--maintenance-interval 2s`
- **Client.** The Go client over `tcp://127.0.0.1`, binary frames and `doc-values` agreed,
  requests made one at a time.
- **Records.** 10,000, each about 4 KiB: about 1 KiB of JSON metadata plus a 3 KiB random value
  (incompressible, like ciphertext).
- **Ids.** 128 random bits each, version and variant bits included, as an HMAC output would be.
- **Writes.** Each record was created with `put_if_absent`, rewritten once with `replace_if`, then
  in the churn runs rewritten 3 more times with a value-setting upsert. That is 50,000 versions.
- **Machine.** A 16-core laptop with 48 GB, macOS 26.5. An iOS simulator held the load average at
  4.5 to 5.4 throughout; each figure below is from 2 or 3 runs and they agreed closely.
- **Not a NAS.** On macOS every commit is an `F_FULLFSYNC`, which sets the write latency here. A
  Linux NAS will differ, in either direction, with its disk.

The harness was a scratch program, not committed. It drove the real binary, read RSS with `ps`
and disk use by walking the data directory.

## 128-bit ids

| Check | Result |
| --- | --- |
| 10,000 random 128-bit ids, plus the all-zero and all-ones ids, written and read back | 10,002 of 10,002 round-tripped, values intact |
| The all-zero id in a batch read (`DocumentGetBatch`) | served (rust/kdb-client interop test) |

Any 128-bit value works as a document id: the parse path accepts every bit pattern, and the binary
batch encoding writes the all-zero id explicitly (#364).

## history = none, 10k records of about 4 KiB

### Latency (ms, one request at a time over loopback)

| Operation | p50 | p99 |
| --- | --- | --- |
| `put_if_absent` (JSON and value, one commit) | 4.8 to 4.9 | 7.0 to 9.2 |
| `replace_if` (compare-and-set) | 4.8 to 4.9 | 7.2 to 13.9 |
| upsert setting the value | 4.6 to 4.9 | 8.9 to 9.2 |
| `get` (JSON and value, one document) | 0.04 to 0.06 | 0.12 to 0.15 |
| `get_batch`, 256 ids | 2.4 to 4.1 | 3.2 to 5.4 |

Writes are about 5 ms because each commit is fsynced, which on macOS means `F_FULLFSYNC`. Reads
come from memory.

### Disk

| State | Disk use |
| --- | --- |
| After 20,000 versions (default 64 MiB segments) | 63 MB, all in the one unsealed segment |
| After 50,000 versions, maintenance every 2 s | 62 to 68 MB: one live segment, the rest reclaimed |

The live data is about 40 MB.
- **What reclamation needs.** `history = none` reclaims only *sealed* segments that a checkpoint
  covers. Expect disk to sit between the live size and live plus about 64 MiB, the active
  segment, before compaction.
- **A trap:** `KDB_RETAIN_DURATION=0s` parses as zero, which means "unset", and that falls back
  to the 24-hour default. Only the literal `0` means "keep nothing". With `0s`, the same run kept
  every segment, 172 MB, through 45 s of maintenance and a restart.

### Memory (RSS of kdb-service)

| State | default cache | `--cache-mb 64` |
| --- | --- | --- |
| After the load | 526 to 592 MB | 316 to 525 MB |
| After the load and maintenance | 526 to 592 MB | 323 to 531 MB |
| After a restart, idle | 254 MB | 157 MB (287 MB in the run that kept every segment) |

- **What sets RSS.** The cache pool is sized from the machine's RAM by default. `--cache-mb` caps
  it, and much of the RSS left under write load is the Go heap the write path grows.
- **A NAS needs a check.** A small NAS needs `--cache-mb` set, and its RSS checked on the box
  itself: macOS RSS accounting differs from Linux.

### Restart

| Measurement | Result |
| --- | --- |
| Start on an empty directory, to first connect | 65 to 137 ms |
| Stop (SIGTERM, clean close) | 55 to 189 ms |
| Restart with the data above, to first connect | 64 to 112 ms |
| First `get` after a restart (cold) | 65 to 218 ms |
| A value read after a restart | intact |

### Compaction

The reclaim ran during the churn: by the end of the load, the sealed segments were already gone.
So the "compaction time" here is a fraction of one 2 s maintenance interval, not a pause anyone
would see. Blob-store compaction (`CompactBlobStore`) wasn't separately timed: at this size it has
little to merge.

## `.kdb.lock` (flock)

- **Local volume.** A second `kdb-service` on the same data directory is refused with
  `data directory locked: …/.kdb.write.lock`, every run.
- **The lock files.** KDB takes `flock(2)` locks on two files: `.kdb.lock`, held shared by every
  runtime, and `.kdb.write.lock`, held exclusive by the writer (`go/kdb/embed/dir_lock.go`).
- **On the NAS.** Not measured here: no NAS was available. The guidance:
  - Run kdb-service *on* the NAS, with the data directory on its local disk. That is the only
    setup where flock behaves exactly as above.
  - Avoid a data directory mounted over NFS or SMB. Linux emulates `flock` with byte-range locks
    on NFSv4, which works across clients; NFSv3 without a lock manager and some SMB setups make it
    local to each client. Two writers on two machines would then both "hold" the lock and corrupt
    the log.
  - **To check a given volume:** start kdb-service on it, then start a second one on the same
    `--data-dir`, from the same host and, for a network mount, from a second host. Each second
    start must fail with `data directory locked`.

## What this means for passwordjar

- **A vault of thousands of records** fits comfortably. Disk is the live size plus at most one
  64 MiB segment. Reads take tens of microseconds, and batches of 256 a few milliseconds.
- **Write latency is the disk's fsync.** Batch several changes into one transaction (`commit` with
  several writes) when a sync writes many records.
- **On the NAS:**
  - set `KDB_RETAIN_DURATION=0`, not `0s`;
  - cap the cache with `--cache-mb`, then watch RSS under write load on the box;
  - keep the data directory on local disk.
