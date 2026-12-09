# Dropbox Design Doc

A file hosting service: users store files in the cloud and have them synced across their devices.

## 1. Functional Requirements
- **FR1** A user uploads a file from a desktop or mobile app, up to 50 GB.
- **FR2** A user downloads a file from any device.
- **FR3** A user's desktop devices sync automatically: a change on one device appears on the others.
- **Out of scope:** a web (browser) client, sharing files and folders, public links, teams, real-time co-editing, search, previews, version-history UI, quotas and billing, LAN sync, background sync on mobile.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Commit (FR1, FR3 writes): CP.** If the user's shard primary is unreachable, the commit fails and the client retries later; a stale replica never accepts a write. **Download metadata (FR2): AP**, read from replicas (a committed version never changes). **Sync to other devices (FR3): eventual.** |
| **Performance** | Metadata API p99 < 200 ms (commit p99 < 300 ms for files ≤ 100 MB). **Sync:** a change reaches other online desktop devices (they start downloading) within 10 s at p99. **Transfers:** saturate the client's bandwidth, and send only changed chunks. |

**Picked**
| Requirement | Target |
|---|---|
| **Durability** | No committed version lost: S3's 11 nines for chunks, RPO 0 for metadata, no chunk deleted while a version uses it. |
| **Correctness** | Atomic commits; a stale `base_version` becomes a conflicted copy, never a lost edit; no half-written files; all devices converge. |
| **Low cost** | Storage (~2 EB) under half the S3 Standard price. |

**Not prioritized:**
- **Availability:** the desktop client works offline from its local copy and retries; a managed multi-AZ database and S3 (99.9%+) are enough.
- **Fault tolerance:** covered under Correctness (atomic commits, resumable uploads).
- **Security:** standard: TLS, encryption at rest, an access check on every metadata call, and upload/download URLs scoped to one chunk for minutes.
- **Audit:** enterprise audit logs are out of scope (no regulatory need).
- **Fairness:** per-user rate limits at the gateway.

## 3. Constraints
- **Traffic:**
  - 500M users, 100M DAU; ~100M desktop devices connected at peak.
  - Commits (writes): 200M/day, ~2.3k/s average, ~7k/s peak.
  - File downloads: 500M/day, ~6k/s average, ~18k/s peak. Other metadata reads (listings, changes): 2B/day, ~23k/s average, ~70k/s peak.
- **Data:**
  - ~2,000 files and ~4 GB per user (average file ~2 MB); files up to 50 GB.
  - Content-defined chunks average ~1 MB (min 256 KB, max 8 MB); a 50 GB file is ~50k chunks.
  - Deleted files and old versions are kept 30 days; current files until the user deletes them.
- **Growth:** 10× peak traffic and connected devices, 5× stored data (5 years), without a redesign.
- **Fixed limits:** runs on AWS with S3 for file content; clients for Windows, macOS, Linux, iOS and Android.

## 4. API
Signed bearer token on every call; another user's `file_id` gets 404.
- **FR1** `POST /chunks/upload-urls {chunk_hashes} -> {missing:[{chunk_hash, upload_url // presigned S3 PUT, 15 min, only accepts bytes with that SHA-256}]}`
- **FR1** `PUT <upload_url>`: one chunk, straight to S3.
- **FR1** `PUT /files/{path} {chunk_hashes, size, base_version // null for a new file} -> {file_id, version, seq}`
  - 409 `{latest_version}` if `base_version` isn't the latest; 400 `{missing_chunks}` if a chunk isn't in S3.
- **FR2** `GET /files/{file_id}/versions/{version}/chunks?page=0 -> {size, chunk_count, chunks:[{chunk_hash, download_url // CDN signed URL, 5 min}]}`
  - 1,000 chunks per page. Page numbers, not a cursor: a version's chunk list never changes, so the client can fetch pages in parallel.
- **FR3** `DELETE /files/{file_id}?base_version -> {seq}`: 409 `{latest_version}` if the file changed since `base_version`.
- **FR3** `PATCH /files/{file_id} {path} -> {seq}`: rename or move; `version` stays the same, so it never conflicts with an edit. 409 if `path` is taken, 404 if the file was deleted. Of two concurrent moves, the last wins.
- **FR1, FR3** `POST /files:batch {ops:[put | delete | move, with the fields above] // up to 100} -> {results:[{file_id, version, seq}]}`: one transaction, for sync bursts and folder renames (a folder is only a path prefix, so each file in it moves). Any 409 or 400 rejects the whole batch and names the failing ops.
- **FR3** `GET /changes?cursor -> {entries:[{seq, file_id, path, version, deleted}], cursor, has_more}`: the current state of each file changed after the cursor, in `seq` order, up to 1,000. `cursor=0` lists every file, for a new device. 410 if the device may have missed a delete (FR3 step 3).
  - A cursor, not page numbers: a file that changes during paging moves to a higher `seq` and shows up again, never skipped.
- **FR3** `GET /changes/notifications -> text/event-stream` of `{changed: true}`: only a nudge to call `GET /changes`.

## 5. Database Schema
| Store / table | Fields |
|---|---|
| Postgres `change_counters` | user_id (PK, shard key), next_seq, purged_through_seq (highest `last_seq` among purged tombstones) |
| Postgres `files` | user_id (shard key) + file_id (PK), path (unique per user among live files), latest_version, size, last_seq (`seq` of its latest change; indexed with user_id for `/changes`), deleted_at (a deleted file stays 30 days as a tombstone, so devices see the delete) |
| Postgres `file_versions` | user_id (shard key) + file_id + version (PK), chunk_hashes (ordered SHA-256 list), size, created_at |
| Postgres `user_chunks` | user_id (shard key) + chunk_hash (PK), refcount (committed versions that list it), uploaded_at (null until its upload lands), zero_since (when refcount last became 0, or an upload last asked for it) |
| S3 `chunks/{user_id}/{sha256}` | one chunk; Intelligent-Tiering; versioning on, deleted objects recoverable for 30 days |

## 6. High-Level Architecture
```mermaid
flowchart LR
  D[Client<br/>file watcher, chunker,<br/>local database] --> GW[API Gateway<br/>auth, rate limit]
  GW --> MS[Metadata Service<br/>upload URLs, commits,<br/>changes]
  MS -.-> US[User Service<br/>identity, shard_id]
  MS --> PG[(Sharded Postgres<br/>files, versions,<br/>chunks)]
  D -->|presigned PUT| S3[(S3 chunks)]
  S3 -.->|PUT events via SQS<br/>set uploaded_at| MS
  D -->|signed GET| CDN[CDN<br/>caches chunks by hash]
  CDN --> S3
  MS -->|publish after commit| R[(Redis sharded pub/sub<br/>one channel per user)]
  R --> NS[Notification Service<br/>holds SSE connections]
  NS --> D
  CL[Cleanup job, daily<br/>expires versions,<br/>deletes unused chunks] --> PG
  CL --> S3
```

## 7. How Each Functional Requirement Works
The Metadata Service calls the User Service for the user's `shard_id` and routes to that shard.

**FR1 Upload** (`POST /chunks/upload-urls`, `PUT` chunks, `PUT /files/{path}`)
1. The client splits the file with **content-defined chunking** (a rolling hash picks the cut points from the content, so an insert changes only nearby chunks) and hashes each chunk with SHA-256.
2. `POST /chunks/upload-urls` creates a `user_chunks` row for each new hash and sets `zero_since` to now on every row with `refcount = 0`. A chunk is missing if `refcount = 0` and `uploaded_at` is null; each missing one gets a presigned PUT.
3. The client PUTs 4 chunks at a time to S3, retrying with backoff. Each PUT triggers an S3 event (via SQS) that sets `uploaded_at`. After a crash, the client repeats step 2 and sends only what's still missing.
4. `PUT /files/{path}` commits in one shard transaction:
   - **Version check:** `UPDATE files SET latest_version = latest_version + 1 WHERE … AND latest_version = :base_version AND deleted_at IS NULL`; 0 rows → 409. The update also locks the row, so a concurrent commit waits and then gets 0 rows. A new file is an `INSERT`; a taken path → 409.
   - **Chunks:** lock their `user_chunks` rows; a missing row → 400. If one has `refcount = 0` and no `uploaded_at` yet, check S3 with a HEAD request (metadata only, no download); not there → 400. Add 1 to each distinct chunk's `refcount`.
   - **Record:** insert the `file_versions` row, increment `next_seq`, and store it as the file's `last_seq`.
5. Once the synchronous replica has the commit, the service responds and publishes "changed" to Redis.

**FR2 Download** (`GET /files/{file_id}/versions/{version}/chunks`)
1. The Metadata Service reads the chunk list from a replica, or from the primary if that version hasn't replicated yet, and returns it with CDN signed URLs.
2. The client skips chunks it already has, fetches the rest 4 at a time, verifies each SHA-256, writes a temp file, and renames it into place.

**FR3 Sync**

Each desktop client keeps a local database: its cursor, each file's last synced path and version, and the chunk hashes it holds.

```mermaid
sequenceDiagram
  participant A as Device A
  participant MS as Metadata Service
  participant R as Redis pub/sub
  participant NS as Notification Service
  participant B as Device B
  A->>A: watcher sees edit, waits 2 s for writes to settle
  A->>MS: upload and commit (FR1)
  MS-->>A: version, seq
  MS->>R: publish "changed" on user:{user_id}
  R->>NS: deliver to subscribed instances
  NS->>B: SSE {changed: true}
  B->>MS: GET /changes?cursor
  MS-->>B: files changed after cursor
  B->>B: download missing chunks (FR2), advance cursor
```

1. **Local changes:** the client sends edits, deletes and moves, with the last synced version as `base_version` for edits and deletes. Deletes and moves commit like FR1 step 4, without the chunk work. On 409:
   - **Edit:** save the local copy as `name (conflicted copy, device, date)`, upload it as a new file, and download the server's version.
   - **Delete:** download the newer version back.
   - **Move:** use a conflicted-copy name.
2. **Remote changes:** on a nudge, the client reads `GET /changes` and compares each entry, in `seq` order, with its local database: deleted → move the file to the OS trash; newer version → download it (FR2); different path → rename. Its own changes already match, so they need no work. If another file still holds the target path, that file gets a temporary name first. A file with unsynced local edits is handled as a conflict (step 1). The cursor advances once the whole page is applied; after a crash, applying the page again is harmless.
3. **Reconnect:** the client always calls `GET /changes` on connecting, so a missed nudge only delays a change. If the cursor is below `purged_through_seq`, a delete it never saw may be gone, so it gets 410 and lists everything from `cursor=0`. (A listing's cursor carries the `purged_through_seq` from when it started, so earlier purges don't cause another 410.) A file synced before but missing from the listing was deleted; one with no sync record is new locally and gets uploaded; the rest follow steps 1–2.

## 8. Deep Dive

### Component tech choices
- **Metadata: Postgres sharded by user_id, not DynamoDB or Cassandra.** A commit changes the file, version, refcounts and counter together, in one local transaction. DynamoDB transactions cap at 100 items (a 50 GB file touches ~50k chunks); Cassandra has no general multi-row transactions.
- **File content: S3, not our own storage.** Our own would cost less at exabytes but takes years to build; revisit at 5×.
- **Chunking: content-defined, not fixed-size.** With fixed blocks, an insert mid-file changes every later block.
- **Uploads: presigned S3 PUTs, not a proxy.** A proxy would carry the ~14 GB/s peak (400 TB/day) twice, in and out. It pays off only if the server must see the bytes, e.g. for dedup across users.
- **Downloads: CDN, not S3 directly.** Chunks never change, so they cache well, and CDN egress is cheaper at this volume.
- **Change feed: `files` ordered by `last_seq`, not a change log.** Devices need each file's current state, not its history. A log adds a table and an insert per commit, and clients would have to collapse repeated entries.
- **Nudges: Redis pub/sub and SSE, published after commit, not CDC to Kafka, polling or WebSockets.** A crash before publishing only delays one change until the next nudge or reconnect, which doesn't justify CDC and Kafka. 100M devices polling every 30 s would be ~3M requests/s. Traffic is one-way, so WebSockets add nothing.

### Chunks vs one object per file version
| | Chunks (chosen) | One object per version |
|---|---|---|
| **Small edit to a 1 GB file** | ~1 MB up, ~1 MB down per device | 1 GB up, 1 GB down per device; ranged GETs don't help, since nothing says which bytes changed |
| **10 small edits kept as versions** | ~1 GB + 10 MB | ~11 GB |
| **Parallel, resumable transfer** | Yes, with no upload session | Yes, with S3 multipart uploads and ranged GETs |
| **Metadata** | ~200 TB more (chunk rows and hash lists), about a third of the total | One object key per version |
| **Complexity** | Client chunker, refcounts, chunk cleanup; a 50 GB commit locks ~50k rows | Delete the object when the version expires |

Chunks win because sync traffic is mostly small edits to files other devices already hold. Whole files would win for write-once data such as camera uploads, but a file under ~1 MB is usually a single chunk, so it costs about the same either way.

### Durability (no committed version lost)
- **Metadata:** each shard has a synchronous replica in another AZ, plus continuous log archiving to S3 for point-in-time restore.
- **Expiring versions:** the daily cleanup deletes versions superseded over 30 days ago, and files deleted over 30 days ago with all their versions (raising `purged_through_seq`). The same shard transaction subtracts 1 from each distinct chunk's `refcount`, so counts stay in step with the versions.
- **Deleting chunks is the main risk.** Cleanup deletes one, along with its row, only while holding its `user_chunks` row lock, and only if `refcount = 0`, `zero_since` is over 7 days old, and S3 shows no write in 7 days. Commits take the same lock, so a chunk can't be deleted while a commit starts using it. S3 versioning allows undo for 30 days.
- **How we find out:** a daily audit checks that the chunks of 1M random versions exist and recomputes refcounts for 10k users; any mismatch pages.

### Correctness (no lost edits, no partial files)
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Two devices edit the same file.** | The `base_version` check: the second commit gets 409 and becomes a conflicted copy. | Last writer wins: loses an edit. File locks: offline devices can't take them. |
| **One device deletes a file another just edited.** | The delete gets 409, and the edit wins. | Delete always wins: loses the edit. |
| **Upload interrupted, or committed days later.** | Nothing is visible until the commit. Asking for upload URLs again renews `zero_since`; if cleanup already deleted a chunk, the commit gets 400 and the client re-uploads only that chunk. | Upload sessions with heartbeats: more state to manage, when `user_chunks` already records what landed. |
| **A nudge is lost.** | Nudges carry no data; `/changes` is the source of truth. | Changes inside the nudge: a lost one would lose the change. |
| **A reader sees `seq` 105 before 104 commits,** and skips 104. | `next_seq` is a row locked until the commit ends, so `seq` follows commit order. | A database sequence: numbers can commit out of order. |

### Low cost (storage under half of S3 Standard)
~2 EB (500M users × 4 GB) is ~$40M/month at S3 Standard prices.
- **Tiering:** Intelligent-Tiering cuts the price to about half after 30 days without reads and under a fifth after 90, with no retrieval delay. If ~70% of bytes go cold (assumed), the blended cost is ~40% of Standard.
- **Dedup within a user:** copies and versions share chunks.
- **Not chosen: dedup across users.** Anyone who knows a chunk's hash could claim its content, and refcounts would span shards.

### Performance
- **Re-sending whole files** would make a small edit to a 1 GB file take minutes: only changed chunks are sent.
- **Checking every chunk in S3** on resume and commit would take ~10 s for a 50 GB file (~50k HEADs): S3 events record uploads in `uploaded_at` instead.
- **Polling** would miss the 10 s sync target: nudges arrive in under a second.
- **Download reads on the primary** (~18k/s peak) would compete with commits: replicas serve them.

### Scalability (10× traffic, 5× data)
Stateless services scale out, and Redis carries one publish per commit (~70k/s at 10×). What needs work:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Metadata size:** ~0.7 PB now (1T files, ~1.2T versions, ~1T chunk rows), ~3.5 PB at 5×. | ~350 shards of 2 TB now, ~1,750 at 5×; the User Service's `shard_id` lets users move one at a time. | hash(user_id) mod N: changing N moves nearly everyone. A Spanner-like database: no resharding, but a much higher cost per row. |
| **One busy user** (100k files at once). | Commits queue on the user's `next_seq` lock, ~5 ms each; batches of 100 make it ~5 s in total. | A sequence per file: `/changes` would need a cursor per file. |
| **Nudge bursts** from that user. | The Notification Service sends each device at most one nudge per second, plus a final one if more arrived. | One nudge per commit: floods every device. |
| **Connections:** ~100M now, ~1B at 10×. | ~100k per Notification Service instance (~10k instances at 10×); Redis holds ~100 GB of subscriptions. After a Redis failover, devices are told to call `/changes`. | Pinning users to instances by hash: no Redis, but scaling out moves connections. |
| **Egress:** ~1 PB/day now (500M downloads × 2 MB), ~10 PB/day at 10×. | CDN at negotiated rates; devices skip chunks they hold. | — |
