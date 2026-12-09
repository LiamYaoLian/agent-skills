# Dropbox Design Doc

A file hosting service: users store files in the cloud and have them synced across their devices.

## 1. Functional Requirements
- **FR1** A user uploads a file from any device (desktop, mobile, web), up to 50 GB.
- **FR2** A user downloads a file from any device.
- **FR3** A user's desktop devices sync automatically: a change on one device appears on the others.
- **Out of scope:** sharing files and folders, public links, teams, real-time co-editing, search, previews, version-history UI, quotas and billing, LAN sync, background sync on mobile.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Metadata commit (FR1, FR3 uploads): CP.** If the user's shard primary is unreachable, the commit fails and the client retries later — we do not accept a write on a reachable-but-stale replica. **Metadata read / download (FR2): AP** — served from any replica of the user's shard, falling back to the primary when that version hasn't replicated yet; this takes the ~18k/s peak download reads off the primary, and downloads keep working through a failover as a side benefit. A committed version's chunk list never changes, so a lagging replica returns the right answer or none, never a wrong one; only a request for the latest version (browser `/content` without `version`) can be a few seconds stale. **Sync to other devices (FR3): eventual** — devices catch up via `/changes` in commit order; an offline device keeps serving its local copy (client-side availability, not an AP choice on the metadata store). |
| **Performance** | Metadata API p99 < 200 ms (commit p99 < 300 ms for files ≤ 100 MB). **Sync:** a change reaches other online desktop devices (they start downloading) within 10 s at p99. **Transfers:** saturate the client's bandwidth, and send only changed chunks. |

**Picked**
| Requirement | Target |
|---|---|
| **Durability** | A committed file version is never lost: S3's 11 nines for chunks, metadata RPO 0 (no committed write lost), and no chunk deleted while any version references it. |
| **Correctness** | A commit is one atomic shard transaction that rejects a stale `base_version` (concurrent edits become a conflicted copy); no device ever sees a half-written file; every device converges to the server's state. |
| **Low cost** | Storage dominates (~2 EB): blended storage cost under half of S3 Standard. |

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
- **Fixed limits:** runs on AWS with S3 for file content; clients for Windows, macOS, Linux, iOS, Android and web.

## 4. API
- **FR1** `POST /chunks/upload-urls {chunk_hashes} -> {missing:[{chunk_hash, upload_url // presigned S3 PUT, 15 min, only accepts bytes with that SHA-256}]}`
- **FR1** `PUT <upload_url>` (straight to S3): one content-defined chunk.
- **FR1** `PUT /files/{path} {chunk_hashes, size, base_version // null for a new file, device_id} -> {file_id, version, seq}`
  - 409 `{latest_version}` if `base_version` isn't the latest; 400 `{missing_chunks}` if a chunk isn't in S3.
- **FR3** `DELETE /files/{file_id}?base_version&device_id -> {seq}`: marks the file deleted (a 30-day tombstone; its versions stay restorable until then). 409 `{latest_version}` if another device changed it since `base_version`, so a delete never wins over an edit it hasn't seen.
- **FR3** `PATCH /files/{file_id} {path, device_id} -> {seq}`: renames or moves the file without touching its content or `version`, so it doesn't conflict with a concurrent edit; 409 if a live file already holds `path`, 404 if the file was deleted. Two concurrent moves: the last one wins, and every device converges to it. Paths are the only namespace, so renaming a folder moves each file under it, through `POST /files:batch`.
- **FR1, FR3** `POST /files:batch {device_id, ops:[{op: put, path, chunk_hashes, size, base_version} | {op: delete, file_id, base_version} | {op: move, file_id, path}] // up to 100} -> {results:[{file_id, version, seq}]}`: for sync bursts and folder renames, one transaction for all of them; 409 `{conflicts:[{index, latest_version}]}` or 400 `{missing_chunks}` rejects the whole batch, and the client retries the rest without those ops. A 10k-file folder rename is 100 batches, so other devices may briefly see it half done.
- **FR2** `GET /files/{file_id}/versions/{version}/chunks?page=0 -> {size, chunk_count, chunks:[{chunk_hash, offset, download_url // CDN signed URL, 5 min}]}`
  - 1,000 chunks per page (a 50 GB file has ~50k, so ~50 pages). Page numbers, not a cursor: a version's chunk list never changes, so page N always holds the same chunks, and after page 0 gives `chunk_count` the client fetches the other pages in parallel. A page is a slice of one row's `chunk_hashes` array, so no rows are skipped as with SQL `OFFSET`.
- **FR2** `GET /files/{file_id}/content?version` (optional `Range: bytes=start-end`) `-> 200 file bytes | 206 the range`: for browsers, which can't assemble chunks. Range lets a video player seek and an interrupted download resume.
- **FR3** `GET /changes?cursor -> {entries:[{seq // the file's last_seq, file_id, path // a move finds the old path by file_id, deleted, version, device_id // that made the change}], cursor, has_more}`: each entry is a file's current state, for files changed after the cursor in `seq` order, so a file changed many times appears once; up to 1,000 entries. `cursor=0` lists every file, for a new device. 410 only if cleanup purged a tombstone after the cursor (deleted files are kept 30 days), not merely because the cursor is old. Entries carry no chunk lists (a 50 GB file's is ~50k hashes): the client pages them from FR2's `/versions/{version}/chunks`.
- **FR3** `GET /changes/notifications -> text/event-stream` of `{changed: true}`: a nudge to call `GET /changes`, carrying no changes itself (the push channel is lossy; `/changes` is the source of truth). Served by the Notification Service.
- A cursor, not page numbers, for `/changes` (a version's chunk list is the exception: it never changes): files change during paging, and a cursor (the last `seq` returned) seeks in the `(user_id, last_seq)` index; a file changed mid-paging moves to a higher `seq` and shows up again, never skipped. Signed bearer token on every call; the gateway gets `shard_id` from the User Service; another user's `file_id` gets 404.

## 5. Database Schema
| Store / table | Fields |
|---|---|
| Postgres `change_counters` | user_id (PK, shard key), next_seq (the user's change counter), purged_through_seq (highest `last_seq` of a tombstone cleanup has purged; a cursor below it gets 410) |
| Postgres `files` | user_id (shard key) + file_id (PK), path (unique per user among live files), latest_version, size, last_seq (`seq` of its latest change; the `(user_id, last_seq)` index serves `/changes`), last_device_id, deleted_at (a deleted file stays as a tombstone for 30 days so devices see the delete) |
| Postgres `file_versions` | user_id (shard key) + file_id + version (PK), chunk_hashes (ordered SHA-256 list), chunk_offsets (start byte of each chunk; content-defined chunks vary in size, so a byte range needs them to find its chunks), size, created_at. Non-latest versions deleted after 30 days |
| Postgres `user_chunks` | user_id (shard key) + chunk_hash (PK), refcount (versions referencing it), size (from the S3 event), uploaded_at (set by the S3 event when its PUT lands; null until then), zero_since (when the row was created or refcount last reached 0; refreshed while 0 whenever `upload-urls` asks for it). A row is created when its hash is first asked for |
| S3 `chunks/{user_id}/{sha256}` | one content-defined chunk (~1 MB average); Intelligent-Tiering (S3 moves objects not read for 30/90 days to cheaper tiers); versioning on, old versions expire after 30 days |

## 6. High-Level Architecture
```mermaid
flowchart LR
  D[Client<br/>file watcher, content-defined chunker,<br/>local chunk index] --> GW[API Gateway<br/>auth, rate limit,<br/>shard from User Service]
  GW --> MS[Metadata Service<br/>upload-urls, put file,<br/>changes]
  GW -.-> US[User Service<br/>identity, shard_id]
  MS --> PG[(Sharded Postgres<br/>files, versions,<br/>chunks)]
  D -->|presigned PUT| S3[(S3 chunks)]
  S3 -.->|PUT events via SQS<br/>set uploaded_at| MS
  D -->|signed GET| CDN[CDN<br/>caches chunks by hash]
  CDN --> S3
  GW --> DL[Download Service<br/>streams whole files<br/>to browsers]
  DL --> S3
  MS -->|publish after commit| R[(Redis sharded pub/sub<br/>one channel per user)]
  R --> NS[Notification Service<br/>holds SSE connections,<br/>≤ 1 nudge per device per second]
  NS --> D
  CL[Cleanup jobs, daily<br/>expire versions, decrement refcounts,<br/>delete unreferenced chunks] --> PG
  CL --> S3
```

## 7. How Each Functional Requirement Works
**FR1 Upload** (`POST /chunks/upload-urls`, `PUT` chunks, `PUT /files/{path}`)
1. The client splits the file with **content-defined chunking** (a rolling hash cuts where the fingerprint matches a mask): average ~1 MB, min 256 KB, max 8 MB. Each chunk is hashed with SHA-256. An insert or edit only changes nearby chunks; later bytes keep the same hashes, so devices already holding them skip the transfer.
2. `POST /chunks/upload-urls`: the Metadata Service routes by the `shard_id` the gateway got from the User Service and inserts a `user_chunks` row (`refcount = 0`, `zero_since` = now) for each hash it hasn't seen; rows already there with `refcount = 0` get `zero_since` reset to now, so a client that keeps resuming keeps its chunks out of cleanup. A chunk is **missing** unless the user already references it (`refcount > 0`) or its `uploaded_at` is set (an interrupted upload). Each missing chunk gets a presigned PUT bound to its SHA-256, so S3 rejects other bytes. An S3 event notification (via SQS) on each PUT sets that chunk's `uploaded_at`, so this call reads the database instead of HEADing S3: for a 50 GB file, ~50k HEADs saved on every resume.
3. The client PUTs up to 4 chunks at a time straight to S3, retrying a failed chunk with backoff. After a crash or network loss it calls `POST /chunks/upload-urls` again and sends only what's still missing.
4. `PUT /files/{path}`, in one shard transaction: lock the `files` row and check `latest_version = base_version` (else 409); take each new chunk's `user_chunks` row lock; a chunk with `refcount = 0` needs `uploaded_at` set, and only one still null (its S3 event not yet arrived, usually the last few) is HEADed in S3 (gone → 400 `missing_chunks`); insert the `file_versions` row, with `chunk_offsets` summed from the chunks' `user_chunks.size`; set `latest_version`; add 1 to each distinct chunk's `refcount`; take `seq` by incrementing `change_counters.next_seq` and set the file's `last_seq` and `last_device_id`. The commit is acknowledged once the synchronous replica has it; then the Metadata Service publishes "changed" to Redis (FR3).

**FR2 Download** (`GET /files/{id}/versions/{version}/chunks`)
1. The Metadata Service reads the version's chunk list from a replica of the caller's shard, or from the primary if the replica doesn't have that version yet (404 if the file isn't theirs), and returns it with CDN signed URLs. Replicas take this read load off the primary; that downloads also keep working while the primary fails over is a side benefit, since availability isn't a priority.
2. The client skips chunks it already has (its local chunk index), fetches the rest 4 at a time through the CDN (a miss reads S3), verifies each SHA-256, writes them to a temp file, and renames it into place.
3. Browsers call `GET /files/{id}/content`: the Download Service does steps 1–2 on the server and streams the bytes in order. With a `Range` header it binary-searches `chunk_offsets`, fetches only the chunks covering the range, trims the first and last, and returns 206, so seeking in a 50 GB video reads a few MB, not the file.

**FR3 Sync**

Each desktop client keeps a local database: its changes cursor, the version of each file it last synced, and the hashes of chunks it holds.

```mermaid
sequenceDiagram
  participant A as Device A
  participant MS as Metadata Service
  participant R as Redis pub/sub
  participant NS as Notification Service
  participant B as Device B
  A->>A: watcher sees edit, waits 2 s for writes to settle
  A->>MS: FR1 upload, PUT /files/{path} (base_version = last synced)
  MS-->>A: version, seq
  MS->>R: after commit, publish "changed" on user:{user_id}
  R->>NS: deliver to the subscribed instance
  NS->>B: SSE {changed: true}, ≤ 1 per second
  B->>MS: GET /changes?cursor
  MS-->>B: files changed after cursor, in seq order
  B->>B: download missing chunks (FR2), rename into place, advance cursor
```

1. **Local changes:** the watcher waits until a file stops changing for 2 s, then uploads it (FR1) with `base_version` set to the last synced version. On 409, the client renames its copy to `name (conflicted copy, Device, date)`, uploads it as a new file, and downloads the server's version. A local delete calls `DELETE` with the last synced version; on 409 another device edited the file, so the client downloads the newer version back. A local rename or move (from the OS's rename event, or a deleted and a new path with the same hashes) calls `PATCH`; on 409 the target path is taken, so it moves to a conflicted-copy name instead. A delete or move is one shard transaction like FR1 step 4, without the chunk work: lock the `files` row, check, set `deleted_at` or `path`, take `seq`, set `last_seq` and `last_device_id`, then publish the nudge.
2. **Remote changes:** the client keeps an SSE connection (`GET /changes/notifications`) to any Notification Service instance, which subscribes to the Redis channel `user:{user_id}`. After each commit the Metadata Service publishes "changed" on that channel; the Notification Service forwards at most one nudge per device per second, plus one at the end of the second if more arrived, so a burst never ends without a final nudge. On a nudge, the client calls `GET /changes` and applies each page's entries in `seq` order. Each entry is a file's current state, so a file changed many times since the cursor appears once and intermediate versions are never downloaded. An entry whose `device_id` is its own only updates the recorded version; otherwise: deleted → move the local file to the OS trash; else, if the version is newer than the local copy, fetch its chunk list (FR2) and download the missing chunks, and if the path differs, rename. If the target path is held by another file that this page moves or deletes, that file is first renamed to a temporary name. A file edited locally since its last sync is handled as a conflict (step 1). The cursor advances to the end of the page only after the whole page is applied; a crash midway re-applies the page, which is harmless because applying a file's state twice changes nothing. Order still matters: files share one path namespace, and a single cursor stays valid only if no earlier entry is left unapplied.
3. **Reconnect:** a client always calls `GET /changes` when it connects, so a missed nudge costs nothing. A new device starts at `cursor=0`, which returns every file (deleted ones as tombstones it can skip), so no separate listing API is needed. The server returns 410 only if the cursor is below `change_counters.purged_through_seq`, meaning cleanup purged a tombstone the device never saw; a device whose user deleted nothing since its cursor never gets one, however old the cursor is. On 410 the client re-reads from `cursor=0` and reconciles each file against its local database's last synced version: synced before but missing on the server → deleted there, move to the OS trash; no sync record → created locally, upload; on both sides → download if the server's version is newer, upload with the recorded `base_version` if the local hash changed (409 if both changed → conflicted copy, step 1).

## 8. Deep Dive

### Component tech choices
- **Metadata: sharded Postgres (by user_id), not DynamoDB or Cassandra.** A commit updates the file, its version, chunk refcounts and the change counter atomically. With all of a user's rows on one shard, that is one local transaction; DynamoDB transactions cap at 100 items (one 50 GB file touches ~50k chunks), and Cassandra has no multi-row transactions. `shard_id` comes from the User Service, not a local directory table.
- **File content: S3 by content-defined chunk, not whole files, fixed-size blocks, or our own storage.** (Against whole files, see the next section.) Chunks give resumable uploads and delta sync that survives inserts (fixed 1 MB blocks would rewrite every later block after a mid-file insert). Average ~1 MB keeps metadata lists manageable (~50k hashes for 50 GB) while still transferring little on a small edit. Our own storage system would cost less at exabytes, but it takes years to build; revisit at 5×.
- **Chunk uploads: presigned S3 PUTs, not a proxy (block server).** A proxy would carry the ~14 GB/s peak upload twice, in from clients and out to S3 (~28 GB/s, ~280 GB/s at 10×), while presigned URLs keep our servers off the data path; the URLs come in one batched `POST /chunks/upload-urls`, so small chunks add no round trips, and S3 checks each chunk's SHA-256. A proxy pays off only once the server must see the bytes: cross-user dedup (proof the client has the content), packing small chunks into larger objects, or our own storage at 5×.
- **Chunk downloads: CDN, not S3 directly.** Chunks never change, so they cache forever, and CDN egress costs less than S3's at this volume.
- **Nudges: published from the commit path, not CDC to Kafka.** A crash between commit and publish loses one nudge, and the push channel is lossy anyway: that change waits for the device's next nudge or reconnect. CDC, Kafka and a Notifier would close a milliseconds-wide window at the cost of three components.
- **Change feed: the `files` rows ordered by `last_seq`, not a separate change log.** Devices need each file's current state, not its history: a file changed ten times since a cursor comes back once, and a new device reads the same feed from 0 instead of a separate listing. Deletes stay visible as 30-day tombstones. A change log would add a table, an insert per commit and day partitions, and clients would have to collapse repeated entries.
- **Device nudges: SSE plus Redis sharded pub/sub, not polling or WebSockets.** 100M devices polling every 30 s would be ~3M requests/s and still 30 s late. Traffic is one-way, so WebSockets add nothing.

### Chunk-level metadata vs one object per file version
Tracking chunks (`file_versions.chunk_hashes`, `user_chunks`) instead of storing each version as one S3 object is the design's biggest structural choice.

| | Chunks (chosen) | One object per version |
|---|---|---|
| **Small edit to a 1 GB file** | Sends ~1 MB (the changed chunks); other devices download the same | Sends 1 GB, and every other device downloads 1 GB: ranged GETs don't help, since nothing says which byte ranges changed, and an insert shifts every later byte |
| **Version history storage** | Versions share unchanged chunks: 10 small edits to a 1 GB file store ~1 GB + 10 MB | Each version is a full copy: ~11 GB |
| **Copies, moves, re-uploads** | Chunks already held are skipped on upload and download | Full transfer, full extra copy |
| **Resuming a 50 GB upload** | Ask which chunks are missing; no server-side session | S3 multipart upload works, but needs an upload ID per file and aborting abandoned uploads |
| **Parallel and resumable transfer, integrity** | 4 chunks at a time, each verified by SHA-256 and retried alone | Roughly a tie: multipart parts upload in parallel, ranged GETs download in parallel and resume, and S3 can keep a checksum per part |
| **Metadata size** | ~1T `user_chunks` rows plus a hash list per version: ~200 TB, roughly a third of the ~0.7 PB metadata (estimate) | One object key per version |
| **Complexity** | Client chunker and local chunk index; refcounts and a GC with safety windows (Durability); a 50 GB commit locks ~50k chunk rows | Delete a version's object when it expires |
| **Browser download** | The Download Service assembles chunks; Range needs `chunk_offsets` | Redirect to one signed URL; S3 serves Range itself |
| **S3 requests** | ~2 PUTs for a 2 MB average file | 1 PUT per file |

**Why chunks win here:** the product is sync, and its traffic is mostly repeated edits to files other devices already hold, so delta transfer and shared versions pay for the extra metadata and GC. **When whole files would win:** small, write-once files such as camera uploads, where chunking saves nothing. The design falls back to that case by itself: a file under ~1 MB is usually one chunk, so it costs one object and one hash, the same as a whole file.

### Durability (no committed version lost)
- **Chunks:** S3 stores each object across 3+ AZs (11 nines). A commit checks every new chunk exists before it lands (FR1 step 4).
- **Metadata:** each shard has a synchronous replica in another AZ (RPO 0) and continuous WAL archiving (the database's change log) to S3 for point-in-time restore.
- **The invariant is reachability from committed versions, not existence in S3.** A chunk's `refcount` counts the committed `file_versions` rows that list it. It goes up in the commit transaction (FR1 step 4) and down in the transaction that deletes a version: the daily cleanup deletes versions superseded more than 30 days ago (and the tombstones of files deleted more than 30 days ago, with their versions, raising `change_counters.purged_through_seq` to each purged tombstone's `last_seq`), and in the same shard transaction subtracts 1 from each distinct chunk the version lists, setting `zero_since` when one reaches 0. A superseded version stays restorable for those 30 days, so its chunks keep their references until it expires. Both updates are local transactions on the user's shard, so each happens exactly once: no queue of decrement messages to deduplicate, which refcounts shared across users (and so across shards) would need.
- **Our own deletes are the main risk.** The daily cleanup deletes a chunk only if, holding its `user_chunks` row lock, `refcount = 0`, `zero_since` is over 7 days old, and a HEAD shows its S3 object unwritten for 7 days; it drops the row with the object, so `uploaded_at` never vouches for a deleted chunk. A commit needs the same lock (FR1 step 4), so a chunk can't be deleted while a commit is adding a reference to it. S3 versioning keeps deleted objects another 30 days as an undo.
- **How we find out:** an audit job samples 1M random versions daily and HEADs their chunks, and recomputes every refcount for 10k sampled users from their versions; a missing chunk or a mismatched count pages.

### Correctness (no lost edits, no partial files)
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Two devices edit the same file** before syncing. | Optimistic concurrency on `base_version`: the second commit gets 409 and becomes a conflicted copy. | Last writer wins: silently loses an edit. File locks: offline devices can't take them. |
| **One device deletes a file another just edited.** | `DELETE` carries `base_version`: it gets 409, and the deleting device downloads the edited version back. A move carries no version, since it doesn't touch content. | Delete always wins: the edit is lost (it would survive only in the 30-day version history). |
| **Upload interrupted** (crash, network loss). | Nothing is visible until the commit; chunks already in S3 (`uploaded_at` set) aren't resent (FR1 steps 2–3). | Server-side upload sessions: `user_chunks` already records which chunks landed, so a session adds a lifecycle to manage and nothing else. |
| **A slow client** commits days later, after cleanup removed chunks it uploaded. | Each `upload-urls` call resets `zero_since` for the chunks it asks about, so a resuming client keeps them. Past that, the commit re-checks every `refcount = 0` chunk under the row lock cleanup also takes; a deleted one gets 400 `missing_chunks`, and the client re-uploads only those. The worst case is a re-upload, never a broken version. | An upload-session state machine (created, uploading, committing, committed, aborted, expired) with heartbeats: needed when bytes are staged and promoted at commit, but here each chunk is an ordinary S3 object and the commit checks it itself. |
| **A device misses changes or gets them out of order.** | `/changes` (the `files` rows ordered by `last_seq`) is the source of truth; a nudge only says "check", and clients apply entries in `seq` order from their cursor. | Putting the change in the nudge: the push channel is lossy, so edits would be dropped. |
| **Gaps in `seq`:** a reader sees `seq` 105 before 104 commits. | `seq` comes from a row lock on `change_counters.next_seq` inside the commit, so a user's commits get `seq` in commit order. | A database sequence: values can commit out of order, so a device could skip 104 for good. |
| **A device opens a half-downloaded file.** | Chunks go to a temp file, are verified by hash, then renamed into place in one step. | Write in place: a crash leaves a corrupt file. |

### Low cost (storage under half of S3 Standard)
Storage is ~2 EB (500M users × 4 GB), ~$40M/month at S3 Standard prices.
- **Tiering:** Intelligent-Tiering moves chunks not read in 30 days to about half the price and in 90 days to under a fifth, with no retrieval delay. If ~70% of bytes go cold (assumed: most files are rarely read after their first weeks), the blended cost is ~40% of Standard. Chunks are ≥ 256 KB, so they all qualify for tiering (S3's floor is 128 KB).
- **Delta transfers:** only changed chunks are sent, and clients skip chunks they already hold; content-defined cuts keep hashes stable across inserts.
- **Dedup within a user:** chunks are named by `user_id` and hash, so copies and re-uploads cost nothing.
- **Not chosen: dedup across users** (one object per hash for everyone). It saves storage on popular files, but anyone who knows a chunk's hash could claim its content without the bytes unless every upload is staged and copied, and deleting chunks would need refcounts across shards.

### Performance
- **Uploading through our servers** would bottleneck them at ~14 GB/s peak ingress (400 TB/day): clients PUT straight to S3 with presigned URLs.
- **Re-sending the whole file on every edit** would make a small change to a 1 GB file take minutes: content-defined ~1 MB chunks, only changed ones sent (fixed-size blocks would also rewrite every later block after a mid-file insert).
- **HEADing every chunk in S3** on resume and commit would cost ~50k HEADs for a 50 GB file (~10 s, since one user's keys share a prefix) and hold the file's row lock meanwhile: S3 events set `uploaded_at`, and only chunks whose event hasn't arrived are HEADed.
- **Polling for changes** misses the 10 s sync target: a push nudge, then `GET /changes` (publish to the device adds well under a second).

### Scalability (10× traffic, 5× data)
Stateless services scale out; Redis carries one publish per commit, ~70k/s at 10×. S3 keys start with user_id and hash, so they spread over S3's partitions (~3,500 PUT and 5,500 GET/s each). What needs work:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Metadata size:** ~0.7 PB now (1T files, ~1.2T versions, ~1T chunk rows), ~3.5 PB at 5×. | ~350 shards at 2 TB each now, ~1,750 at 5×; users move between shards one at a time via the User Service's `shard_id`, not hash(user_id) mod N, which would move nearly everyone when N changes. | One distributed SQL database (Spanner-like): no resharding, but cross-region commit latency and a much higher cost per row. |
| **One busy user** (a sync burst of 100k files). | All of a user's commits take the `change_counters.next_seq` lock, ~5 ms each; batching 100 files per commit (`POST /files:batch`) makes 100k files ~5 s of commits. | A sequence per file: `/changes` would need a merge across files. |
| **Persistent connections:** ~100M now, ~1B at 10×. | ~100k SSE connections per Notification Service instance (~10k instances at 10×). Redis sharded pub/sub holds ~1B channel subscriptions (~100 GB). On a Redis shard failover, Notification Service tells its devices to call `GET /changes`. | Route each user to a fixed instance by hash: no Redis hop, but scaling out moves connections and needs a membership service. |
| **Nudge bursts:** a 100k-file upload. | The Notification Service coalesces to ≤ 1 nudge per device per second, and a batch commit publishes once for its 100 files; devices page `/changes` 1,000 entries at a time. | One nudge per commit: 100k pushes to each device. |
| **Egress:** ~1 PB/day now (500M downloads × 2 MB), 10 PB/day at 10×. | CDN at negotiated rates, plus delta transfers. | — |
