# Dropbox Design Doc

A file hosting service: users store files in the cloud, share them, and have them synced across their devices.

## 1. Functional Requirements
- **FR1** A user uploads a file from any device (desktop, mobile, web), up to 50 GB.
- **FR2** A user downloads a file from any device.
- **FR3** A user shares a file with other users (view access) and lists the files shared with them.
- **FR4** A user's desktop devices sync automatically: a change on one device appears on the others.
- **Assumption:** shared files are listed and downloaded on demand by recipients, not synced to their devices.
- **Out of scope:** shared folders and edit access, public links, teams, real-time co-editing, search, previews, version-history UI, quotas and billing, LAN sync, background sync on mobile.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Commit (FR1, FR4 uploads): CP, strong per user.** A commit is one transaction on the user's database shard that checks the version it was based on; if that shard's primary is unreachable, the commit fails and the client retries later from its local copy. **Download (FR2): strong.** Blocks are immutable and named by hash, and metadata is read from the shard primary. **Sharing (FR3):** grants, revocations and access checks are strong on the owner's shard; the shared-with-me list is **eventual** (seconds). **Sync (FR4): eventual across devices**, but every device applies changes in commit order. |
| **Performance** | Metadata API p99 < 200 ms (commit p99 < 300 ms for files ≤ 100 MB). **Sync:** a change reaches other online desktop devices (they start downloading) within 10 s at p99. **Transfers:** saturate the client's bandwidth, and send only changed blocks. |

**Picked**
| Requirement | Target |
|---|---|
| **Durability** | A committed file version is never lost: S3's 11 nines for blocks, metadata RPO 0 (no committed write lost), and no block deleted while any version references it. |
| **Correctness** | Sync never silently loses an edit (concurrent edits become a conflicted copy), no device ever sees a half-written file, and every device converges to the server's state. |
| **Low cost** | Storage dominates (~2 EB): blended storage cost under half of S3 Standard. |

**Not prioritized:**
- **Availability:** the desktop client works offline from its local copy and retries; a managed multi-AZ database and S3 (99.9%+) are enough.
- **Fault tolerance:** covered under Correctness (atomic commits, resumable uploads).
- **Security:** standard: TLS, encryption at rest, an access check on every metadata call, and upload/download URLs scoped to one block for minutes.
- **Audit:** enterprise audit logs are out of scope (no regulatory need).
- **Fairness:** per-user rate limits at the gateway.

## 3. Constraints
- **Traffic:**
  - 500M users, 100M DAU; ~100M desktop devices connected at peak.
  - Commits (writes): 200M/day, ~2.3k/s average, ~7k/s peak.
  - File downloads: 500M/day, ~6k/s average, ~18k/s peak. Other metadata reads (listings, changes): 2B/day, ~23k/s average, ~70k/s peak.
- **Data:**
  - ~2,000 files and ~4 GB per user (average file ~2 MB); files up to 50 GB.
  - Deleted files and old versions are kept 30 days; current files until the user deletes them.
- **Growth:** 10× peak traffic and connected devices, 5× stored data (5 years), without a redesign.
- **Fixed limits:** runs on AWS with S3 for file content; clients for Windows, macOS, Linux, iOS, Android and web.

## 4. API
- **FR1** `POST /files/upload-check {path, size, block_hashes, base_version} -> {missing:[{block_hash, upload_url // presigned S3 PUT, 15 min, only accepts bytes with that SHA-256}]}`
- **FR1** `PUT <upload_url>` (straight to S3): one 4 MB block.
- **FR1** `POST /files/commit {path, block_hashes, size, base_version // null for a new file, device_id} -> {file_id, version, seq}`
  - 409 `{latest_version}` if `base_version` isn't the latest; 400 `{missing_blocks}` if a block isn't in S3. A commit takes up to 100 files in one call (one transaction), for sync bursts.
- **FR2** `GET /files/{file_id}/blocks?version&from_block=0 -> {size, blocks:[{block_hash, download_url // CDN signed URL, 5 min}], next_from_block}`
  - 1,000 blocks per page (a 50 GB file has 12.5k). A block offset is a stable cursor here, because a version's block list never changes.
- **FR2** `GET /files/{file_id}/download?version -> file bytes`: for browsers, which can't assemble blocks.
- **FR3** `POST /files/{file_id}/shares {grantee_email} -> {grantee_user_id}`; `DELETE /files/{file_id}/shares/{grantee_user_id}`
- **FR3** `GET /shared-with-me?cursor -> {items:[{file_id, file_name, owner_name, shared_at}], next_cursor}`
- **FR4** `GET /changes?cursor -> {entries:[{seq, file_id, path, op: put|delete|move, version, block_hashes, device_id}], cursor, has_more}`: up to 1,000 entries; 410 if the cursor is older than 30 days.
- **FR4** `GET /files?cursor -> {entries, next_cursor, journal_cursor // where /changes continues after the listing}`: full listing for a new device or after a 410.
- **FR4** `GET /notifications -> text/event-stream` of `{changed: true}` events.
- Cursors, not page numbers: new rows arrive during paging, and a cursor (`shared_at` + `file_id`, or a journal `seq`) seeks in the index. Signed bearer token on every call. `file_id` embeds the owner's user_id, so any request routes to the owner's shard; a caller who is neither owner nor grantee gets 404.

## 5. Database Schema
| Store / table | Fields |
|---|---|
| Postgres `user_directory` (unsharded, cached) | user_id (PK), email (unique index), shard_id |
| Postgres `users` | user_id (PK, shard key), next_seq (the user's journal counter), name |
| Postgres `files` | user_id (shard key) + file_id (PK), path (unique per user), latest_version, size, deleted_at, updated_at |
| Postgres `file_versions` | user_id (shard key) + file_id + version (PK), block_hashes (ordered SHA-256 list), size, device_id, created_at. Non-latest versions deleted after 30 days |
| Postgres `journal` | user_id (shard key) + seq (PK), file_id, version, op, path, device_id, created_at. Partitioned by day, so old days are dropped whole; kept 30 days |
| Postgres `user_blocks` | user_id (shard key) + block_hash (PK), refcount (versions referencing it), size, zero_since |
| Postgres `shares` | owner_user_id (shard key) + file_id + grantee_user_id (PK), created_at |
| Postgres `shared_with_me` | grantee_user_id (shard key) + shared_at + file_id (PK), owner_user_id, file_name. A copy on the grantee's shard |
| Kafka `journal_events`, `share_events` | `journal` and `shares` row changes via change data capture (CDC: streaming committed rows from the database log); user_id (partition key) |
| S3 `blocks/{user_id}/{sha256}` | one 4 MB block (a file's last block is smaller); Intelligent-Tiering (S3 moves objects not read for 30/90 days to cheaper tiers); versioning on, old versions expire after 30 days |

## 6. High-Level Architecture
```mermaid
flowchart LR
  D[Client<br/>file watcher, chunker,<br/>local block index] --> GW[API Gateway<br/>auth, rate limit]
  GW --> MS[Metadata Service<br/>upload-check, commit,<br/>changes, shares]
  MS --> UD[(user_directory<br/>user to shard)]
  MS --> PG[(Sharded Postgres<br/>files, versions, journal,<br/>blocks, shares)]
  D -->|presigned PUT| S3[(S3 blocks)]
  D -->|signed GET| CDN[CDN<br/>caches blocks by hash]
  CDN --> S3
  GW --> DL[Download Service<br/>streams whole files<br/>to browsers]
  DL --> S3
  PG -->|CDC| K[(Kafka<br/>journal_events, share_events)]
  K --> NT[Notifier<br/>≤ 1 nudge per user per second]
  NT --> R[(Redis sharded pub/sub<br/>one channel per user)]
  R --> NS[Notification Service<br/>holds SSE connections]
  NS --> D
  K --> SI[Share Indexer<br/>writes shared_with_me]
  SI --> PG
  CL[Cleanup jobs, daily<br/>expire versions,<br/>delete unreferenced blocks] --> PG
  CL --> S3
```

## 7. How Each Functional Requirement Works
**FR1 Upload** (`POST /files/upload-check`, `PUT` blocks, `POST /files/commit`)
1. The client splits the file into 4 MB blocks and hashes each with SHA-256.
2. `upload-check`: the Metadata Service finds the user's shard in the cached `user_directory`. A block is **missing** unless the user already references it (`refcount > 0`) or its S3 object was written in the last 24 h (an interrupted upload; checked with parallel S3 HEADs). Each missing block gets a presigned PUT bound to its SHA-256, so S3 rejects other bytes.
3. The client PUTs up to 4 blocks at a time straight to S3, retrying a failed block with backoff. After a crash or network loss it calls `upload-check` again and sends only what's still missing.
4. `commit`, in one shard transaction: lock the `files` row and check `latest_version = base_version` (else 409); take each new block's `user_blocks` row lock, and HEAD in S3 any block with `refcount = 0` (gone → 400 `missing_blocks`); insert the `file_versions` row; set `latest_version`; add 1 to each block's `refcount`; take `seq` by incrementing `users.next_seq`; insert the `journal` row. The commit is acknowledged once the synchronous replica has it.

**FR2 Download** (`GET /files/{id}/blocks`)
1. The Metadata Service routes by the owner in `file_id`, checks the caller is the owner or has a `shares` row, and returns the block list with CDN signed URLs.
2. The client skips blocks it already has (its local block index), fetches the rest 4 at a time through the CDN (a miss reads S3), verifies each SHA-256, writes them to a temp file, and renames it into place.
3. Browsers call `/download`: the Download Service does steps 1–2 on the server and streams the bytes in order.

**FR3 Share** (`POST /files/{id}/shares`, `GET /shared-with-me`)
1. The Metadata Service resolves `grantee_email` to a user_id in `user_directory` and inserts a `shares` row on the owner's shard.
2. CDC puts the row on `share_events`; the Share Indexer upserts `shared_with_me` on the grantee's shard within seconds. Revocations delete it the same way, and the indexer also updates `file_name` when the owner renames a shared file (from `journal_events`).
3. `GET /shared-with-me` reads the grantee's shard, newest `shared_at` first.
4. Access checks always read the owner's `shares` (FR2 step 1), so a revocation stops new URLs at once; URLs already issued expire within 5 min.

**FR4 Sync**

Each desktop client keeps a local database: its journal cursor, the version of each file it last synced, and the hashes of blocks it holds.

```mermaid
sequenceDiagram
  participant A as Device A
  participant MS as Metadata Service
  participant K as Kafka + Notifier
  participant NS as Notification Service
  participant B as Device B
  A->>A: watcher sees edit, waits 2 s for writes to settle
  A->>MS: FR1 upload, commit(base_version = last synced)
  MS-->>A: version, seq
  MS->>K: journal row via CDC
  K->>NS: publish "changed" on user's Redis channel
  NS->>B: SSE {changed: true}
  B->>MS: GET /changes?cursor
  MS-->>B: entries after cursor, in seq order
  B->>B: download missing blocks (FR2), rename into place, advance cursor
```

1. **Local changes:** the watcher waits until a file stops changing for 2 s, then uploads it (FR1) with `base_version` set to the last synced version. On 409, the client renames its copy to `name (conflicted copy, Device, date)`, uploads it as a new file, and downloads the server's version.
2. **Remote changes:** the client keeps an SSE connection to any Notification Service instance, which subscribes to the Redis channel `user:{user_id}`. The Notifier reads `journal_events` and publishes at most one "changed" per user per second. On a nudge, the client calls `/changes` and applies entries in `seq` order, only recording the new version for its own `device_id`: put → download the version's missing blocks; delete → move the local file to the OS trash; move → rename. A file edited locally since its last sync is handled as a conflict (step 1). The cursor advances only after an entry is applied.
3. **Reconnect:** a client always calls `/changes` when it connects, so a missed nudge costs nothing. A cursor older than 30 days gets 410: the client lists all files (`GET /files`) and reconciles by hash.

## 8. Deep Dive

### Component tech choices
- **Metadata: sharded Postgres (by user_id), not DynamoDB or Cassandra.** A commit updates the file, its version, block refcounts and the journal counter atomically. With all of a user's rows on one shard, that is one local transaction; DynamoDB transactions cap at 100 items (one 50 GB file touches 12.5k blocks), and Cassandra has no multi-row transactions.
- **File content: S3 by block, not whole files or our own storage.** Blocks give resumable uploads and delta sync. Our own storage system would cost less at exabytes, but it takes years to build; revisit at 5×.
- **Block downloads: CDN, not S3 directly.** Blocks never change, so they cache forever, and CDN egress costs less than S3's at this volume.
- **Change feed: CDC to Kafka, not publishing from the commit path.** A crash between commit and publish would lose the event; CDC reads committed rows from the database log.
- **Device nudges: SSE plus Redis sharded pub/sub, not polling or WebSockets.** 100M devices polling every 30 s would be ~3M requests/s and still 30 s late. Traffic is one-way, so WebSockets add nothing.

### Durability (no committed version lost)
- **Blocks:** S3 stores each object across 3+ AZs (11 nines). A commit checks every new block exists before it lands (FR1 step 4).
- **Metadata:** each shard has a synchronous replica in another AZ (RPO 0) and continuous WAL archiving (the database's change log) to S3 for point-in-time restore.
- **Our own deletes are the main risk.** The daily cleanup deletes a block only if, holding its `user_blocks` row lock, `refcount = 0`, `zero_since` is over 7 days old, and a HEAD shows its S3 object unwritten for 7 days. A commit needs the same lock (FR1 step 4), so a block can't be deleted while a commit is adding a reference to it. S3 versioning keeps deleted objects another 30 days as an undo.
- **How we find out:** an audit job samples 1M random versions daily and HEADs their blocks; it pages if any is missing.

### Correctness (no lost edits, no partial files)
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Two devices edit the same file** before syncing. | Optimistic concurrency on `base_version`: the second commit gets 409 and becomes a conflicted copy. | Last writer wins: silently loses an edit. File locks: offline devices can't take them. |
| **Upload interrupted** (crash, network loss). | Nothing is visible until the commit; blocks already in S3 aren't resent (FR1 steps 2–3). | Server-side upload sessions: the blocks in S3 already are the state. |
| **A device misses changes or gets them out of order.** | The journal is the source of truth; a nudge only says "check", and clients apply entries in `seq` order from their cursor. | Putting the change in the nudge: the push channel is lossy, so edits would be dropped. |
| **Journal gaps:** a reader sees `seq` 105 before 104 commits. | `seq` comes from a row lock on `users.next_seq` inside the commit, so a user's commits get `seq` in commit order. | A database sequence: values can commit out of order, so a device could skip 104 for good. |
| **A device opens a half-downloaded file.** | Blocks go to a temp file, are verified by hash, then renamed into place in one step. | Write in place: a crash leaves a corrupt file. |

### Low cost (storage under half of S3 Standard)
Storage is ~2 EB (500M users × 4 GB), ~$40M/month at S3 Standard prices.
- **Tiering:** Intelligent-Tiering moves blocks not read in 30 days to about half the price and in 90 days to under a fifth, with no retrieval delay. If ~70% of bytes go cold (assumed: most files are rarely read after their first weeks), the blended cost is ~40% of Standard. Blocks under 128 KB aren't tiered; they are a small share of bytes.
- **Delta transfers:** only changed blocks are sent, and clients skip blocks they already hold.
- **Dedup within a user:** blocks are named by `user_id` and hash, so copies and re-uploads cost nothing.
- **Not chosen: dedup across users** (one object per hash for everyone). It saves storage on popular files, but anyone who knows a block's hash could claim its content without the bytes unless every upload is staged and copied, and deleting blocks would need refcounts across shards.

### Performance
- **Uploading through our servers** would bottleneck them at ~14 GB/s peak ingress (400 TB/day): clients PUT straight to S3 with presigned URLs.
- **Re-sending the whole file on every edit** would make a small change to a 1 GB file take minutes: 4 MB blocks, only changed ones sent.
- **Polling for changes** misses the 10 s sync target: a push nudge, then `/changes` (CDC to Kafka to the device adds ~1–2 s).

### Scalability (10× traffic, 5× data)
Stateless services scale out; Kafka carries only ~70k events/s at 10×. S3 keys start with user_id and hash, so they spread over S3's partitions (~3,500 PUT and 5,500 GET/s each). What needs work:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Metadata size:** ~0.7 PB now (1T files, ~1.2T versions, ~1T block rows), ~3.5 PB at 5×. | ~350 shards at 2 TB each now, ~1,750 at 5×; users move between shards one at a time through `user_directory`, not hash(user_id) mod N, which would move nearly everyone when N changes. | One distributed SQL database (Spanner-like): no resharding, but cross-region commit latency and a much higher cost per row. |
| **One busy user** (a sync burst of 100k files). | All of a user's commits take the `users.next_seq` lock, ~5 ms each; batching 100 files per commit makes 100k files ~5 s of commits. | A sequence per file: `/changes` would need a merge across files. |
| **Persistent connections:** ~100M now, ~1B at 10×. | ~100k SSE connections per Notification Service instance (~10k instances at 10×). Redis sharded pub/sub holds ~1B channel subscriptions (~100 GB). On a Redis shard failover, Notification Service tells its devices to call `/changes`. | Route each user to a fixed instance by hash: no Redis hop, but scaling out moves connections and needs a membership service. |
| **Nudge bursts:** a 100k-file upload. | The Notifier coalesces to ≤ 1 nudge per user per second; devices page `/changes` 1,000 entries at a time. | One nudge per commit: 100k pushes to each device. |
| **Hot file:** one file shared with 1M people. | The CDN serves its blocks after the first fetch; access checks read one `shares` row by primary key on the owner's shard. | Read S3 directly: one object tops out near 5,500 GET/s. |
| **Egress:** ~1 PB/day now (500M downloads × 2 MB), 10 PB/day at 10×. | CDN at negotiated rates, plus delta transfers. | — |
