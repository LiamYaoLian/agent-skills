# Dropbox Design Doc

## 1. Functional Requirements
- **FR1** A user **uploads** a file from a desktop or mobile app, up to **50 GB**.
- **FR2** A user **downloads** a file from any device.
- **FR3** A user's desktop devices **sync automatically**: a change on one device appears on the others.
- **Out of scope:** a web (browser) client, sharing files and folders, public links, teams, real-time co-editing, search, previews, version-history UI, quotas and billing, LAN sync, background sync on mobile.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Commit (FR1, FR3 writes): CP.** If the user's shard primary is unreachable, the commit fails and the client retries later; a stale replica never accepts a write. **Download metadata (FR2): AP**, read from replicas (a committed version never changes). **Sync to other devices (FR3): eventual.** |
| **Performance** | Commit (after the chunks are uploaded): p99 **< 300 ms** for files up to 100 MB; larger files take longer, since a commit updates a row per chunk. All other API calls: p99 **< 200 ms**. Sync: other online desktop devices start downloading a change within **10 s** at p99. File transfers (not in the API numbers): use the client's full bandwidth and send only changed chunks. |

**Picked**
| Requirement | Target |
|---|---|
| **Durability** | **No committed version lost**: S3's 11 nines for chunks, RPO 0 for metadata, no chunk deleted while a version uses it. |
| **Correctness** | **No edit silently overwritten**: a commit with a stale `base_version` is rejected, and the user resolves the conflict. **Atomic commits**, so no half-written files; all devices converge. |
| **Low cost** | Storage (~2 EB) **under half the S3 Standard price**. |

**Not prioritized:** availability (clients work offline and retry; managed multi-AZ services are enough), fault tolerance (covered under Correctness), security (standard: TLS, encryption at rest, short-lived signed URLs), audit (no regulatory need), fairness (rate limits at the gateway).

## 3. Key Decisions
The rest of the doc shows how these work. Folded blocks hold edge cases and routine choices.

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | A small edit to a 1 GB file shouldn't move 1 GB. | Split files into **content-defined chunks** named by hash; send only new ones. | One object per version: re-sends the whole file. Fixed-size blocks: an insert changes every later block. | ~200 TB of chunk metadata (about a third of the total), plus #5 |
| 2 | 50 GB uploads get interrupted, and no one may see half a file. | Bytes go **straight to S3**; the file changes only in **one atomic metadata commit**. | Upload proxy: carries the ~14 GB/s peak (400 TB/day) twice, in and out. Upload sessions: more state for the same result. | Tracking which chunks reached S3 |
| 3 | Two devices edit the same file, maybe offline. | **Optimistic check on `base_version`**: a stale commit is rejected, and **the user resolves the conflict on that device**. | Last writer wins: loses an edit. File locks: offline devices can't take them. Uploading the rejected edit as a second file: clutters every device. | Until it's resolved, the rejected edit exists only on that device |
| 4 | 100M connected devices must see changes within 10 s and never miss one. | **Push a nudge, pull the data**: a nudge may be lost, but the feed it points to may not. The feed is each file's **current state, ordered by a per-user `seq`**. | Polling every 30 s: ~3M requests/s, and too slow. Changes inside the push: a lost push loses the change. A change log: an extra table of history that devices don't need. | One user's commits run one at a time |
| 5 | Versions share chunks, so deleting the wrong one destroys files. | **Refcounts updated in the commit transaction**; cleanup takes the same row lock and waits 7 days. | Refcounts updated by background messages: a lost or repeated one makes the count wrong. Deleting at once: races with commits. | Unused chunks are paid for a little longer |
| 6 | ~0.7 PB of metadata that must commit atomically. | **Shard Postgres by user**, so every commit stays on one shard. | DynamoDB: transactions cap at 100 items, and a 50 GB file touches ~50k chunks. Cassandra: no general multi-row transactions. Spanner-like: much higher cost per row. | Sharing between users, if added, would cross shards |

## 4. Constraints
Assumed numbers, with expected growth already included.

- **Traffic:**
  - 500M users, 100M DAU; **~100M desktop devices connected** at peak.
  - Commits (writes): 200M/day, ~2.3k/s average, ~7k/s peak.
  - File downloads: 500M/day, ~6k/s average, **~18k/s peak**. Other metadata reads (listings, changes): 2B/day, ~23k/s average, ~70k/s peak.
- **Data:**
  - **~2,000 files** and **~4 GB** per user (average file ~2 MB); files up to 50 GB.
  - Content-defined chunks average ~1 MB (min 256 KB, max 8 MB); a 50 GB file is **~50k chunks**.
  - The content of deleted files and old versions is kept 30 days; the record that a file was deleted is kept for good.
- **Fixed limits:** runs on AWS with S3 for file content; clients for Windows, macOS, Linux, iOS and Android.

## 5. API
**Upload and commit (FR1)**
- `POST /chunks/upload-urls {chunk_hashes} -> {missing:[{chunk_hash, upload_url // presigned S3 PUT}]}`
- `PUT <upload_url>`: one chunk, straight to S3.
- `PUT /files/{path} {chunk_hashes, size, base_version // null for a new file} -> {file_id, version, seq}`: the commit. **409 if `base_version` isn't the latest**; 400 `{missing_chunks}` if a chunk isn't in S3.

**Download (FR2)**
- `GET /files/{file_id}/versions/{version}/chunks?page=0 -> {size, chunk_count, chunk_hashes, cdn_base_url, cdn_signature // one for all the user's chunks}`

**Sync (FR3)**
- `GET /changes?cursor -> {entries:[{seq, file_id, path, version, deleted}], cursor, has_more}`: the **current state** of each file changed after the cursor, in `seq` order. `cursor=0` lists every file.
- `GET /changes/notifications -> text/event-stream` of `{changed: true}`: only a nudge to call `GET /changes`.

<details>
<summary>Delete, move, paging, and access rules</summary>

- **Delete:** `DELETE /files/{file_id}?base_version -> {seq}`. **409 if the file changed** since `base_version`.
- **Move or rename:** `PATCH /files/{file_id} {path} -> {seq}`. `version` stays the same, so it **never conflicts with an edit**; of two concurrent moves, **the last wins**. 409 if `path` is taken, 404 if the file was deleted.
- **Paging chunk lists:** **page numbers** (1,000 per page), since a version never changes and pages can be fetched in parallel.
- **Paging `/changes`:** **a cursor** (up to 1,000 entries), since a file that changes during paging moves to a higher `seq` and shows up again, **never skipped**.
- **Access:** signed bearer token on every call; another user's `file_id` gets **404**. Upload URLs last 15 min and accept **only bytes with that SHA-256**. A CDN signature covers **only that user's chunks** and lasts 5 min; a longer download asks for a new one.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| Postgres `change_counters` | user_id (PK, shard key), next_seq (number for the user's next change) |
| Postgres `files` | user_id (shard key) + file_id (PK), path (unique per user among live files), latest_version, size, last_seq (`seq` of its latest change; indexed with user_id for `/changes`), deleted_at (set on delete; the row is never removed, so every device can learn of it) |
| Postgres `file_versions` | user_id (shard key) + file_id + version (PK), chunk_hashes (ordered SHA-256 list), size, created_at |
| Postgres `user_chunks` | user_id (shard key) + chunk_hash (PK), refcount (committed versions that list it), uploaded_at (null until its upload lands), zero_since (when refcount last became 0, or an upload last asked for it) |
| S3 `chunks/{user_id}/{sha256}` | one chunk; Intelligent-Tiering; versioning on, deleted objects recoverable for 30 days |

## 7. High-Level Architecture
```mermaid
flowchart LR
  D[Client<br/>file watcher, chunker,<br/>local database] --> GW[API Gateway<br/>auth, rate limit]
  GW --> MS[Metadata Service<br/>upload URLs, commits,<br/>changes]
  MS -.-> US[User Service<br/>identity, shard_id]
  MS --> PG[(Sharded Postgres<br/>files, versions,<br/>chunks)]
  D -->|presigned PUT| S3[(S3 chunks)]
  S3 -.->|PUT events via SQS<br/>set uploaded_at| MS
  D -->|signed GET| CDN[CDN<br/>caches chunks by hash]
  CDN -->|cache miss| S3
  MS -->|publish after commit| R[(Redis sharded pub/sub<br/>one channel per user)]
  R --> NS[Notification Service<br/>holds SSE connections]
  NS --> D
  CL[Cleanup job, daily<br/>expires versions,<br/>deletes unused chunks] --> PG
  CL --> S3
```

## 8. How Each Functional Requirement Works
The Metadata Service calls the User Service for the user's `shard_id` and routes to that shard.

**FR1 Upload** (decisions 1, 2, 3)
1. **Chunk:** the client cuts the file where a **rolling hash of the content** says to, so an insert **changes only nearby chunks**, and hashes each chunk with SHA-256.
2. **Ask:** `POST /chunks/upload-urls` returns presigned URLs for **only the chunks the server doesn't have**.
3. **Upload:** the client PUTs 4 chunks at a time **straight to S3**. An S3 event (via SQS) sets each chunk's `uploaded_at`. After a crash, the client repeats step 2 and **sends only what's still missing**.
4. **Commit:** `PUT /files/{path}`, in **one shard transaction**:
   1. Bump `latest_version` **only where it equals `base_version`**; 0 rows updated → **409**.
   2. **Lock the `user_chunks` rows**, check that every chunk was uploaded, and **add 1 to each `refcount`**.
   3. Insert the `file_versions` row and, last, give the file the user's **next `seq`**.
5. **Nudge:** once the **synchronous replica** has the commit, respond and **publish "changed"** to Redis.

<details>
<summary>Edge cases: new files, late S3 events, abandoned uploads</summary>

- **Concurrent commits:** the version check is **a single conditional `UPDATE`**, which also locks the row; the second commit waits, then matches 0 rows → **409**.
- **New file:** an `INSERT`; a taken path → **409**.
- **Which chunks are missing:** those with **`refcount = 0` and no `uploaded_at`**. Step 2 creates a `user_chunks` row for each new hash.
- **Late S3 event:** if it hasn't arrived by the commit, the service **checks S3 directly** with a HEAD request (metadata only, no download).
- **Slow or abandoned upload:** each step 2 call resets `zero_since` on chunks with `refcount = 0`, which **keeps cleanup away for 7 days**. If a chunk was cleaned up anyway, the commit gets **400** and the client re-uploads only that chunk.

</details>

**FR2 Download**
1. **List:** the Metadata Service returns the version's chunk hashes and **one CDN signature**, which it computes itself without calling the CDN. It reads **a replica**, or the primary if that version hasn't replicated yet.
2. **Fetch:** the client **skips chunks it already has**, builds the URLs of the rest from their hashes, downloads them from the CDN 4 at a time, and verifies each SHA-256. The CDN **gets any chunk it hasn't cached from S3**.
3. **Replace:** it writes a **temp file, then renames it into place**, so no one opens a half-written file.

**FR3 Sync** (decisions 3, 4)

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

1. **Local change:** the client commits it with the **last synced version as `base_version`**. On 409, it sets the edit aside as a **local copy that doesn't sync**, downloads the server's version, and tells the user.
2. **Remote change:** on a nudge, the client reads `GET /changes` and makes each file match, **in `seq` order**: deleted → OS trash; newer version → download (FR2); different path → rename. The cursor advances **only after the whole page is applied**.
3. **Conflict:** the user compares the two and keeps the server's version (the local copy is dropped), **commits their own or a merged one as the next version**, or keeps both (the local copy is uploaded as a new file). `base_version` is the version they compared with, so **a newer change gets 409 again** instead of being overwritten.
4. **Reconnect:** the client always calls `GET /changes` first, so **a lost nudge only delays a change**.

<details>
<summary>Edge cases: deletes, moves, folder renames, long-offline devices</summary>

- **Delete vs. edit:** a delete that gets 409 lost to a newer edit: **the edit wins**, and the client downloads it back.
- **Move to a taken path:** 409, so the client **adds a number to the name**. Deletes and moves commit like FR1 step 4, without the chunk work.
- **Folder rename:** a folder is only a path prefix, so the client **moves each file in it**, several at a time (~10 s for 2,000 files). Other devices may briefly see it half moved; after a crash, the client moves the rest.
- **Path still held locally** by another file: that file gets **a temporary name** first.
- **Unsynced local edits** to a file that changed remotely: **a conflict** (step 3). If it was deleted remotely, the user drops the edit or **uploads it as a new file**.
- **Crash while applying a page:** applying it again is **harmless**. The device's own changes already match its local database, so they need no work.
- **Long-offline device:** delete records are never removed, so **a cursor never expires**. At ~300 B each, they add at most ~22 TB a year (~3% of metadata), even if all 200M commits a day created files that were later deleted.
- **New device:** it starts at `cursor=0` and **ignores deletes** of files it never had.

</details>

## 9. Deep Dive

### Component tech choices
Postgres, direct-to-S3 uploads and push-then-pull sync are decisions 2, 4 and 6. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: S3, CDN, Redis, SSE</summary>

- **File content: S3**, not our own storage. Our own would cost less at exabytes but **takes years to build**.
- **Downloads: CDN**, not S3 directly. At this volume, **egress costs less than half as much** (about $0.02 vs $0.05 per GB at US list prices), even on a cache miss, since S3 to CloudFront is free. Few chunks are cached for long: only their owner's devices download them.
- **Nudge delivery: Redis pub/sub**, not CDC to Kafka. Kafka would guarantee **delivery that nudges don't need**.
- **Push to devices: SSE**, not WebSockets. Traffic is **one-way**.

</details>

### Chunks vs one object per file version (decision 1)
| | Chunks (chosen) | One object per version |
|---|---|---|
| **Small edit to a 1 GB file** | **~1 MB** up, ~1 MB down per device | **1 GB** up, 1 GB down per device; ranged GETs don't help, since nothing says which bytes changed |
| **10 small edits kept as versions** | **~1 GB** + 10 MB | **~11 GB** |
| **Parallel, resumable transfer** | Yes, with no upload session | Yes, with S3 multipart uploads and ranged GETs |
| **Metadata** | **~200 TB more** (chunk rows and hash lists), about a third of the total | One object key per version |
| **Complexity** | Client chunker, **refcounts, chunk cleanup**; a 50 GB commit locks **~50k rows** | Delete the object when the version expires |

Chunks win because **sync traffic is mostly small edits** to files other devices already hold. Whole files would win for **write-once data** such as camera uploads, but a file under ~1 MB is usually a single chunk, so it costs about the same either way.

### Durability: no committed version lost (decision 5)
The main risk is **our own cleanup deleting a chunk that's still in use**. Three things prevent it:
1. **Counts match versions.** `refcount` goes up **in the transaction that commits a version** and down in the one that deletes it (**30 days** after it was superseded or its file was deleted).
2. **Cleanup and commits take the same `user_chunks` row lock,** so a chunk can't be deleted while a commit starts using it.
3. **Nothing is deleted right away.** Cleanup requires `refcount = 0`, `zero_since` over **7 days** old, and no S3 write in 7 days; S3 versioning then allows **undo for 30 days**.

**How we find out:** a **daily audit** checks that the chunks of 1M random versions exist and recomputes refcounts for 10k users; **any mismatch pages**.

**Metadata** has a **synchronous replica** in another AZ and point-in-time restore.

### Correctness: no overwritten edits, no partial files (decisions 2, 3, 4)
The main risk is **two devices changing the same file**; the `base_version` check settles it (decision 3). Atomic commits prevent partial files (decision 2), and `/changes` covers lost nudges (decision 4). Two subtler cases remain:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Two commits at once could finish out of order:** if 105 commits before 104, a device reads 105, moves its cursor past 104, and misses it. | Each commit gets its `seq` by updating the user's `next_seq` row as its last step. The row **stays locked until the commit ends** (~5 ms, and only for that user), so 105 can't commit before 104. | A database sequence: it hands out 105 without waiting for 104 to commit. A conditional write on `next_seq`: edits to different files would reject each other. |
| **One device deletes a file another just edited.** | The delete carries `base_version` too, so it gets 409 and **the edit wins**. | Delete always wins: loses the edit. |

### Low cost: storage under half of S3 Standard
~2 EB (500M users × 4 GB) is ~$40M/month at S3 Standard prices.
- **Tiering: S3 Intelligent-Tiering** cuts the price to about half after 30 days without reads and under a fifth after 90, with no retrieval delay. If ~70% of bytes go cold (assumed), the blended cost is ~40% of Standard.
- **Dedup within a user:** copies and versions **share chunks**.
- **Not chosen: dedup across users.** Anyone who knows a chunk's hash **could claim its content**, and refcounts would **span shards**.

### Performance
Chunks (decision 1) and nudges (decision 4) meet the transfer and 10 s sync targets. Three more things are needed:
- **Checking every chunk in S3** would add ~10 s to a 50 GB commit (~50k HEADs). Instead, **S3 reports each upload as it lands**, and we record it in `uploaded_at`.
- **Signing every chunk URL** would take ~0.5 s of CPU per page of 1,000 (~0.5 ms each, estimated): **one signature covers all the user's chunks** instead. If it leaks, it exposes them for 5 min, but only to someone who knows their hashes.
- **Download reads on the primary** (~18k/s peak) would compete with commits, so **replicas serve them**.

### Scalability (decisions 4, 6)
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Metadata size:** ~0.7 PB (1T files, ~1.2T versions, ~1T chunk rows). | ~350 shards of 2 TB. Each user's shard is looked up, not computed, so **users can move to a new shard one at a time**. | hash(user_id) mod N: changing N moves nearly everyone. |
| **Connections:** ~100M at peak. | **Any instance can serve any device**, so we just add instances (~100k connections each, so ~1,000 instances). Each subscribes in Redis to its users' channels (~10 GB in total). A Redis failover can lose nudges, so **devices then check `/changes` themselves**. | Pinning users to instances by hash: no Redis, but scaling out moves connections. |
| **One busy user** (uploads 100k files). | One user's commits run one at a time, since each takes the next `seq` from the same row (~5 ms each, so ~8 min for 100k). **The upload takes far longer** (~200 GB, over 4 hours at 100 Mbps), so this isn't the bottleneck. Their other devices get **at most one nudge per second**, plus a final one if more arrived. | A batch commit endpoint: only helps when a huge folder is renamed or deleted, since nothing is uploaded. |

The rest scales out: stateless services, Redis publishes (~7k/s at peak), and CDN egress (~1 PB/day).
