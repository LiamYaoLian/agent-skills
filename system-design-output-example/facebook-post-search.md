# Facebook Post Search Design Doc

Users create and like posts, and search all posts by keyword, sorted by recency or by like count. Constraint: no Elasticsearch (or another search engine): we build the inverted index (keyword → post ids) ourselves.

## 1. Functional Requirements
- **FR1** A user creates a text post, and likes any post (once per user per post).
- **FR2** A user searches posts by one keyword (a word or hashtag).
- **FR3** Search results are sorted by recency or by like count, newest/most liked first, with pagination.
- **Out of scope:** multi-word and phrase queries (the extension: also index adjacent word pairs as terms), typo tolerance, relevance ranking, personalization, unlike, edit and delete, comments, privacy (all posts are assumed public), languages written without spaces (CJK needs word segmentation), own user/auth.
- **Assumption:** a User Service owned by another team returns author names by user id; the API gateway validates the token and passes `user_id`.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Create post / like (FR1): CP on Kafka.** A write is acknowledged only after Kafka replicates it (`acks=all`, 2 in-sync replicas); if Kafka can't, the write fails and the client retries, rather than risk losing it. **Search (FR2, FR3): AP, eventually consistent.** Search answers from whatever the index and cache hold: a new post appears within 1 min, the author included (no read-your-writes in search); like counts and like order lag by up to 1 min. |
| **Performance** | Create post and like p99 < 200 ms. Search p99 < 500 ms. **Freshness:** a post is searchable, and a like shows in counts and like order, within 1 min (p99). |

**Picked**
| Requirement | Target |
|---|---|
| **Fault tolerance** | Every acknowledged post becomes searchable, and every like is counted **exactly once**, despite crashes, retries and replays. |
| **Availability** | Search 99.95%; create post and like 99.95%, the same as Kafka's. |

**Not prioritized:**
- **Correctness:** like order is approximate by design (10% buckets, see FR3); exact like counts are covered under Fault tolerance.
- **Durability:** Kafka keeps 3 replicas until the consumers write to Bigtable, which is replicated across zones.
- **Security:** all posts are public; auth is the gateway's.
- **Low cost:** the index is ~3.5 PB at growth (Scalability); accepted, as a search engine would store about as much.
- **Audit, fairness:** not needed for search.

## 3. Constraints
- **Traffic:**
  - 2B DAU.
  - Posts: 1B/day → ~12k/s average, ~35k/s peak.
  - Likes: 10B/day → ~115k/s average, ~350k/s peak.
  - Searches: 2B/day → ~23k/s average, ~70k/s peak.
- **Data:**
  - ~3.6T posts (10 years), all searchable, kept forever.
  - A post: ~500 B (text averages ~200 B, plus ids and timestamps); ~20 distinct keywords after dropping stopwords.
- **Growth:** 3× peak traffic (~105k posts/s, ~1M likes/s, ~210k searches/s) and 10 more years of posts (~7T in all), without a redesign.
- **Fixed limits:** no Elasticsearch, Solr or OpenSearch.

## 4. API
- **FR1** `POST /posts {text} -> 201 {post_id, created_at}`
  - Header `Idempotency-Key`: a retry with the same key returns the same `post_id`. Text ≤ 63k chars. 503 if Kafka doesn't ack within 1 s.
- **FR1** `POST /posts/{post_id}/likes -> 202`
  - Idempotent per user: liking twice counts once. 202 because counting is async.
- **FR2, FR3** `GET /search?keyword=worldcup&sort=recent|likes&limit=20&cursor -> {posts:[{post_id, author:{user_id, name}, text, created_at, like_count}], next_cursor, stale // served from cache because Bigtable failed}`
  - `limit` ≤ 50. Cursor, not page number: new posts don't shift pages, and each page seeks in the index instead of skipping rows. The cursor is the last result's sort position, opaque to the client.
  - A keyword that is empty or a stopword after normalization returns no posts.

## 5. Database Schema
| Store / table | Fields |
|---|---|
| Kafka `post_events` | post_id (partition key), type = `created` {author_id, text, created_at} or `like_bucket_changed` {old_bucket, new_bucket}. One topic, so a post's events stay in order |
| Kafka `likes` | post_id (partition key), user_id, liked_at |
| Bigtable `posts` | row key hash(post_id) mod 1000 \| post_id (spreads time-ordered ids); author_id, text, created_at, terms (its keywords), like_count, like_offset (Kafka offset of the last like counted) |
| Bigtable `post_idempotency` | row key author_id \| idempotency_key; post_id. Deleted after 24 h (garbage-collection policy) |
| Bigtable `likes` | row key post_id \| user_id; kafka_offset (of the like event that created the row) |
| Bigtable `index_recent` | row key term \| salt \| rev(post_id); no value |
| Bigtable `index_likes` | row key term \| salt \| rev(like_bucket) \| rev(post_id); no value |
| Redis `search_results` | key keyword + sort + cursor (pages 1–2 only); the hydrated page. Fresh for 30 s, kept 1 h as a stale fallback |

- **post_id:** a Snowflake id (64-bit: millisecond timestamp, machine id, sequence), so id order is time order.
- **rev(x):** 2^63 − 1 − x, so a forward scan returns newest / most liked first.
- **salt:** post_id mod 4, so one term's writes spread over 4 key ranges (Scalability).
- **like_bucket:** floor(log₁.₁(like_count + 1)): a new bucket every ~10% of likes (100 likes → 48, 110 → 49).

## 6. High-Level Architecture
```mermaid
flowchart LR
  C[Client] --> GW[API Gateway<br/>auth]
  GW --> PS[Post Service<br/>ids + idempotency]
  GW --> LS[Like Service]
  GW --> SS[Search Service<br/>normalize, merge, hydrate<br/>5-s local cache]
  PS --> KP[(Kafka post_events)]
  LS --> KL[(Kafka likes)]
  KP --> IX[Indexer<br/>tokenize + write postings]
  IX --> BT[(Bigtable<br/>posts, likes,<br/>index_recent, index_likes)]
  KL --> LC[Like Counter<br/>dedup + 2-s batches]
  LC --> BT
  LC -->|bucket changed| KP
  PS --> BT
  SS --> RC[(Redis search_results)]
  SS --> BT
  SS --> US[User Service<br/>author names]
```

## 7. How Each Functional Requirement Works
**FR1 Create a post** (`POST /posts`)
1. The Post Service generates a Snowflake `post_id` and claims the idempotency key with a conditional write (Bigtable `checkAndMutate`: write only if the row is absent). If the key exists, it reuses the stored `post_id`.
2. It produces a `created` event to `post_events` (`acks=all`) and waits up to 1 s; on the ack it returns 201. On timeout it returns 503; the retry reuses the key, so a late first produce just repeats the same `post_id`, which downstream writes treat as a no-op.

**Indexing pipeline** (makes FR1 posts searchable for FR2)
1. The Indexer consumes `post_events`, one consumer per partition. For `created`: it normalizes the text (lowercase, Unicode NFKC, split on non-letters and non-digits, `#WorldCup` → `worldcup`), drops ~300 stopwords and dedupes: ~20 terms, at most 200.
2. It writes the `posts` row (text, author, terms) but never the like columns, so a replay can't reset a count. The row goes first so every posting can be hydrated.
3. It writes one `index_recent` row and one `index_likes` row (bucket 0) per term in one batched write, then commits the Kafka offset. A retry rewrites the same keys.
4. For `like_bucket_changed`: it reads the post's `terms` and, per term, deletes the old `index_likes` key and puts the new one in one batch. Both event types share the post's partition, so a bucket change is always applied after the post was indexed and in order with other changes.

**FR1 Like a post** (`POST /posts/{id}/likes`)
1. The Like Service produces `{post_id, user_id}` to `likes` (keyed by post_id, `acks=all`) and returns 202.

**Like counting pipeline** (keeps FR3's like order and counts fresh)
1. The Like Counter consumes `likes`. Per event, a conditional write creates the `likes` row with the event's Kafka offset if absent. It counts the event if the write applied, or if the existing row holds this same offset (a replay of an event already seen but whose count may not have been saved). Otherwise it is a duplicate like and is dropped.
2. It buffers counts per post for 2 s, then per post reads `like_count` and `like_offset` and writes `like_count + n` with the batch's highest offset, conditional on `like_offset` being unchanged. A batch whose highest offset ≤ `like_offset` is already counted and skipped. Then it commits the Kafka offsets. If the `posts` row doesn't exist yet (indexing lags by seconds), it retries with backoff.
3. If the new count has a different `like_bucket`, it produces `like_bucket_changed` to `post_events` (Indexer step 4).

**FR2, FR3 Search** (`GET /search?keyword&sort&cursor`)
1. The Search Service normalizes the keyword with the Indexer's tokenizer.
2. It checks its local cache (5 s), then Redis `search_results` (30 s). On a hit it returns the page.
3. On a miss it runs 4 scans in parallel, one per salt, on `index_recent` or `index_likes`: prefix `term|salt|`, starting just after the cursor's position, up to `limit` rows each. It merges them by key (a k-way merge) and keeps the first `limit`. Each scan is one seek plus a sequential read, however many postings the term has.
4. It multi-gets the `posts` rows (text, author, like_count), skipping any not yet written, and batch-looks up author names in the User Service (cached 5 min).
5. It sets `next_cursor` to the last result's (bucket, post_id), caches pages 1–2 in Redis, and returns.

With `sort=likes`, results are ordered by bucket, then newest first: posts within ~10% of each other's like count may appear out of exact order, while `like_count` shown is exact.

## 8. Deep Dive

### Component tech choices
- **Inverted index: Bigtable (rows sorted by key, range scans), not Redis sorted sets, Cassandra or Postgres full-text.** Redis: ~3.5 PB of postings can't sit in RAM. Cassandra: a term's postings would be one partition (billions of rows for a common word) or need time buckets that make a rare term's read probe many empty buckets; Bigtable splits a busy term's key range across servers on its own and serves a rare term in one seek. Postgres GIN: a full-text index over 7T posts needs manual sharding, and GIN can't return rows sorted by likes.
- **Posts, likes, idempotency keys: Bigtable too, not a separate database.** Single-row conditional writes are all they need, so one store to run.
- **Event log: Kafka, not writing to Bigtable first.** It is the commit point, so no dual write (DB then queue) can lose an index update; it lets the Indexer and Like Counter replay; and keying by post_id orders each post's events.
- **Like Counter: a plain Kafka consumer, not Flink.** It keeps only a 2-s buffer; exactly-once comes from `like_offset`, not checkpointed state.
- **Result cache: Redis plus a 5-s in-process cache, not a CDN.** Privacy filtering (out of scope today) would make results per user, and a CDN couldn't serve them.

### Fault tolerance (every post indexed, every like counted once)
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Post acknowledged but never indexed.** | The post is in Kafka before the 201; the Indexer commits offsets only after its writes. Warn when Indexer lag > 1 min, page at 10 min (retention is 7 days). | Write Bigtable, then produce: a crash between them leaves an unindexed post. |
| **Client retries a post** after a timeout. | `post_idempotency` returns the same `post_id`; every downstream write is keyed by it. | No key: each retry is a new post. |
| **Duplicate like:** double tap, client retry, Kafka redelivery. | The `likes` row's conditional write; the stored offset tells a replay (count it) from a second like (drop it). | Dedup in Like Counter memory: a user can re-like a post years later. |
| **Like Counter crashes** after writing a count but before committing offsets; on replay the batch would be added again. | Skip batches whose highest offset ≤ `like_offset`. The write is conditional on the old `like_offset`, so a stalled consumer that lost its partition can't overwrite the new owner's count. | Bigtable's atomic increment: not idempotent, so replays double count. |
| **Bigtable write fails** in the Indexer or Like Counter. | Retry with exponential backoff and jitter; the partition waits rather than skip, since order matters. A malformed event goes to a dead-letter topic after 5 tries; page on any. | Skip and move on: the post is missing from search for good. |
| **Like on a post not indexed yet**, or on a nonexistent post. | Retry with backoff up to 10 min, then dead-letter; alert when the dead-letter rate > 0.01% of likes. | Count without a `posts` row: a bucket change could be applied before the post's postings exist. |

### Availability (search 99.95%, writes 99.95%)
- **Writes are as available as Kafka:** 3 replicas across zones, `min.insync.replicas=2`. A broker failure shows ~10 s of errors on its partitions until new leaders are elected. Accepted to keep the Post and Like Services stateless.
- **Search degrades to stale, not errors:** Bigtable runs replicated in two regions with automatic failover. If Bigtable errors or exceeds 300 ms, the Search Service returns the Redis copy (kept 1 h) with `stale: true`, or 503 for an uncached query.
- **Redis down:** the Search Service goes straight to Bigtable; the local cache keeps hot keywords off it (Scalability).

### Performance
- **Search by scanning posts:** impossible at 3.6T posts → the inverted index, one seek per salt.
- **Sorting by likes at query time:** a common word has billions of postings → a second index sorted by bucket, kept current by the Like Counter.
- **Exact like count as the sort key:** each like would rewrite ~20 rows → 10% buckets, so a post moves about 10 times per tenfold growth in likes.
- **Hydrating 20 posts one by one:** → one batched multi-get; like counts live in the `posts` row, so no second read.
- **Repeated popular queries:** → Redis and the local cache; 30 s keeps them within the 1-min freshness target.

### Scalability (to 105k posts/s, 1M likes/s, 210k searches/s, 7T posts)
Stateless services and Kafka scale out (512 partitions per topic, sized for 3×). What needs work:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Index writes:** ~4.2M rows/s at 3× (105k posts/s × 20 terms × 2 indexes). | One batched write per post; at ~10k rows/s per Bigtable node, ~600 write nodes with like moves (next row). | Index fewer terms: misses posts. |
| **Hot term writes:** a viral hashtag at ~20k posts/s; its newest keys are adjacent, so they hit one server. | Fixed 4-way salt: ≤ 5k rows/s per key range. Reads merge 4 scans. | Salt only detected-hot terms: needs detection and a cutover point, and a spike is hot before it's detected. |
| **Like order churn:** each like could move a post in ~20 rows of `index_likes`. | Buckets plus 2-s batching: ~5% of likes change a bucket (assumed: most likes go to posts already past 100), so ~2M row writes/s at 3×. | Exact counts as sort key: ~40M row writes/s. |
| **Hot post likes:** 50k likes/s on one post. | Its Kafka partition takes ~5 MB/s; the Like Counter turns them into one count write per 2 s. Its `likes` rows differ by user_id, so Bigtable splits that range across servers. | Sharded counters: not needed once writes are batched. |
| **Hot keyword reads:** 50k searches/s for one keyword. | Each of ~500 Search Service instances asks Redis at most once per 5 s per key, with one in-flight request per key; if Redis is down or the key expires, Bigtable sees ≤ ~100 reads/s for it. | Redis alone: one Redis shard per key, and none if Redis is down. |
| **Search reads:** ~85k Bigtable queries/s at 3× (assuming 60% cache hits), each 4 scans + a 20-row multi-get, ~2M rows/s. | Served by both replicated clusters; ~200 nodes' worth. | — |
| **Index storage:** ~3.5 PB at growth (7T posts × 20 terms × 2 indexes × ~12 B per compressed row). | Bigtable adds storage with nodes; old postings can move to HDD-backed clusters. | Cap each term to its top 1,000 results: breaks deep pagination and needs a trim job. |
| **Redis memory.** | Only pages 1–2 cached: ~100 GB (~5M distinct pages × 20 KB). | Cache every page: deep pages are rarely re-read. |
