# Facebook Post Search Design Doc

## 1. Functional Requirements
- **FR1** A user **creates** text posts and **likes** posts, **once per user per post**.
- **FR2** A user **searches all posts by keyword**: a word, or a **two-word shingle** (two adjacent words, in order, like "world cup").
- **FR3** Results are **sorted by recency or by like count**, highest first, page by page.
- **Out of scope:** longer phrases (three-word shingles would add ~30 index rows per post), words that aren't adjacent, typo tolerance, relevance ranking, personalization, unlike, edit, delete, comments, privacy (all posts are assumed public), languages written without spaces, own user/auth.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Create and like (FR1): CP.** If Kafka can't replicate the write, it fails and the client retries; accepting it on one broker could lose it. **Search (FR2, FR3): AP**, eventually consistent, also for the author's own posts. |
| **Performance** | Create and like: p99 **< 200 ms**. Search: p99 **< 500 ms**. Freshness: a new post or like shows in search within **1 min** at p99. |

**Picked**
| Requirement | Target |
|---|---|
| **Fault tolerance** | **Every acknowledged post becomes searchable**, and **every like counts exactly once**, despite crashes and retries. |
| **Availability** | Search **99.95%**; create and like 99.9%. |

**Not prioritized:** correctness (counting is covered under Fault tolerance; like order may be approximate on deep pages), durability (Kafka and Bigtable replicate across zones), security (public posts; auth at the gateway), low cost (petabytes of index are accepted), audit (no regulatory need), fairness (rate limits at the gateway).

## 3. Key Decisions
The rest of the doc shows how these work. Folded blocks hold edge cases and routine choices.

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | Find a keyword's newest posts among 3.6T, without a search engine. | Our own inverted index (keyword → posts): **one row per keyword and post, sorted newest first**, in Bigtable. A page is **a short range read**. | Redis sorted sets: petabytes of RAM. Postgres full-text (GIN): returns matches unsorted, and a common word has billions. Cassandra: a common word becomes one partition of billions of rows; splitting it by time makes rare words probe many empty partitions. | An index of ~6.5 PB that we maintain ourselves |
| 2 | Match "world cup" as a phrase, when each word alone can match billions of posts. | **Index two-word shingles as keywords of their own**, so a phrase is **one lookup, like a word**. | Intersect the two words' lists, then check that they're adjacent: can read millions of rows to fill one page. | 2.5× the index: ~50 rows per post instead of ~20 |
| 3 | Sort by a like count that changes 350k times a second. | A second index by **coarse like bucket** (8–15, 16–31, …), **sorted by exact count at read time**. | Exact count in the index: up to 35M row writes/s. Sorting all matches per query: billions of rows for a common word. | A likes page reads ~100 posts (estimate) to return 20; order is approximate inside very large buckets |
| 4 | A post must not be saved but never indexed. | **Kafka is the commit point**; the post row and index rows are written from it. | Save to the database, then publish: a crash in between leaves the post unsearchable. Index inside the request: ~50 writes that can half fail. | Posts aren't searchable at once; no creates while Kafka is down |
| 5 | Retries and replays must not count a like twice, or drop it. | **One row per (post, user)** remembers which Kafka message created it, and **each count remembers the last message it includes**. | Atomic increments: a replay adds again. Counting rows on read: millions for a popular post. | A conditional write per like; the Kafka partition count is fixed |
| 6 | A viral phrase's new index rows all land next to each other, on one server. | **Split every keyword into 4 key ranges**. | Split only hot keywords: a spike hits before it's detected, and readers must know when the split began. | Every search runs 4 range reads |

## 4. Constraints
Assumed numbers, with expected growth already included.

- **Traffic:** 2B DAU.
  - Posts: 1B/day, ~12k/s average, ~35k/s peak.
  - Likes: 10B/day, ~115k/s average, **~350k/s peak**.
  - Searches: 2B/day, ~23k/s average, ~70k/s peak.
- **Data:** **~3.6T posts** (10 years), all searchable, kept forever. A post is ~500 B and has **~50 distinct keywords**: ~20 words and ~30 shingles.
- **Fixed limits:** **no Elasticsearch** or similar engine (OpenSearch, Solr).

## 5. API
**Create and like (FR1)**
- `POST /posts {text}` with an `Idempotency-Key` header `-> 201 {post_id, created_at}`
- `POST /posts/{post_id}/likes -> 202`: accepted, counted within seconds. **Liking twice counts once.**

**Search (FR2, FR3)**
- `GET /search?keyword=world+cup&sort=recent|likes&limit=20&cursor -> {posts:[{post_id, author_id, author_name, text, created_at, like_count}], next_cursor, stale // older cached copy, the index was unreachable}`

<details>
<summary>Limits, errors, and paging</summary>

- **No Kafka ack within 1 s:** **503**; the client retries a post with the same key and gets **the same `post_id`**.
- **Limits:** text up to 63k characters, of which **the first 500 distinct keywords are indexed**; `limit` up to 50. A keyword of over two words gets **400**.
- **Stopwords** (very common words such as "the"): not indexed alone or paired with each other, so "the" and "of the" return **an empty list**. "The beatles" **is indexed**.
- **Paging:** **a cursor**, not a page number, so new posts don't shift pages and each page seeks straight to its start. With `sort=likes`, a post that gains likes between pages **may repeat or be missed**; the client drops repeats.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| Kafka `post_events` | post_id (partition key), type: `created` {author_id, text} or `recheck_likes` {} |
| Kafka `likes` | post_id (partition key), user_id |
| Bigtable `posts` | hash(post_id) + post_id (row key), author_id, text, like_count, last_like_offset (Kafka position of the last like counted), indexed_like_bucket (where `index_likes` has it; 0 = not there) |
| Bigtable `likes` | hash(post_id, user_id) + post_id + user_id (row key), kafka_offset (the message that created the row) |
| Bigtable `index_recent` | split + keyword + reversed post_id (row key) |
| Bigtable `index_likes` | split + keyword + reversed like_bucket + reversed post_id (row key) |
| Bigtable `post_idempotency` | author_id + idempotency_key (row key), post_id; TTL 24 h |
| Redis `search_results` | keyword + sort + limit + cursor (key), the page as JSON; TTL 10 min |

- **keyword** is a word or a shingle (decision 2).
- **post_id** starts with a millisecond timestamp (a Snowflake ID), so **ID order is time order**. *Reversed* means subtracted from the maximum, so the highest value sorts first.
- **split** is `post_id mod 4` (decision 6).
- **like_bucket** is 0 below 8 likes, 1 for 8–15, 2 for 16–31, doubling each time. **Bucket 0 isn't stored in `index_likes`**: `index_recent` already lists those posts.

## 7. High-Level Architecture
```mermaid
flowchart LR
  C[Client] --> GW[API Gateway<br/>auth, rate limit]
  GW --> PS[Post Service<br/>assigns post_id]
  GW --> LS[Like Service<br/>accepts likes]
  GW --> SS[Search Service<br/>reads index, sorts,<br/>5-s local cache]
  PS -->|idempotency key| BT
  PS --> KP[(Kafka post_events)]
  LS --> KL[(Kafka likes)]
  KP --> IX[Indexer<br/>extracts words and shingles,<br/>only writer of the index]
  IX --> BT[(Bigtable<br/>posts, likes,<br/>two indexes)]
  KL --> LC[Like Counter<br/>dedups, counts<br/>in 2-s batches]
  LC --> BT
  LC -->|bucket changed:<br/>recheck_likes| KP
  SS --> RC[(Redis<br/>search results)]
  SS --> BT
  SS -.-> US[User Service<br/>author names]
```

## 8. How Each Functional Requirement Works

**FR1 Create a post** (`POST /posts`, decision 4)
1. **Assign:** the Post Service generates a `post_id` and saves it under the idempotency key, **only if the key is new**; a retry gets the saved one.
2. **Commit:** it publishes `created` to Kafka and returns 201 **only after the replicas have it**.

**Indexing pipeline** (decisions 1, 2, 3)
1. **Extract:** the Indexer lowercases the text and takes **each word and each pair of adjacent words**: "World Cup final" → `world`, `cup`, `final`, `world cup`, `cup final`. It drops stopwords, pairs of stopwords, and repeats.
2. **Save:** it writes the `posts` row, **never touching the like count**, then one `index_recent` row per keyword in a batch.
3. **Place by likes:** on `created` or `recheck_likes`, it works out the bucket from the **current `like_count`**. If that's above 0, it extracts the keywords from the saved text again, writes the `index_likes` rows there, **then switches `indexed_like_bucket`**, then deletes the rows in the old bucket.
4. **Acknowledge:** it commits its Kafka position **only after all writes succeed**. Repeating any step writes the same rows.

**FR1 Like a post** (`POST /posts/{post_id}/likes`, decision 5)
1. **Accept:** the Like Service publishes the like to Kafka and returns 202 once it's replicated.
2. **Dedup:** the Like Counter creates the (post, user) row **only if absent**, storing the message's offset (its position in the partition). If the row exists with **a different offset, it's a second like** and is dropped; with the same offset, it's a replay and goes on to step 3.
3. **Count:** every 2 s, it adds each post's new likes to `like_count`, **skipping offsets up to `last_like_offset`**, and saves both fields in **one conditional row write**.
4. **Recheck:** if the count's bucket is no longer `indexed_like_bucket`, it publishes `recheck_likes`. Only then does it commit its Kafka position, so **a crash can't lose the recheck**.

<details>
<summary>Edge cases: repeated creates, early likes, slow consumers</summary>

- **`created` delivered twice**, even after the post gained likes: the bucket comes from the current count, so the post **stays in its bucket**.
- **Like arrives before the post is indexed:** the count is saved in the `posts` row anyway, and the Indexer **picks it up when `created` arrives**.
- **Like on a post that doesn't exist:** leaves a count with no text, which **search never shows**.
- **A consumer that lost its partition but is still running:** the count write requires an **unchanged `last_like_offset`**, and `indexed_like_bucket` **only ever goes up**, so its late writes are **rejected, or ignored by search** (FR3 step 2).
- **Idempotency store unreachable:** the Post Service **creates the post anyway**; a retry in that window may make a duplicate post.

</details>

**FR2 Search, newest first** (`GET /search?sort=recent`, decisions 1, 2, 6)
1. **Check caches:** the Search Service lowercases and splits the keyword like the Indexer does, then looks in its local cache (5 s) and Redis (used if under 30 s old).
2. **Read the index:** on a miss, it reads the next `limit` rows from **each of the keyword's 4 ranges in parallel**, starting at the cursor, and **merges them by `post_id`**.
3. **Fill in:** it fetches those `posts` rows in one batch and author names from the User Service, then caches the page.

**FR3 Search, most liked first** (`sort=likes`, decision 3)
1. **Collect:** from the highest bucket down, it reads **whole buckets** until it has `limit` posts. After bucket 1, it continues in `index_recent` for posts under 8 likes.
2. **Filter:** it fetches those posts' counts and keeps a post only in the bucket its **`indexed_like_bucket`** names, so a post being moved **never shows twice**.
3. **Sort:** it orders them by **exact `like_count`** and returns the first `limit`. Every post in a higher bucket has more likes than any in a lower one, so **the page order is exact**, apart from likes still being processed.

<details>
<summary>Edge cases: very large buckets, the likes cursor</summary>

- **Bucket with over 1,000 matches:** read **1,000 at a time, newest first**, and sorted within each group, so **order is approximate across groups**. This mostly affects deep pages, or a new phrase whose posts have few likes yet.
- **Likes cursor:** holds the bucket, where the group started, and the last post's count and ID. The next page **rereads that group** and continues after that post.
- **Index row whose post isn't readable yet** (replica lag): **skipped**, and the next row takes its place.

</details>

## 9. Deep Dive

### Component tech choices
The Bigtable index and Kafka as the commit point are decisions 1 and 4. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: Bigtable or HBase, posts and likes store, Like Counter, cache</summary>

- **Sorted store: Bigtable**, not HBase. Same data model, but **splitting and moving key ranges is managed**.
- **Posts and likes: Bigtable too**, not DynamoDB. Both have the single-row conditional writes we need; this is **one system fewer to run**.
- **Like Counter: a plain Kafka consumer**, not Flink. It holds 2 s of data, and **the stored offsets already make replays safe**.
- **Result cache: Redis**, not a CDN. Search requests are authenticated, and privacy rules, if added, would make **results differ per user**.

</details>

### Fault tolerance: every post searchable, every like counted once
The biggest risk is **a consumer crashing halfway through its writes**. Decisions 4 and 5 make every step safe to repeat; what remains:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Consumer stuck or behind:** posts and likes wait in Kafka. | **Kafka keeps 7 days.** Warn at 1 min of lag, page at 10 min. | Skip ahead to stay fresh: skipped posts are never searchable. |
| **Bigtable write keeps failing.** | Retry with backoff and jitter; **the partition waits**, and the lag alert fires. | Set the message aside and go on: later likes would move `last_like_offset` past it, so it would never count. |
| **Message that can't be processed** (a bug or bad data). | After 5 tries it goes to **a dead-letter topic, and we page on the first one**. Posts are replayed after the fix; a like is re-sent as a new message, after deleting its row if it has one. | Retry forever: one bad message blocks its partition. |
| **Adding Kafka partitions** moves posts to partitions with unrelated offsets, which breaks decision 5. | **256 partitions from the start**: ~1.4k likes/s each at peak. | Add them as traffic grows: counts would silently go wrong. |

### Availability: search 99.95%, create and like 99.9%
The biggest risk to search is **losing the Bigtable cluster**.
- **Search reads fail over on their own:** Bigtable has a replica cluster in a second region, and reads go to whichever is healthy. If both are slow (over 300 ms), search returns **the Redis copy, up to 10 min old, with `stale: true`**, or 503 if there is none.
- **Index and count writes use one cluster**, because conditional writes are only safe against a single copy. If it fails, **search goes stale but stays up** while Kafka buffers. In a long outage, an operator points the consumers at the other cluster and **rewinds Kafka 1 h**, which redoes any writes that hadn't replicated.
- **Create and like need only Kafka**, which we assume stays up across 3 zones. If its region is lost, both stop; search doesn't.

### Performance
The biggest risk is **the likes sort on a common keyword**; buckets (decision 3) keep it from reading every match.
- **Batch reads:** a page's posts are fetched **in one request**, not 20. For the likes sort, counts come first, then text **only for the posts returned**.
- **Short-lived caches:** repeated searches skip the index. A cached page is **at most 35 s old** (30 s in Redis, then 5 s locally), which leaves 25 s of the freshness target for the pipeline; it normally takes a few seconds.

### Scalability
The biggest risk is **index writes**, since each post or bucket change touches ~50 rows. Hot keyword writes are decision 6: a phrase in 20% of posts is ~7k rows/s, near one Bigtable node's limit (~10k/s), and ~1.8k/s per range once split. Services scale out.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Index writes:** ~1.8M rows/s for new posts, plus bucket moves. | **Starting at 8 likes and doubling** caps moves at ~0.19 writes per like and keyword, however likes are spread: **≤ 3.3M rows/s**. With likes and counts, ≤ ~6M rows/s in all, or ~600 nodes. | 10% buckets: finer order, but up to 5× the moves. |
| **Storage:** ~9.4 PB per cluster (index 6.5 PB at ~30 B per row, posts 1.8 PB, likes 1.1 PB), so **storage, not traffic, sets the node count**: ~1,900 at 5 TB each. | Bigtable **splits ranges as they grow**. If cost matters later, **pack old index rows**, many post IDs to a row. | Keep only each keyword's top 1,000 posts: ends deep paging. |
| **Viral post:** 20k likes/s on one post, so one Kafka partition. | Its like rows are **spread by a hash of post and user**; the Like Counter writes them in parallel and **updates the count once per 2 s**. | Splitting the count over several rows: batching already makes it one small write. |
| **Hot keyword reads:** 20k searches/s for one keyword. | **The local cache and one in-flight request per page** limit 500 instances to ~100 reads/s, **even if Redis is down or the entry expires**. | Redis alone: an outage sends it all to the same few index rows. |
| **Redis lost:** all ~70k searches/s reach Bigtable, not ~28k (assuming 60% hits). | With half the searches sorted by likes, that's ~4M rows/s, or ~2k/s per node: **the ~1,900 nodes that storage needs** can take it. | A standby cache: not needed for this load. |
| **Redis memory.** | **Only the first two pages are cached**, for 10 min: ≤ ~170 GB (28k pages/s × 600 s × 10 KB). | Cache every page: deep pages are rarely read twice. |
