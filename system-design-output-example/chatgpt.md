# ChatGPT Design Doc

A chat assistant: users get streamed AI replies to prompts and come back to past chats to continue them.

## 1. Functional Requirements
- **FR1** A user sends a prompt in a chat (new or existing) and receives an AI-generated reply, streamed as it is generated.
- **FR2** A user lists past chats, opens one, and resumes it: the next prompt is answered with the chat's prior messages as context.
- **Rule** One reply streams at a time per chat, so the history stays in order.
- **Out of scope:** sign-up and login, file/image/voice input, tools (web search, code execution), editing or regenerating earlier messages (branching), sharing, search across chats, renaming and deleting chats, content moderation, billing, model training.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Send (FR1): CP per chat.** A message gets its place in the chat from a conditional write on the chat's row; if that write can't happen, the send fails rather than answering from history that isn't saved. **Open a chat (FR2): read-your-writes**, via strongly consistent reads, so a finished reply is always there on reopen. **Chat list (FR2): AP, eventual.** It reads an index that lags by about a second, so a new chat can appear a moment late. **Inference: AP.** Any GPU replica in any region can serve a request. |
| **Performance** | Time to first token (TTFT) p95 < 1 s for contexts ≤ 8k tokens, < 3 s at 32k. Streaming ≥ 30 tokens/s per reply at p95. Chat list p99 < 200 ms; open chat p99 < 300 ms (server side). |

**Picked**
| Requirement | Target |
|---|---|
| **Availability** | 99.9% of sends get a complete reply (rate-limited sends excluded); reads 99.95%. |
| **Fault tolerance** | A reply survives a client disconnect and a GPU replica crash with no lost or duplicated messages; a Chat Service crash loses at most the last 1 s of a reply, which is saved as `partial`. |
| **Low cost** | GPUs are almost all of the cost: keep GPU-seconds per reply minimal at the performance targets. |

**Not prioritized:**
- **Correctness:** the one rule (one reply at a time per chat) is a single conditional write (FR1 step 2).
- **Durability:** DynamoDB keeps 3 replicas across AZs, and the prompt is saved before generation starts; failure cases are under Fault tolerance.
- **Audit:** no regulatory need; usage records for billing are out of scope.
- **Security:** standard: TLS, signed session tokens, and an ownership check on every chat access.
- **Fairness:** per-user rate limits and tier priority in the GPU queue, covered under Availability.

## 3. Constraints
- **Traffic:**
  - 100M DAU, ~10 prompts each: 1B sends/day, ~12k/s average, ~35k/s peak.
  - Reads: ~800M chat-list and open-chat loads/day, ~10k/s average, ~30k/s peak.
- **Data:**
  - Prompt ~100 tokens (~0.4 KB), reply ~500 tokens (~2 KB); a prompt can be up to 100k tokens, a reply up to 8k.
  - ~10 turns per chat on average; the model input averages ~2k tokens with history.
  - Retention: chats are kept until the user deletes them.
- **Growth:** 10× peak (350k sends/s) and 5 years of history without a redesign.
- **Fixed limits:** our own GPU fleet runs an inference engine with continuous batching, a paged KV cache and prefix caching. The default model has a 128k-token context window and serves ~2.5k output tokens/s per 8-GPU node at 40 tokens/s per stream (assumed).

## 4. API
- **FR1** `POST /conversations {model, content, client_message_id} -> text/event-stream`: creates a chat and streams its first reply.
- **FR1** `POST /conversations/{conversation_id}/messages {content, client_message_id} -> text/event-stream`
  - Events: `message_start {conversation_id, user_message_id, assistant_message_id}`, then `delta {text}` with `id: <char_offset>`, then `message_end {status: complete|partial // cut short by cancel or failure, finish_reason: stop|length|cancelled|error}`.
- **FR1** `GET /conversations/{conversation_id}/messages/{message_id}/stream` with header `Last-Event-ID: <char_offset> -> text/event-stream`: resumes a reply after a disconnect.
- **FR1** `POST /conversations/{conversation_id}/messages/{message_id}/cancel -> 202`: the stop button.
- **FR2** `GET /conversations?limit=30&cursor -> {items:[{conversation_id, title, updated_at}], next_cursor}`
- **FR2** `GET /conversations/{conversation_id}/messages?limit=50&before_seq -> {messages:[{message_id, seq, role: user|assistant, content, status: complete|streaming|partial}], next_before_seq}`
  - Cursors, not page numbers: active chats keep jumping to the top of the list, which would shift pages; a cursor (last `updated_at` + `conversation_id`, or the oldest `seq` shown) seeks in the index. Messages page backwards from the newest.
  - Resuming a chat is FR1's `POST …/messages` on an existing `conversation_id`.
- Signed bearer token on every call; another user's chat returns 404. `client_message_id` is the idempotency key: a retry reattaches to the same reply. 409 if a reply is already streaming in that chat; 429 with `Retry-After` past the user's rate limit; 503 when the GPU queue is full; 413 for a prompt over 100k tokens.

## 5. Database Schema
| Store / table | Fields |
|---|---|
| DynamoDB `conversations` | conversation_id (PK), user_id, title, model, created_at, updated_at, next_seq, active_generation_id (reply being streamed, or null), last_client_message_id, summary, summary_upto_seq (last message the summary covers), state: active\|archiving\|archived |
| DynamoDB GSI `conversations_by_user` | user_id (partition key) + updated_at (sort key), with title projected |
| DynamoDB `messages` | conversation_id (partition key) + seq (sort key), message_id, role, content (or content_ref to S3 above 64 KB, since items cap at 400 KB), token_count, status, finish_reason, created_at |
| DynamoDB `archive_timers` | conversation_id (PK), archive_at (TTL attribute: last message + 90 days) |
| S3 `message_bodies/{message_id}` | content of messages over 64 KB |
| S3 `archived_chats/{conversation_id}` | every message of a chat idle for 90 days, as one gzipped JSON object |

## 6. High-Level Architecture
```mermaid
flowchart LR
  C[Web / mobile client] --> GW[API Gateway<br/>auth, rate limit,<br/>unbuffered SSE]
  GW --> RL[(Redis<br/>rate-limit buckets)]
  GW --> CS[Chat Service<br/>save messages, build context,<br/>run generation, stream SSE]
  CS --> DB[(DynamoDB<br/>conversations, messages)]
  CS --> S3[(S3<br/>large messages,<br/>archived chats)]
  CS --> RS[(Redis Streams<br/>reply buffer for resume,<br/>cancel flags)]
  CS --> IR[Inference Router<br/>pick replica by model,<br/>cache affinity, load]
  IR --> GPU[GPU pools per model<br/>main + small for titles/summaries<br/>continuous batching, KV cache]
  DB -->|TTL expiry event| AR[Archiver<br/>idle chats to S3]
  AR --> S3
  AR --> DB
```

## 7. How Each Functional Requirement Works
**FR1 Send a prompt** (`POST /conversations/{id}/messages`)
1. The gateway verifies the token, takes one token from the user's bucket in Redis (429 if empty; fails open if Redis is down), and forwards to any Chat Service instance.
2. The Chat Service writes, in one DynamoDB transaction: the user message at `seq = next_seq`, an assistant placeholder at `next_seq + 1` with `status = streaming`, and on the chat `next_seq += 2`, `active_generation_id`, `last_client_message_id`, `updated_at`, plus the chat's `archive_timers` row. The condition is that the caller owns the chat and `active_generation_id` is null. If it fails: same `client_message_id` → a retry, so attach to that reply's stream; a live reply → 409; a dead one (no buffer entry for 15 s) → save it as `partial` (Fault tolerance) and retry. If `state = archived`, it first copies the S3 object back into `messages`. It then sends `message_start`.
3. It builds the context: the system prompt, then `summary`, then messages after `summary_upto_seq`, read newest first with a strongly consistent Query and summed by the stored `token_count` until the budget (32k tokens, or the prompt's own size up to the window minus 8k for output). Older messages that don't fit are dropped. ~10 ms.
4. It calls the Inference Router over a streaming gRPC call with model, `conversation_id` and tokens. The router picks a replica (Low cost); the replica adds the request to its running batch at the next decode step.
5. Each token goes straight to the client's SSE from memory. Once a second, one Lua call to Redis appends that second's text to `reply:{assistant_message_id}` (an entry even if empty, so the stream's last entry ID, a timestamp, is the heartbeat) and returns the cancel flag. The generation belongs to the instance, not the HTTP connection, so it keeps running if the client leaves.
6. On stop, max length or cancel, one transaction writes the content, `token_count` and `status` to the assistant message and clears `active_generation_id`; then `message_end`. The Redis stream gets an end entry and expires 5 min later.
7. Afterwards, asynchronously: on a chat's first reply, the small model writes `title` (until then the list shows the prompt's first 50 characters). When messages after `summary_upto_seq` pass 24k tokens, the small model folds the oldest half into `summary` (a conditional write on the old `summary_upto_seq`).

**Resume a stream** (`GET …/stream`, `Last-Event-ID`): any instance reads the Redis stream from that offset and blocks for new entries until the end entry. If the stream has expired, the reply is complete in DynamoDB and is returned whole.

**Cancel** (`POST …/cancel`): sets the cancel flag in Redis; the owning instance sees it within 1 s (step 5), aborts the GPU request and saves the text so far as `partial`.

**FR2 View and resume past chats**
1. **List** (`GET /conversations`): Query `conversations_by_user` for the user, newest `updated_at` first, from the cursor. One index range read, eventually consistent.
2. **Open** (`GET /conversations/{id}/messages`): strongly consistent Query on `messages` by `conversation_id`, newest `seq` first, 50 per page; content over 64 KB is fetched from S3. If `state = archived`, the page comes from the S3 object instead. If the newest reply is `streaming`, the client attaches to its stream.
3. **Resume:** the next prompt goes through FR1; step 3 loads this chat's history as context.

**Archive pipeline** (keeps FR2's storage cheap)
1. Each send rewrites the chat's `archive_timers` row, so only a chat idle for 90 days has its row expired by DynamoDB TTL (within ~2 days of `archive_at`).
2. The deletion appears in DynamoDB Streams; the Archiver sets `state = archiving` with a condition that `updated_at` is unchanged (a new message aborts it), writes `archived_chats/{id}`, deletes the message items, then sets `archived`. A send during `archiving` gets 409 and retries (it lasts seconds).
3. Failures are retried from the stream; after 5 tries the event goes to a DLQ and alerts.

## 8. Deep Dive

### Component tech choices
- **Chat store: DynamoDB, not Cassandra or sharded Postgres.** Every access is a key plus a range (a chat's messages, a user's chats), and FR1 needs a conditional transaction across the message and chat rows. Cassandra's lightweight transactions take four round trips and can't span partitions; sharded Postgres would need resharding as data grows ~1 PB a year.
- **Reply buffer: Redis Streams, not Kafka or nothing.** Resume needs one short-lived stream per reply, read from an offset with a blocking tail; Kafka can't hold millions of tiny topics, and a shared topic would make a resuming client scan a partition. With no buffer, a reconnecting client sees nothing until the reply ends.
- **Streaming to the client: SSE, not WebSockets or polling.** Traffic is one-way per request, SSE is plain HTTP through gateways, and `Last-Event-ID` resume is built in. WebSockets need sticky connection state and a custom resume protocol; polling adds a round trip per chunk.
- **Routing: a custom Inference Router, not a round-robin load balancer.** Round robin ignores queue depth and throws away the prefix cache (Low cost).
- **Cold history: S3, not DynamoDB's infrequent-access class.** S3 is ~10× cheaper per GB than DynamoDB standard; the infrequent-access class is only ~2.5× cheaper.

### Availability (sends 99.9%, reads 99.95%)
- **GPU failures are the main risk.** A request with no tokens streamed yet is retried on another replica; a mid-reply failure continues elsewhere (Fault tolerance). If a region's pool is short of capacity, the router spills to another region (+~70 ms TTFT).
- **Overload degrades, then sheds.** Replicas queue by tier priority, not first-come; free-tier requests may go to a smaller model with a notice; a request queued over 10 s gets 503. The tradeoff: some users get a weaker model instead of an error.
- **Redis is off the critical path.** If it is down, replies still stream from memory and are saved; only resume, cancel and crash recovery stop working, and rate limits fail open.
- **Region outage:** each user's chats live in a home region, replicated to a second region by DynamoDB global tables (asynchronous). Writes move only on a declared failover, keeping each chat single-writer; the last ~1 s of messages before the outage can be lost.

### Fault tolerance (no lost or duplicated messages)
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Client disconnects mid-reply** (closed tab, network switch). | Generation continues; the client resumes from `Last-Event-ID`, or sees the full reply on reopen. | Cancel on disconnect: saves GPU time, but flaky mobile networks would cut replies; stopping is an explicit cancel. |
| **GPU replica crashes or times out mid-reply.** | The Chat Service resends the context plus the reply so far as an assistant prefill to another replica, so the reply continues where it stopped after a pause. After 2 failed retries: `status = partial, finish_reason = error`. Page when replica failures > 1% for 5 min. | Restart the reply: the user sees text replaced, and the GPU work is wasted. |
| **Chat Service crashes mid-reply.** | The reply's stream gets no entry for 15 s; the next send or open of that chat saves the buffered text as `partial` (≤ 1 s lost) and clears `active_generation_id`; the user can continue it. Alert when partial replies > 0.5%. | Checkpoint the text to DynamoDB every few seconds: ~100k writes/s at peak for a rare event the buffer already covers. Hand the generation to another instance: needs a job queue and an ownership protocol. |
| **Client retries a send** after a timeout. | `last_client_message_id` on the chat: the retry attaches to the existing reply. | A separate idempotency table: one more write per send, and one in-flight reply per chat makes the last ID enough. |
| **Two tabs send to one chat at once.** | The conditional write on `active_generation_id`: the second gets 409. | Queue the second prompt: its context would miss the reply still streaming. |
| **The final write fails** (throttling, timeout). | Retry with backoff and jitter for up to 30 s; the text stays in Redis for 5 min, and the dead-reply path above saves it if the instance gives up. Alert when final-write failures > 0.1%. | — |

### Low cost (GPU-seconds per reply)
Peak output is ~17.5M tokens/s (35k sends/s × 500), ~7k 8-GPU nodes at 2.5k tokens/s each. The levers:
- **Continuous batching:** a replica adds and removes requests at every decode step, so GPUs stay full without waiting for a batch to form. Batch size trades per-stream speed for throughput; the 30 tokens/s target sets it.
- **Prefix caching with chat affinity:** the system prompt's KV cache (the model's per-token attention state) is shared by every request. For history, the router hashes `conversation_id` to a preferred replica, moving to the next one on the hash ring if it is over 1.25× average load (consistent hashing with bounded loads). A follow-up that finds its KV cache prefills only the new ~100-token prompt instead of ~2k tokens. At ~0.3 MB per token (70B-class model, fp16), a 2k-token chat takes ~0.6 GB, so a node's ~2 TB of host RAM holds ~3k chats: about its last 10 minutes of traffic. Replies after that pay a full prefill.
- **Context budget of 32k with a rolling summary:** cost per turn grows with context, and an uncapped chat resends ~60k tokens per turn by turn 100. The summary changes only every ~12k tokens, so the cached prefix stays valid between updates. The tradeoff: details from long ago survive only as well as the summary keeps them.
- **Autoscaling:** GPU pools follow the daily cycle (peak ~3× average), scaled on queue depth.

### Performance
- **Waiting for the whole reply** would put ~13 s before any text (500 tokens at 40/s): replies stream over SSE, so text appears at TTFT.
- **Static batching** would make each request wait for a batch to fill and finish: continuous batching (Low cost) joins the next decode step.
- **A long prompt's prefill stalls every stream in its batch:** chunked prefill splits it into ~512-token pieces between decode steps, keeping other streams at ≥ 30 tokens/s.
- **Re-prefilling history every turn** would push TTFT past 1 s on long chats: prefix caching (Low cost) prefills only the new prompt when the cache is warm.

### Scalability (to 350k sends/s, 5 years of history)
The gateway, Chat Service and Inference Router are stateless and scale out; the rate-limit Redis takes one operation per send, sharded by user_id. GPUs grow linearly with tokens (~70k nodes at 10×), a capacity-planning problem rather than a design one. What needs work:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Open SSE connections:** ~500k now (35k/s × ~15 s per reply), ~5M at 10×. | Async I/O, ~50k connections per instance (~100 instances at 10×). Deploys drain: an instance stops taking sends and exits when its replies finish (≤ ~3 min for 8k tokens). | WebSockets: same connection count, plus sticky state. |
| **Redis Streams load:** one call per reply per second, ~5M/s at 10×; memory ~220 GB (each reply ~2 KB, kept 5 min after it ends). | Redis Cluster of ~50 shards, keyed by message_id. | One append per token: ~175M operations/s at 10×. |
| **DynamoDB writes:** ~6 item writes per send (FR1 steps 2 and 6), ~2M/s at 10×. | Partitioned by `conversation_id`, and one reply per chat at a time means no hot key; the user index takes one write per send per user. | — |
| **History storage:** ~2.5 TB/day (1B sends × ~2.5 KB), ~0.9 PB/year now, ~9 PB/year at 10×. | Chats idle 90 days move to S3 (archive pipeline), assuming most are never reopened; reopening reads one S3 object (~100 ms, within the 300 ms target), and a send copies it back. | Keep everything in DynamoDB: ~10× the storage cost. |
