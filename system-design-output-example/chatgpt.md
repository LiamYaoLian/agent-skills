# ChatGPT Design Doc

## 1. Functional Requirements
- **FR1** A user **sends a prompt** in a new or existing chat and gets an AI reply, **streamed** as it is generated.
- **FR2** A user **lists past chats**, opens one, and **resumes** it: the next prompt is answered with the chat's **earlier messages as context**.
- **Out of scope:** own user/auth, file/image/voice input, tools (web search, code execution), editing or regenerating earlier messages, sharing, search across chats, renaming and deleting chats, content moderation, billing, model training.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Send (FR1): CP per chat.** If the chat's row can't be written, the send fails, rather than answering from history that isn't saved. **Open a chat (FR2): CP, read-your-writes**, so a finished reply is always there on reopen; during a partition the open fails and the client retries. **Chat list (FR2): AP, eventual** (~1 s behind). |
| **Performance** | Time to first token (TTFT): p95 **< 1 s** for inputs up to 8k tokens, **< 3 s** at 32k. Streaming: **≥ 30 tokens/s** per reply at p95. Server side, chat list p99 **< 200 ms**, open chat p99 **< 300 ms**. |

**Picked**
| Requirement | Target |
|---|---|
| **Availability** | **99.9% of sends get a complete reply** (rate-limited sends excluded); reads 99.95%. |
| **Fault tolerance** | **No lost or duplicated messages** when a client, GPU server or Chat Service instance fails; at most the last 1 s of a reply is lost. |
| **Low cost** | **Least GPU time per reply**, since GPUs are almost all of the cost: a follow-up within ~10 min usually processes only its ~100 new tokens, not ~2k of history. |

**Not prioritized:** correctness (its one rule, one reply at a time per chat, is decision 2), durability (DynamoDB keeps 3 copies across AZs), audit (no regulatory need), security (standard: TLS, an ownership check on every chat), fairness (rate limits and tier priority, under Availability).

## 3. Key Decisions
The rest of the doc shows how these work. Folded blocks hold edge cases and routine choices.

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | A reply takes ~13 s, and clients disconnect midway. | The reply **runs on the server, not the connection**, and is **copied to a short-lived buffer every second**, so any instance can resume it. | Stop on disconnect: flaky mobile networks would cut replies. Copy to the database instead: ~500k extra writes/s at peak. | GPU time on replies nobody is watching |
| 2 | Two tabs, or a retry, send to the same chat at once. | **One reply at a time per chat**: one transaction saves the prompt and an empty reply, **only if no reply is streaming**. | Queue the second prompt: it was written without seeing the first reply. A Redis lock: a failover can lose it, and two replies interleave. | The second tab gets an error |
| 3 | The model rereads the history every turn: ~60k tokens by turn 100. | **Cap the input at 32k tokens**: a **rolling summary** plus the recent messages. | Send everything: cost grows every turn until the window is full. Recent messages only: forgets how the chat began. Search for relevant messages: changes the input every turn, which defeats #4. | Old details survive only if the summary kept them |
| 4 | Even capped, reprocessing history wastes GPU time. | **Send a chat back to the GPU server that still has its history cached**, unless that server is overloaded. | Round robin: nearly every follow-up reprocesses ~2k tokens instead of ~100. | Less even load, and a custom router |
| 5 | Atomic sends at 35k/s, on data growing ~1 PB a year. | **DynamoDB, partitioned by chat**; a user's chat list is an **asynchronous index**. | Sharded Postgres: resharding as data grows. Cassandra: its conditional writes can't span the chat and message tables. | A new chat can show up in the list ~1 s late |
| 6 | Chats are kept for good, but most are never reopened. | **Move chats idle for 90 days to S3**, one object per chat. | All in DynamoDB: ~10× the price per GB. Its infrequent-access class: still ~4× S3. | An archive pipeline; the first send to an old chat is slower |

## 4. Constraints
Assumed numbers, with expected growth already included.

- **Traffic:**
  - 100M DAU, ~10 prompts each: 1B sends/day, ~12k/s average, **~35k/s peak**.
  - Chat-list and open-chat reads: ~800M/day, ~10k/s average, ~30k/s peak.
- **Data:**
  - Prompt ~100 tokens (~0.4 KB), up to 100k. Reply **~500 tokens** (~2 KB), up to 8k.
  - ~10 turns per chat; the model input averages **~2k tokens** with history.
  - Chats **never expire**; plan for 5 years of history.
- **Fixed limits:** our own GPU servers (8 GPUs each) run a model with a 128k-token window at **~2.5k output tokens/s per server**, ~40 tokens/s per reply (assumed).

## 5. API
**Send and stream (FR1)**
- `POST /conversations {model, content, client_message_id // idempotency key} -> text/event-stream`: creates a chat and streams its first reply.
- `POST /conversations/{conversation_id}/messages {content, client_message_id} -> text/event-stream`: also how a past chat is resumed (FR2). **409 if a reply is already streaming**; a **retry with the same `client_message_id` joins the existing reply**.
  - Events: `message_start {conversation_id, user_message_id, assistant_message_id}`, `delta {text}` with `id: <char_offset>`, `message_end {status: complete|partial // cut short, finish_reason: stop|length|cancelled|error}`.
- `GET /conversations/{conversation_id}/messages/{message_id}/stream` with header `Last-Event-ID: <char_offset>` `-> text/event-stream`: continues a reply **from where the client stopped**.

**List and open (FR2)**
- `GET /conversations?limit=30&cursor -> {items:[{conversation_id, title, updated_at}], next_cursor}`
- `GET /conversations/{conversation_id}/messages?limit=50&before_seq -> {messages:[{message_id, seq, role: user|assistant, content, status: complete|streaming|partial}], next_before_seq}`

<details>
<summary>Cancel, paging, access, and error codes</summary>

- **Cancel (stop button):** `POST /conversations/{conversation_id}/messages/{message_id}/cancel -> 202`. The reply stops **within ~1 s** and is kept as `partial`.
- **Paging:** **cursors, not page numbers**, since active chats jump to the top of the list and would shift pages. Messages page **backwards from the newest**.
- **Access:** signed bearer token on every call; another user's chat gets **404**.
- **Limits:** **429** with `Retry-After` past the user's rate limit, **503** when the GPU queue is full, **413** for a prompt over 100k tokens.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| DynamoDB `conversations` | conversation_id (PK), user_id, title, model, created_at, updated_at, next_seq, active_reply_id (message_id of the reply being streamed, or null), last_client_message_id, summary, summary_upto_seq (last message the summary covers), state: active\|archiving\|archived |
| DynamoDB index `conversations_by_user` | user_id (partition key) + updated_at (sort key), title |
| DynamoDB `messages` | conversation_id (partition key) + seq (sort key), message_id, role, content (or content_ref to S3 above 64 KB, since items cap at 400 KB), token_count, status, finish_reason, created_at |
| DynamoDB `archive_timers` | conversation_id (PK), archive_at (TTL: last message + 90 days) |
| Redis stream `reply:{message_id}` | the reply's text, one entry per second; expires 5 min after the last entry |
| Redis sorted set `live_replies` | message_id and conversation_id, sorted by last entry time; removed when the reply is saved |
| S3 `message_bodies/{message_id}` | content of messages over 64 KB |
| S3 `archived_chats/{conversation_id}/{next_seq}` | all messages of an archived chat, gzipped JSON; `next_seq` makes each archiving's key unique |

## 7. High-Level Architecture
```mermaid
flowchart LR
  C[Web / mobile client] --> GW[API Gateway<br/>auth, rate limit]
  GW --> CS[Chat Service<br/>save messages, build context,<br/>run and stream replies]
  CS --> DB[(DynamoDB<br/>chats, messages)]
  CS --> S3[(S3<br/>large messages,<br/>archived chats)]
  CS --> RS[(Redis<br/>reply buffer,<br/>cancel flags)]
  GW -->|rate-limit counters| RS
  CS --> IR[Inference Router<br/>pick GPU server by<br/>cached history and load]
  IR --> GPU[GPU servers<br/>main model, small model<br/>for titles and summaries]
  DB -->|timer expired| AR[Archiver<br/>idle chats to S3]
  AR --> S3
  AR --> DB
```

## 8. How Each Functional Requirement Works
**FR1 Send a prompt** (`POST /conversations/{conversation_id}/messages`; decisions 1–4)
1. **Save:** the Chat Service writes the prompt and an empty reply (`status = streaming`) at the chat's next two `seq` numbers and sets `active_reply_id`, in **one transaction**. It succeeds **only if no reply is streaming** and `client_message_id` isn't the last one used.
2. **Build context:** system prompt, then `summary`, then the messages after it, **newest first until 32k tokens**, using each message's stored `token_count`.
3. **Route:** the Inference Router hashes `conversation_id` to **the chat's usual GPU server**, or the next one on the hash ring if that server is **over 1.25× average load**.
4. **Stream:** tokens go **straight from memory to the client** over SSE. **Once a second**, the instance also appends the new text to the Redis buffer. An entry is written even with no new text, so it doubles as a **heartbeat**.
5. **Finish:** one transaction saves the full reply and clears `active_reply_id`, **only if it still points to this reply**. If over 24k tokens now follow the summary, a small model **folds the oldest half into `summary`** in the background.

**Reconnect** (`GET …/stream`; decision 1): **any instance** reads the Redis buffer from `Last-Event-ID` and follows it to the end. If the buffer has expired, the saved reply comes from DynamoDB.

<details>
<summary>Edge cases: retries, new chats, dead replies, cancel, long prompts</summary>

- **Save rejected:** same `client_message_id` → **join that reply**, finished or not; a live reply → **409**; a dead one (no heartbeat for 15 s) → **save it as `partial`**, then retry the save.
- **New chat:** `conversation_id` is **a hash of the user and `client_message_id`**, so a retry finds the first chat instead of creating a second.
- **Archived chat:** the send first **copies the messages back** from S3.
- **Cancel:** sets a flag in Redis that the instance **reads with its next append**; it then stops the GPU request.
- **Prompt over 32k tokens:** sent **whole, without history**.
- **Title:** the small model writes it after the first reply; until then the list shows **the prompt's first 50 characters**.

</details>

**FR2 List, open and resume a chat** (decisions 5, 6)
1. **List:** one range read on `conversations_by_user`, **newest `updated_at` first**.
2. **Open:** a **strongly consistent** read of the chat's newest 50 messages, or of its **S3 object if archived**. If the last reply is still streaming, the client **joins it** through Reconnect.
3. **Resume:** the next prompt goes through FR1, whose step 2 **loads this chat's history**.

**Archive pipeline** (decision 6)
1. **Wait:** every send resets the chat's `archive_timers` row, so **only an idle chat's timer expires**. DynamoDB then deletes the row, possibly a few days late, and its change stream tells the Archiver.
2. **Lock:** the Archiver sets `state = archiving` **only if the chat is still idle**.
3. **Move:** it **writes the S3 object first**, then deletes the messages from DynamoDB and sets `archived`.

<details>
<summary>Edge cases: use during archiving, failures</summary>

- **Send or open during `archiving`:** **409**, and the client retries; it lasts seconds.
- **Archiver crash:** the change event is redelivered. If the S3 object already exists, the copy is complete, so the retry **only finishes the deletes**. After 5 tries it goes to a dead-letter queue, and **any entry there pages**, since that chat stays locked.

</details>

## 9. Deep Dive

### Component tech choices
The chat store, routing and cold storage are decisions 4–6. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: Redis Streams, SSE, GPU batching</summary>

- **Reply buffer: Redis Streams**, not Kafka. Each reply needs **its own short-lived stream, read from an offset**; Kafka can't hold millions of tiny topics.
- **Streaming to the client: SSE**, not WebSockets. Traffic is **one-way**, and `Last-Event-ID` resume is built in.
- **GPU batching: continuous** (requests join and leave at every token), not fixed batches. GPUs stay full, and **no request waits for a batch to fill**.

</details>

### Availability: 99.9% of sends get a complete reply
The main risk is **GPU servers failing or running out**.
- **Failure:** the reply **continues on another GPU server** (Fault tolerance).
- **Regional shortage:** the router **uses another region's GPUs**, adding ~70 ms to TTFT.
- **Overload:** GPU queues go **by tier, not first come**. Free users may get **a smaller model, with a notice**; a request queued over 10 s gets 503. The tradeoff: weaker answers instead of errors.
- **Redis outage:** **replies still stream and get saved**. Reconnect and cancel stop working, rate limits are not enforced, and a reply whose instance crashed blocks its chat until Redis is back.
- **Region outage:** chats are copied asynchronously to a second region, which takes writes **only after a declared failover**, so a chat never has two writers. The last ~1 s of messages can be lost.

### Fault tolerance: no lost or duplicated messages
The main risk is **a server dying mid-reply**. Disconnects are settled by decision 1, and simultaneous sends and retries by decision 2. What's left:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **GPU server dies mid-reply.** | The Chat Service sends the context **plus the reply so far** to another server, which **continues the text** after a pause. After 2 failed retries, the reply is saved as `partial`. Page when GPU server failures > 1% for 5 min. | Restart the reply: the user sees text replaced, and the GPU work is wasted. |
| **Chat Service instance dies mid-reply.** | After 15 s without a heartbeat, the buffered text is **saved as `partial`** and the chat unlocked, by the chat's next send or open or by **a sweep of `live_replies` every minute**, before the buffer expires. Alert when partial replies > 0.5%. | Hand the reply to another instance: needs a job queue and an ownership protocol for a rare event. |
| **A live reply is taken for dead** (a long stall). | Its final save finds `active_reply_id` changed and **writes nothing**; the `partial` text stands. | — |
| **The final save fails.** | Retry with backoff and jitter for 30 s, **still sending heartbeats**; after that, the sweep saves it from the buffer. Alert when failures > 0.1%. | — |

### Low cost: least GPU time per reply (decisions 3, 4)
The main cost is **output**: ~17.5M tokens/s at peak (35k × 500), or ~7k GPU servers. Input adds to it whenever history is reprocessed.
- **How long history stays cached:** the KV cache (the model's saved state for text it has read) **moves to the server's main memory** between turns. At ~0.3 MB per token, 2 TB holds ~3k chats, about the last 10 minutes of traffic. Later follow-ups reprocess the whole input.
- **The summary doesn't defeat the cache:** it **changes only every ~12k tokens**, and the input before the new prompt stays identical in between.
- **Batch size:** larger batches cost less per token but slow each reply; we use **the largest that keeps 30 tokens/s**.
- **Autoscaling:** GPU servers **follow the daily cycle** (peak is ~3× average), scaled on queue depth.

### Performance
Streaming puts text on screen at TTFT instead of after ~13 s, and cached history (decision 4) keeps TTFT low on follow-ups. One more thing is needed:
- **A long prompt would stall every other reply on its GPU server** while it is read in: **process it in ~512-token pieces** between output tokens, so the others stay at ≥ 30 tokens/s.

### Scalability
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Open streams:** ~500k at peak (35k/s × ~15 s), ~20M tokens/s to forward. | ~10k streams per instance, so ~50 instances. On deploy, an instance **takes no new sends and exits when its replies finish** (up to ~4 min for 8k tokens). | Cut streams on deploy: every release would leave partial replies. |
| **Reply buffer:** ~500k appends/s; ~22 GB of text (11M replies × 2 KB). | **One append per second**, not per token; ~10 Redis shards, by message_id. | One append per token: **~20M/s**. |
| **Database writes:** ~200k/s (6 rows per send). | Partitioned by chat, and **one reply at a time means no hot chat**. | — |
| **History:** ~2.5 TB/day, ~4.5 PB in 5 years. | Archiving (decision 6) keeps DynamoDB at **~90 days of data plus active chats**. Opening an archived chat reads one S3 object (~100 ms), within the 300 ms target. | — |

The gateway, Chat Service and router are stateless and scale out.
