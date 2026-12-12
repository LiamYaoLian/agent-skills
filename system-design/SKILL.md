---
name: system-design
description: Write a concise system design doc (requirements, key decisions, constraints, API, schema, architecture diagram, request flows, deep dive into how each chosen non-functional requirement is met). Use when the user asks to design a system, write a design doc, or prepare a system design interview answer.
---

# System Design Doc

Write the doc with exactly these sections, in this order. Go straight from the title to section 1, with no introduction: the functional requirements already say what the system does. Be concise: bullets and tables, not paragraphs. If a requirement is unclear, state your assumption in one line and move on. Name endpoints, parameters, fields, tables and topics so they read without explanation (`GET /click-redirect?token=…`, not `GET /c?t=…`; `timezone`, not `tz`). Prefer everyday words to the industry's jargon (`flight_number`, not `callsign`; `altitude`, not `pressure_altitude_ft`). If a clear name isn't enough, gloss a term a reader may not know (e.g. watermark) in a few words in parentheses the first time it appears; don't explain it again later.

**Choose the simplest design that meets the requirements.** Start from the naive design, and add a service, store, copy or mechanism only if a requirement or a section 3 number fails without it.
- **Don't invent the need for it.** If the user gives no scale, assume the smallest scope that is realistic for that system: one facility for air traffic control, not the whole country (but all users for Dropbox). Likewise, don't set targets stricter than the system needs.
- **Don't import a choice from a familiar design.** A well-known product's architecture or an example doc's choice belongs here only if this system's own numbers call for it too.
- **Server-to-client updates: start from the client polling.** Hold a connection open (WebSocket, SSE) only if a number rules polling out: polling often enough for the latency target would mean more requests than the servers can take, or mostly empty answers. Decide each direction and kind of message on its own need: a client that uploads often doesn't need a held connection for the rare messages coming down.
- **Larger scope is a footnote:** say what it would add (more regions, a second full copy) in a line or two at the end of Scalability, and don't design it.
- **Count mechanisms, not just boxes.** Before removing a store or service, count what its job would add elsewhere (reloading after a restart, catching up, keeping copies in sync). Count what a choice brings when you add it, too: a held connection brings a service to hold it, routing each message to the server holding it, and catching up after a reconnect. Keep whichever version leaves less to build and explain.
- **Use a queue where a direct write falls short:** to absorb bursts, replay what was missed, hand off slow work, or feed several consumers a heavy stream.
- **Keep workers from clobbering each other with the simplest tool that fits.** A write conditional on what the worker read (a status or version) is enough when workers rarely pick the same item. When many poll the same queue, lock the item so others skip it (in SQL, `FOR UPDATE SKIP LOCKED`) and do the short step in that transaction. Use a lease only when a step is too slow to hold a lock and a connection through; its writes must still check the lease is theirs (`WHERE claim_id = …`), since a stalled worker can wake after it ran out.
- **Merge services that do the same job, but not queue consumers that do different ones** (live display, conflict checks, storage), even at low traffic: kept separate, each reads at its own pace, and one that is slow or crashes doesn't stop the others.

**Be brief and clear.**
- **State each fact once** and refer back to it.
- **Give the conclusion, not the working:** one line per bottleneck or tradeoff, with the number that decides it and its basis in a few words ("~90 GB: 1.8B IDs × 50 B"). Drop config parameter names, arithmetic steps and rare edge cases unless a decision depends on them.
- **Say the effect before the internals:** "one user's commits run one at a time, since each takes a number from the same row", not "commits queue on the `next_seq` lock".
- **Explain mechanisms that aren't obvious** (how events are batched, what happens on a cache miss), and skip standard practice (a stateless service behind a load balancer, a managed multi-AZ database). This is about text: the section 7 diagram still shows the gateway and load balancer by default.

**Make the important parts stand out.** A reviewer or interviewer should find what to judge without digging:
- **Main path in view, minor detail folded.** Keep visible what the design stands or falls on: the key decisions, the normal flow, the biggest risks. Put the rest right below the part it belongs to, in a `<details>` block whose `<summary>` names what's inside (`Edge cases: late events, abandoned uploads`); leave a blank line after `</summary>` and before `</details>` so the Markdown renders. Fold edge cases, secondary endpoints, paging and expiry rules, and routine tech choices. Never fold something a key decision depends on, and cut detail nobody would ask about instead of folding it. Inside the block, start each bullet with a bold label for its case (**Late S3 event:**) and bold the outcome or rule to check (**409**, **last wins**), so a reviewer who opens it can scan for what needs review.
- **Bold only what the reader should remember:** a keyword or a number, not a whole sentence, and at most two or three per line. Sections 1–4, 8 and 9 say what to bold. This applies to folded text too. Bold text must say something on its own: what is done or guaranteed (**any instance can serve any device**), not just a component's name (**Redis**). The section 7 diagram and the section 8 steps are exceptions, with their own rules. If most of a line is bold, nothing stands out.

**User / identity:** unless the system *is* IAM (auth, accounts, sessions, permissions), do not design user storage, signup, login, or identity. Assume a User Service owned by another team that you call for user ids and profile lookups; treat auth as a gateway concern (validated token / caller identity passed in). Put "own user/auth" under Out of scope. For any service another team owns, say what you call it for and stop there: not how it works inside, and not as the mechanism behind your own design.

## 1. Functional Requirements
Numbered list (FR1, FR2, …) of what users can do, with the keywords in bold: the action, and any limit that shapes the design ("A user **uploads** a file, up to **50 GB**"). Core features only; put anything else under "Out of scope".

## 2. Non-Functional Requirements
Always required (never "not prioritized"):
- **Consistency vs. availability (CAP):** for each FR or kind of data, which wins during a network partition (CP vs AP) and why. This is *distributed* consistency: whether every replica returns the same latest value (or stale/diverged reads are allowed). Do **not** conflate it with ACID/transactional consistency (atomicity, isolation, single-store invariants)—those belong under correctness if they matter. Also state the client-visible read model when useful (strong, read-your-writes, eventual); it often differs per operation, e.g. reads AP, unique-ID creation CP. Explain a CP choice in a sentence (what fails during a partition and why that's acceptable); an AP or eventual choice needs only its label and at most a few words.
- **Performance**: latency for online paths (e.g. p99 < 200 ms); throughput, freshness or completion time for batch/async paths (e.g. nightly job done in 2 h). Bold the target numbers.

Scalability is always covered too, but its numbers go in section 3 and its analysis in the deep dive.

Then pick only the 1–3 others that matter most for this system, most important first; the deep dive follows the same order. Give every requirement, required or picked, a target number where possible (e.g. 99.9% available). Write each picked requirement's target as a short phrase a newcomer can still follow ("No committed version lost: 11 nines for files, RPO 0 for metadata"), not sentences about mechanisms: those go in its deep dive. Bold its keywords ("**No committed version lost**"). Set targets on the component that must meet them: a dependency that fails open can have a looser one.
Candidates: availability, correctness, durability, audit, security, fairness, low cost. The ones that overlap:
- **Availability**: an uptime/success-rate target ("can users use it?"). Redundancy and failover go in its deep dive.
- **Correctness**: results are right, with or without failures (concurrency, business rules, ACID/transactional invariants, no double-apply after a retry). Not the same as CAP C. Pick it over availability when a wrong result is worse than downtime.
- **Durability**: acknowledged data is never lost.

**Fault tolerance is not a requirement:** it is how availability, correctness and durability hold when components fail, it has no target of its own, and listing it next to them blurs goal and mechanism. Don't list it here or under "Not prioritized"; cover it in the deep dive under the requirement each failure threatens.

End with: **Not prioritized:** every candidate you didn't pick, each with a few words on why ("covered under X" is fine). Each candidate appears exactly once, chosen or not.

## 3. Constraints
Only the starting numbers the design builds on, stated as assumptions. Peak traffic and data size already include expected growth (say so in one line), so don't add a growth target or work out numbers for "now" and "at 10×". Bold only the numbers a decision depends on (e.g. the peak that rules out polling), not every number. Groups:
- **Traffic:** users or DAU, read and write QPS (average and peak).
- **Data:** number of entities, typical object size, retention.
- **Fixed limits:** budget, existing tech, regulations, third-party SLAs; leave the group out if there are none.

No derived math here beyond converting daily totals to per-second rates: do estimates (storage, bandwidth, memory, shard counts) in the deep dive, where they justify a decision. For latency budgets and per-operation costs, use [references/latency-numbers.md](references/latency-numbers.md).

## 4. Key Decisions
The 4–6 decisions that make or break this design, hardest first, so that someone who reads only this section can review the design or present it. One table: `# | Hard problem | Decision | Rejected, and why | Cost we accept`, each cell a short phrase, with the decision's keywords in bold. Argue for a key decision only here (plus a comparison table in section 9 if one needs it): give each rejected option its reason here, with the number that rules it out if there is one.
- **Reject the strongest version of the simpler option,** not a weak variant (polling at the slowest rate the target allows, not every 2 s), and compare its number with traffic the design already carries.
- Start from the problem, not the technology ("Two devices edit the same file, maybe offline", not "Concurrency control").
- **Key or routine?** Imagine swapping the choice. If the schema, API or a main flow would have to change, it's key (sharding by user, pushing a nudge and pulling the data). If the rest of the design stays the same, it's routine (Redis or another pub/sub for the nudge, SSE or WebSockets once a held connection is needed) and goes in section 9's tech choices. Whether to hold a connection at all, rather than poll, is key: the API and flows change. There is no middle group, and no choice appears in both.
- Every decision has a cost; if you can't name one, it isn't a key decision.

Later sections point back by number ("decision 3") on the flows and deep dives that carry a decision out, and explain how it works instead of arguing for it again.

## 5. API
Show the endpoints the main flows use, grouped by FR; fold secondary ones (e.g. delete, rename, batch) together with paging, expiry and auth rules.

List only the fields that an FR, a flow or a decision uses, here and in section 6, not everything the real system would store. If several endpoints share a group of fields, define it once at the top (`position` means `{lat, lng, altitude, speed, heading, report_time}`) and use its name.

One line per endpoint, mapped to its FR, as `METHOD /path?params -> response`: give a parameter an example value when that explains it (`timezone=America/New_York`), and explain a response field a reader may not get with a short `// comment` inline (`final // reconciled`). If the endpoint returns a list, pagination goes in the line too (`&cursor -> {items, next_cursor}` or `&page`), with a few words in the folded block on why that kind (e.g. cursor, not page number: pages don't shift when new rows arrive, and each page seeks instead of skipping rows). Otherwise, state the response's size cap (e.g. at most 10k buckets). Below a visible endpoint, only behavior a key decision depends on, in a few words (idempotency key, the error code for a conflict).

## 6. Database Schema
One table with a row per entity we store (not tokens in a URL or in-memory state), named with its store (e.g. Postgres `ads`, Kafka `clicks`): its fields, with types where not obvious, and keys marked inline (`ad_id (PK), advertiser_id (index), …`, likewise partition/shard and sort keys), so no separate key column. Add a storage setting (format, partitioning, TTL) only when a design decision depends on it (e.g. Parquet, because reconciliation scans columns); leave out partition counts, replication factors and the like.
- **The same fields in two stores share a row** (Kafka `clicks`, saved to S3 `raw_clicks/`). A copy with a different key or structure gets its own.
- **No row for data that stays with another team, or for static config.**
- **Name a conditional key for what it is:** "partial unique index on `driver_id` (status accepted, arrived or in_progress)", not "unique while active", which reads like a plain unique key that would let a driver have only one ride ever.
- **Start from the plainest layout,** flat rows and one key per item, and nest or pack fields only for a reason you can name (a map tile's counts are always read and replaced together).

## 7. High-Level Architecture
A Mermaid `flowchart` showing the client, the API gateway and load balancer, services, queues, caches, stores and the external systems a main flow goes through. A reader should see the names first:
- **Each node is a bold name, then its role in 2–5 words on the next line:** `AS["<b>Airspace Service</b><br/>live positions, conflict checks"]`. Leave out instance counts, protocols, intervals and mechanisms; other sections have them. Use the same names in the text.
- **By default, put an `API Gateway & LB` node between the client and our services**, even in a small system: `GW["<b>API Gateway & LB</b><br/>auth, routing, load balancing"]`. Client traffic can skip it when there's a reason, such as a CDN download, a presigned S3 upload or WebRTC media. Decide server-to-server calls case by case: a partner calling our public API goes through it, while another team's backend on the same private network can call the service directly. Section 8 steps name it only where it does something the design relies on.
- **Color by kind** with `classDef` (client, our services, stores, external systems), with a one-line legend below. Call the client `Client`, and write "external" on systems other teams own.
- **Label an arrow** only if what it carries isn't obvious. Use `flowchart TB` if left to right would be more than about 5 nodes wide, since GitHub shrinks wide diagrams until the text is hard to read.

If an external system only supplies data the design reads, such as reference data loaded into a table, leave it out of the diagram and say where the data comes from in a one-line assumption in section 1.

No list describing the components: section 8 explains them.

## 8. How Each Functional Requirement Works
For each FR, the main path as numbered steps, usually 1–4, each usually **one sentence: which component does what, and where the data goes next**. Take more only where a key decision needs it, such as what one transaction contains. Use a Mermaid `sequenceDiagram` instead only if the order of calls is hard to follow in text.
- **Write it the way you'd say it in an interview:**
  - Good: "The **Ingest Service validates** reports and **publishes** them to **Kafka**, partitioned by `aircraft_id` to preserve per-aircraft order."
  - Too wordy: "**Receive:** ground stations stream reports to the Ingest Service, which drops invalid ones, including any with a `report_time` over 2 s ahead or 10 s behind. **Publish:** it writes the rest to Kafka."
- **Bold the components and what each one does**, so the bold words alone read as the flow: Ingest Service validates, publishes, Kafka. Leave reasons and conditions plain, and put no label in front of the step.
- **Name the concrete operation** (`GEOADD`, partition key, conditional `UPDATE`), and give a reason only if it isn't obvious, in a few words.
- **Keep a detail in a step only if the main path or a key decision needs it.** A 409 on a stale `base_version` stays, because it's how conflicts are caught; the exact range of valid timestamps doesn't. Validation rules, thresholds, retries and failure handling often don't need to be there: fold those a reviewer is likely to ask about, one or two sentences each, or put them in the deep dive.
- **Follow a message to every consumer:** if several consumers read the same topic, give each its own step under the FR that publishes it ("The **History Writer**, a separate consumer, **saves** them to **Postgres** `track_points`"). A longer async pipeline that one FR starts and another reads (e.g. aggregation) gets its own block right after the FR that starts it.

## 9. Deep Dive
First a **Component tech choices** subsection with the routine choices only, folded: one line per store, queue, stream processor, cache and batch job on the data path that section 4 doesn't already settle, naming what was chosen, the one or two main alternatives, and why not (e.g. "Raw log: S3, not a ClickHouse table or Cassandra: …"). Above the fold, one line says which components section 4 covers. Other subsections refer to it instead of repeating it. If a key decision needs a fuller comparison, give it its own short table right after this subsection. For batch compute choices (e.g. ClickHouse reading S3 vs Spark), use [references/tech-choices.md](references/tech-choices.md). Then one subsection per requirement picked in section 2, titled with that requirement, then one for performance, and last one for scalability (using the section 3 numbers). In each, start with the biggest risk to that target, then explain how the design meets it and what tradeoff it costs; order items by importance. In each item, bold the decision or mechanism first (**S3 Intelligent-Tiering**, **stays locked until the commit ends**). Bold a number only if it's the reason an option was ruled out (polling: **~3M requests/s**), not if it only describes the result (prices, shard counts, estimated savings). In tables, bold the issue and the key words of its resolution; leave the rejected options plain. Under availability, correctness, durability and scalability, write each item as issue → resolution → not chosen (a reasonable option you rejected, if there is one, and why not), e.g. as a table. If a key decision already settles an issue, name the decision in one line instead of giving it a row. Consistency vs. availability gets no subsection: section 2 states each operation's choice, and section 8 shows the mechanism. Pull in whichever of these apply to that requirement, for example:
- **Failure modes** (this is where fault tolerance goes: under availability, correctness or durability, whichever the failure threatens): for a component failure, say what fails, the mechanism that handles it (replicas, failover, retries, idempotency), and which requirement it gives up meanwhile (e.g. writes rejected during leader election: correctness over availability). Also race conditions (and the lock/version/transaction that prevents them), a worker that stalls and writes after its work went to another, partial failures, downstream timeouts, retries (backoff + jitter), idempotency (keys, dedup), and what happens after max retries (DLQ, alert, compensation, manual repair). For every failure that doesn't recover on its own, say how you find out: the metric and the alert threshold (e.g. page when dropped events > 0 for 1 min, warn when consumer lag > 5 min). You may assume highly available infrastructure (e.g. multi-AZ Kafka, a managed database) stays up: state the assumption and what breaks if it doesn't in one line, and build no fallback for it (no local spool or second queue) unless the user asks.
- **Optimizations** (only under performance): start from the naive solution (e.g. read the database on every request, aggregate raw rows at query time). For each target it would miss, name what you add (cache, precomputed rollups, batching, async work, CDN) and why it's needed, one line each. A target the naive solution already meets gets no line, and don't show the latency arithmetic.
- **Scaling bottlenecks** (only under scalability; performance covers a single request): each thing that could break at the section 3 peak or data size (hot keys/partitions, DB writes, fan-out, a single coordinator, state size), including sinks and batch jobs, with the number that limits it (requests/s, memory, file count) and its resolution (sharding, caching, batching, async, replicas). Components that simply scale out get one line, not a row. Follow a hot key through every tier it can reach (CDN, local cache, shared cache, DB partition) and check each one holds when the tier above it fails or goes cold (outage, mass expiry, restart); a single DB key can't be split, so bound its read load with the tiers above and spread hot writes yourself (sharded counters, async aggregation).

## Before you finish
Reread the doc as a reviewer and fix what breaks the rules above. In particular:
1. **Simplicity:** try removing or merging each service, queue, store, copy, held connection and mechanism, and check that each key decision's choice beat the naive option on this system's numbers, not on a familiar answer. If the requirements are still met and its job doesn't just move elsewhere, leave it out. After changing a requirement or a decision, recheck every choice whose reason depended on it (a queue kept for two consumers may now have one).
2. **Focus:** read only section 4, the bold text and the unfolded steps. They should be enough to explain the design and defend its tradeoffs.
3. **Entry point:** if an arrow in the diagram goes straight from the client to one of our services, check that it skips the `API Gateway & LB` for a reason, not by oversight.
4. **Bottlenecks:** go through every component in the diagram and check that it holds at the section 3 peak and data size.
5. **Clarity:** a newcomer could follow every name and step.
6. **Consistency:** numbers, limits and claims agree across sections (timeouts vs buffers, targets vs mechanisms).
7. **Length:** aim for under ~3,000 words, tables, diagrams and folded blocks included. If it's over, cut working, repeats and standard practice. If it's still over, leave it: go past 3,000 rather than cut a key decision, a main flow or a major risk.
