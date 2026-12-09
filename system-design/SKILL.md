---
name: system-design
description: Write a concise system design doc (requirements, constraints, API, schema, architecture diagram, request flows, deep dive into how each chosen non-functional requirement is met). Use when the user asks to design a system, write a design doc, or prepare a system design interview answer.
---

# System Design Doc

Write the doc with exactly these sections, in this order. Be concise: bullets and tables, not paragraphs. If a requirement is unclear, state your assumption in one line and move on. Name endpoints, parameters, fields, tables and topics so they read without explanation (`GET /click-redirect?token=…`, not `GET /c?t=…`; `timezone`, not `tz`). If a clear name isn't enough, gloss a term a reader may not know (e.g. watermark) in a few words in parentheses the first time it appears; don't explain it again later.

**User / identity:** unless the system *is* IAM (auth, accounts, sessions, permissions), do not design user storage, signup, login, or identity. Assume a User Service owned by another team that you call for user ids and profile lookups; treat auth as a gateway concern (validated token / caller identity passed in). Put "own user/auth" under Out of scope.

## 1. Functional Requirements
Numbered list (FR1, FR2, …) of what users can do. Core features only; put anything else under "Out of scope".

## 2. Non-Functional Requirements
Always required (never "not prioritized"):
- **Consistency vs. availability (CAP):** for each FR or kind of data, which wins during a network partition (CP vs AP) and why. This is *distributed* consistency: whether every replica returns the same latest value (or stale/diverged reads are allowed). Do **not** conflate it with ACID/transactional consistency (atomicity, isolation, single-store invariants)—those belong under correctness / fault tolerance if they matter. Also state the client-visible read model when useful (strong, read-your-writes, eventual); it often differs per operation, e.g. reads AP, unique-ID creation CP. Explain a CP choice in a sentence (what fails during a partition and why that's acceptable); an AP or eventual choice needs only its label and at most a few words.
- **Performance**: latency for online paths (e.g. p99 < 200 ms); throughput, freshness or completion time for batch/async paths (e.g. nightly job done in 2 h).

Scalability is always covered too, but its growth target goes in section 3 and its analysis in the deep dive.

Then pick only the 1–3 others that matter most for this system, most important first; the deep dive follows the same order. Give every requirement, required or picked, a target number where possible (e.g. 99.9% available). Write each picked requirement's target as a short phrase a newcomer can still follow ("No committed version lost: 11 nines for files, RPO 0 for metadata"), not sentences about mechanisms: those go in its deep dive. Set targets on the component that must meet them: a dependency that fails open can have a looser one.
Candidates: availability, correctness, fault tolerance, durability, audit, security, fairness, low cost. The ones that overlap:
- **Availability**: an uptime/success-rate target ("can users use it?"). Redundancy and failover go in its deep dive.
- **Fault tolerance**: results stay right when components fail (partial failures, no double-apply, no lost work). Pick it over availability when a wrong result is worse than downtime.
- **Correctness**: results are right even with no failures (concurrency, business rules, ACID/transactional invariants). Not the same as CAP C.
- **Durability**: acknowledged data is never lost.

End with: **Not prioritized:** every candidate you didn't pick, each with a few words on why ("covered under X" is fine). Each candidate appears exactly once, chosen or not.

## 3. Constraints
Only the starting numbers the design builds on, stated as assumptions, in these groups:
- **Traffic:** users or DAU, read and write QPS (average and peak).
- **Data:** number of entities, typical object size, retention.
- **Growth:** what to handle without a redesign, for traffic and for data (e.g. 10× peak, 5 years of data).
- **Fixed limits:** budget, existing tech, regulations, third-party SLAs; leave the group out if there are none.

No derived math here beyond converting daily totals to per-second rates: do estimates (storage, bandwidth, memory, shard counts) in the deep dive, where they justify a decision. For latency budgets and per-operation costs, use [references/latency-numbers.md](references/latency-numbers.md).

## 4. API
One line per endpoint, mapped to its FR, as `METHOD /path?params -> response`: give a parameter an example value when that explains it (`timezone=America/New_York`), and explain a response field a reader may not get with a short `// comment` inline (`final // reconciled`). If the endpoint returns a list, pagination goes in the line too (`&cursor -> {items, next_cursor}` or `&page`), with a few words below on why that kind (e.g. cursor, not page number: pages don't shift when new rows arrive, and each page seeks instead of skipping rows). Otherwise, state the response's size cap (e.g. at most 10k buckets). Below it, only other notable behavior in a few words: auth, idempotency key, error codes.

## 5. Database Schema
One table with a row per persistent store and entity (not tokens in a URL or in-memory state), named together (e.g. Postgres `ads`, Kafka `clicks`): its fields, with types where not obvious, and keys marked inline (`ad_id (PK), advertiser_id (index), …`, likewise partition/shard and sort keys), so no separate key column. Add a storage setting (format, partitioning, TTL) only when a design decision depends on it (e.g. Parquet, because reconciliation scans columns); leave out partition counts, replication factors and the like.

## 6. High-Level Architecture
A Mermaid `flowchart` showing clients, gateways, services, queues, caches, and stores, each node labeled with what it does in a few words. No list describing the components: section 7 explains them.

## 7. How Each Functional Requirement Works
For each FR: the API call that starts it, then the request path as numbered steps (or a Mermaid `sequenceDiagram` if it involves async steps), naming the components and data it touches. An async pipeline that one FR starts and another reads (e.g. aggregation) gets its own block right after the FR that starts it.

## 8. Deep Dive
First a **Component tech choices** subsection: one line per store, queue, stream processor, cache and batch job on the data path, naming what was chosen, the one or two main alternatives, and why not (e.g. "Raw log: S3, not a ClickHouse table or Cassandra: …"). Other subsections refer to it instead of repeating it. For batch compute choices (e.g. ClickHouse reading S3 vs Spark), use [references/tech-choices.md](references/tech-choices.md). Then one subsection per requirement picked in section 2, titled with that requirement, then one for performance, and last one for scalability (using the section 3 numbers). In each, explain how the design meets its target and what tradeoff it costs. Under fault tolerance, correctness and scalability, write each item as issue → resolution → not chosen (a reasonable option you rejected, if there is one, and why not), e.g. as a table. Consistency vs. availability gets no subsection: section 2 states each operation's choice, and section 7 shows the mechanism. Pull in whichever of these apply to that requirement, for example:
- **Failure modes** (e.g. under correctness, fault tolerance, durability): race conditions (and the lock/version/transaction that prevents them), partial failures, downstream timeouts, retries (backoff + jitter), idempotency (keys, dedup), and what happens after max retries (DLQ, alert, compensation, manual repair). For every failure that doesn't recover on its own, say how you find out: the metric and the alert threshold (e.g. page when dropped events > 0 for 1 min, warn when consumer lag > 5 min). You may assume highly available infrastructure (e.g. multi-AZ Kafka, a managed database) stays up: state the assumption and what breaks if it doesn't in one line, and build no fallback for it (no local spool or second queue) unless the user asks.
- **Optimizations** (only under performance): start from the naive solution (e.g. read the database on every request, aggregate raw rows at query time). For each target it would miss, name what you add (cache, precomputed rollups, batching, async work, CDN) and why it's needed, one line each. A target the naive solution already meets gets no line, and don't show the latency arithmetic.
- **Scaling bottlenecks** (only under scalability; performance covers a single request): each thing that breaks as load grows (hot keys/partitions, DB writes, fan-out, a single coordinator, state size) and its resolution (sharding, caching, batching, async, replicas). Components that simply scale out get one line, not a row. Follow a hot key through every tier it can reach (CDN, local cache, shared cache, DB partition) and check each one holds when the tier above it fails or goes cold (outage, mass expiry, restart); a single DB key can't be split, so bound its read load with the tiers above and spread hot writes yourself (sharded counters, async aggregation).

## Before you finish
Reread the doc as a reviewer and fix what fails:
1. **Bottlenecks:** for each component that could break at the growth target (including sinks and batch jobs), the number that limits it there (requests/s, memory, file count, hot key) and why it holds. Components that simply scale out get one line, not a number.
2. **Clarity:** each step says how it happens, not just what (e.g. how events are batched, by time or count in words rather than config keys; what happens on a cache miss), and a newcomer could follow every name.
3. **Consistency:** numbers, limits and claims agree across sections (timeouts vs buffers, targets vs mechanisms).
4. **Brevity:** keep the doc under ~3,000 words, tables and diagrams included; if it's over, cut working, repeats and standard practice first. Fixes for 1–3 add the conclusion, not the working. State each fact once and refer back to it. Give each bottleneck and tradeoff in one line with the number that decides it and its basis in a few words (e.g. "~90 GB: 1.8B IDs × 50 B"), not the full working. Drop config parameter names, arithmetic steps and rare edge cases unless a decision depends on them. In the deep dive, keep only what needs attention (non-obvious mechanisms, accepted risks and their cost) and skip what standard practice already gives (a stateless service behind a load balancer, a managed multi-AZ database).
