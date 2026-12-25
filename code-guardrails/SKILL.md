---
name: code-guardrails
description: Guardrails for writing and reviewing code. Checks the basics on every change, and risk areas (concurrency, failures, migrations, security, privacy…) only when the diff touches them. Use when implementing a feature, fixing a bug, refactoring, preparing a PR, or reviewing a diff or PR.
---

# Code Guardrails

## 1. Pick the focus
Read the change's intent (request, PR description, ticket) and enough surrounding code to judge it. Then:
- **Core checks** (section 2) always apply.
- **Risk checks** (section 3) apply only if the change matches the trigger. Go through every row, so nothing is missed. If you can't tell, look at the code; if still unsure, treat it as matched. Within a matched row, apply only the items that fit (a browser request may need an error state, not a circuit breaker).
- **Depth follows damage.** Go deepest where a mistake is hard to undo or reaches many users: money, data loss, permissions, migrations. Prototypes, local tooling and docs get a light pass. A one-line config change can still be high risk: judge by effect, not size.

## 2. Core checks: every change

**Scope**
- One purpose per PR. Move refactoring to its own PR unless it is tiny.
- Build only the behavior needed now, not options for a possible future.
- No unrelated edits, dead code or debugging leftovers.

**Correctness**
- Does it do what was intended?
- Edge cases: empty, null, boundary and invalid input; illegal state transitions; in a UI, the loading, empty and error states.
- Numbers: money and other exact amounts use decimals or integer minor units (cents), never floating point; floats are compared with a tolerance, not `==`; rounding is explicit.
- No state leaks from one call to the next: no mutable default arguments (Python's `tags=[]` is one list shared by every call), and no per-call data kept in global, static or singleton fields.
- Errors are handled or passed on with their context: never swallowed, or hidden behind a default value that looks like success.
- Is everything that depends on the changed behavior updated too: callers, consumers, config, docs?

**Design**
- Reuse what the repo already has before writing a new helper, type or component.
- High cohesion, low coupling. Callers don't need to know internals.
- **Layers** (follow the repo's own if it has them): entry point translates input and output; service runs the use case; domain holds business rules, free of HTTP and SQL; data access only queries and calls. Simple CRUD doesn't need a domain model.
- **Split a file or class** when it mixes these layers, when a business rule can't be tested without a database or HTTP, or when it covers several topics that change separately. A long file is a signal to check for this.
- **Extract a function** when its name lets the reader skip the body, or when it is reused, hides real complexity, or needs its own test. Otherwise inline it, especially a one-to-three-line helper with a single caller: each needless jump slows the reader down.
- **Keep the rest together:** no layers or functions that only pass things along, no interface nobody needs yet, no pieces that are always read and changed together. A small script can stay in one file.
- No hidden side effects: the name or signature reveals writes, I/O and mutation.
- No hardcoded values that differ by environment or tenant (URLs, IDs, limits): put them in config. A value with a business meaning gets a named constant, defined once. Other literals can stay inline.
- Don't build on deprecated code. When deprecating, annotate it and name the replacement.

**Readability**
- Follow the repo's conventions first, then the Google style guide. Leave formatting to the linter.
- Names explain themselves. Comments say why, not what, except for complex algorithms and regexes.
- Return early, keep nesting shallow. Order functions from high level to low level.

**Tests**
- Would the test fail if the behavior broke?
- Cover the new behavior, its important edge cases and failure paths, and the bug being fixed.
- No test deleted or loosened just to make it pass.
- Not flaky: no dependence on real time, ordering, network or shared state.

## 3. Risk checks: only when triggered

| Trigger: the change… | Check |
|---|---|
| **Concurrency:** touches state that several threads, requests or workers can change | Race conditions (check-then-act, lost update); locks taken in a consistent order (deadlock), kept narrow and brief (contention, starvation: lock the row, not the table) and released on every path |
| **Partial failure:** adds or changes a call to another service, a queue, or a write in several steps | Timeout; bounded retries with backoff and jitter, for transient errors only, then dead-letter; idempotent if it can run twice; what must commit together does, with no remote call inside the transaction; fallback or circuit breaker if the dependency can drag this service down |
| **Data sync:** copies data to another store or system (CDC, events, dual write, cache) | One source of truth; the copy still converges when events are lost, repeated, late or out of order, including deletes; drift is found and repaired, by a reconciliation job or by an alert on what never arrived plus a way to resend it. A copy that expires or is rebuilt regularly doesn't need this |
| **Rollout – compatibility:** changes an interface others use (API, event) or the shape or meaning of stored data (schema, saved settings) | Backward: new code handles existing clients and data saved before the change. Forward: old code handles what new code writes, during a rolling deploy or after a rollback |
| **Rollout – data migration:** runs DDL or a backfill on existing data, or adds an index, field or rule that existing data needs too | Tables and rows created before this change are updated too, not just ones created after it; expand, migrate, contract; no long locks or downtime; backfill is throttled and can resume |
| **Rollout – rollback:** replaces how a live feature works | There is a quick, safe way back: a feature flag, or a rollback whose steps are known to work |
| **Operability:** adds an endpoint, job, consumer or external call | The team learns of errors, slowness or a job that stopped running before users report it (metric and alert; existing shared monitoring counts), and logs or traces show why |
| **Performance and resources:** queries or loads data that can grow, or opens connections or files | N+1 queries, missing index; bounded memory, batch and page size; concurrency limits low enough that one caller or tenant can't use up a shared resource, high enough not to become the bottleneck; connections and files closed |
| **Security:** handles untrusted input, permissions or secrets, adds a dependency, or removes or weakens a protection | Injection; authorization on the specific object, not just login; no secrets in code or logs; dependency is trusted and maintained; if a protection is removed, what remains covers every case it did |
| **Privacy:** newly collects, stores, logs or shares personal data, or removes or weakens its protection | Collect only what is needed; keep it out of logs; access, retention and deletion follow the project's policy; if a protection is removed, what remains covers every case it did. Merely passing through existing fields doesn't trigger this |

## 4. When writing code
1. Before coding, note which risk checks are triggered and design for them.
2. Don't add protection for checks that aren't triggered (no retries, flags, caches or PII handling "just in case").
3. Before finishing, check your own diff against sections 2 and 3, fix what fails, and run the tests.
4. In the PR description: what and why; suggested review order, high level to low level; a GIF if the UI changed. Suggest the code owner as reviewer, or at least cc them.

## 5. When reviewing
**Report a finding only if** you can point to the line and say what input or situation leads to what bad result (for design and readability: what it makes harder). Verify it in the code first. If it depends on something you can't see, ask it as a question. Leave out personal taste, and problems that were there before unless this change makes them worse.

Order findings by severity:
- **Blocker:** wrong result, data loss, security hole, or unsafe to deploy.
- **Should fix:** a real cost soon, but safe to merge with a follow-up.
- **Nit:** optional; at most 3.

Output:
```
Verdict: approve | approve with comments | request changes
Focus: <triggered risk checks, and what triggered each>
Not triggered: <the other risk checks, names only>

1. [Blocker] path:line: problem → consequence → suggested fix
Questions: <only if any>
```
Finding nothing is a valid result: say so, and don't invent findings to fill the list.
