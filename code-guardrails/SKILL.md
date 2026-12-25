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
- Build only what is needed now: no speculative options, layers or abstractions.

**Correctness** (one request, nothing failing)
- Does it do what was intended?
- Edge cases: empty, null, boundary and invalid input; illegal state transitions.
- Is everything that depends on the changed behavior updated too: callers, consumers, config, docs?

**Design**
- High cohesion, low coupling. Callers don't need to know internals.
- **Layers:** keep these responsibilities apart, using the repo's own structure and names if it has them:
  - Entry point (HTTP handler, UI, CLI): parse input, call a service, format output. No business rules.
  - Service: runs one use case, start to finish, including the transaction.
  - Domain: business rules and state transitions, with no HTTP or SQL. Put rules on the domain object when it has invariants to protect; for simple CRUD, plain data plus a service is enough.
  - Data access and external clients: queries and remote calls only.
- **Split** when one file or class mixes these responsibilities, a business rule can't be tested without a database or HTTP, or the file covers several topics that change separately. A long file is a signal to check for this: split it by topic, not into arbitrary pieces.
- **Don't split** to add a layer that only forwards calls, an interface nobody needs yet, or a file for one tiny helper, or when the pieces would always be read and changed together. A small script can stay in one file.
- No hidden side effects: the name or signature reveals writes, I/O and mutation.
- Don't build on deprecated code. When deprecating, annotate it and name the replacement.

**Readability**
- Follow the repo's conventions first, then the Google style guide. Leave formatting to the linter.
- Names explain themselves. Comments say why, not what, except for complex algorithms and regexes.
- Return early, keep nesting shallow. Order functions from high level to low level.
- **Extract a function only if it saves the reader a jump:** its name tells them enough to skip the body, or it is reused, hides real complexity, or needs its own test. Otherwise inline it, especially a one-to-three-line helper with a single caller, or a chain of functions that only pass arguments along.

**Tests**
- Would the test fail if the behavior broke?
- Cover the new behavior, its important edge cases and failure paths, and the bug being fixed.
- Not flaky: no dependence on real time, ordering, network or shared state.

## 3. Risk checks: only when triggered

| Trigger: the change… | Check |
|---|---|
| **Concurrency:** touches state that several threads, requests or workers can change | Race conditions (check-then-act, lost update); lock scope, order and release on every path; deadlock, starvation |
| **Partial failure:** adds or changes a call to another service, a queue, or a write in several steps | Timeout; retry only transient errors, with backoff, jitter and a limit, then dead-letter; idempotent if it can run twice; transaction boundaries, and no remote call inside a transaction; circuit breaker or fallback if the dependency can drag this service down |
| **Duplicated data:** keeps the same fact in two systems, or moves money | Which one is the source of truth; how drift is detected and repaired (reconciliation) |
| **Compatibility:** changes a DB schema, API, event, or data and defaults already saved for users | Old and new versions run together during deploy: expand, migrate, contract; DDL lock time, online index build; backfill in throttled batches; existing data and users get the new behavior as intended; rollback works |
| **Production behavior:** adds or changes a critical path, or is risky to release | Feature flag or another quick way off; logs, metrics or traces that would reveal it failing |
| **Scale:** queries, loops over or loads data that grows, or opens connections or files | N+1 queries, missing index; bounded memory, batch and page size; connections and files closed |
| **Security:** handles untrusted input, permissions, secrets, or adds a dependency | Injection; authorization on the specific object, not just login; no secrets in code or logs; dependency is trusted and maintained |
| **Privacy:** newly collects, stores, logs or shares personal data | Collect only what is needed; keep it out of logs; access, retention and deletion follow the project's policy. Merely passing through existing fields doesn't trigger this |
| **UI:** changes what users see or do | Loading, empty and error states |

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
