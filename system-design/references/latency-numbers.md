# Latency numbers

Use for latency targets and back-of-envelope math. Remember orders of magnitude and ratios (memory ~100× faster than SSD; cross-region ~100× slower than same-zone), not exact values. Last checked December 2026.

## Setting a latency target
1. Start from the user's or caller's budget (perception thresholds below, or the caller's timeout).
2. Subtract what you don't control (client ↔ edge network).
3. Add up the critical path from the tables below and check it fits. A sum of per-component p99s is a safe upper bound, not the end-to-end p99: percentiles don't add, so measure end to end.
4. Say what one level stricter would cost.

Fan-out amplifies tail latency: with 100 backends each slow 1% of the time, 1 − 0.99¹⁰⁰ ≈ 63% of requests hit at least one slow one.

## Choosing a percentile
| Where | Percentile | Why |
|---|---|---|
| Client-side (browser/app real-user monitoring) | p95 | Devices and networks vary widely, and that tail is outside your control |
| User-facing endpoint, called once per action, low to moderate traffic | p95 | Each user hits it once, so p95 already covers nearly everyone; at low traffic, p99 per window can rest on only a handful of requests and swing a lot |
| Backend or internal service with high QPS, or called many times per user action | p99 | Called N times, a user hits its p99 with probability 1 − 0.99ᴺ (~40% at N = 50) |
| Shared infrastructure (DB, cache, KV) with large fan-out, or a hard deadline (ad auctions, trading) | p99.9 | Fan-out above it amplifies its tail; past a deadline a slow response is a failure |
| Timeouts | from the dependency's p99.9 | A timeout at p95 kills 5% of healthy requests |

Two checks: a percentile needs enough samples per window (~1,000 for p99, ~10,000 for p99.9), and the more often one user action calls a component, the higher its percentile should be.

## Hardware
| Operation | Latency |
|---|---|
| L1 cache read | 1–2 ns |
| Main memory random read | ~100–150 ns |
| Read 1 MB sequentially from memory | ~30 µs (1 thread, ~30 GiB/s); ~5 µs (all cores, ~200 GiB/s) |
| SSD random read | p50 tens of µs (local NVMe); p99 ~200 µs (cloud) |
| Read 1 MB sequentially from SSD | ~0.1–0.2 ms (PCIe 5 NVMe ~14 GB/s; cloud ~5 GiB/s) |
| HDD random read | p50 2–10 ms (seek); p99 ~25 ms |

## Network round trips
| Path | RTT |
|---|---|
| Same zone | 0.25–0.6 ms |
| Cross zone | ~1 ms (AWS: typically < 2 ms) |
| Cross region, same continent (e.g. US east ↔ west) | ~50–70 ms |
| US ↔ Europe | ~70–100 ms |
| US ↔ Asia | ~100 ms (Oregon ↔ Tokyo) to ~200 ms (US ↔ Singapore) |
| New connection | TCP +1 RTT; TLS 1.3 +1 RTT (TLS 1.2 +2) |

Light in fiber covers ~200 km/ms one way, so cross-region latency has a physical floor. This is why synchronous multi-region writes are expensive.

## Components (same zone, warm)
| Operation | Latency |
|---|---|
| Redis / Memcached GET | ~0.3 ms (~25 µs CPU + 1 RTT) |
| Postgres / MySQL primary-key read | ~0.3 ms in memory (~40 µs + 1 RTT); add an SSD read on a cache miss |
| DynamoDB GetItem / PutItem | average single-digit ms server-side; client p99 ~10 ms |
| Kafka produce, `acks=all` | p99 ~5 ms |
| S3 Standard GET (small object) | p99 ~100 ms |
| S3 Express One Zone GET | typically single-digit ms; p99 ~50 ms |
| Transaction commit with fsync* | 1–10 ms |
| Quorum write across 3 zones* | 2–10 ms |
| Search query (Elasticsearch)* | 10–100 ms |

\* Rule of thumb, not checked against a current source.

## Human perception
| Threshold | Meaning |
|---|---|
| 100 ms | feels instant |
| 1 s | flow of thought kept |
| 10 s | attention lost |
| INP ≤ 200 ms, LCP ≤ 2.5 s, CLS ≤ 0.1 | Core Web Vitals "good", judged at p75 |

## Typical server-side p99 targets (rules of thumb)
| System | p99 |
|---|---|
| On every request's path (rate limit, auth, feature flags, KV lookup) | 1–10 ms |
| Simple read API (redirect, product page) | 50–200 ms |
| Search, feed | 200–500 ms |
| Write / transaction API (order, payment) | 200 ms–1 s |
| Batch | a completion time instead, e.g. done in 2 h |

## Sources
- [sirupsen/napkin-math](https://github.com/sirupsen/napkin-math) (measured Oct–Nov 2026; disk, network and service numbers are p99)
- [AWS: network latency concepts](https://aws.amazon.com/blogs/networking-and-content-delivery/network-latency-concepts-and-best-practices-for-a-resilient-architecture)
- [economize.cloud AWS inter-region latency](https://www.economize.cloud/resources/aws/latency/)
- [AWS: S3 Express One Zone performance](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-express-performance.html)
- [AWS: DynamoDB latency](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TroubleshootingLatency.html), [Global Payments hedging case](https://aws.amazon.com/blogs/database/how-global-payments-inc-improved-their-tail-latency-using-request-hedging-with-amazon-dynamodb)
- [Confluent: Kafka performance](https://developer.confluent.io/learn/kafka-performance)
- [Tom's Hardware SSD hierarchy](https://www.tomshardware.com/features/ssd-benchmarks-hierarchy), [Crucial T710 review](https://pcper.com/2025/07/crucial-t710-pcie-gen5-nvme-ssd-review-swinging-for-the-fences/)
- [web.dev: Core Web Vitals thresholds](https://web.dev/articles/defining-core-web-vitals-thresholds)
