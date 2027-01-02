# Cloud API webhook comparison

## Isolated callback trials

Each candidate receives signed Meta-format webhooks and sends signed application callbacks to the same verifier. The generator schedules eight seconds of traffic in batches of ten, with up to 32 requests in flight. The receiver counts distinct callbacks received within 18 seconds of the first scheduled request. Callback p95 measures scheduled request time through verified receipt for callbacks that arrive by that deadline.

The generator, bridge under test, callback receiver and PostgreSQL 16.13 share four logical CPUs of an AMD Ryzen 9 7900X. PostgreSQL uses synchronous commits and fsync. Each Waxum case starts with a fresh process and database. Each Fast WhatsApp Bridge case starts with fresh synthetic queue data, current planner statistics and 1,000 authorized sender conversations.

The previous bridge build uses commit [`2686aa3`](https://github.com/AtuLxCE/fast-whatsapp-bridge/tree/2686aa36f753bdce64f11629ac4a71fccd717fe5). The updated build uses commit [`2f0d438`](https://github.com/AtuLxCE/fast-whatsapp-bridge/tree/2f0d438f437450fdd48eb4fa6279f09f6e9c02ea). The Waxum binary comes from the pinned [v0.20.0 release](https://github.com/imtaqin/waxum/releases/tag/v0.20.0).

Waxum hands ready HTTP callbacks to independent async tasks. Fast WhatsApp Bridge uses the same dispatch pattern after a database commit. It records completed callbacks and leases the next batch in one database round trip, uses lane-head indexes for claims, and promotes up to 32 accepted webhook batches per transaction on the known-sender path. [Waxum callback fan-out](https://github.com/imtaqin/waxum/blob/b0d92fabf1cf64119609478d4765da452cd7b4a9/src/state.rs#L1469)

Callback p95 covers the callbacks received inside the observation window. [Callback counts](../../README.md#performance)

| Offered events/s | Previous bridge p95 | Updated bridge p95 | Waxum p95 |
| --- | ---: | ---: | ---: |
| 1,000 | 18 ms | 11 ms | 2 ms |
| 5,000 | 10,260 ms | 3,657 ms | 1 ms |
| 15,000 | 13,878 ms | 12,408 ms | 2,905 ms |
| 20,000 | 14,290 ms | 14,171 ms | 3,778 ms |
| 20,000 (repeat) | — | 14,772 ms | 3,858 ms |

The raw logs record how many events the generator attempted, how many requests each bridge acknowledged, and how many callbacks arrived by the cutoff. [Previous bridge baseline](callbacks-isolated-baseline.ndjson) · [Isolated sweep](callbacks-isolated.ndjson) · [20,000 events/s repeat](callbacks-isolated-repeat.ndjson)

```sh
npm ci
BENCH_CALLBACK_RATES="15000 20000 1000 5000" bash benchmarks/head-to-head/run.sh --callbacks > callbacks.ndjson
BENCH_CALLBACK_RATES=20000 bash benchmarks/head-to-head/run.sh --callbacks > repeat.ndjson
```

## Matched signed application callbacks

These archived runs reused the Waxum process across rates. A later run in the same sweep could inherit retry work or circuit-breaker state from an earlier case. The isolated trials above supersede this sweep for evaluating overload.

Both bridges receive signed Meta-format text events over local HTTP and deliver a signed HTTP callback per event to the same receiver. The receiver verifies each signature and counts unique synthetic event IDs. Fast WhatsApp Bridge routes through one application with 1,000 pre-linked staff conversations. Waxum uses one Cloud API session and its HTTP webhook target. Each trial schedules eight seconds of events in batches of ten with 32 concurrent inbound requests. The generator stops attempting new requests at 18 seconds. The receiver counts actual arrivals by that deadline, and p95 measures scheduled event time to receipt for callbacks that arrived by then. This test uses synthetic messages and a healthy callback receiver.

The products ran one at a time. Each product, the receiver, the Node.js 22.23.4 load generator and PostgreSQL 16.13 shared the same four logical CPUs on an AMD Ryzen 9 7900X. PostgreSQL used synchronous commits and fsync. The Waxum binary was pinned to the published Linux x86-64 release. [Waxum v0.20.0](https://github.com/imtaqin/waxum/releases/tag/v0.20.0)

The baseline bridge used commit [`c1f0c86`](https://github.com/AtuLxCE/fast-whatsapp-bridge/tree/c1f0c8610d928523ff6b3a0caae0570277b4f79d). The optimized bridge used commit [`2686aa3`](https://github.com/AtuLxCE/fast-whatsapp-bridge/tree/2686aa36f753bdce64f11629ac4a71fccd717fe5).

Waxum verifies and normalizes the inbound webhook, then launches HTTP fan-out in the background. Its HTTP path has retries, dead letters and a per-URL circuit breaker that skips new deliveries while a target is suspended. Pending tasks and in-progress retries can disappear if the process stops before delivery or a dead-letter write. Waxum also supports NATS, which this comparison does not exercise. [Cloud webhook receiver](https://github.com/imtaqin/waxum/blob/b0d92fabf1cf64119609478d4765da452cd7b4a9/src/api/cloud/connection/handlers.rs#L208) · [Callback fan-out and retries](https://github.com/imtaqin/waxum/blob/b0d92fabf1cf64119609478d4765da452cd7b4a9/src/state.rs#L1469)

Fast WhatsApp Bridge commits receipt before acknowledgment, routes messages through per-conversation queues and persists callback jobs. The dispatcher leases and completes those jobs in batches with bounded concurrency. PostgreSQL JIT is disabled on bridge connections. In one deep-queue query plan, the indexed callback selection took under 1 ms and JIT compilation took approximately 27 ms. The dispatcher walks ready lane heads, looks up each job by primary key, and bounds the lease update. Other workers constrain both sides of their queue joins by job kind so that idle workers avoid scanning the callback backlog.

At 1,000 offered events/s, the baseline bridge acknowledged all 8,000 events and delivered 39 callbacks by the deadline. The optimized bridge delivered all 8,000. At 20,000 offered events/s, the optimized bridge acknowledged all 160,000 events in 8.003 seconds. Waxum acknowledged 159,700 events in 14.867 seconds. On the repeat, the bridge acknowledged all 160,000 in 8.000 seconds and Waxum acknowledged 69,170 by the cutoff. The first run favored the bridge on callbacks delivered by the deadline, and the repeat favored Waxum. [Baseline results](callbacks-baseline.ndjson) · [Full sweep](callbacks.ndjson) · [20,000 events/s repeat](callbacks-20000-repeat.ndjson) · [Earlier comparison table](https://github.com/AtuLxCE/fast-whatsapp-bridge/blob/718ed37/README.md#performance)

```sh
npm ci
bash benchmarks/head-to-head/run.sh --callbacks > callbacks.ndjson
```

Use `BENCH_CALLBACK_RATES="1000 5000"` to select rates. The runner pins both products and the receiver to logical CPUs 0–3. It clears synthetic bridge data and refreshes PostgreSQL planner statistics between cases. The current runner also starts Waxum with a fresh database and process for each rate. Earlier matched sweeps reused the Waxum process within a sweep, allowing pending retries and circuit-breaker state to carry over.

## Historical durable inbox vs Waxum

The [durable inbox build](https://github.com/AtuLxCE/fast-whatsapp-bridge/tree/c1f0c8610d928523ff6b3a0caae0570277b4f79d) was tested against the same Waxum v0.20.0 binary on four shared logical CPUs of an AMD Ryzen 9 7900X. PostgreSQL 16.13 ran with synchronous commit and fsync on. Each pair received eight seconds of signed traffic in batches of ten with up to 32 concurrent requests. The benchmark pauses Waxum and its callback receiver during bridge trials, stops the bridge during Waxum trials, and clears synthetic bridge data between rates.

At **15,000 offered events/s**, Fast WhatsApp Bridge acknowledged **14,980 events/s** and Waxum acknowledged **2,315 events/s** on the same four logical CPUs. At 1,000 events/s, Waxum had lower p95 acknowledgment latency (1.06 ms versus 1.35 ms).

| Offered events/s | Service | Ack events/s | Ack p95 | Scheduled to ack p95 | Verified by 18 s | Request errors |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1,000 | Fast WhatsApp Bridge | 1,001 | 1.35 ms | 1.39 ms | 8,000 / 8,000 | 0 |
| 1,000 | Waxum v0.20.0 | 1,001 | 1.06 ms | 1.10 ms | 8,000 / 8,000 | 0 |
| 5,000 | Fast WhatsApp Bridge | 4,999 | 11.66 ms | 11.60 ms | 36,460 / 40,000 | 0 |
| 5,000 | Waxum v0.20.0 | 5,001 | 0.86 ms | 1.07 ms | 40,000 / 40,000 | 0 |
| 10,000 | Fast WhatsApp Bridge | 10,000 | 8.72 ms | 8.50 ms | 80,000 / 80,000 | 0 |
| 10,000 | Waxum v0.20.0 | 10,000 | 1.76 ms | 1.75 ms | 80,000 / 80,000 | 0 |
| 15,000 | Fast WhatsApp Bridge | 14,980 | 19.18 ms | 25.37 ms | 89,540 / 120,000 | 0 |
| 15,000 | Waxum v0.20.0 | 2,315 | 340.43 ms | 33,113.82 ms | 71,916 / 120,000 | 32 |

At the highest offered rate, the bridge committed all 120,000 events without HTTP errors. Waxum had 32 request timeouts. The earlier inbox build also had higher acknowledgment throughput in an independent trial at 15,000 offered events/s, at 14,989 events/s versus Waxum's 3,085 events/s.

The common deadline is 18 seconds after the first request was scheduled. An unloaded service normally acknowledges most requests in the first eight seconds. An overloaded service can fall behind the schedule. Its acknowledgment rate then uses the actual time through the last response. P95 HTTP acknowledgment and completed routing are separate measures. The verified count measures a committed routing job for this bridge and an observed HTTP callback for Waxum. The benchmark does not cover live Meta traffic.

The bridge now acknowledges after a durable inbox append. PostgreSQL promotes known senders in batches, the Rust workers route independent conversations in one transaction, and each outbound worker finds eligible work through an index of conversation heads. A restart test killed the bridge after an acknowledged event was staged and then verified that it reached the simulator after restart.

[Durable inbox results](durable-waxum.ndjson) · [Interim run before PostgreSQL inbox promotion](inbox-before-sql-promotion.ndjson)

```sh
npm ci
bash benchmarks/head-to-head/run.sh --waxum > durable-waxum.ndjson
```

The sections below record the earlier three-way comparison and optimization series.

## Workload and setup

Each candidate receives the same shape of signed Meta Cloud API payload over local HTTP. A request contains ten distinct `/help` text events from a pool of 1,000 synthetic senders. The generator schedules a fixed rate and allows 32 concurrent requests. Requests use new message IDs across runs. One untimed probe checks that each instance rejects an invalid signature and actually processes a correctly signed message. There is no live WhatsApp traffic or account data.

The test ran on an AMD Ryzen 9 7900X Linux host. The load generator, each bridge, PostgreSQL and the Waxum callback receiver share logical CPUs 0–3. Requests go to one product at a time. The runner stops Fast WhatsApp Bridge after its first overload trial to prevent its queue from competing with the other products, then resets its synthetic data before its second 1,000 events/s run. The products use independent databases on PostgreSQL 16.13 with `fsync`, `full_page_writes` and `synchronous_commit` enabled. The generator runs on Node.js 22.23.4.

| Candidate | Work exercised | How we verified processing |
| --- | --- | --- |
| Fast WhatsApp Bridge [`9cc7328`](https://github.com/AtuLxCE/fast-whatsapp-bridge/tree/9cc73284600f4ed17f9f033ba1fcf84cef41cd49), release build | Verifies the signature and commits an inbound job before responding. A worker routes the command and queues a simulated reply. | Count of completed inbound jobs in PostgreSQL for that run |
| [Ruwa v0.4.0](https://github.com/oqva-digital/ruwa/releases/tag/v0.4.0), published Linux binary | Verifies the signature, normalizes incoming events and writes inbound messages to PostgreSQL. | Count of stored message IDs in PostgreSQL for that run |
| [Waxum v0.20.0](https://github.com/imtaqin/waxum/releases/tag/v0.20.0), published Linux binary | Verifies the signature, normalizes incoming events and schedules delivery to a local callback in a background task. The receive path does not durably store each message before responding. | Count of unique message IDs received by an HTTP callback on the Docker network |

These are HTTP acknowledgment measurements. The callback receiver confirms Waxum delivered the data, and database checks confirm that Fast WhatsApp Bridge and Ruwa processed the data. None of those verification steps changes what each service must do before acknowledging a webhook. For the receive path and error handling, see [Ruwa's receiver](https://github.com/oqva-digital/ruwa/blob/1b1d102c8770126bf41ff6fb07b615b785a8d0b3/src/api.rs#L3647) and [Waxum's receiver](https://github.com/imtaqin/waxum/blob/b0d92fabf1cf64119609478d4765da452cd7b4a9/src/api/cloud/connection/handlers.rs#L208).

We reviewed Evolution API 2.3.8 as a candidate. Its Cloud API POST handler does not check Meta's signature, so we excluded it from this signed ingress workload. [Evolution API receiver](https://github.com/evolution-foundation/evolution-api/blob/182c255ae351ff31043d7d6b872799b809338c42/src/api/integrations/channel/meta/meta.router.ts)

## Why Waxum acknowledges quickly

Waxum's Meta receiver verifies the signature, normalizes each event and hands it to its fan-out code. That code spawns a task per enabled callback and lets delivery and retries happen after acknowledgment. This keeps database persistence and callback round trips out of the inbound acknowledgment path. [Cloud receiver](https://github.com/imtaqin/waxum/blob/b0d92fabf1cf64119609478d4765da452cd7b4a9/src/api/cloud/connection/handlers.rs#L208) · [Webhook fan-out and retry implementation](https://github.com/imtaqin/waxum/blob/b0d92fabf1cf64119609478d4765da452cd7b4a9/src/state.rs#L1469)

The trade-off is crash recovery. A pending callback task and its retry state live in the process. If the process stops after acknowledging an event and before delivering it or recording a dead letter, the callback can be lost. Concurrent tasks can also complete out of order. The Cloud callback path does have retries and a dead-letter table for failures it reaches while running. The benchmark receiver stayed healthy, so the results measure normal operation. [Webhook fan-out and retry implementation](https://github.com/imtaqin/waxum/blob/b0d92fabf1cf64119609478d4765da452cd7b4a9/src/state.rs#L1469)

Fast WhatsApp Bridge commits inbound work first. The optimized build batches webhook inserts and indexes one pending job per sender lane. Workers route a locked job, update business state and enqueue the next action in the same transaction. The startup migration locks writes to the jobs table while backfilling the lane index from pending jobs. Backfill time depends on the size of the queue.

## Reading the results

- **Acknowledgment p95** measures HTTP round trip time from request dispatch through reading the response. It includes the application's work before acknowledgment.
- **Scheduled to acknowledgment p95** starts from the intended dispatch time. It shows backlog in the generator when all 32 connections are occupied. Timer granularity can move an individual dispatch by roughly 1 ms at light load.
- **Acknowledged events/s** divides the number of events in successful responses by elapsed time through the final acknowledgment. Rates can land slightly above the target because the first batch is dispatched immediately.
- **Verified events** counts the rows or callback IDs observed, with the probe excluded. For full acknowledgment runs, the generator gives a late verification up to 10 seconds to finish. Elapsed time through the verification check appears in the raw data. HTTP status and transport error counts are also recorded.

The sweep measures the workloads and rates shown in the results. Establishing a maximum throughput or a ranking of all WhatsApp bridges would take additional runs and comparable guarantees. The earlier [single bridge benchmark](../../BENCHMARK.md) records a separate experiment.

## Results

| Bridge | Offered events/s | Offered duration | Time through last ack | Acknowledged events/s | Request errors | Ack p95 | Scheduled to ack p95 | Verified events |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Fast WhatsApp Bridge | 1,000 | 15 s | 14.991 s | 1,001 | 0 | 4.66 ms | 4.47 ms | 15,000/15,000 |
| Ruwa v0.4.0 | 1,000 | 15 s | 15.004 s | 1,000 | 0 | 17.59 ms | 17.38 ms | 15,000/15,000 |
| Waxum v0.20.0 | 1,000 | 15 s | 14.991 s | 1,001 | 0 | 1.26 ms | 1.33 ms | 15,000/15,000 |
| Waxum v0.20.0 | 2,500 | 8 s | 7.997 s | 2,501 | 0 | 1.01 ms | 1.44 ms | 20,000/20,000 |
| Fast WhatsApp Bridge | 2,500 | 8 s | 8.015 s | 2,495 | 0 | 25.22 ms | 24.92 ms | 5,523/20,000 |
| Ruwa v0.4.0 | 2,500 | 8 s | 8.754 s | 2,285 | 0 | 230.69 ms | 761.95 ms | 20,000/20,000 |
| Waxum v0.20.0 | 5,000 | 8 s | 7.997 s | 5,002 | 0 | 0.94 ms | 1.21 ms | 40,000/40,000 |
| Ruwa v0.4.0 | 5,000 | 8 s | 17.468 s | 2,290 | 0 | 232.09 ms | 9,023.67 ms | 40,000/40,000 |
| Waxum v0.20.0 | 1,000 | 15 s | 14.991 s | 1,001 | 0 | 1.14 ms | 1.42 ms | 15,000/15,000 |
| Ruwa v0.4.0 | 1,000 | 15 s | 15.004 s | 1,000 | 0 | 16.08 ms | 16.02 ms | 15,000/15,000 |
| Fast WhatsApp Bridge | 1,000 | 15 s | 14.992 s | 1,001 | 0 | 5.81 ms | 5.49 ms | 15,000/15,000 |
| Fast WhatsApp Bridge | 5,000 | 8 s | 8.025 s | 4,985 | 0 | 39.62 ms | 39.31 ms | 1,860/40,000 |

The 1,000 events/s runs verified every event. Acknowledgment p95 ranged from 4.66–5.81 ms for Fast WhatsApp Bridge, 16.08–17.59 ms for Ruwa, and 1.14–1.26 ms for Waxum. At higher offered rates, Fast WhatsApp Bridge built a routing backlog. At 5,000 offered events/s it acknowledged 40,000 events and routed 1,860 by the verification cutoff. Ruwa caught up after the sender fell behind schedule, while Waxum delivered all callbacks within the offered window at the highest tested rate.

[Download the raw result log](results.ndjson) for UTC start times, response counts and confirmation times.

## Optimized bridge

The [optimized build](https://github.com/AtuLxCE/fast-whatsapp-bridge/tree/be53c3c8ecdaae036c24d4affcc3610d4291f623) was tested on the same host, CPU allocation, PostgreSQL version and load generator. It still commits incoming events before responding. The bridge now batches identity lookup and insertion where the aliases already match, indexes each lane's first pending job and uses one transaction for routing. The baseline and optimized overload trials use the same eight-second load shape and verification cutoff.

| Offered events/s | Ack p95 before | Ack p95 after | Routed by cutoff before | Routed by cutoff after |
| --- | ---: | ---: | ---: | ---: |
| 2,500 | 25.22 ms | 9.84 ms | 5,523/20,000 | 16,235/20,000 |
| 5,000 | 39.62 ms | 13.95 ms | 1,860/40,000 | 23,985/40,000 |

At 1,000 events/s the optimized build routed all 15,000 events in both runs and acknowledgment p95 was 3.06–7.37 ms, versus 4.66–5.81 ms in the baseline. The low-load latency ranges overlap. The overload tests showed a larger improvement and still left work queued at the cutoff. [Raw optimized results](optimized.ndjson)

## Reproduce

Use Linux x86-64 with logical CPUs 0–3 available, Docker, the GitHub CLI, and Node.js 22. Ports 8127–8131 must be free. The script downloads and checksums both upstream assets, builds the bridge and callback image, and creates a disposable Compose project. It publishes the benchmark ports on loopback.

```sh
npm ci
bash benchmarks/head-to-head/run.sh > head-to-head.ndjson
```

To check the setup with 200 events per candidate, pass `--smoke`. To repeat the four optimized runs for the current checkout without running the other products, pass `--bridge-only`.

The full runner builds the current checkout by default. To repeat the historical three-way baseline, build the original bridge image separately and pass it in:

```sh
baseline_dir=$(mktemp -d)
git archive 9cc73284600f4ed17f9f033ba1fcf84cef41cd49 | tar -x -C "$baseline_dir"
docker build -t local/whatsapp-bridge-baseline "$baseline_dir"
BENCH_BRIDGE_IMAGE=local/whatsapp-bridge-baseline bash benchmarks/head-to-head/run.sh > baseline.ndjson
```
