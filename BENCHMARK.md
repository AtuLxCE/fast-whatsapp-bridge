# Webhook benchmark

The load generator submits signed WhatsApp Cloud API webhook payloads over local HTTP. Each simulated sender issues `/help`. The bridge verifies the signature, persists the event in PostgreSQL before returning HTTP 200, and routes the command to a durable simulated reply. The routing timer ends when the routing transaction commits. The measurements exclude outbound delivery, app callbacks and Meta network latency.

## Recorded runs

Three consecutive runs on 2027-01-01 routed 94,500 events. Every webhook returned HTTP 200. The links contain UTC start times and the generator's JSON output.

| Run | Events routed | Elapsed | Events/s | Acknowledgment p95 | Routing p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| [1](benchmarks/results/run-1.json) | 31,500 | 30.005 s | 1,050 | 8.7 ms | ≤ 10 ms |
| [2](benchmarks/results/run-2.json) | 31,500 | 30.012 s | 1,050 | 9.4 ms | ≤ 10 ms |
| [3](benchmarks/results/run-3.json) | 31,500 | 30.014 s | 1,049 | 6.7 ms | ≤ 10 ms |

## Run it on Linux

Use a fresh Compose project with a dedicated database. The overlay pins the bridge and PostgreSQL to logical CPUs 0–3. Run the generator on those same CPUs. The recorded runs used a Ryzen 9 7900X, PostgreSQL 16.13 with the Compose defaults, a Rust release build, and Node.js 22.23.4.

```sh
export BRIDGE_PORT=8127
docker compose -p wa-public-bench -f compose.yaml -f benchmarks/compose.cpu.yaml up -d --build db bridge
curl -fsS http://127.0.0.1:8127/ready
for run in 1 2 3; do
  BRIDGE_URL=http://127.0.0.1:8127 BENCH_RATE=1050 BENCH_SECONDS=30 BENCH_BATCH=10 \
    taskset -c 0-3 node scripts/benchmark.mjs
done
docker compose -p wa-public-bench -f compose.yaml -f benchmarks/compose.cpu.yaml down
```

The generator schedules 105 signed requests per second, each carrying ten events from a pool of 1,000 simulated senders. Up to 32 requests can be in flight. Runs use separate event IDs and share the same database. The script counts successful acknowledgments and checks that the routing counter increased by exactly the offered event count. Run against an isolated instance so other traffic cannot change those counters.

* **Elapsed time** starts before the first request and ends when the generator observes all events routed. Routed throughput includes that final drain.
* **Acknowledgment p95** is the 95th percentile of client HTTP round trips across 3,150 requests per run.
* **Routing p95** is an upper bound from the bridge's histogram across 31,500 events per run. It includes time spent waiting in the inbound queue.

## Comparison with other bridges

These runs measure sustained processing at a fixed offered load. Peak capacity and an internet-wide speed ranking would require additional measurements. Ruwa publishes measurements of its HTTP health endpoint and of messages sent through WhatsApp. Those operations have different completion points from a signed webhook committed to PostgreSQL. [Ruwa benchmark and methodology](https://github.com/oqva-digital/ruwa/blob/8f4ae8701adaa65039c72644f63cbd820a298017/README.md)

Contributions comparing bridges should use the same payloads, CPU allocation, durability guarantees and timing boundaries. Include the exact releases, runnable commands, raw results and error counts. See [Contributing](CONTRIBUTING.md).
