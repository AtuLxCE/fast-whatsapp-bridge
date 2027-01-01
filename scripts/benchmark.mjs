import assert from "node:assert/strict";
import { randomInt } from "node:crypto";
import { base, envelope, inbound, postMeta, until } from "./simulator.mjs";

const rate = Number(process.env.BENCH_RATE ?? 1000);
const seconds = Number(process.env.BENCH_SECONDS ?? 10);
const size = Number(process.env.BENCH_BATCH ?? 10);
assert.ok(rate > 0 && seconds > 0 && size > 0);
const count = Math.floor(rate * seconds);
const prefix = randomInt(1000, 8999);
const histogram = "bridge_routing_seconds";
const samples = [];
let next = 0;

async function metrics() {
  const res = await fetch(`${base}/metrics`);
  assert.ok(res.ok);
  return res.text();
}

const metric = (text, key) => Number(text.split("\n").find(line => line.startsWith(key + " "))?.split(" ")[1] ?? 0);
const initial = await metrics();
const startedAt = new Date().toISOString();
const start = performance.now();
await Promise.all(Array.from({ length: 32 }, async () => {
  while (next < count) {
    const index = next;
    next += size;
    const wait = start + (index / rate) * 1000 - performance.now();
    if (wait > 0) await new Promise(r => setTimeout(r, wait));
    const messages = Array.from({ length: Math.min(size, count - index) }, (_, offset) => {
      const phone = `1555${prefix}${String((index + offset) % 1000).padStart(3,"0")}`;
      return inbound({ phone, text: "/help" });
    });
    const requested = performance.now();
    assert.equal((await postMeta(envelope({ messages }))).status, 200);
    samples.push(performance.now() - requested);
  }
}));
const accepted = performance.now();
const final = await until(async () => {
  const current = await metrics();
  return metric(current, histogram + "_count") - metric(initial, histogram + "_count") >= count ? current : false;
}, "all benchmark inputs routed", 120_000);
const elapsed = performance.now() - start;
const routed = metric(final, histogram + "_count") - metric(initial, histogram + "_count");
assert.equal(routed, count, "Run the benchmark against an isolated simulator");
samples.sort((a, b) => a - b);
const ackP95 = samples[Math.ceil(samples.length * 0.95) - 1];
const buckets = [...final.matchAll(/^bridge_routing_seconds_bucket\{le="([\d.]+)"\}/gm)]
  .map(m => ({ bound: Number(m[1]) * 1000, key: m[0] }));
const routingP95 = buckets.find(({key}) => metric(final,key) - metric(initial,key) >= count * 0.95)?.bound ?? ">1000";
console.log(JSON.stringify({
  startedAt, offeredSeconds: seconds, elapsedSeconds: Number((elapsed / 1000).toFixed(3)),
  webhooksAcknowledged: samples.length, eventsRouted: routed,
  events: count, offeredEventsPerSecond: rate, webhookBatch: size,
  acknowledgedPerSecond: Math.round(count * 1000 / (accepted - start)),
  routedPerSecondIncludingDrain: Math.round(count * 1000 / elapsed),
  ackRoundTripP95Ms: Number(ackP95.toFixed(1)),
  routingP95UpperBoundMs: routingP95,
}, null, 2));
