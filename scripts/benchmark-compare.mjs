import assert from "node:assert/strict";
import { createHmac, randomUUID } from "node:crypto";
import pg from "pg";
import { envelope, inbound, until } from "./simulator.mjs";

const [target, rawRate, rawSeconds, runId = randomUUID()] = process.argv.slice(2);
const rate = Number(rawRate);
const seconds = Number(rawSeconds);
const batchSize = 10;
const concurrency = 32;
assert.ok(["bridge", "ruwa", "waxum"].includes(target), "Choose bridge, ruwa or waxum");
assert.ok(Number.isInteger(rate) && rate >= 10 && rate % batchSize === 0);
assert.ok(Number.isInteger(seconds) && seconds > 0);
assert.match(runId, /^[a-zA-Z0-9-]{1,80}$/);

const phoneNumberId = "1000001";
const secret = "local-meta-secret-change-me";
const adminHeaders = {
  authorization: "Bearer local-benchmark-admin",
  "content-type": "application/json",
};
const endpoint = {
  bridge: "http://127.0.0.1:8127/webhooks/whatsapp",
  ruwa: "http://127.0.0.1:8129/v1/cloud/webhook",
  waxum: "http://127.0.0.1:8130/api/v1/sessions/benchmark/cloud/webhook",
}[target];
const prefix = `wamid.bench-${runId}-`;
const total = rate * seconds;
const batches = total / batchSize;

async function admin(url, method, data) {
  const res = await fetch(url, {
    method, headers: adminHeaders, body: data === undefined ? undefined : JSON.stringify(data),
    signal: AbortSignal.timeout(5000),
  });
  const body = await res.text();
  if (!res.ok) throw new Error(`${method} ${url}: ${res.status} ${body}`);
  return body ? JSON.parse(body) : null;
}

async function waxumReceiver() {
  const host = process.env.WAXUM_CALLBACK_HOST;
  assert.match(host ?? "", /^172\.(1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3}$/, "Set the callback container's address");
  const api = "http://127.0.0.1:8130/api/v1";
  const path = `${api}/sessions/benchmark`;
  const existing = await fetch(path, { headers: adminHeaders, signal: AbortSignal.timeout(5000) });
  await existing.text();
  if (existing.status === 404) {
    await admin(`${api}/sessions`, "POST", {
      id: "benchmark", webhook: { url: `http://${host}:8131/events`, events: ["message"] },
    });
    await admin(`${path}/cloud/connect`, "POST", {
      waba_id: "1000002", phone_number_id: phoneNumberId,
      access_token: "local-synthetic-token", app_secret: secret, webhook_verify_token: "bench",
    });
  } else {
    assert.equal(existing.status, 200, "Read the Waxum benchmark session");
  }
  let duplicates = 0;
  return {
    async count() {
      const res = await fetch(`http://127.0.0.1:8131/counts?run=${runId}`, { signal: AbortSignal.timeout(5000) });
      assert.ok(res.ok);
      const data = await res.json();
      duplicates = data.duplicates;
      return data.unique;
    },
    duplicates: () => duplicates,
    close: () => {},
  };
}

async function databaseObserver() {
  const db = new pg.Client({
    connectionString: `postgres://bridge:local-dev@127.0.0.1:8128/${target}`,
    connectionTimeoutMillis: 5000,
  });
  await db.connect();
  return {
    async count() {
      const sql = target === "bridge"
        ? "SELECT count(*) FROM jobs WHERE kind = 'inbound' AND state = 'done' AND dedupe LIKE $1"
        : "SELECT count(*) FROM messages WHERE message_id LIKE $1";
      const { rows } = await db.query(sql, [`${target === "bridge" ? `in:${phoneNumberId}:` : ""}${prefix}%`]);
      return Number(rows[0].count);
    },
    duplicates: () => null,
    close: () => db.end(),
  };
}

function sign(body) {
  return `sha256=${createHmac("sha256", secret).update(body).digest("hex")}`;
}

async function load(body, signature) {
  try {
    const result = await fetch(endpoint, {
      method: "POST", body,
      headers: { "content-type": "application/json", "x-hub-signature-256": signature },
      signal: AbortSignal.timeout(5000),
    });
    await result.arrayBuffer();
    return String(result.status);
  } catch (error) {
    return error.name;
  }
}

let observer;
let checkpointTimer;
try {
  if (target === "ruwa") {
    const api = "http://127.0.0.1:8129/v1/sessions";
    const response = await admin(api, "GET");
    const sessions = Array.isArray(response) ? response : response.sessions;
    if (!sessions.some(session => session.label === "benchmark")) {
      await admin(api, "POST", {
        kind: "cloud", label: "benchmark",
        cloud: {
          phone_number_id: phoneNumberId, waba_id: "1000002", access_token: "local-synthetic-token",
          app_secret: secret, verify_token: "bench",
        },
      });
    }
  }

  observer = target === "waxum" ? await waxumReceiver() : await databaseObserver();
  const payload = (first, count) => JSON.stringify(envelope({
    messages: Array.from({ length: count }, (_, offset) => {
      const index = first + offset;
      return inbound({
        phone: `1555012${String(index % 1000).padStart(4, "0")}`,
        text: "/help",
        id: `${prefix}${index}`,
      });
    }),
  }));
  const probe = payload(total, 1);
  assert.equal(await load(probe, `sha256=${"0".repeat(64)}`), "401", "Reject a bad signature");
  assert.equal(await observer.count(), 0, "Use a fresh run ID");
  assert.equal(await load(probe, sign(probe)), "200", "Accept a correctly signed probe");
  await until(async () => (await observer.count()) === 1, "processing the signed probe");

  const acknowledgments = [];
  const scheduled = [];
  const responseCounts = {};
  let next = 0;
  const startedAt = new Date().toISOString();
  const start = performance.now();
  // Count both services at the same wall-clock deadline even when the load
  // generator is still sending requests to an overloaded implementation.
  const verificationWindowSeconds = seconds + 10;
  const checkpoint = new Promise(resolve => {
    checkpointTimer = setTimeout(async () => {
      const observedAtSeconds = (performance.now() - start) / 1000;
      try {
        resolve({ count: (await observer.count()) - 1, observedAtSeconds });
      } catch {
        resolve({ count: null, observedAtSeconds });
      }
    }, verificationWindowSeconds * 1000);
  });
  await Promise.all(Array.from({ length: concurrency }, async () => {
    while (next < batches) {
      const index = next++;
      const due = start + (1000 * index * batchSize) / rate;
      const wait = due - performance.now();
      if (wait > 0) await new Promise(resolve => setTimeout(resolve, wait));
      const body = payload(index * batchSize, batchSize);
      const signature = sign(body);
      const sent = performance.now();
      const status = await load(body, signature);
      const complete = performance.now();
      responseCounts[status] = (responseCounts[status] ?? 0) + 1;
      if (status === "200") {
        acknowledgments.push(complete - sent);
        scheduled.push(complete - due);
      }
    }
  }));
  const acknowledgmentSeconds = (performance.now() - start) / 1000;
  let verified = (await observer.count()) - 1;
  if (verified < total && responseCounts["200"] === batches) {
    try {
      verified = await until(async () => {
        const count = (await observer.count()) - 1;
        return count === total ? count : false;
      }, "observing all events at the processing endpoint", 10_000);
    } catch {
      verified = (await observer.count()) - 1;
    }
  }
  const confirmationSeconds = (performance.now() - start) / 1000;
  let verification;
  if (verified === total && confirmationSeconds <= verificationWindowSeconds) {
    clearTimeout(checkpointTimer);
    verification = { count: total, observedAtSeconds: confirmationSeconds };
  } else {
    verification = await checkpoint;
  }

  function p95(values) {
    if (!values.length) return null;
    values.sort((a, b) => a - b);
    return Number(values[Math.ceil(values.length * 0.95) - 1].toFixed(2));
  }

  const result = {
    target, runId, startedAt, seconds, rate, batchSize, concurrency, eventsOffered: total,
    responseCounts, eventsVerified: verified, duplicateCallbacks: observer.duplicates(),
    verificationWindowSeconds, eventsVerifiedInWindow: verification.count,
    verificationObservedAtSeconds: Number(verification.observedAtSeconds.toFixed(3)),
    acknowledgmentSeconds: Number(acknowledgmentSeconds.toFixed(3)),
    confirmationSeconds: Number(confirmationSeconds.toFixed(3)),
    acknowledgedEventsPerSecond: Math.round(acknowledgments.length * batchSize / acknowledgmentSeconds),
    acknowledgmentP95Ms: p95(acknowledgments),
    scheduledToAcknowledgmentP95Ms: p95(scheduled),
  };
  console.log(JSON.stringify(result));
} finally {
  clearTimeout(checkpointTimer);
  await observer?.close();
}
