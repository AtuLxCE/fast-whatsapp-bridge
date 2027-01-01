import assert from "node:assert/strict";
import { randomInt, randomUUID, createHmac } from "node:crypto";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { BridgeClient, BridgeError, verifyWebhook } from "../dist/sdk/src/index.js";
import { base, channel, envelope, inbound, postMeta, transcript, until } from "./simulator.mjs";

const inventory = new BridgeClient(base, process.env.INVENTORY_API_KEY ?? "local-inventory-api-key-change-me");
const travel = new BridgeClient(base, process.env.TRAVEL_API_KEY ?? "local-travel-api-key-change-me");
const a = { phone: `1555${randomInt(1_000_000, 8_999_998)}` };
const b = { phone: String(Number(a.phone) + 1) };
const hidden = { bsuid: `US.${randomInt(100_000_000, 999_999_999)}` };
const runId = randomUUID();

async function send(...messages) {
  assert.equal((await postMeta(envelope({ messages }))).status, 200);
}

async function waitFor(identity, expected, seen = new Set()) {
  const matches = typeof expected === "string" ? row => row.body.text.includes(expected) : expected;
  return until(async () => (await transcript(identity)).find(row => !seen.has(row.id) && matches(row)), String(expected));
}

async function say(identity, text, expected) {
  const seen = new Set((await transcript(identity)).map(row => row.id));
  await send(inbound({ ...identity, text }));
  return waitFor(identity, expected, seen);
}

async function click(identity, reply, label, expected) {
  const choices = reply.wire.buttons ?? reply.wire.rows;
  const choice = choices.find(option => option.title.includes(label));
  assert.ok(choice, label);
  const seen = new Set((await transcript(identity)).map(row => row.id));
  await send(inbound({ ...identity, choice: choice.id }));
  return waitFor(identity, expected, seen);
}

function joinText(invite) { return new URL(invite.url).searchParams.get("text"); }

async function rejectsStatus(action, code) {
  await assert.rejects(action, error => error instanceof BridgeError && error.status === code);
}

const verifyUrl = new URL("/webhooks/whatsapp", base);
verifyUrl.search = new URLSearchParams({
  "hub.mode": "subscribe", "hub.verify_token": process.env.META_VERIFY_TOKEN ?? "local-meta-verify-token", "hub.challenge": "123",
});
assert.equal(await (await fetch(verifyUrl)).text(), "123");
assert.equal((await postMeta(envelope({ messages: [inbound({ ...a, text: "/help" })] }), "0".repeat(64))).status, 401);
assert.equal((await fetch(`${base}/ready`)).status, 200);
const raw = Buffer.from("{}");
const timestamp = "1234567890";
const signed = "sha256=" + createHmac("sha256", "key").update(timestamp).update(".").update(raw).digest("hex");
assert.equal(verifyWebhook("key", raw, timestamp, signed, Number(timestamp)), true);
assert.equal(verifyWebhook("key", raw, timestamp, signed, Number(timestamp) + 301), false);
assert.equal(verifyWebhook("key", Buffer.from("{ }"), timestamp, signed, Number(timestamp)), false);

const t1 = (await inventory.tenant(`a-${runId}`, "Coffee Shop")).tenant_id;
const t2 = (await inventory.tenant(`b-${runId}`, "Other Shop")).tenant_id;
const tt = (await travel.tenant(`t-${runId}`, "Travel Agency")).tenant_id;
const invite = await inventory.invite(t1, "staff-a", a.phone);
await rejectsStatus(() => travel.invite(t1, "staff-x", a.phone), 404);
await rejectsStatus(() => travel.invitation(invite.invitation_id), 404);
await say(b, joinText(invite), "invitation cannot be used");
await say(a, joinText(invite), "Workspace linked");
const membership = (await inventory.invitation(invite.invitation_id)).membership_id;
assert.ok(membership);
await say(a, joinText(invite), "invitation cannot be used");

const other = await inventory.invite(t2, "staff-b", b.phone);
await say(b, joinText(other), "Workspace linked");
const prompt = await say(a, "sold 5 coffee", "Record sale");
const choice = prompt.wire.buttons[0].id;
const clickEvent = inbound({ ...a, choice });
await send(clickEvent, clickEvent);
await waitFor(a, "Remaining stock: 115");
await click(a, prompt, "Confirm", "no longer active");
const beforeBatch = await Promise.all([a, b].map(async identity =>
  new Set((await transcript(identity)).map(row => row.id))));
await send(inbound({ ...a, text: "stock coffee" }), inbound({ ...b, text: "stock coffee" }));
await Promise.all([
  waitFor(a, "115 units", beforeBatch[0]),
  waitFor(b, "120 units", beforeBatch[1]),
]);

const shared = await travel.invite(tt, "traveler-a", a.phone);
await say(a, joinText(shared), "Workspace linked");
const list = await say(a, "itinerary KTM-102", "Kathmandu Tour");
const day = await click(a, list, "Day 2", "City sightseeing");
await click(a, day, "Edit activity", "Enter the new activity");
const edit = await say(a, "Sunrise at Nagarkot", "Update Day 2");
await click(a, edit, "Confirm", "Day 2 updated");
const verifyList = await say(a, "itinerary KTM-102", "Kathmandu Tour");
const updatedDay = await click(a, verifyList, "Day 2", "Sunrise at Nagarkot");
await click(a, updatedDay, "Change time", "Enter the new time");
await say(a, "25:00", "24-hour time");
const time = await say(a, "06:15", "Update Day 2 time");
await click(a, time, "Confirm", "Day 2 updated");

const menu = await say(a, "/switch", row => row.body.type === "list" && row.body.button === "Workspaces");
await click(a, menu, "Coffee Shop", "Active workspace: Coffee Shop");
await send(inbound({ ...a, text: "sold 40 coffee", at: Date.now() - 60_000 }));
await say(a, "stock coffee", "115 units");
assert.ok(!(await transcript(a)).some(row => row.body.text.includes("Record sale of 40")));

const pending = await travel.invite(tt, "hidden-staff", "15554567890");
const pairing = await say(hidden, joinText(pending), "Pairing code:");
const code = /Pairing code: (\S+)\./.exec(pairing.body.text)?.[1];
assert.ok(code);
assert.equal((await travel.invitation(pending.invitation_id)).status, "pending");
await rejectsStatus(() => travel.approve(pending.invitation_id,"000000000000"),404);
await rejectsStatus(() => inventory.approve(pending.invitation_id,code),404);
await travel.approve(pending.invitation_id,code);
await waitFor(hidden,"Workspace linked");
await say(hidden,"itinerary KTM-102","Kathmandu Tour");

const beforeLogout = new Set((await transcript(a)).map(row => row.id));
await send(inbound({ ...a, text: "/logout" }), inbound({ ...a, text: "stock coffee" }));
const close = await waitFor(a, "Signed out", beforeLogout);
await waitFor(a, "choose a workspace", beforeLogout);
assert.ok(!(await transcript(a)).some(row => !beforeLogout.has(row.id) && row.body.text.includes("115 units")));
const back = await say(a, "/switch", row => row.body.type === "list" && row.body.button === "Workspaces");
await click(a, back, "Coffee Shop", "Active workspace: Coffee Shop");
await rejectsStatus(() => travel.revoke(membership),404);
await inventory.revoke(membership);
await say(a, "stock coffee", "choose a workspace");

assert.ok(close.provider_id);
assert.equal((await postMeta(envelope({ statuses: [{ id: close.provider_id, status:"read", biz_opaque_callback_data:close.id }] }))).status,200);
await waitFor(a,row => row.id === close.id && row.status === "read");
assert.equal((await postMeta(envelope({ statuses: [{ id: close.provider_id, status:"sent" }] }))).status,200);

if (process.argv.includes("--restart")) {
  const compose = (...args) => execFileSync("docker", ["compose", ...args], { stdio: "inherit" });
  const query = (database, sql) => execFileSync(
    "docker", ["compose", "exec", "-T", "db", "psql", "-U", "bridge", "-d", database, "-Atc", sql],
    { encoding: "utf8" },
  ).trim();
  const conv = query("bridge", `SELECT s.conversation_id FROM sessions s
    JOIN identities i ON i.id=s.identity_id WHERE i.phone='${b.phone}'`);
  assert.match(conv, /^[a-f0-9-]{36}$/);
  await rejectsStatus(() => travel.send({ conversationId: conv, type: "text", text: "foreign" }, runId),404);
  const sent = await inventory.send({ conversationId: conv, type: "text", text: "Idempotency check" }, runId);
  const repeated = await inventory.send({ conversationId: conv, type: "text", text: "Idempotency check" }, runId);
  assert.equal(repeated.id, sent.id);
  await rejectsStatus(() => inventory.send({ conversationId: conv, type: "text", text: "Different" }, runId),409);
  await waitFor(b,"Idempotency check");
  assert.equal((await transcript(b)).filter(row => row.id === sent.id).length,1);
  await rejectsStatus(() => travel.delivery(sent.id),404);
  query("bridge", `UPDATE identities SET last_inbound=now()-interval '25 hours' WHERE phone='${b.phone}'`);
  await rejectsStatus(() => inventory.send({ conversationId: conv, type: "text", text: "Expired" }, runId+"-expired"),409);
  compose("stop", "inventory");
  try {
    const waiting = inbound({ ...b, text: "sold 3 coffee" });
    await send(waiting);
    // Leave the downstream app offline while an unrelated app completes work.
    await say(hidden, "itinerary KTM-102", "Kathmandu Tour");
    compose("kill", "-s", "SIGKILL", "bridge");
    compose("start", "bridge");
    await until(async () => fetch(`${base}/ready`).then(r => r.ok).catch(() => false), "bridge restart");
  } finally { compose("start", "inventory"); }
  const recovered = await waitFor(b,"Record sale of 3");
  await click(b, recovered, "Confirm", "Remaining stock: 117");
  assert.equal(query("examples", `SELECT count(*) FROM demo_sales WHERE tenant='${t2}'`),"1");
  // Hold promotion until we can kill the bridge after acknowledgment and
  // before the event reaches a conversation queue.
  assert.match(channel, /^\d+$/);
  const gate = spawn("docker", ["compose", "exec", "-T", "db", "psql", "-U", "bridge", "-d", "bridge", "-qAt"],
    { stdio: ["pipe", "pipe", "inherit"] });
  const gateExit = once(gate, "exit");
  let gateOutput = "";
  gate.stdout.setEncoding("utf8").on("data", data => { gateOutput += data; });
  gate.stdin.write(`SELECT pg_advisory_lock(hashtextextended('webhook-inbox:${channel}',0));\nSELECT 'gate-open';\n`);
  const priorReplies = new Set((await transcript(b)).map(row => row.id));
  const staged = inbound({ ...b, text: "/help" });
  try {
    await until(() => gateOutput.includes("gate-open"), "inbox promotion lock");
    await send(staged);
    assert.equal(query("bridge", `SELECT count(*) FROM webhook_inbox
      WHERE channel='${channel}' AND events @> '[{"Message":{"provider_id":"${staged.id}"}}]'`), "1");
    compose("kill", "-s", "SIGKILL", "bridge");
  } finally {
    gate.stdin.end();
    await gateExit;
    compose("start", "bridge");
  }
  await until(async () => fetch(`${base}/ready`).then(r => r.ok).catch(() => false), "bridge restart");
  await waitFor(b, "Ask your administrator for a WhatsApp invitation", priorReplies);
  assert.equal(query("bridge", `SELECT count(*) FROM webhook_inbox
    WHERE events @> '[{"Message":{"provider_id":"${staged.id}"}}]'`), "0");
  console.log("Acknowledged webhook recovered after a crash before routing");
  console.log("Restart, unavailable downstream application, 24-hour window and outbound idempotency verified");
}

assert.match(await (await fetch(`${base}/metrics`)).text(), /bridge_webhook_ack_seconds_count/);
console.log("Onboarding, isolation, workflows, provider deduplication, stale choices, signatures and delivery statuses verified");
