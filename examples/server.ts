import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import pg from "pg";
import { BridgeClient, BridgeError, parseEvent, verifyWebhook, type MessageEvent, type Outgoing } from "../sdk/src/index.js";
import { inventory } from "./inventory.js";
import { travel } from "./travel.js";

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Set ${name}`);
  return value;
}

const kind = required("DEMO_APP");
if (kind !== "inventory" && kind !== "travel") throw new Error("Unknown example");
const processEvent = kind === "inventory" ? inventory : travel;
const secret = required("APP_CALLBACK_SECRET");
const db = new pg.Pool({ connectionString: required("DEMO_DATABASE_URL"), max: 8 });
const bridge = new BridgeClient(required("BRIDGE_URL"), required("APP_API_KEY"));

const tx = await db.connect();
try {
  await tx.query("BEGIN");
  await tx.query("SELECT pg_advisory_xact_lock(6488121)");
  await tx.query(`
    CREATE TABLE IF NOT EXISTS demo_events (
      app text NOT NULL, id uuid NOT NULL, reply jsonb, PRIMARY KEY(app, id)
    );
    CREATE TABLE IF NOT EXISTS demo_state (
      app text NOT NULL, conversation uuid NOT NULL, body jsonb NOT NULL, expires_at timestamptz NOT NULL,
      PRIMARY KEY(app, conversation)
    );
    CREATE TABLE IF NOT EXISTS demo_inventory (
      tenant uuid NOT NULL, sku text NOT NULL, quantity integer NOT NULL CHECK(quantity>=0), PRIMARY KEY(tenant, sku)
    );
    CREATE TABLE IF NOT EXISTS demo_sales (
      event uuid PRIMARY KEY, tenant uuid NOT NULL, staff text NOT NULL, sku text NOT NULL, quantity integer NOT NULL
    );
    CREATE TABLE IF NOT EXISTS demo_itineraries (
      tenant uuid NOT NULL, itinerary text NOT NULL, day integer NOT NULL,
      activity text NOT NULL, time text NOT NULL, revision integer NOT NULL DEFAULT 0,
      PRIMARY KEY(tenant, itinerary, day)
    );
  `);
  await tx.query("COMMIT");
} finally {
  tx.release();
}

async function handle(req: IncomingMessage, res: ServerResponse) {
  if (req.method === "GET" && req.url === "/health") {
    res.writeHead(200).end();
    return;
  }
  if (req.method !== "POST" || req.url !== "/events") {
    res.writeHead(404).end();
    return;
  }
  let size = 0;
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    size += chunk.length;
    if (size > 128 * 1024) { res.writeHead(413).end(); return; }
    chunks.push(chunk);
  }
  const raw = Buffer.concat(chunks);
  const timestamp = req.headers["x-bridge-timestamp"];
  const signature = req.headers["x-bridge-signature"];
  if (typeof timestamp !== "string" || typeof signature !== "string" || !verifyWebhook(secret, raw, timestamp, signature)) {
    res.writeHead(401).end();
    return;
  }
  let event;
  try { event = parseEvent(raw); }
  catch { res.writeHead(400).end(); return; }
  const reply = await persist(event);
  if (reply) {
    try {
      await bridge.send({ conversationId: event.conversation_id, ...reply }, event.event_id);
    } catch (error) {
      if (!(error instanceof BridgeError && [404, 409].includes(error.status))) throw error;
      // The session may have ended or the WhatsApp reply window closed after we committed.
    }
  }
  res.writeHead(204).end();
}

async function persist(event: MessageEvent): Promise<Outgoing | null> {
  const tx = await db.connect();
  try {
    await tx.query("BEGIN");
    const result = await tx.query(
      "INSERT INTO demo_events (app,id) VALUES ($1,$2) ON CONFLICT DO NOTHING RETURNING id",
      [kind, event.event_id],
    );
    let reply: Outgoing | null;
    if (result.rowCount) {
      reply = await processEvent(tx, event);
      await tx.query("UPDATE demo_events SET reply=$3 WHERE app=$1 AND id=$2", [kind, event.event_id, reply]);
    } else {
      const prior = await tx.query<{ reply: Outgoing | null }>(
        "SELECT reply FROM demo_events WHERE app=$1 AND id=$2", [kind, event.event_id],
      );
      reply = prior.rows[0].reply;
    }
    await tx.query("COMMIT");
    return reply;
  } catch (error) {
    await tx.query("ROLLBACK");
    throw error;
  } finally {
    tx.release();
  }
}

const server = createServer((req, res) => {
  handle(req, res).catch(() => {
    console.error("Application event processing failed");
    if (res.headersSent) res.destroy();
    else res.writeHead(503).end();
  });
});
server.listen(Number(process.env.PORT ?? "3000"), "0.0.0.0");
process.on("SIGTERM", () => server.close(() => { void db.end(); }));
