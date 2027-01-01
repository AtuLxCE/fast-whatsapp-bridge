import { createHmac, timingSafeEqual } from "node:crypto";
import { createServer } from "node:http";

// Synthetic benchmark sink kept on an isolated Docker network.
const runs = new Map();
const signedCallbackSecret = process.env.BENCH_CALLBACK_SECRET;

function checkSignature(headers, raw) {
  const timestamp = headers["x-bridge-timestamp"] ?? headers["x-webhook-timestamp"];
  const signature = headers["x-bridge-signature"] ?? headers["x-webhook-signature"];
  if (typeof timestamp !== "string" || typeof signature !== "string" ||
      !/^sha256=[a-f0-9]{64}$/.test(signature)) return false;
  const expected = createHmac("sha256", signedCallbackSecret).update(timestamp).update(".").update(raw).digest();
  return timingSafeEqual(expected, Buffer.from(signature.slice(7), "hex"));
}
createServer(async (req, res) => {
  try {
    const url = new URL(req.url, "http://localhost");
    if (req.method === "GET" && url.pathname === "/counts") {
      const run = runs.get(url.searchParams.get("run"));
      const deadline = Number(url.searchParams.get("deadline")) || Infinity;
      const timings = [];
      let unique = 0;
      for (const time of run?.ids.values() ?? []) {
        if (!time || time.arrived <= deadline) {
          unique++;
          if (time) timings.push(time.latency);
        }
      }
      timings.sort((a, b) => a - b);
      res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({
        unique,
        duplicates: run?.duplicates ?? 0,
        callbackP95Ms: timings.length ? timings[Math.ceil(timings.length * 0.95) - 1] : null,
      }));
      return;
    }
    if (req.method !== "POST" || url.pathname !== "/events") {
      res.writeHead(404).end();
      return;
    }
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const raw = Buffer.concat(chunks);
    if (signedCallbackSecret && !checkSignature(req.headers, raw)) {
      res.writeHead(401).end();
      return;
    }
    const event = JSON.parse(raw.toString());
    const id = event.data?.message_id;
    const text = event.message?.text ?? event.data?.text;
    const callback = typeof text === "string" && /^bench ([a-zA-Z0-9-]{1,80}) (\d+) (\d+)$/.exec(text);
    const match = callback || (typeof id === "string" && /^wamid\.bench-([a-zA-Z0-9-]{1,80})-(\d+)$/.exec(id));
    if (match) {
      const [, runId, index, sentAt] = match;
      let run = runs.get(runId);
      if (!run) {
        run = { ids: new Map(), duplicates: 0 };
        runs.set(runId, run);
      }
      if (run.ids.has(index)) run.duplicates++;
      else {
        const arrived = Date.now();
        run.ids.set(index, Number(sentAt) ? { arrived, latency: Math.max(0, arrived - Number(sentAt)) } : null);
      }
    }
    res.writeHead(204).end();
  } catch {
    res.writeHead(400).end();
  }
}).listen(8131, "0.0.0.0");
