import { createServer } from "node:http";

// Synthetic benchmark sink kept on an isolated Docker network.
const runs = new Map();
createServer(async (req, res) => {
  try {
    const url = new URL(req.url, "http://localhost");
    if (req.method === "GET" && url.pathname === "/counts") {
      const run = runs.get(url.searchParams.get("run"));
      res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({
        unique: run?.ids.size ?? 0,
        duplicates: run?.duplicates ?? 0,
      }));
      return;
    }
    if (req.method !== "POST" || url.pathname !== "/events") {
      res.writeHead(404).end();
      return;
    }
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const id = JSON.parse(Buffer.concat(chunks).toString()).data?.message_id;
    const match = typeof id === "string" && /^wamid\.bench-([a-zA-Z0-9-]{1,80})-(\d+)$/.exec(id);
    if (match) {
      const [, runId, index] = match;
      let run = runs.get(runId);
      if (!run) {
        run = { ids: new Set(), duplicates: 0 };
        runs.set(runId, run);
      }
      if (run.ids.has(index)) run.duplicates++;
      else run.ids.add(index);
    }
    res.writeHead(204).end();
  } catch {
    res.writeHead(400).end();
  }
}).listen(8131, "0.0.0.0");
