import { createHmac, randomUUID } from "node:crypto";

export const base = process.env.BRIDGE_URL ?? "http://127.0.0.1:8098";
export const channel = process.env.WHATSAPP_PHONE_NUMBER_ID ?? "1000001";
export const metaSecret = process.env.META_APP_SECRET ?? "local-meta-secret-change-me";

export function envelope({ messages, statuses, phoneNumberId = channel }) {
  return { object: "whatsapp_business_account", entry: [{ id: "sim-business", changes: [{
    field: "messages",
    value: {
      messaging_product: "whatsapp", metadata: { phone_number_id: phoneNumberId }, messages, statuses,
    },
  }] }] };
}

export function inbound({ phone, bsuid, text, choice, id = randomUUID(), at = Date.now() }) {
  return { id, from: phone, from_user_id: bsuid, timestamp: String(Math.floor(at / 1000)),
    ...(choice ? { type: "interactive", interactive: { type: "button_reply", button_reply: { id: choice } } }
      : { type: "text", text: { body: text } }),
  };
}

export async function postMeta(payload, signatureOverride) {
  const body = JSON.stringify(payload);
  const signature = signatureOverride ?? createHmac("sha256", metaSecret).update(body).digest("hex");
  return fetch(`${base}/webhooks/whatsapp`, {
    method: "POST", headers: { "content-type": "application/json", "x-hub-signature-256": `sha256=${signature}` },
    body, signal: AbortSignal.timeout(10_000),
  });
}

export async function transcript(identity) {
  const query = new URLSearchParams(identity);
  const response = await fetch(`${base}/simulator/messages?${query}`, {
    headers: { authorization: `Bearer ${process.env.SIMULATOR_KEY ?? "local-simulator-key-change-me"}` },
    signal: AbortSignal.timeout(5000),
  });
  if (!response.ok) throw new Error(`Transcript failed: ${response.status}`);
  return response.json();
}

export async function until(read, label, timeout = 15_000) {
  const end = Date.now() + timeout;
  do {
    const result = await read();
    if (result) return result;
    await new Promise(resolve => setTimeout(resolve, 65));
  } while (Date.now() < end);
  throw new Error(`Timed out waiting for ${label}`);
}
