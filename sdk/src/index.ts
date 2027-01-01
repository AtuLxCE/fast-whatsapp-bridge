import { createHmac, timingSafeEqual } from "node:crypto";

export type Choice = { id: string; title: string };
export type Outgoing =
  | { type: "text"; text: string }
  | { type: "buttons"; text: string; buttons: Choice[] }
  | { type: "list"; text: string; button: string; rows: Choice[] };

export type Incoming = { type: "text"; text: string } | { type: "selection"; id: string };
export type MessageEvent = {
  version: "1";
  event: "message.received";
  event_id: string;
  tenant_id: string;
  user_id: string;
  conversation_id: string;
  received_at: string;
  message: Incoming;
};
export type Delivery = {
  id: string;
  status: "queued" | "sent" | "delivered" | "read" | "failed" | "unknown";
};
export type Invitation = { invitation_id: string; url: string; expires_at: string };

export class BridgeError extends Error {
  constructor(public readonly status: number, public readonly code: string) {
    super(`Bridge request failed (${status}): ${code}`);
  }
}

export class BridgeClient {
  constructor(private readonly baseUrl: string, private readonly apiKey: string) {}

  private async request<T>(path: string, method: string, data?: object, key?: string): Promise<T> {
    const headers: Record<string, string> = { authorization: `Bearer ${this.apiKey}` };
    if (data) headers["content-type"] = "application/json";
    if (key) headers["idempotency-key"] = key;
    const result = await fetch(new URL(path, this.baseUrl), {
      method, headers, body: data ? JSON.stringify(data) : undefined,
      signal: AbortSignal.timeout(5000), redirect: "error",
    });
    if (!result.ok) {
      const body = await result.json().catch(() => ({})) as { error?: string };
      throw new BridgeError(result.status, body.error ?? "request rejected");
    }
    return (result.status === 204 ? undefined : await result.json()) as T;
  }

  tenant(externalId: string, name: string): Promise<{ tenant_id: string }> {
    return this.request("/v1/tenants", "POST", { external_id: externalId, name });
  }

  invite(tenantId: string, userId: string, phone: string): Promise<Invitation> {
    return this.request("/v1/invitations", "POST", { tenant_id: tenantId, user_id: userId, phone });
  }

  invitation(id: string): Promise<{ status: "new" | "pending" | "redeemed" | "expired" | "revoked"; membership_id?: string }> {
    return this.request(`/v1/invitations/${encodeURIComponent(id)}`, "GET");
  }

  approve(invitationId: string, pairingCode: string): Promise<{ membership_id: string }> {
    return this.request(
      `/v1/invitations/${encodeURIComponent(invitationId)}/approve`, "POST", { pairing_code: pairingCode },
    );
  }

  revoke(membershipId: string): Promise<void> {
    return this.request(`/v1/memberships/${encodeURIComponent(membershipId)}`, "DELETE");
  }

  send(message: { conversationId: string } & Outgoing, idempotencyKey: string): Promise<Delivery> {
    const { conversationId, ...body } = message;
    return this.request("/v1/messages", "POST", { conversation_id: conversationId, ...body }, idempotencyKey);
  }

  delivery(id: string): Promise<Delivery> {
    return this.request(`/v1/messages/${encodeURIComponent(id)}`, "GET");
  }
}

export function verifyWebhook(
  secret: string, raw: Uint8Array, timestamp: string | undefined, signature: string | undefined,
  now = Math.floor(Date.now() / 1000),
): boolean {
  if (!timestamp || !/^\d{1,12}$/.test(timestamp) || Math.abs(now - Number(timestamp)) > 300 ||
      !signature || !/^sha256=[a-f0-9]{64}$/.test(signature)) return false;
  const expected = createHmac("sha256", secret).update(timestamp).update(".").update(raw).digest();
  return timingSafeEqual(expected, Buffer.from(signature.slice(7), "hex"));
}

export function parseEvent(raw: Uint8Array): MessageEvent {
  const event = JSON.parse(Buffer.from(raw).toString("utf8")) as Partial<MessageEvent>;
  const uuid = /^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/i;
  if (event?.version !== "1" || event.event !== "message.received" ||
    ![event.event_id, event.tenant_id, event.conversation_id].every(v => typeof v === "string" && uuid.test(v)) ||
    typeof event.user_id !== "string" || typeof event.received_at !== "string" ||
    !Number.isFinite(Date.parse(event.received_at)) ||
    !((event.message?.type === "text" && typeof event.message.text === "string") ||
      (event.message?.type === "selection" && typeof event.message.id === "string"))) {
    throw new Error("Invalid bridge event");
  }
  return event as MessageEvent;
}
