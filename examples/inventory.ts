import { randomUUID } from "node:crypto";
import type { PoolClient } from "pg";
import type { MessageEvent, Outgoing } from "../sdk/src/index.js";
import { clearState, readState, saveState } from "./state.js";

type Sale = { sku: string; quantity: number; nonce: string };

export async function inventory(tx: PoolClient, e: MessageEvent): Promise<Outgoing> {
  const { tenant_id: tenant, conversation_id: conversation, message } = e;
  if (message.type === "selection") {
    const state = await readState<Sale>(tx, "inventory", conversation);
    if (!state || ![`confirm:${state.nonce}`, `cancel:${state.nonce}`].includes(message.id)) {
      return text("This sale confirmation has expired.");
    }
    await clearState(tx, "inventory", conversation);
    if (message.id.startsWith("cancel:")) return text("Sale cancelled.");
    const { rows } = await tx.query<{ quantity: number }>(
      `UPDATE demo_inventory SET quantity=quantity-$3
       WHERE tenant=$1 AND sku=$2 AND quantity >= $3 RETURNING quantity`,
      [tenant, state.sku, state.quantity],
    );
    if (!rows.length) return text("There is insufficient stock. No sale was recorded.");
    await tx.query("INSERT INTO demo_sales VALUES($1,$2,$3,$4,$5)",
      [e.event_id, tenant, e.user_id, state.sku, state.quantity]);
    return text(`Sale recorded. Remaining stock: ${rows[0].quantity} units.`);
  }
  const command = message.text.trim().toLowerCase();
  const stock = /^stock (coffee|tea)$/.exec(command);
  const sale = /^sold ([1-9]\d{0,5}) (coffee|tea)$/.exec(command);
  if (!stock && !sale) return text("Use stock coffee or sold 5 coffee. Available items: coffee and tea.");
  const sku = stock?.[1] ?? sale![2];
  await tx.query("INSERT INTO demo_inventory VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
    [tenant, sku, sku === "coffee" ? 120 : 60]);
  if (stock) {
    const { rows } = await tx.query<{ quantity: number }>(
      "SELECT quantity FROM demo_inventory WHERE tenant=$1 AND sku=$2", [tenant, sku],
    );
    return text(`${sku}: ${rows[0].quantity} units available.`);
  }
  const quantity = Number(sale![1]);
  const nonce = randomUUID();
  await saveState(tx, "inventory", conversation, { sku, quantity, nonce });
  return {
    type: "buttons",
    text: `Record sale of ${quantity} units of ${sku}?`,
    buttons: [{ id: `confirm:${nonce}`, title: "Confirm" }, { id: `cancel:${nonce}`, title: "Cancel" }],
  };
}

function text(text: string): Outgoing { return { type: "text", text }; }
