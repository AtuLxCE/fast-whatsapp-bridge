import type { PoolClient } from "pg";

export async function saveState(tx: PoolClient, app: string, conversation: string, body: object) {
  await tx.query(
    `INSERT INTO demo_state (app,conversation,body,expires_at) VALUES ($1,$2,$3,now()+interval '15 minutes')
     ON CONFLICT (app,conversation) DO UPDATE SET body=EXCLUDED.body,expires_at=EXCLUDED.expires_at`,
    [app, conversation, body],
  );
}

export async function readState<T>(tx: PoolClient, app: string, conversation: string): Promise<T | undefined> {
  const { rows } = await tx.query<{ body: T }>(
    "SELECT body FROM demo_state WHERE app=$1 AND conversation=$2 AND expires_at>now() FOR UPDATE",
    [app, conversation],
  );
  return rows[0]?.body;
}

export async function clearState(tx: PoolClient, app: string, conversation: string) {
  await tx.query("DELETE FROM demo_state WHERE app=$1 AND conversation=$2", [app, conversation]);
}
