import { randomUUID } from "node:crypto";
import type { PoolClient } from "pg";
import type { MessageEvent, Outgoing } from "../sdk/src/index.js";
import { clearState, readState, saveState } from "./state.js";

const itinerary = "KTM-102";
type Field = "activity" | "time";
type State =
  | { step: "day"; nonce: string }
  | { step: "field"; nonce: string; day: number; revision: number }
  | { step: "enter"; day: number; field: Field; revision: number }
  | { step: "confirm"; nonce: string; day: number; field: Field; value: string; revision: number };

async function seed(tx: PoolClient, tenant: string) {
  await tx.query(`INSERT INTO demo_itineraries(tenant,itinerary,day,activity,time)
    VALUES ($1,$2,1,'Arrival and hotel check-in','14:00'),
           ($1,$2,2,'City sightseeing','09:00'),
           ($1,$2,3,'Departure','11:00') ON CONFLICT DO NOTHING`, [tenant, itinerary]);
}

export async function travel(tx: PoolClient, e: MessageEvent): Promise<Outgoing> {
  const { tenant_id: tenant, conversation_id: conversation, message } = e;
  const state = await readState<State>(tx, "travel", conversation);
  const save = (next: State) => saveState(tx, "travel", conversation, next);
  const nonce = randomUUID();
  if (message.type === "text") {
    const input = message.text.trim();
    if (input.toUpperCase() === `ITINERARY ${itinerary}`) {
      await seed(tx, tenant);
      await save({ step: "day", nonce });
      return { type: "list", text: "Kathmandu Tour", button: "Choose a day",
        rows: [1, 2, 3].map(day => ({ id: `${nonce}:${day}`, title: `Day ${day}` })) };
    }
    if (state?.step !== "enter") return text(`Use itinerary ${itinerary} to view or update the trip.`);
    if (state.field === "time" && !/^(?:[01]\d|2[0-3]):[0-5]\d$/.test(input)) {
      return text("Enter a 24-hour time in HH:MM format.");
    }
    if (state.field === "activity" && (!input || input.includes("\0") || [...input].length > 250)) {
      return text("Enter an activity between 1 and 250 characters.");
    }
    await save({ ...state, step: "confirm", nonce, value: input });
    return { type: "buttons", text: `Update Day ${state.day} ${state.field} to ${input}?`,
      buttons: [{ id: `${nonce}:confirm`, title: "Confirm" }, { id: `${nonce}:cancel`, title: "Cancel" }] };
  }
  const [key, choice] = message.id.split(":");
  if (!state || !("nonce" in state) || key !== state.nonce) return text("This choice has expired. Open the itinerary again.");
  if (state.step === "day" && ["1", "2", "3"].includes(choice)) {
    const day = Number(choice);
    const { rows } = await tx.query<{ activity: string; time: string; revision: number }>(
      "SELECT activity,time,revision FROM demo_itineraries WHERE tenant=$1 AND itinerary=$2 AND day=$3",
      [tenant, itinerary, day],
    );
    await save({ step: "field", nonce, day, revision: rows[0].revision });
    return { type: "buttons", text: `Day ${day} at ${rows[0].time}: ${rows[0].activity}`,
      buttons: [{ id: `${nonce}:activity`, title: "Edit activity" }, { id: `${nonce}:time`, title: "Change time" }] };
  }
  if (state.step === "field" && (choice === "activity" || choice === "time")) {
    await save({ step: "enter", day: state.day, revision: state.revision, field: choice });
    return text(choice === "time" ? "Enter the new time (HH:MM)." : "Enter the new activity.");
  }
  if (state.step === "confirm" && (choice === "confirm" || choice === "cancel")) {
    await clearState(tx, "travel", conversation);
    if (choice === "cancel") return text("Itinerary change cancelled.");
    const field = state.field === "activity" ? "activity" : "time";
    const result = await tx.query(
      `UPDATE demo_itineraries SET ${field}=$4, revision=revision+1
       WHERE tenant=$1 AND itinerary=$2 AND day=$3 AND revision=$5`,
      [tenant, itinerary, state.day, state.value, state.revision],
    );
    return text(result.rowCount ? `Day ${state.day} updated.` : "This day changed while you were editing. Open the itinerary again.");
  }
  return text("This choice has expired. Open the itinerary again.");
}

function text(text: string): Outgoing { return { type: "text", text }; }
