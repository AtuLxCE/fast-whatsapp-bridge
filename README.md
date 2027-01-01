# Fast WhatsApp Bridge

One WhatsApp business number can route staff messages to multiple applications and businesses. The Rust service handles delivery, identity, and workspace selection. Your application handles its own permissions, workflows, and records.

## Performance

Same-machine tests against Ruwa and Waxum used signed Cloud API webhooks and four shared logical CPUs. Waxum acknowledged fastest and delivered every callback at the highest offered rate. Fast WhatsApp Bridge commits each inbound job before acknowledging the webhook.

| Bridge | Ack p95 at 1,000 events/s | Ack rate at 5,000 offered events/s | Verified events at 5,000 offered events/s |
| --- | ---: | ---: | ---: |
| Fast WhatsApp Bridge (optimized) | 3.06–7.37 ms | 4,999/s | 23,985/40,000 |
| Ruwa v0.4.0 | 16.08–17.59 ms | 2,290/s | 40,000/40,000 |
| Waxum v0.20.0 | 1.14–1.26 ms | 5,002/s | 40,000/40,000 |

At 2,500 offered events/s, batching database writes and indexing pending conversations cut our acknowledgment p95 from **25.22 ms to 9.84 ms**. The bridge routed **16,235 of 20,000 events** by the verification cutoff, up from **5,523**. The verified counts measure routed jobs for this bridge, stored messages for Ruwa, and callback receipts for Waxum. [Methodology, raw results and reproduction](benchmarks/head-to-head/README.md)

## Run locally

```sh
docker compose up -d --build
npm ci
npm run build
npm run test:e2e
```

The end-to-end test creates fresh tenants and staff, drives the simulated WhatsApp chat, and checks the two applications. Add `-- --restart` to the last command to stop the inventory application and hard-restart the bridge while work is queued. The Compose project uses local demo credentials and listens on loopback port 8098. It needs no Meta account.

```sh
docker compose logs -f bridge inventory travel
curl http://127.0.0.1:8098/ready
```

To manually drive the simulator, use `postMeta`, `envelope`, `inbound` and `transcript` from [the simulator helpers](scripts/simulator.mjs). The simulator uses the same signature verification, payload parsing and queues as the real provider. Its authenticated transcript endpoint exposes the original opaque selection IDs so you can emulate tapping a button.

## Connect an application

1. Run `whatsapp-bridge app create my-app https://app.example.com/events` with the operator's database connection. Save the returned API key and callback signing secret in your application's secrets store. Use `bridge-bridge` as the executable name for a local Cargo build.
2. Use the application key as a bearer token to create a tenant. Your application assigns each staff member a stable `user_id`. Only an authenticated tenant administrator in your application should issue invitations, approve pairing, or revoke memberships.
3. Send the invite link privately to the intended person. WhatsApp pre-fills the command, and the person taps Send. Links expire in 15 minutes. A visible phone number must match the invitation. If the number is hidden, verify the pairing code with the staff member through your usual trusted channel before approving it. Read the resulting `membership_id` from the invitation resource and keep it with your staff record for revocation.
4. Verify signed callbacks against the exact bytes you received. Persist `event_id` with your business transaction so redelivery cannot apply the operation again. Return 2xx once you have accepted the event. Send replies using the active `conversation_id` and a stable idempotency key for each distinct reply.

See [OpenAPI](openapi.yaml) for the request and response schemas. To use the Node.js SDK in another project, run `npm ci` and `npm pack --workspace @fast-whatsapp/bridge`, then install the generated tarball. The repository includes [the inventory example](examples/inventory.ts), [the travel example](examples/travel.ts), and [the shared webhook handler](examples/server.ts).

```ts
import { BridgeClient, parseEvent, verifyWebhook } from "@fast-whatsapp/bridge";

const bridge = new BridgeClient(process.env.BRIDGE_URL!, process.env.BRIDGE_API_KEY!);
// Inside your authenticated webhook handler after reading the raw body:
if (!verifyWebhook(process.env.BRIDGE_CALLBACK_SECRET!, raw, timestamp, signature)) {
  throw new Error("Invalid signature");
}
const event = parseEvent(raw);
// Use event.tenant_id and event.user_id for authorization, and deduplicate event.event_id.
await bridge.send({
  conversationId: event.conversation_id,
  type: "text",
  text: "Request received.",
}, event.event_id);
```

Callbacks sign `X-Bridge-Timestamp + "." + raw_body` with HMAC-SHA256. The hexadecimal result is prefixed by `sha256=` in `X-Bridge-Signature`. The SDK accepts timestamps within five minutes. A valid signature can appear more than once during that window, so event deduplication remains required. The application key is scoped to one application and its tenants. Keep it on a trusted backend.

In chat, `/switch` opens the workspace picker. `/logout` clears the active session and invalidates its buttons. `/help` gives the operator's support contact. Each invitation activates the linked workspace. Interactive selections expire after 15 minutes and selecting one consumes the whole prompt.

## Deploy with Meta

1. Build the provided Dockerfile. Use PostgreSQL with persistent storage and backups, inject the environment variables listed in [.env.example](.env.example), and start the service in `meta` mode. Migrations run on startup and can also run separately with `whatsapp-bridge migrate`.
2. Register a WhatsApp Business number in your Meta app and configure its Cloud API token and supported Graph API version. Point Meta at a public HTTPS URL ending in `/webhooks/whatsapp` and subscribe the WhatsApp Business Account to the messages webhook. Use the same verification token and app secret in both environments. [Meta webhook setup](https://developers.facebook.com/documentation/business-messaging/whatsapp/webhooks/overview)
3. Keep your application API and metrics behind your network policy or reverse proxy. Give the application an HTTPS callback URL and provision it via the CLI. Configure `BRIDGE_SUPPORT` with a monitored human support channel.
4. For a live smoke test, invite a test staff member, send the join message from their actual WhatsApp account, receive a reply, start a workflow, tap a confirmation and verify the application's data. Check that the status advances from sent when the test user receives the reply. Do the test from an approved number if your Meta app is still in test mode.

The bridge sends replies within the 24-hour service window and rejects a queued reply once the window closes. Marketing, templates, media, AI, and self-serve Meta onboarding are outside this release. [WhatsApp Business Messaging Policy](https://business.whatsapp.com/policy)

## Operate and verify

Inbound webhooks are acknowledged after a PostgreSQL inbox append commits. A worker promotes batches from that inbox into ordered sender queues. Multiple bridge processes can share the database and channel. The database permits one promoter at a time per channel. The webhook pool uses up to four connections by default, in addition to the 24 used by the main pool. Configure them with `DB_INGRESS_CONNECTIONS` and `DB_CONNECTIONS`. Callback delivery is at least once with automatic backoff, a dead-letter state, and a limit of two in-flight callbacks per application. Unrelated applications continue working during a callback outage. A send with an ambiguous provider outcome becomes `unknown` and is not retried automatically. A later correlated Meta status can resolve it. Check WhatsApp delivery before issuing a replacement.

Monitor `bridge_queue_jobs` for backlog and dead letters. The `ingress` series counts accepted webhook batches waiting for promotion. Let this count reach zero before rolling back to a release that cannot read the inbox. The outbound lane migration locks job writes while backfilling the first pending job for each lane. A PostgreSQL operator can inspect aggregate failures without exposing payloads:

```sql
SELECT kind, last_error, count(*) FROM jobs WHERE state = 'dead'
GROUP BY kind, last_error ORDER BY count(*) DESC;
```

Successful queue rows are retained for eight days for webhook deduplication. Invitations are cleaned up seven days after expiry. The service preserves failed jobs for investigation and keeps messages for idempotency and status queries. Define separate retention and deletion policies for these records before using real staff data. Keep database access, backups, and application secrets restricted to operators. Disable simulator mode for live use.

Run `cargo test --workspace --locked`, `npm run build`, and `npm run test:e2e -- --restart` for local verification. [Benchmark instructions](BENCHMARK.md) describe the target workload and how to collect latency and throughput results.

## Contributing

Bug reports, integrations, and benchmark comparisons are welcome. See the [contribution guide](CONTRIBUTING.md) and [MIT license](LICENSE).
