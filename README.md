# NATS messaging demo (Node TypeScript)

A self-contained learning demo for **NATS messaging primitives**: one producer publishing synthetic order events, five consumer services that each apply a different subscription pattern, and a single `docker compose up` that brings the whole thing online.

This is the Node TypeScript port of an earlier Go version. See `docs/plans/2026-06-29-002-feat-nats-messaging-demo-nodets-plan.md` for the design plan; the original Go plan lives next to it as historical context.

## What this demonstrates

Four NATS patterns, side by side:

| Pattern | Service | How |
|---|---|---|
| **Fan-out (one-to-many)** | `logger` | `nc.subscribe("orders.>")` — wildcard subject, no queue group. Every event reaches it. |
| **Subject routing** | `email-sender`, `shipping` | `nc.subscribe("orders.paid")` / `orders.shipped` — filtered subjects only. |
| **Queue-group load balancing** | `analytics` (×2 replicas) | `nc.subscribe("orders.>", { queue: "analytics-workers" })` — each message reaches exactly one replica. |
| **JetStream durable persistence** | `audit` | Pull consumer with `AckPolicy.Explicit` and a durable name — survives container restart without losing messages. |

## Run it

```bash
docker compose up --build
```

Then in another terminal, tail the logs:

```bash
docker compose logs -f
```

Or scope to one service:

```bash
docker compose logs -f producer
docker compose logs -f analytics
```

## What to look for in the logs

Every line follows the format `<service> | <subject> | <order-id> | <message>`. With the stack running, you should see:

- **`producer`** publishing one new order every ~2s. Each order goes through `created → paid → shipped` (80%) or `created → cancelled` (20%), with ~2s between stages.
- **`logger`** receives **every** event — `created`, `paid`, `shipped`, `cancelled`. One line per published event.
- **`email-sender`** only logs on `orders.paid` (the receipt-sending stub).
- **`shipping`** only logs on `orders.shipped`, with the dispatched item count.
- **`analytics`** alternates across the two replicas. The `processed by <hostname>` part of each line shows which container handled it — for a given order ID, **only one** of the two analytics containers logs the event.
- **`audit`** logs every event with a stream sequence number (`stream seq=42`). This is the JetStream side — distinct from the core subscribers above.

## Try it yourself

A few things to play with once the stack is up:

- **Kill one analytics replica** and watch all traffic shift to the other:
  ```bash
  docker compose stop --no-deps $(docker compose ps -q analytics | head -1)
  ```
- **Restart the audit container** while the producer is still publishing:
  ```bash
  docker compose restart audit
  ```
  After restart, `docker compose logs -f audit` should show only the messages produced *after* the restart — not a replay of everything. That's the durable consumer preserving its position on the JetStream side.
- **Reset JetStream state** (clears the durable consumer position and all persisted messages):
  ```bash
  docker compose down -v
  docker compose up --build
  ```
- **Publish a manual event** with the `nats` CLI (`brew install nats-io/nats-tools/nats` on macOS):
  ```bash
  nats pub orders.paid '{"id":"manual-1","customerId":"cust-9999","amountCents":4200,"items":["test"]}'
  ```
  You should see it land on `logger`, `email-sender`, and one of the `analytics` replicas — but not on `shipping` (wrong subject) or `audit` (wrong publish path; `nats pub` is Core NATS, not JetStream).

## Local dev without Docker

You can also run any service against a locally-running NATS server, which is faster to iterate on than rebuilding containers.

```bash
# In one terminal — start a NATS server with JetStream.
docker run --rm -p 4222:4222 nats:2.10-alpine -js

# In another — install deps and build once.
pnpm install
pnpm build

# Then run any service. NATS_URL overrides the in-container default.
NATS_URL=nats://localhost:4222 pnpm start:producer
NATS_URL=nats://localhost:4222 pnpm start:logger
```

### A note on TypeScript imports

This project uses **ESM + Node 22 `NodeNext` module resolution**. TypeScript source imports use the `.js` extension even though the source file is `.ts`:

```ts
import { connectNats } from "../../shared/nats.js"; // resolves nats.ts → emitted as nats.js
```

That's the NodeNext convention — the import path mirrors the emitted JS path. New TS devs hit this regularly; it's the trade-off for not needing a bundler.

## Run the tests

```bash
pnpm test
```

The unit tests cover the producer's pure logic (lifecycle distribution, order generation, subject mapping). Consumer behavior (subject filtering, queue-group load balancing, JetStream durability) is verified end-to-end via the compose stack — see the "What to look for in the logs" section above.

## What it is NOT

This is a learning demo. It deliberately leaves out:

- **Auth / authorization / TLS.** NATS supports all of these, but they obscure the messaging concepts. See the [NATS security docs](https://docs.nats.io/running-a-nats-service/configuration/securing_nats) for next steps.
- **Metrics, tracing, dashboards.** No Prometheus scrape, no OpenTelemetry instrumentation.
- **Graceful shutdown ceremony** beyond `nc.drain()` on SIGTERM/SIGINT.
- **Backpressure handling, retry policies, dead-letter queues.**
- **Schema registry, protobuf, msgpack.** Plain JSON.
- **Kubernetes manifests, Helm charts.** `docker compose` is the only deployment target.

For next steps in the NATS world, see:

- [NATS concepts](https://docs.nats.io/nats-concepts/overview) — the canonical conceptual docs
- [JetStream](https://docs.nats.io/nats-concepts/jetstream) — persistence, replay, consumer types
- [`@nats-io/transport-node`](https://github.com/nats-io/nats.js), [`@nats-io/jetstream`](https://github.com/nats-io/nats.js) — the modular Node SDK used here
