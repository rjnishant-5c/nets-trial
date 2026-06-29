---
title: "feat: NATS messaging demo with Node TypeScript microservices and Docker Compose"
type: feat
created: 2026-06-29
depth: standard
status: ready
supersedes: docs/plans/2026-06-29-001-feat-nats-messaging-demo-plan.md
origin: docs/plans/2026-06-29-001-feat-nats-messaging-demo-plan.md
---

# feat: NATS messaging demo with Node TypeScript microservices and Docker Compose

## Summary

Port of the prior Go-based NATS demo (see origin) to **Node TypeScript**. Same product intent: one producer publishing synthetic order events to a NATS server, plus five consumer services that exercise the four patterns — fan-out (one-to-many), subject-based routing, queue-group load balancing (one-to-one within a worker pool), and one JetStream durable consumer for persistence contrast. The whole stack runs via a single `docker compose up`.

The Go plan is being superseded because the user wants to learn NATS through the Node SDK rather than the Go one. Requirements, topology, log signature, and scope boundaries are unchanged. Only the tech stack and implementation-unit internals change.

---

## Problem Frame

The user wants hands-on familiarity with NATS messaging primitives, this time via the Node TypeScript client. Reading docs makes the patterns sound similar; running them side-by-side against a shared event stream makes the differences obvious — *which* consumers wake up on a given subject, *how many* of them process each message, and *whether* a message persists after the consumer is offline.

A single producer publishing a steady event lifecycle, fanning out to consumers that each apply a different subscription pattern, surfaces all four behaviors in one terminal tail.

---

## Requirements

Carried forward verbatim from origin — product behavior is unchanged.

- R1. One producer service that publishes synthetic order events on subjects `orders.created`, `orders.paid`, `orders.shipped`, and `orders.cancelled` at a steady cadence (one event every ~2s).
- R2. Five consumer services demonstrating distinct subscription patterns:
  - R2a. **Logger** — Core NATS subscribe to `orders.>` (wildcard fan-out). Receives every event.
  - R2b. **Email sender** — Core NATS subscribe to `orders.paid` only (subject routing).
  - R2c. **Shipping** — Core NATS subscribe to `orders.shipped` only (subject routing).
  - R2d. **Analytics** — Core NATS subscribe to `orders.>` with queue group `analytics-workers` (load balancing). Compose runs 2 replicas to actually demonstrate the load-balanced behavior.
  - R2e. **Audit** — JetStream durable pull consumer on stream `ORDERS` (persistence + replay). Survives restart without losing messages.
- R3. Single `docker-compose.yml` that brings up NATS server + producer + all five consumer services with `docker compose up`.
- R4. Producer also publishes to the JetStream stream so the audit consumer has something to consume. Stream is created idempotently at startup.
- R5. Logs from each container clearly identify which service is processing which message (service name + subject + order ID at minimum), so the patterns are visible from `docker compose logs -f`.

---

## Key Technical Decisions

- **Node 22 LTS + TypeScript 5.x, strict mode, ESM.** Node 22 is the current LTS line and is fully ESM-capable. The `@nats-io/*` packages ship ESM-only, so `package.json` carries `"type": "module"` and `tsconfig.json` uses `"module": "NodeNext"` / `"moduleResolution": "NodeNext"`. TS source uses `.js` import specifiers (e.g., `import {connect} from "./nats.js"`) per the NodeNext convention so emitted JS resolves correctly without bundling.
- **`@nats-io/*` modular client packages (v3.4+).** Use `@nats-io/transport-node` for the Node transport, `@nats-io/jetstream` for the audit consumer, and `@nats-io/nats-core` for re-exported core types. This is the forward direction the NATS team is shipping (the legacy single `nats` package is in maintenance) and mirrors the Go plan's choice to use the new `jetstream` subpackage over the legacy `JetStream()` API on the connection. Code shape stays clearly distinct between Core NATS subscribers and the JetStream consumer, which reinforces the conceptual contrast.
- **Single `package.json` at repo root, services under `src/services/<name>/index.ts`.** Mirrors the Go plan's "single module" decision. Shared types and the connect helper live in `src/shared/`. Per-service packages or pnpm workspaces would be ~95% ceremony for a 6-service learning demo.
- **`tsc` build → `node dist/services/<name>/index.js` runtime.** Multi-stage Dockerfile: stage 1 runs `pnpm install` and `pnpm tsc`, stage 2 copies `dist/` and a pruned `node_modules` (`pnpm install --prod` or `npm prune --production`) into a fresh `node:22-alpine` and runs the compiled JS. No `tsx` at runtime — TS errors surface at build time, and the runtime image is the smallest it can be without going to a distroless base.
- **pnpm as package manager.** It's installed on the user's machine, has the smallest `node_modules` footprint (matters for the Docker stage-1 copy), and works cleanly inside containers. npm would also work; pnpm is the more common modern choice and lockfile semantics are equivalent for our purposes.
- **Single parameterized `Dockerfile` shared across all six services, built with `--build-arg SERVICE=<name>`.** All services share the same build shape; per-service Dockerfiles would duplicate. The runtime stage uses an ARG-injected `SERVICE` env var, and the CMD is `node dist/services/$SERVICE/index.js`.
- **NATS server runs as `nats:2.10-alpine` with JetStream enabled via `-js` flag.** Unchanged from origin. JetStream state lives in a named volume so `docker compose down && up` preserves audit-consumer durability across restarts; `docker compose down -v` resets it.
- **Self-driving producer (loop) rather than HTTP-driven.** Unchanged from origin. Producer cycles through a lifecycle for each order (created → paid → shipped, with ~20% cancellations) so `docker compose up` gives an immediately observable demo with no manual poking. Order IDs are short UUIDs so they're greppable in logs.
- **Analytics queue group runs 2 replicas via `deploy.replicas: 2` in compose.** Unchanged from origin. A queue group with one subscriber is indistinguishable from a regular subscriber, so demonstrating load balancing requires at least two members.
- **JSON payloads with a `shared.Order` type.** Unchanged from origin. The new `@nats-io/*` API exposes `msg.json<T>()` for typed decoding, which lines up nicely with TS — no extra codec setup needed.
- **Vitest for unit tests; integration tests skipped.** The Go plan used `natsserver/test` to run an in-process NATS server in tests. Node has no equivalent; `testcontainers` would add real ceremony to verify the same subject-filter behavior the compose stack already proves end-to-end. The honest trade-off for a learning demo: keep unit tests on the producer's pure logic (lifecycle distribution, subject mapping, order generation), and rely on `docker compose logs -f` to verify the consumer patterns. This is a deliberate test-scope reduction from the Go plan and is called out in [Risks](#risks--dependencies).
- **Graceful shutdown via SIGTERM/SIGINT in a shared helper.** Node won't exit on its own while a NATS subscription's async iterator is open, so each service must register a signal handler that closes the connection (`nc.close()` / `nc.drain()`) and exits. One small shared helper handles this for all services. The Go plan called the same thing out as "what the standard `os/signal` patterns give you for free" — Node needs slightly more glue but the spirit is the same: no shutdown ceremony beyond closing the connection.

---

## High-Level Technical Design

### Service topology and message flow

Identical to the Go version — the topology is a NATS property, not a language one.

```mermaid
flowchart LR
    P[Producer<br/>every ~2s] -->|orders.created<br/>orders.paid<br/>orders.shipped<br/>orders.cancelled| N[NATS server<br/>JetStream enabled]

    N -->|orders.&gt;<br/>fan-out| L[Logger]
    N -->|orders.paid<br/>subject route| E[Email sender]
    N -->|orders.shipped<br/>subject route| S[Shipping]
    N -->|orders.&gt;<br/>queue group<br/>analytics-workers| A1[Analytics #1]
    N -->|orders.&gt;<br/>queue group<br/>analytics-workers| A2[Analytics #2]
    N -.->|JetStream stream<br/>ORDERS<br/>durable pull| AU[Audit]

    style N fill:#e1f5ff
    style A1 fill:#fff4e1
    style A2 fill:#fff4e1
    style AU fill:#f0e1ff
```

The dotted arrow to Audit signals the different delivery model (JetStream pull vs. core push); the orange Analytics nodes share one queue-group identity, so each message reaches *one* of them, not both.

### Producer lifecycle (per order)

```mermaid
stateDiagram-v2
    [*] --> created: publish orders.created
    created --> paid: 80% — publish orders.paid
    created --> cancelled: 20% — publish orders.cancelled
    paid --> shipped: publish orders.shipped
    cancelled --> [*]
    shipped --> [*]
```

Each order goes through 2-3 events spaced ~2s apart. Multiple orders are in flight at once (the producer doesn't wait for one order to finish before starting the next), which makes the queue-group load balancing in the logs more visible.

Directional sketch for the producer's per-order scheduling — implementer adjusts the exact shape:

```ts
// pseudo-code, not a copy-paste target
async function runOrderLifecycle(nc, js, order) {
  await publishBoth(nc, js, subjects.created, order);
  await sleep(2000);
  if (rng() < 0.8) {
    await publishBoth(nc, js, subjects.paid, order);
    await sleep(2000);
    await publishBoth(nc, js, subjects.shipped, order);
  } else {
    await publishBoth(nc, js, subjects.cancelled, order);
  }
}
// main loop spawns runOrderLifecycle without awaiting → concurrent in-flight orders
```

### Expected log signature

Unchanged from origin. `docker compose logs -f` should show every published event arriving at:
- Logger (always)
- Analytics #1 OR Analytics #2 (alternating, not both)
- Email sender (only on `orders.paid`)
- Shipping (only on `orders.shipped`)
- Audit (always, but via JetStream pull — distinct log line shape with stream sequence number)

This is the visual proof the patterns work.

---

## Output Structure

```
NATS-trial/
├── package.json
├── pnpm-lock.yaml
├── tsconfig.json
├── vitest.config.ts
├── Dockerfile
├── .dockerignore
├── docker-compose.yml
├── README.md
└── src/
    ├── shared/
    │   ├── types.ts            # Order, OrderEvent, subjects, JS stream config, queue group
    │   ├── nats.ts             # connect helper (URL from env, retry on startup)
    │   └── shutdown.ts         # SIGTERM/SIGINT → nc.drain() + exit
    └── services/
        ├── producer/
        │   ├── index.ts
        │   ├── lifecycle.ts    # pickLifecycle, generateOrder — pure, unit-testable
        │   └── lifecycle.test.ts
        ├── logger/
        │   └── index.ts
        ├── email-sender/
        │   └── index.ts
        ├── shipping/
        │   └── index.ts
        ├── analytics/
        │   └── index.ts
        └── audit/
            └── index.ts
```

The expected shape. Per-unit `**Files:**` sections below remain authoritative for what each unit creates.

---

## Implementation Units

### U1. Project scaffold and shared package

**Goal:** Initialize the Node TypeScript project, define shared types and subject constants, and write a connect helper plus a shutdown helper that all services use.

**Requirements:** R1 (subjects), R5 (consistent log shape benefits from shared format).

**Dependencies:** None — this is the foundation.

**Files:**
- `package.json` (new)
- `pnpm-lock.yaml` (new, generated by `pnpm install`)
- `tsconfig.json` (new)
- `vitest.config.ts` (new)
- `.gitignore` (new)
- `src/shared/types.ts` (new)
- `src/shared/nats.ts` (new)
- `src/shared/shutdown.ts` (new)

**Approach:**
- `package.json`: `"type": "module"`, scripts `build` (`tsc`), `start:<service>` (`node dist/services/<service>/index.js`) for local dev, `test` (`vitest run`). Dependencies pinned at v3.x for `@nats-io/transport-node`, `@nats-io/jetstream`, `@nats-io/nats-core`. Dev deps: `typescript` 5.x, `vitest` 4.x, `@types/node` for Node 22, `uuid` (and `@types/uuid`) for short order IDs.
- `tsconfig.json`: `target: ES2022`, `module: NodeNext`, `moduleResolution: NodeNext`, `strict: true`, `outDir: ./dist`, `rootDir: ./src`, `esModuleInterop: true`, `declaration: false`. Include `src/**/*.ts`, exclude `**/*.test.ts` from emit (vitest picks them up directly).
- `src/shared/types.ts` defines:
  - `Order` type: `{ id: string; customerId: string; amountCents: number; items: string[] }`.
  - Subject constants: `SUBJECT_CREATED`, `SUBJECT_PAID`, `SUBJECT_SHIPPED`, `SUBJECT_CANCELLED`, `SUBJECT_ALL = "orders.>"`.
  - JetStream stream config: `STREAM_NAME = "ORDERS"`, `STREAM_SUBJECTS = ["orders.>"]`.
  - Queue group: `ANALYTICS_QUEUE_GROUP = "analytics-workers"`.
- `src/shared/nats.ts`:
  - `export async function connectNats(serviceName: string)` — reads `NATS_URL` from env (default `nats://nats:4222`), retries with backoff for ~30s on startup so services don't crash when they boot before the NATS container is ready. Returns the `NatsConnection`. Logs `<serviceName> | startup | - | connected to <url>` on success.
  - Uses `connect` from `@nats-io/transport-node`.
- `src/shared/shutdown.ts`:
  - `export function installShutdown(serviceName: string, nc: NatsConnection)` — registers SIGTERM and SIGINT handlers that call `await nc.drain()` then `process.exit(0)`. Logs a single shutdown line on signal.
- Shared log format: `<service-name> | <subject> | <order-id> | <message>` — implementers can use a tiny `logEvent(service, subject, orderId, msg)` helper or just template strings; either is fine.

**Patterns to follow:** No local patterns yet (greenfield). Follow `@nats-io/transport-node` README examples for connect; NodeNext + ESM patterns from the TypeScript docs.

**Test scenarios:**
- Test expectation: none — this unit is pure scaffolding (type definitions, constants, and thin wrappers around library calls). Behavioral tests land on the producer's lifecycle module in U2 and on the demo end-to-end via compose.

**Verification:** `pnpm install && pnpm build` from the repo root compiles cleanly with zero TS errors.

---

### U2. Producer service

**Goal:** Synthetic event generator that publishes order lifecycles to Core NATS subjects and to the JetStream stream, indefinitely.

**Requirements:** R1, R4.

**Dependencies:** U1.

**Files:**
- `src/services/producer/index.ts` (new)
- `src/services/producer/lifecycle.ts` (new — pure functions, no NATS coupling)
- `src/services/producer/lifecycle.test.ts` (new)

**Approach:**
- Extract pure logic into `lifecycle.ts` so it's testable without NATS:
  - `generateOrder(): Order` — short UUID via `uuid` package's `v4().slice(0, 8)`, random `customerId`, random `amountCents` in a reasonable range, 1-4 random items from a fixed array.
  - `pickLifecycle(rng: () => number = Math.random): "paid-shipped" | "cancelled"` — returns `"paid-shipped"` with ~80% probability, `"cancelled"` with ~20%. Inject the RNG so tests are deterministic.
  - `eventSubject(stage: "created" | "paid" | "shipped" | "cancelled"): string` — maps stage names to subject constants.
- `index.ts`:
  - Connect via `connectNats("producer")`; get a JetStream context via `jetstream(nc)`; get a JetStream manager via `jetstreamManager(nc)`.
  - Ensure the `ORDERS` stream exists: try `jsm.streams.info(STREAM_NAME)`; on not-found error, call `jsm.streams.add({ name: STREAM_NAME, subjects: STREAM_SUBJECTS })`. Idempotent.
  - Install shutdown handler via `installShutdown("producer", nc)`.
  - Main loop: every ~2s, generate an order and spawn (fire-and-forget) an async `runLifecycle(order)` that publishes the per-order sequence:
    - Always: publish `orders.created`.
    - 80%: 2s delay → publish `orders.paid` → 2s delay → publish `orders.shipped`.
    - 20%: 2s delay → publish `orders.cancelled`.
  - Each publish is sent to **both** Core NATS (`nc.publish(subject, payload)`) and JetStream (`js.publish(subject, payload)`). Payload is `JSON.stringify(order)` encoded to `Uint8Array` (the new API expects bytes; use `TextEncoder` or `StringCodec` from `@nats-io/nats-core` if exposed).
  - Log every publish in the shared format.

**Patterns to follow:** `@nats-io/jetstream` README — `jetstreamManager`, `streams.info` / `streams.add`. Standard async iteration with `setTimeout` / `setInterval` for the cadence.

**Test scenarios:**
- Happy path: `generateOrder()` returns an order with a non-empty `id`, a positive `amountCents`, and at least one item.
- Lifecycle distribution: with a seeded RNG that returns values from `[0, 1)`, `pickLifecycle()` called 1000 times returns `"paid-shipped"` for ~800 calls and `"cancelled"` for ~200 (±5% tolerance). Covers R1's "lifecycle" intent.
- Subject mapping: `eventSubject("created")` returns the `SUBJECT_CREATED` constant, and similarly for `paid`, `shipped`, `cancelled`. Covers R1.

**Verification:** With a local NATS server running (`docker run --rm -p 4222:4222 nats:2.10-alpine -js`), `NATS_URL=nats://localhost:4222 pnpm tsx src/services/producer/index.ts` (or the built version) logs a steady stream of publishes; `nats sub 'orders.>'` (CLI, if installed) shows every event.

---

### U3. Logger consumer (fan-out, one-to-many)

**Goal:** Core NATS subscriber on `orders.>` that logs every event it receives. Demonstrates wildcard subject matching and pure fan-out.

**Requirements:** R2a, R5.

**Dependencies:** U1.

**Files:**
- `src/services/logger/index.ts` (new)

**Approach:**
- Connect via `connectNats("logger")`.
- `const sub = nc.subscribe(SUBJECT_ALL)` — no queue group.
- Install shutdown via `installShutdown("logger", nc)`.
- `for await (const m of sub) { const order = m.json<Order>(); log("logger", m.subject, order.id, "received"); }`.
- The async iterator keeps the process alive; shutdown handler closes via `nc.drain()` which terminates the loop.

**Patterns to follow:** `@nats-io/nats-core` async-iterator subscribe pattern, as documented in the new modular packages' README.

**Test scenarios:**
- Test expectation: none — this is a thin wrapper around `nc.subscribe()` with a JSON-decode. Subject-filter correctness is a NATS server property; verified end-to-end via compose logs in U9. (See Risks: this is a deliberate departure from the Go plan, which used in-process NATS to unit-test subject filtering.)

**Verification:** With the full compose stack running, `docker compose logs -f logger` shows one log line per published event across all four order subjects.

---

### U4. Email sender consumer (subject routing — `orders.paid`)

**Goal:** Core NATS subscriber on `orders.paid` only. Demonstrates that NATS routes to subscribers by subject, not by broadcast.

**Requirements:** R2b, R5.

**Dependencies:** U1.

**Files:**
- `src/services/email-sender/index.ts` (new)

**Approach:**
- Same shape as U3 but `nc.subscribe(SUBJECT_PAID)`.
- Handler logs `email-sender | orders.paid | <order.id> | sending receipt to customer <customerId>`. The "sending email" is fake; we just log.

**Patterns to follow:** Same as U3.

**Test scenarios:**
- Test expectation: none — verified end-to-end via compose logs (the email-sender log lines appear only on `orders.paid`).

**Verification:** `docker compose logs -f email-sender` shows log lines ONLY when `orders.paid` events flow.

---

### U5. Shipping consumer (subject routing — `orders.shipped`)

**Goal:** Core NATS subscriber on `orders.shipped` only.

**Requirements:** R2c, R5.

**Dependencies:** U1.

**Files:**
- `src/services/shipping/index.ts` (new)

**Approach:** Same pattern as U4, subscribing to `SUBJECT_SHIPPED`. Handler logs `shipping | orders.shipped | <order.id> | dispatched <N> items` where `<N>` is `order.items.length`.

**Patterns to follow:** Same as U4.

**Test scenarios:**
- Test expectation: none — verified end-to-end via compose logs.

**Verification:** `docker compose logs -f shipping` shows log lines ONLY when `orders.shipped` events flow.

---

### U6. Analytics consumer (queue group — one-to-one within a pool)

**Goal:** Core NATS subscriber on `orders.>` with queue group `analytics-workers`. Compose runs 2 replicas so each message is delivered to exactly one of them, demonstrating load balancing.

**Requirements:** R2d, R5.

**Dependencies:** U1.

**Files:**
- `src/services/analytics/index.ts` (new)

**Approach:**
- `const sub = nc.subscribe(SUBJECT_ALL, { queue: ANALYTICS_QUEUE_GROUP })`.
- Handler reads the container hostname via `os.hostname()` (Node's `os` module — Docker sets the container ID as the hostname) and logs `analytics | <subject> | <order.id> | processed by <hostname>` so it's visible WHICH replica handled WHICH message.

**Patterns to follow:** `@nats-io/nats-core` subscribe with `{ queue }` option.

**Test scenarios:**
- Test expectation: none — queue-group split is a NATS server property; demonstrated end-to-end via compose by observing alternating hostnames across the two analytics replicas.

**Verification:** `docker compose logs -f analytics` shows messages alternating across container IDs (visible in the log line). No message appears in both replicas' logs.

---

### U7. Audit consumer (JetStream durable pull)

**Goal:** JetStream pull consumer with a durable name. Survives container restart without losing messages. Demonstrates persistence contrast vs. Core NATS.

**Requirements:** R2e, R4.

**Dependencies:** U1, U2 (producer creates the stream; if audit boots first it should also be safe — see approach).

**Files:**
- `src/services/audit/index.ts` (new)

**Approach:**
- Use the `@nats-io/jetstream` package (the new modular SDK), not any legacy paths.
- On startup: connect; get a JetStream manager via `jetstreamManager(nc)`; ensure the `ORDERS` stream exists with the same idempotent pattern as the producer (try `streams.info`, fall back to `streams.add`). Whichever service runs first wins; the other no-ops.
- Ensure the durable consumer exists:
  - Try `jsm.consumers.info(STREAM_NAME, "audit-worker")`.
  - On not-found, call `jsm.consumers.add(STREAM_NAME, { durable_name: "audit-worker", ack_policy: AckPolicy.Explicit, filter_subject: "orders.>" })`.
- Get a consumer handle: `const c = await js.consumers.get(STREAM_NAME, "audit-worker")`.
- Start consuming: `const iter = await c.consume()`; iterate `for await (const m of iter)`.
- Handler: `const order = m.json<Order>(); log("audit", m.subject, order.id, \`persisted (stream seq=${m.seq})\`); m.ack();`. The `m.seq` from JetStream metadata is what makes persistence/ordering visible.
- Install shutdown handler — close the consumer iterator then drain `nc`.

**Patterns to follow:** `@nats-io/jetstream` README examples — `jetstreamManager`, `consumers.add` with `AckPolicy.Explicit`, `js.consumers.get()`, `consume()` async iterator.

**Test scenarios:**
- Test expectation: none — stream idempotency and durable-consumer behavior are NATS server properties. Verified end-to-end by the audit container restart smoke check in U9.

**Verification:** Stop and restart the audit container with `docker compose restart audit` while the producer is still running. After restart, audit logs show only the messages produced *after* the restart, NOT a replay of everything (because the durable consumer position was preserved on the JetStream side).

---

### U8. Shared Dockerfile

**Goal:** Single multi-stage Dockerfile parameterized by service name. Builds any of the six Node services into a minimal Alpine-based runtime image.

**Requirements:** R3.

**Dependencies:** U1–U7 (Dockerfile needs the directory structure, though parameterization means it doesn't need each service to exist at file-write time).

**Files:**
- `Dockerfile` (new)
- `.dockerignore` (new)

**Approach:**
- Multi-stage:
  - **Stage 1 (`node:22-alpine` builder)**: install pnpm (`corepack enable && corepack prepare pnpm@<v> --activate` or `npm i -g pnpm`), copy `package.json` + `pnpm-lock.yaml`, run `pnpm install --frozen-lockfile`, copy `src/` + `tsconfig.json`, run `pnpm tsc` to emit `dist/`. Then `pnpm prune --prod` (or run `pnpm install --prod --frozen-lockfile` in a separate cache layer) to drop dev deps.
  - **Stage 2 (`node:22-alpine` runtime)**: copy `dist/` and pruned `node_modules/` from stage 1 to `/app`. `ARG SERVICE` declared in this stage and forwarded as `ENV SERVICE=$SERVICE`. `CMD ["sh", "-c", "node dist/services/$SERVICE/index.js"]` — the shell form is needed to expand the env var.
- `.dockerignore` excludes: `node_modules/`, `dist/`, `docs/`, `.git/`, `*.md`, `**/*.test.ts`.
- No multi-arch fanfare — `linux/amd64` is fine; arm64 users on Apple Silicon will rely on QEMU emulation but the runtime image is small.

**Patterns to follow:** Standard multi-stage Node Dockerfile pattern. The `ARG SERVICE` parameterization is the only slightly less standard piece.

**Test scenarios:**
- Test expectation: none — Dockerfile is build configuration. Verified end-to-end by U9's compose-up smoke run.

**Verification:** `docker build --build-arg SERVICE=producer -t nats-trial-producer .` produces a working image; `docker run --rm nats-trial-producer` fails fast with a connect error (expected — no NATS) rather than crashing on startup with a TS or import error.

---

### U9. docker-compose.yml

**Goal:** Single compose file that brings up NATS server + all six service definitions (producer + five consumer services, with analytics scaled to 2 replicas — seven application containers total) with `docker compose up`.

**Requirements:** R3, R2d (analytics needs `replicas: 2`).

**Dependencies:** U1–U8.

**Files:**
- `docker-compose.yml` (new)

**Approach:**
- Services:
  - `nats`: image `nats:2.10-alpine`, command `["-js", "-sd", "/data"]`, volume `nats-data:/data`, port `4222` exposed for local CLI use.
  - `producer`, `logger`, `email-sender`, `shipping`, `audit`: build from `./` with `args: { SERVICE: <name> }`, `depends_on: [nats]`, `environment: { NATS_URL: "nats://nats:4222" }`.
  - `analytics`: same shape plus `deploy: { mode: replicated, replicas: 2 }`.
- Top-level `volumes: { nats-data: {} }`.
- Optional `restart: on-failure` on app services so the startup-retry in `connectNats` is primary and compose covers cases where retry exhausts.

**Prerequisites:** Docker Compose v2.x (the Go-based plugin shipped with Docker Desktop 4.x+). Compose v1 ignores `deploy.replicas` outside swarm mode and would silently start only one analytics replica, erasing the queue-group demo.

**Patterns to follow:** Standard compose v3+ shape; `deploy.replicas` honored by `docker compose up` (non-swarm) as of compose v2.

**Test scenarios:**
- Test expectation: none — compose config is declarative infrastructure. Verified end-to-end by the smoke check below.

**Verification:**
- `docker compose up --build` brings the stack up clean.
- `docker compose logs -f` shows the expected log signatures (see HTD): every event in logger; subject-filtered events in email-sender/shipping; alternating events across two analytics replicas (visible by hostname in the log line); sequence-numbered events in audit.
- `docker compose restart audit` while the producer runs: after restart, audit log shows post-restart messages only, NOT a replay (proves durable consumer persistence).
- `docker compose down && docker compose up` (without `-v`): audit picks up where it left off. `docker compose down -v && docker compose up`: audit restarts from a fresh stream.

---

### U10. README

**Goal:** Brief getting-started doc so someone (including future-you) can run the demo and know what to look for.

**Requirements:** R5 (the README is what tells the reader what log signatures to expect).

**Dependencies:** U1–U9.

**Files:**
- `README.md` (new)

**Approach:**
- Sections, in order:
  1. **What this is** — one paragraph, the four NATS patterns demonstrated, and a one-line note that this is the Node TypeScript port of an earlier Go version (link to the Go plan for the historical record).
  2. **Run it** — `docker compose up --build`, then `docker compose logs -f`.
  3. **What to look for in the logs** — bullet list mapping each consumer's expected log signature to the NATS pattern it demonstrates.
  4. **Try it yourself** — kill an analytics replica and observe traffic shifting; `docker compose restart audit` and observe durable consumer behavior; use the `nats` CLI to publish a manual event.
  5. **Local dev without Docker** — quick notes on running `pnpm tsx src/services/producer/index.ts` against a locally-running `nats:2.10-alpine` container for fast iteration.
  6. **What it is NOT** — explicit non-goals: no auth, no TLS, no production patterns; pointer to the JetStream and NATS docs and to the `@nats-io/*` package docs for next steps.

**Patterns to follow:** Standard README structure.

**Test scenarios:**
- Test expectation: none — documentation.

**Verification:** A reader unfamiliar with the repo can run the demo and identify each NATS pattern from the logs using only the README.

---

## Scope Boundaries

**In scope:**
- The six services, single Dockerfile, compose file, and README — written in Node TypeScript.
- Core NATS pub/sub, queue groups, wildcard subjects via `@nats-io/transport-node`.
- One JetStream durable pull consumer via `@nats-io/jetstream`.
- Self-driving producer (no manual interaction needed).

**Out of scope (non-goals for this demo):**
- Authentication, authorization, TLS — NATS supports all of these but they obscure the messaging concepts.
- Metrics, tracing, Prometheus scraping.
- Graceful shutdown beyond `nc.drain()` on SIGTERM/SIGINT.
- Multi-broker NATS clustering / leaf nodes / superclusters.
- Backpressure handling, retry policies on consumers, dead-letter handling.
- Schema registry, protobuf, msgpack — JSON only.
- Kubernetes manifests, Helm charts, anything beyond `docker compose`.
- Performance benchmarking.
- Re-running the Go implementation alongside the TS one (the Go plan is superseded).

### Deferred to Follow-Up Work

- Integration tests against a real NATS server (via `testcontainers` or a docker-compose `make test` target) — useful if this evolves beyond a learning demo.
- A second JetStream consumer showing push vs. pull delivery contrast.
- A "replay from beginning" demo where a new audit consumer reads historical messages.
- Health-check endpoints on each service.

---

## Open Questions

Resolved during planning, recorded here for the record:
- NATS client library: `@nats-io/*` modular v3+ (confirmed via call-out).
- Layout: single `package.json`, services under `src/services/<name>/` (confirmed via call-out).
- Build/run: `tsc` build, `node dist/...` runtime (confirmed via call-out).
- Test scope: unit-only on the producer's pure logic; subject-filter and queue-group correctness verified by compose logs rather than automated tests (confirmed in Phase 0.7 synthesis).

No outstanding questions remain.

---

## Risks & Dependencies

- **No in-process NATS server for tests.** The Go plan unit-tested subject filtering and queue-group behavior against `natsserver/test` (an in-process server). Node has no equivalent. **Mitigation:** test scope is intentionally narrowed to the producer's pure logic; consumer pattern correctness is verified end-to-end via `docker compose logs -f`, which for a learning demo is sufficient and avoids `testcontainers` ceremony. If the project grows beyond a demo, the "Deferred to Follow-Up Work" item covers adding integration tests.
- **`@nats-io/*` packages are relatively new.** They're at v3.4+ as of mid-2026 and have been the recommended path for ~18 months, but a lot of blog content still uses the legacy single `nats` package. **Mitigation:** the audit unit's "Patterns to follow" explicitly points at the package READMEs and not random tutorials. If an API shape differs from this plan at implementation time (e.g., a method renamed in a minor version), follow the package README rather than this document.
- **ESM + NodeNext import-extension gotcha.** With `"module": "NodeNext"`, TypeScript requires `.js` extensions on relative imports in source (because that's what the emitted code resolves). New TS devs hit this regularly. **Mitigation:** mention this in the README's "Local dev" section so it doesn't waste implementation time.
- **`deploy.replicas` quirk in compose.** Same as origin — older docker-compose versions only honor it under swarm mode. **Mitigation:** if it fails, fall back to two named services (`analytics-1`, `analytics-2`) with identical config.
- **NATS server startup race.** Services may start before NATS is ready. **Mitigation:** `connectNats` retries for ~30s on startup with backoff, plus compose `depends_on`. No `wait-for-it.sh` needed.
- **Node won't auto-exit with open subscriptions.** Unlike Go where the program exits when `main()` returns, Node keeps the event loop alive while a subscription async iterator is open. **Mitigation:** the shared `installShutdown` helper closes via `nc.drain()` on SIGTERM/SIGINT for every service.

---

## Verification Strategy

Tests are unit-level on the producer's pure logic (lifecycle distribution, subject mapping, order generation). The integration story is `docker compose up` plus eyeballing the logs — for a learning demo, that's the right altitude, and the Node test ecosystem doesn't make integration testing of NATS subject filtering cheap enough to justify here.

End-to-end smoke check after implementation:
1. `pnpm install && pnpm build` — TS compiles cleanly.
2. `pnpm test` — unit tests pass.
3. `docker compose up --build` — stack comes up clean.
4. Watch logs for 30s — observe all four patterns firing in the predicted shapes.
5. `docker compose restart audit` — confirm durable consumer persistence.
6. Stop one analytics replica — confirm queue group rerouting.
7. `docker compose down -v && docker compose up` — confirm fresh-start behavior.

---

## Sources & Research

- **Origin document:** `docs/plans/2026-06-29-001-feat-nats-messaging-demo-plan.md` — the Go version of this same demo. All product requirements, scope boundaries, and topology decisions carry forward from there.
- `@nats-io/transport-node`, `@nats-io/jetstream`, `@nats-io/nats-core` — the modular Node SDK from the NATS team. Pinned at v3.4 (latest at plan time).
- NATS server image: `nats:2.10-alpine` on Docker Hub.
- TypeScript NodeNext module resolution — for ESM + `.js` extension convention in TS source.

No external web research was run; the patterns and API shapes referenced here are documented in the `@nats-io/*` package READMEs and are stable across the v3.x line.
