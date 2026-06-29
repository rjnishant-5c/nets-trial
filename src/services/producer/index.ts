import type { NatsConnection } from "@nats-io/transport-node";
import { jetstream, jetstreamManager, type JetStreamClient } from "@nats-io/jetstream";
import { connectNats } from "../../shared/nats.js";
import { installShutdown } from "../../shared/shutdown.js";
import {
  eventSubject,
  logEvent,
  STREAM_NAME,
  STREAM_SUBJECTS,
  type LifecycleStage,
  type Order,
} from "../../shared/types.js";
import { generateOrder, pickLifecycle } from "./lifecycle.js";

const SERVICE = "producer";
const ORDER_INTERVAL_MS = 2_000;
const STAGE_DELAY_MS = 2_000;

async function ensureStream(nc: NatsConnection): Promise<void> {
  const jsm = await jetstreamManager(nc);
  try {
    await jsm.streams.info(STREAM_NAME);
    logEvent(SERVICE, "startup", "-", `stream ${STREAM_NAME} already exists`);
  } catch {
    await jsm.streams.add({ name: STREAM_NAME, subjects: STREAM_SUBJECTS });
    logEvent(SERVICE, "startup", "-", `created stream ${STREAM_NAME}`);
  }
}

const encoder = new TextEncoder();

async function publishBoth(
  nc: NatsConnection,
  js: JetStreamClient,
  stage: LifecycleStage,
  order: Order,
): Promise<void> {
  const subject = eventSubject(stage);
  const payload = encoder.encode(JSON.stringify(order));
  nc.publish(subject, payload);
  await js.publish(subject, payload);
  logEvent(SERVICE, subject, order.id, `published ${stage}`);
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function runLifecycle(nc: NatsConnection, js: JetStreamClient, order: Order): Promise<void> {
  try {
    await publishBoth(nc, js, "created", order);
    await sleep(STAGE_DELAY_MS);

    if (pickLifecycle() === "paid-shipped") {
      await publishBoth(nc, js, "paid", order);
      await sleep(STAGE_DELAY_MS);
      await publishBoth(nc, js, "shipped", order);
    } else {
      await publishBoth(nc, js, "cancelled", order);
    }
  } catch (err) {
    logEvent(SERVICE, "error", order.id, `lifecycle publish failed: ${(err as Error).message}`);
  }
}

async function main(): Promise<void> {
  const nc = await connectNats(SERVICE);
  await ensureStream(nc);
  const js = jetstream(nc);
  installShutdown(SERVICE, nc);

  logEvent(SERVICE, "startup", "-", `publishing every ${ORDER_INTERVAL_MS}ms`);

  while (true) {
    const order = generateOrder();
    void runLifecycle(nc, js, order);
    await sleep(ORDER_INTERVAL_MS);
  }
}

main().catch((err) => {
  console.error(`${SERVICE} | fatal | - | ${(err as Error).message}`);
  process.exit(1);
});
