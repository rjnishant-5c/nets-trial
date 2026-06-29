import type { NatsConnection } from "@nats-io/transport-node";
import {
  AckPolicy,
  jetstream,
  jetstreamManager,
  type ConsumerMessages,
} from "@nats-io/jetstream";
import { connectNats } from "../../shared/nats.js";
import { logEvent, STREAM_NAME, STREAM_SUBJECTS, type Order } from "../../shared/types.js";

const SERVICE = "audit";
const CONSUMER_NAME = "audit-worker";

async function ensureStreamAndConsumer(nc: NatsConnection): Promise<void> {
  const jsm = await jetstreamManager(nc);

  try {
    await jsm.streams.info(STREAM_NAME);
    logEvent(SERVICE, "startup", "-", `stream ${STREAM_NAME} already exists`);
  } catch {
    await jsm.streams.add({ name: STREAM_NAME, subjects: STREAM_SUBJECTS });
    logEvent(SERVICE, "startup", "-", `created stream ${STREAM_NAME}`);
  }

  try {
    await jsm.consumers.info(STREAM_NAME, CONSUMER_NAME);
    logEvent(SERVICE, "startup", "-", `durable consumer ${CONSUMER_NAME} already exists`);
  } catch {
    await jsm.consumers.add(STREAM_NAME, {
      durable_name: CONSUMER_NAME,
      ack_policy: AckPolicy.Explicit,
      filter_subject: "orders.>",
    });
    logEvent(SERVICE, "startup", "-", `created durable consumer ${CONSUMER_NAME}`);
  }
}

function installAuditShutdown(nc: NatsConnection, messages: ConsumerMessages): void {
  let shuttingDown = false;
  const handler = async (signal: NodeJS.Signals) => {
    if (shuttingDown) return;
    shuttingDown = true;
    logEvent(SERVICE, "shutdown", "-", `received ${signal}, closing consumer + draining`);
    try {
      await messages.close();
    } catch (err) {
      console.error(`${SERVICE} | shutdown | - | consumer close error: ${(err as Error).message}`);
    }
    try {
      await nc.drain();
    } catch (err) {
      console.error(`${SERVICE} | shutdown | - | drain error: ${(err as Error).message}`);
    }
    process.exit(0);
  };
  process.on("SIGTERM", handler);
  process.on("SIGINT", handler);
}

async function main(): Promise<void> {
  const nc = await connectNats(SERVICE);
  await ensureStreamAndConsumer(nc);

  const js = jetstream(nc);
  const consumer = await js.consumers.get(STREAM_NAME, CONSUMER_NAME);
  const messages = await consumer.consume();

  installAuditShutdown(nc, messages);
  logEvent(SERVICE, "startup", "-", `consuming from ${STREAM_NAME}/${CONSUMER_NAME}`);

  for await (const msg of messages) {
    try {
      const order = msg.json<Order>();
      logEvent(SERVICE, msg.subject, order.id, `persisted (stream seq=${msg.seq})`);
      msg.ack();
    } catch (err) {
      logEvent(SERVICE, msg.subject, "-", `decode error: ${(err as Error).message}`);
      msg.ack();
    }
  }
}

main().catch((err) => {
  console.error(`${SERVICE} | fatal | - | ${(err as Error).message}`);
  process.exit(1);
});
