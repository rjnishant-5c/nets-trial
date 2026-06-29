import { connectNats } from "../../shared/nats.js";
import { installShutdown } from "../../shared/shutdown.js";
import { logEvent, SUBJECT_SHIPPED, type Order } from "../../shared/types.js";

const SERVICE = "shipping";

async function main(): Promise<void> {
  const nc = await connectNats(SERVICE);
  installShutdown(SERVICE, nc);

  const sub = nc.subscribe(SUBJECT_SHIPPED);
  logEvent(SERVICE, "startup", "-", `subscribed to ${SUBJECT_SHIPPED}`);

  for await (const msg of sub) {
    try {
      const order = msg.json<Order>();
      logEvent(SERVICE, msg.subject, order.id, `dispatched ${order.items.length} items`);
    } catch (err) {
      logEvent(SERVICE, msg.subject, "-", `decode error: ${(err as Error).message}`);
    }
  }
}

main().catch((err) => {
  console.error(`${SERVICE} | fatal | - | ${(err as Error).message}`);
  process.exit(1);
});
