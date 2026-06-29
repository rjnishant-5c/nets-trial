import * as os from "node:os";
import { connectNats } from "../../shared/nats.js";
import { installShutdown } from "../../shared/shutdown.js";
import { ANALYTICS_QUEUE_GROUP, logEvent, SUBJECT_ALL, type Order } from "../../shared/types.js";

const SERVICE = "analytics";

function hostname(): string {
  try {
    return os.hostname();
  } catch {
    return "unknown";
  }
}

async function main(): Promise<void> {
  const nc = await connectNats(SERVICE);
  installShutdown(SERVICE, nc);

  const host = hostname();
  const sub = nc.subscribe(SUBJECT_ALL, { queue: ANALYTICS_QUEUE_GROUP });
  logEvent(SERVICE, "startup", "-", `subscribed to ${SUBJECT_ALL} as queue ${ANALYTICS_QUEUE_GROUP} (host=${host})`);

  for await (const msg of sub) {
    try {
      const order = msg.json<Order>();
      logEvent(SERVICE, msg.subject, order.id, `processed by ${host}`);
    } catch (err) {
      logEvent(SERVICE, msg.subject, "-", `decode error: ${(err as Error).message}`);
    }
  }
}

main().catch((err) => {
  console.error(`${SERVICE} | fatal | - | ${(err as Error).message}`);
  process.exit(1);
});
