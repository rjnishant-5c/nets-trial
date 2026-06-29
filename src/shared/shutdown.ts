import type { NatsConnection } from "@nats-io/transport-node";

export function installShutdown(serviceName: string, nc: NatsConnection): void {
  let shuttingDown = false;
  const handler = async (signal: NodeJS.Signals) => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`${serviceName} | shutdown | - | received ${signal}, draining`);
    try {
      await nc.drain();
    } catch (err) {
      console.error(`${serviceName} | shutdown | - | drain error: ${(err as Error).message}`);
    }
    process.exit(0);
  };
  process.on("SIGTERM", handler);
  process.on("SIGINT", handler);
}
