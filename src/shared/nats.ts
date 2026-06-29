import { connect, type NatsConnection } from "@nats-io/transport-node";

const DEFAULT_URL = "nats://nats:4222";
const TOTAL_RETRY_MS = 30_000;
const INITIAL_BACKOFF_MS = 250;
const MAX_BACKOFF_MS = 2_000;

export async function connectNats(serviceName: string): Promise<NatsConnection> {
  const url = process.env.NATS_URL ?? DEFAULT_URL;
  const deadline = Date.now() + TOTAL_RETRY_MS;
  let backoff = INITIAL_BACKOFF_MS;
  let lastErr: unknown;

  while (Date.now() < deadline) {
    try {
      const nc = await connect({ servers: url, name: serviceName });
      console.log(`${serviceName} | startup | - | connected to ${url}`);
      return nc;
    } catch (err) {
      lastErr = err;
      const remaining = deadline - Date.now();
      if (remaining <= 0) break;
      const wait = Math.min(backoff, remaining);
      console.log(
        `${serviceName} | startup | - | NATS not ready (${(err as Error).message}); retrying in ${wait}ms`,
      );
      await sleep(wait);
      backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
    }
  }

  throw new Error(
    `${serviceName}: failed to connect to NATS at ${url} within ${TOTAL_RETRY_MS}ms: ${(lastErr as Error)?.message ?? "unknown error"}`,
  );
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
