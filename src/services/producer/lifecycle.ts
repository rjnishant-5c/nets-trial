import { v4 as uuid } from "uuid";
import type { Order } from "../../shared/types.js";

const SAMPLE_ITEMS = ["coffee-mug", "notebook", "headphones", "lamp", "book", "pen", "hoodie", "mouse"];

export type LifecyclePath = "paid-shipped" | "cancelled";

const PAID_SHIPPED_PROBABILITY = 0.8;

export function generateOrder(rng: () => number = Math.random): Order {
  return {
    id: uuid().slice(0, 8),
    customerId: `cust-${Math.floor(rng() * 10_000).toString().padStart(4, "0")}`,
    amountCents: 1_000 + Math.floor(rng() * 49_000),
    items: pickItems(rng),
  };
}

export function pickLifecycle(rng: () => number = Math.random): LifecyclePath {
  return rng() < PAID_SHIPPED_PROBABILITY ? "paid-shipped" : "cancelled";
}

function pickItems(rng: () => number): string[] {
  const count = 1 + Math.floor(rng() * 4);
  const picked: string[] = [];
  for (let i = 0; i < count; i++) {
    picked.push(SAMPLE_ITEMS[Math.floor(rng() * SAMPLE_ITEMS.length)]);
  }
  return picked;
}
