import { describe, it, expect } from "vitest";
import { generateOrder, pickLifecycle } from "./lifecycle.js";
import { eventSubject, SUBJECT_CREATED, SUBJECT_PAID, SUBJECT_SHIPPED, SUBJECT_CANCELLED } from "../../shared/types.js";

function seeded(seed: number): () => number {
  let s = seed;
  return () => {
    s = (s * 9301 + 49297) % 233280;
    return s / 233280;
  };
}

describe("generateOrder", () => {
  it("returns an order with non-empty id, positive amount, and at least one item", () => {
    const order = generateOrder(seeded(1));
    expect(order.id).toMatch(/^[a-f0-9]+$/);
    expect(order.id.length).toBeGreaterThan(0);
    expect(order.amountCents).toBeGreaterThan(0);
    expect(order.items.length).toBeGreaterThanOrEqual(1);
    expect(order.customerId).toMatch(/^cust-\d{4}$/);
  });
});

describe("pickLifecycle", () => {
  it("returns paid-shipped roughly 80% of the time over 1000 calls", () => {
    const rng = seeded(42);
    let paid = 0;
    let cancelled = 0;
    for (let i = 0; i < 1000; i++) {
      if (pickLifecycle(rng) === "paid-shipped") paid++;
      else cancelled++;
    }
    expect(paid + cancelled).toBe(1000);
    expect(paid).toBeGreaterThan(750);
    expect(paid).toBeLessThan(850);
  });

  it("returns cancelled when rng yields >= 0.8", () => {
    expect(pickLifecycle(() => 0.85)).toBe("cancelled");
  });

  it("returns paid-shipped when rng yields < 0.8", () => {
    expect(pickLifecycle(() => 0.5)).toBe("paid-shipped");
  });
});

describe("eventSubject", () => {
  it("maps each lifecycle stage to its NATS subject", () => {
    expect(eventSubject("created")).toBe(SUBJECT_CREATED);
    expect(eventSubject("paid")).toBe(SUBJECT_PAID);
    expect(eventSubject("shipped")).toBe(SUBJECT_SHIPPED);
    expect(eventSubject("cancelled")).toBe(SUBJECT_CANCELLED);
  });
});
