export type Order = {
  id: string;
  customerId: string;
  amountCents: number;
  items: string[];
};

export const SUBJECT_CREATED = "orders.created";
export const SUBJECT_PAID = "orders.paid";
export const SUBJECT_SHIPPED = "orders.shipped";
export const SUBJECT_CANCELLED = "orders.cancelled";
export const SUBJECT_ALL = "orders.>";

export const STREAM_NAME = "ORDERS";
export const STREAM_SUBJECTS = ["orders.>"];

export const ANALYTICS_QUEUE_GROUP = "analytics-workers";

export type LifecycleStage = "created" | "paid" | "shipped" | "cancelled";

export function eventSubject(stage: LifecycleStage): string {
  switch (stage) {
    case "created":
      return SUBJECT_CREATED;
    case "paid":
      return SUBJECT_PAID;
    case "shipped":
      return SUBJECT_SHIPPED;
    case "cancelled":
      return SUBJECT_CANCELLED;
  }
}

export function logEvent(
  service: string,
  subject: string,
  orderId: string,
  message: string,
): void {
  console.log(`${service} | ${subject} | ${orderId} | ${message}`);
}
