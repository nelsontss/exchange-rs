import { expect, test } from "vitest";
import { amount, total, Ledger, key, type Terms, type Report } from "./orders";
import { markets } from "./market";
const m = markets[0];
const order: Terms = {
  symbol: m.symbol,
  order_id: "32",
  quantity: "1.0000",
  side: "buy",
  price: "12.00",
  time_in_force: "gtc",
};
const ts = "2026-01-01T12:00:00.000000Z";
const fill: Report = {
  type: "fill",
  event_id: "e1",
  fill_id: "f1",
  ts,
  symbol: m.symbol,
  order_id: "32",
  quantity: "0.5000",
  price: "12.00",
  role: "maker",
  side: "buy",
  request_id: "r",
};
test("validates tick and lot multiples and computes exact totals", () => {
  expect(amount("0.01", "0.05", 2)).toBeUndefined();
  expect(amount("0", "0.05", 2)).toBeUndefined();
  expect(amount("0.001", "0.01", 2)).toBeUndefined();
  expect(
    total(
      { ...m, p: 2, q: 4, tick: "0.01", lot: "0.0001" },
      "12345.67",
      "0.0001",
    ),
  ).toBe("1.234567");
});
test("late REST responses and duplicates cannot undo a fill or a cancellation", () => {
  const l = new Ledger();
  l.apply({ type: "ack", order, ts, event_id: "a", request_id: "r" });
  l.apply(fill);
  l.apply({ ...fill, event_id: "e2" });
  l.accept(order);
  const stale = {
    ...order,
    created_at: ts,
    remaining_quantity: "0.5",
    updated_at: ts,
    status: "open" as const,
    filled_quantity: "0",
    request_id: "r",
  };
  l.reconcile(stale);
  expect(l.open.get(key(order))?.filled).toBe("0.5000");
  l.apply({
    type: "cancel_ack",
    order,
    ts,
    event_id: "c",
    request_id: "cancel",
  });
  l.reconcile(stale);
  l.accept(order);
  expect(l.open.size).toBe(0);
  expect(l.activity.length).toBe(3);
});
test("reconciliation ignores replayed fills covered by history and isolates symbol ids", () => {
  const l = new Ledger();
  l.reconcile({
    ...order,
    status: "partially_filled",
    created_at: ts,
    remaining_quantity: "0.5",
    updated_at: ts,
    filled_quantity: "0.5000",
    request_id: "r",
  });
  l.apply(fill);
  expect(l.open.get(key(order))?.filled).toBe("0.5000");
  l.accept({ ...order, symbol: "OTHER-USD" });
  l.apply({
    type: "done",
    event_id: "end",
    symbol: m.symbol,
    order_id: "32",
    reason: "filled",
    ts,
    filled_quantity: "1",
    remaining_quantity: "0",
  });
  expect([...l.open.keys()]).toEqual(["OTHER-USD/32"]);
});
