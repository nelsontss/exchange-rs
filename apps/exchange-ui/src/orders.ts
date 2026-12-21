import { z } from "zod";
import { fmt, units, markets, type Market } from "./market";

const text = z.string();
const decimal = text.regex(/^\d+(\.\d+)?$/);
const terms = z.object({
  symbol: text,
  order_id: text,
  side: z.enum(["buy", "sell"]),
  price: decimal,
  quantity: decimal,
  time_in_force: text,
});
export const acceptance = z.object({ request_id: text, order: terms });
export const record = terms.extend({
  status: z.enum(["open", "partially_filled", "filled", "cancelled"]),
  filled_quantity: decimal,
  created_at: text,
  remaining_quantity: decimal,
  updated_at: text,
  request_id: text,
});
export const page = z.object({
  orders: z.array(record),
  next_cursor: text.nullable(),
});
const common = { event_id: text, ts: text };
export const report = z.discriminatedUnion("type", [
  z.object({
    ...common,
    type: z.enum(["ack", "cancel_ack"]),
    order: terms,
    request_id: text,
  }),
  z.object({
    ...common,
    type: z.literal("reject"),
    symbol: text,
    request_id: text,
    message: text,
  }),
  z.object({
    ...common,
    type: z.literal("fill"),
    symbol: text,
    order_id: text,
    request_id: text,
    price: decimal,
    quantity: decimal,
    fill_id: text,
    role: text,
    side: text,
  }),
  z.object({
    ...common,
    type: z.literal("done"),
    symbol: text,
    order_id: text,
    reason: text,
    filled_quantity: decimal,
    remaining_quantity: decimal,
  }),
]);
export type Report = z.infer<typeof report>;
export type Terms = z.infer<typeof terms>;
export type Open = Terms & { filled: string; updated?: string };
export const key = (o: Pick<Terms, "symbol" | "order_id">) =>
  o.symbol + "/" + o.order_id;
export function amount(input: string, step: string, digits: number) {
  if (!/^\d+(\.\d+)?$/.test(input) || input.length > 50) return;
  try {
    const n = units(input, digits);
    if (n > 0n && n % units(step, digits) === 0n) return n;
  } catch {
    return;
  }
}
export function total(m: Market, price: string, quantity: string) {
  const p = amount(price, m.tick, m.p),
    q = amount(quantity, m.lot, m.q);
  if (p && q) return fmt(p * q, m.p + m.q);
}

// One ledger per authenticated session. Terminal states dominate late HTTP responses.
export class Ledger {
  open = new Map<string, Open>();
  closed = new Set<string>();
  seen = new Set<string>();
  activity: Report[] = [];
  accept(order: Terms, cancel = false) {
    const id = key(order);
    if (cancel) {
      this.closed.add(id);
      this.open.delete(id);
    } else if (
      ["gtc", "post_only"].includes(order.time_in_force) &&
      !this.closed.has(id) &&
      !this.open.has(id)
    )
      this.open.set(id, { ...order, filled: "0" });
  }
  reconcile(row: z.infer<typeof record>) {
    const id = key(row);
    this.accept(row, ["cancelled", "filled"].includes(row.status));
    const current = this.open.get(id);
    const m = markets.find((x) => x.symbol === row.symbol);
    if (
      current &&
      m &&
      units(row.filled_quantity, m.q) >= units(current.filled, m.q)
    ) {
      this.open.set(id, {
        ...row,
        filled: row.filled_quantity,
        updated: row.updated_at,
      });
    }
  }
  apply(e: Report) {
    if (
      this.seen.has(e.event_id) ||
      (e.type === "fill" && this.seen.has(e.fill_id))
    )
      return false;
    this.seen.add(e.event_id);
    this.activity = [e, ...this.activity.slice(0, 199)];
    if ("order" in e) this.accept(e.order, e.type === "cancel_ack");
    if (e.type === "done") {
      this.closed.add(key(e));
      this.open.delete(key(e));
    }
    if (e.type === "fill") {
      this.seen.add(e.fill_id);
      const id = key(e),
        o = this.open.get(id),
        m = markets.find((x) => x.symbol === e.symbol);
      // A history snapshot may already include a delayed private report.
      if (o && m && (!o.updated || e.ts > o.updated)) {
        const filled = units(o.filled, m.q) + units(e.quantity, m.q);
        if (filled >= units(o.quantity, m.q)) this.accept(o, true);
        else this.open.set(id, { ...o, filled: fmt(filled, m.q, false) });
      }
    }
    return true;
  }
}
