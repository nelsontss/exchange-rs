import { z } from "zod";
declare const __SYMBOLS__: string;
export const markets = __SYMBOLS__.split(",").map((entry) => {
  const [symbol, tick, lot] = entry.split(":");
  const [base, quote] = symbol.split("-");
  return {
    symbol,
    base,
    quote,
    tick,
    lot,
    p: precision(tick),
    q: precision(lot),
  };
});
export type Market = (typeof markets)[number];
function precision(x: string) {
  return x.split(".")[1]?.length ?? 0;
}
export function units(value: string, digits: number) {
  const [whole, fraction = ""] = value.split(".");
  if (fraction.slice(digits).replaceAll("0", ""))
    throw Error("Unexpected precision");
  return BigInt(whole + fraction.slice(0, digits).padEnd(digits, "0"));
}
export function fmt(n: bigint, digits: number, group = true) {
  const s = n.toString().padStart(digits + 1, "0");
  const whole = s.slice(0, s.length - digits);
  return (
    (group ? whole.replace(/\B(?=(\d{3})+(?!\d))/g, ",") : whole) +
    (digits ? "." + s.slice(-digits) : "")
  );
}
const decimal = z.string().regex(/^\d+(\.\d+)?$/);
const level = z.tuple([decimal, decimal]);
const offset = z.number().int().nonnegative();
const ts = z.iso.datetime();
const side = z.enum(["buy", "sell"]);
export const snapshot = z.object({
  symbol: z.string(),
  offset,
  bids: z.array(level),
  asks: z.array(level),
});
const common = { symbol: z.string(), offset, ts };
export const message = z.discriminatedUnion("type", [
  z.object({
    ...common,
    type: z.literal("delta"),
    changes: z.array(z.object({ side, price: decimal, quantity: decimal })),
  }),
  z.object({
    ...common,
    type: z.literal("trade"),
    price: decimal,
    quantity: decimal,
    taker_side: side,
  }),
  z.object({ type: z.literal("pong") }),
  z.object({ type: z.literal("error"), message: z.string() }),
]);
export type Event = Extract<z.infer<typeof message>, { offset: number }>;
export type Trade = Extract<Event, { type: "trade" }>;
export const history = z.object({
  symbol: z.string(),
  interval: z.string(),
  candles: z.array(
    z.object({
      ts,
      open: decimal,
      high: decimal,
      low: decimal,
      close: decimal,
      volume: decimal,
    }),
  ),
});
export type Candle = z.infer<typeof history>["candles"][number];
export async function get<T>(
  path: string,
  schema: z.ZodType<T>,
  signal: AbortSignal,
) {
  const response = await fetch("/v1/" + path, {
    signal: AbortSignal.any([signal, AbortSignal.timeout(8000)]),
    cache: "no-store",
  });
  if (!response.ok) throw Error("Market data unavailable");
  return schema.parse(await response.json());
}
type DepthRow = { price: bigint; size: bigint; total: bigint };
export class Book {
  private cache: Partial<Record<"buy" | "sell", DepthRow[]>> = {};
  buy = new Map<bigint, bigint>();
  sell = new Map<bigint, bigint>();
  offset: number;
  constructor(
    private m: Market,
    data: z.infer<typeof snapshot>,
  ) {
    if (data.symbol !== m.symbol) throw Error("Unexpected symbol");
    this.offset = data.offset;
    for (const [p, q] of data.bids) this.set("buy", p, q);
    for (const [p, q] of data.asks) this.set("sell", p, q);
  }
  private set(side: "buy" | "sell", price: string, quantity: string) {
    const key = units(price, this.m.p),
      value = units(quantity, this.m.q);
    if ((this[side].get(key) ?? 0n) === value) return;
    delete this.cache[side];
    if (value) this[side].set(key, value);
    else this[side].delete(key);
  }
  apply(event: Event) {
    if (event.offset <= this.offset) return;
    if (event.offset !== this.offset + 1) throw Error("Offset gap");
    if (event.type === "delta")
      for (const c of event.changes) this.set(c.side, c.price, c.quantity);
    this.offset = event.offset;
  }
  rows(side: "buy" | "sell") {
    const previous = this.cache[side];
    if (previous) return previous;
    let total = 0n;
    return (this.cache[side] = [...this[side]]
      .sort(([a], [b]) => (a < b ? -1 : 1) * (side === "buy" ? -1 : 1))
      .slice(0, 30)
      .map(([price, size]) => ({ price, size, total: (total += size) })));
  }
}
