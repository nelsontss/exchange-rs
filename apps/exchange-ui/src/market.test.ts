import { expect, test } from "vitest";
import { Book, fmt, markets, units, type Trade } from "./market";
import { mergeBars } from "./Chart";
const m = { ...markets[0], p: 2, q: 4 };
const ts = "2026-01-02T03:04:00.000000Z";
const trade: Trade = {
  type: "trade",
  offset: 8,
  symbol: m.symbol,
  ts,
  taker_side: "buy",
  price: "12.45",
  quantity: "0.0010",
};
test("money preserves all digits beyond Number precision", () => {
  expect(fmt(units("999999999999999.9900", 2) + 1n, 2)).toBe(
    "1,000,000,000,000,000.00",
  );
  expect(() => units("0.001", 2)).toThrow();
});
test("absolute changes, duplicates, trade and BBO offsets, gaps", () => {
  const b = new Book(m, {
    symbol: m.symbol,
    offset: 7,
    bids: [["12.40", "1"]],
    asks: [],
  });
  b.apply(trade);
  b.apply({ type: "delta", symbol: m.symbol, ts, offset: 9, changes: [] });
  b.apply({
    type: "delta",
    symbol: m.symbol,
    ts,
    offset: 10,
    changes: [
      { side: "buy", price: "12.40", quantity: "0.0000" },
      { side: "buy", price: "12.38", quantity: "1" },
      { side: "buy", price: "12.39", quantity: "2" },
    ],
  });
  b.apply({
    type: "delta",
    symbol: m.symbol,
    ts,
    offset: 10,
    changes: [{ side: "buy", price: "12.39", quantity: "0" }],
  });
  expect(b.rows("buy")).toEqual([
    { price: 1239n, size: 20000n, total: 20000n },
    { price: 1238n, size: 10000n, total: 30000n },
  ]);
  expect(() => b.apply({ ...trade, offset: 12 })).toThrow("Offset gap");
});
test("merge only trades outside exclusive REST cutoff, preserve sparse intervals", () => {
  const first = {
    ts,
    open: "12.40",
    high: "12.40",
    low: "12.40",
    close: "12.40",
    volume: "0.0040",
  };
  const later = { ...trade, ts: "2026-01-02T03:04:01Z" };
  const result = mergeBars(
    m,
    [first],
    [{ ...trade, ts: "2026-01-02T03:09:10Z" }, later, trade],
    Date.parse(later.ts),
    60,
  );
  expect(result).toHaveLength(2);
  expect(result[0]).toEqual({
    ...first,
    high: "12.45",
    close: "12.45",
    volume: "0.0050",
  });
  expect(first.volume).toBe("0.0040");
});
test("only changed depth sides are recalculated", () => {
  const b = new Book(m, {
    symbol: m.symbol,
    offset: 7,
    bids: [["12.40", "1"]],
    asks: [],
  });
  const bids = b.rows("buy"),
    asks = b.rows("sell");
  b.apply(trade);
  expect(b.rows("buy")).toBe(bids);
  b.apply({
    type: "delta",
    symbol: m.symbol,
    ts,
    offset: 9,
    changes: [{ side: "sell", price: "12.50", quantity: "2" }],
  });
  expect(b.rows("buy")).toBe(bids);
  expect(b.rows("sell")).not.toBe(asks);
});
