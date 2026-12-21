import { useState } from "react";
import { Coin, useFavorites } from "./Pair";
import { Link } from "react-router-dom";
import { useQuery } from "@tanstack/react-query";
import { Star, ArrowUpRight, Search } from "lucide-react";
import {
  markets,
  get,
  snapshot,
  history,
  units,
  fmt,
  type Market,
} from "./market";

function Quote({
  m,
  star,
  toggle,
}: {
  m: Market;
  star: boolean;
  toggle: () => void;
}) {
  const { data: book, isError } = useQuery({
    queryKey: ["quote", m.symbol],
    queryFn: ({ signal }) =>
      get("book/" + m.symbol + "?depth=1", snapshot, signal),
    refetchInterval: 4000,
    retry: 1,
  });
  const { data: bars } = useQuery({
    queryKey: ["trend", m.symbol],
    queryFn: ({ signal }) =>
      get("candles/" + m.symbol + "?interval=1m&limit=60", history, signal),
    refetchInterval: 30000,
    retry: 1,
  });
  const bid = book?.bids[0]?.[0],
    ask = book?.asks[0]?.[0];
  const values = bars?.candles.map((c) => units(c.close, m.p)) ?? [];
  const low = values.reduce((a, b) => (a < b ? a : b), values[0]),
    high = values.reduce((a, b) => (a > b ? a : b), values[0]);
  const points = values
    .map((n, i) =>
      [
        (i * 120) / Math.max(values.length - 1, 1),
        high === low ? 16 : 30 - Number(((n - low) * 28n) / (high - low)),
      ].join(","),
    )
    .join(" ");
  const price = (v?: string) =>
    isError ? "—" : v ? fmt(units(v, m.p), m.p) : "—";
  return (
    <div className="quote">
      <button
        aria-label={"Favorite " + m.symbol}
        title="Favorite"
        aria-pressed={star}
        onClick={toggle}
      >
        <Star />
      </button>
      <Link to={"/trade/" + m.symbol} className="quoteLink">
        <strong>
          <Coin base={m.base} />
          {m.symbol}
        </strong>
        <span data-label="Best bid" className="buy">
          {price(bid)}
        </span>
        <span data-label="Best ask" className="sell">
          {price(ask)}
        </span>
        <span data-label="Spread">
          {!isError && ask && bid
            ? fmt(units(ask, m.p) - units(bid, m.p), m.p)
            : "—"}
        </span>
        <span className="trend">
          {values.length > 1 ? (
            <svg
              viewBox="0 0 120 32"
              role="img"
              aria-label="One-minute closes over the past hour"
            >
              <polyline
                fill="none"
                strokeWidth="2"
                stroke="currentColor"
                className={values.at(-1)! >= values[0] ? "buy" : "sell"}
                points={points}
              />
            </svg>
          ) : (
            "No recent trend"
          )}
        </span>
        <span className="tradeLink">
          {isError ? "Unavailable" : book ? "Trade" : "Loading…"}{" "}
          <ArrowUpRight />
        </span>
      </Link>
    </div>
  );
}
export default function Markets() {
  const [query, search] = useState(""),
    [only, setOnly] = useState(false);
  const { stars, toggle } = useFavorites();
  const matches = markets.filter(
    (m) =>
      (!only || stars.has(m.symbol)) &&
      m.symbol.includes(query.trim().toUpperCase()),
  );
  return (
    <>
      <div className="pageTitle">
        <div>
          <h1>Markets</h1>
          <p>
            Best quotes refresh every four seconds. Select a market to trade.
          </p>
        </div>
        <label className="search">
          <Search />
          <input
            placeholder="Search markets"
            aria-label="Search markets"
            value={query}
            onChange={(e) => search(e.target.value)}
          />
        </label>
      </div>
      <div className="panel">
        <div className="filters">
          <button aria-pressed={!only} onClick={() => setOnly(false)}>
            All markets
          </button>
          <button aria-pressed={only} onClick={() => setOnly(true)}>
            Favorites
          </button>
        </div>
        <div className="quoteLink headings">
          <span>Market</span>
          <span>Best bid</span>
          <span>Best ask</span>
          <span>Spread</span>
          <span>Past hour</span>
          <span />
        </div>
        {matches.map((m) => (
          <Quote
            key={m.symbol}
            m={m}
            star={stars.has(m.symbol)}
            toggle={() => toggle(m.symbol)}
          />
        ))}
        {!matches.length && (
          <div className="empty">
            {only && !query
              ? "Star a market to add it here."
              : "No matching markets"}
          </div>
        )}
      </div>
    </>
  );
}
