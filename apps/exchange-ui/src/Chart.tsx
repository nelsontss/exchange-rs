import { useEffect, useMemo, useRef, useState } from "react";
import { Modal } from "./Modal";
import { useQuery } from "@tanstack/react-query";
import {
  AreaSeries,
  CandlestickSeries,
  ColorType,
  createChart,
  HistogramSeries,
  type UTCTimestamp,
} from "lightweight-charts";
import {
  Table2,
  ChartCandlestick,
  ChartSpline,
  Maximize2,
  Minimize2,
  RotateCcw,
  ChevronLeft,
  ChevronRight,
} from "lucide-react";
import {
  get,
  history,
  units,
  fmt,
  type Market,
  type Candle,
  type Trade,
} from "./market";

const intervals = {
  "1m": 60,
  "5m": 300,
  "15m": 900,
  "1h": 3600,
  "4h": 14400,
  "1d": 86400,
};
type Interval = keyof typeof intervals;
const mint = "#30d5ae",
  red = "#ff647c";
export function mergeBars(
  m: Market,
  history: Candle[],
  trades: Trade[],
  cutoff: number,
  seconds: number,
) {
  // Only the last historical bucket can overlap the exclusive cutoff.
  const tail = history.at(-1);
  const rows = new Map<number, Candle>();
  if (tail) rows.set(Date.parse(tail.ts), tail);
  for (const t of [...trades].reverse()) {
    const at = Date.parse(t.ts);
    if (at < cutoff) continue;
    const key = Math.floor(at / (seconds * 1000)) * seconds * 1000;
    let c = rows.get(key);
    if (!c)
      rows.set(key, {
        ts: new Date(key).toISOString(),
        open: t.price,
        close: t.price,
        high: t.price,
        low: t.price,
        volume: t.quantity,
      });
    else {
      if (c === tail) {
        c = { ...c };
        rows.set(key, c);
      }
      c.close = t.price;
      if (units(t.price, m.p) > units(c.high, m.p)) c.high = t.price;
      if (units(t.price, m.p) < units(c.low, m.p)) c.low = t.price;
      c.volume = fmt(units(c.volume, m.q) + units(t.quantity, m.q), m.q, false);
    }
  }
  if (!rows.size) return history;
  return [
    ...history.slice(0, -1),
    ...[...rows.entries()].sort(([a], [b]) => a - b).map(([, row]) => row),
  ];
}
function draw(el: HTMLDivElement, m: Market, line: boolean) {
  const chart = createChart(el, {
    autoSize: true,
    layout: {
      background: { type: ColorType.Solid, color: "#10151e" },
      textColor: "#8694aa",
      fontFamily: "Inter Variable",
      fontSize: 11,
    },
    grid: { vertLines: { color: "#1a2230" }, horzLines: { color: "#1e2734" } },
    rightPriceScale: {
      borderVisible: false,
      scaleMargins: { top: 0.1, bottom: 0.25 },
    },
    timeScale: {
      timeVisible: true,
      secondsVisible: false,
      borderColor: "#232c3a",
      rightOffset: 5,
      barSpacing: 14,
    },
    localization: { locale: "en-GB" },
  });
  const priceFormat = {
    type: "price" as const,
    precision: m.p,
    minMove: Number(m.tick),
  };
  const price = line
    ? chart.addSeries(AreaSeries, {
        priceFormat,
        lineColor: mint,
        topColor: "#30d5ae44",
        bottomColor: "#30d5ae00",
        lineWidth: 2,
      })
    : chart.addSeries(CandlestickSeries, {
        priceFormat,
        upColor: mint,
        downColor: red,
        wickUpColor: mint,
        wickDownColor: red,
        borderVisible: false,
      });
  const volume = chart.addSeries(HistogramSeries, {
    priceScaleId: "volume",
    priceFormat: { type: "volume" },
    lastValueVisible: false,
    priceLineVisible: false,
  });
  volume.priceScale().applyOptions({ scaleMargins: { top: 0.83, bottom: 0 } });
  return { chart, price, volume };
}
export default function Chart({ m, trades }: { m: Market; trades: Trade[] }) {
  const [interval, setInterval] = useState<Interval>("1m");
  const [line, setLine] = useState(false),
    [full, setFull] = useState(false);
  const [end, setEnd] = useState<number>();
  const container = useRef<HTMLDivElement>(null);
  const instance = useRef<ReturnType<typeof draw> | null>(null);
  const { data, isError, isPending } = useQuery({
    queryKey: ["candles", m.symbol, interval, end ?? "live"],
    queryFn: async ({ signal }) => {
      const cutoff = end ?? Date.now() - 2000;
      const params = new URLSearchParams({
        interval,
        limit: "500",
        from: new Date(
          Math.max(
            0,
            cutoff - Math.max(604800, intervals[interval] * 1000) * 1000,
          ),
        ).toISOString(),
        to: new Date(cutoff).toISOString(),
      });
      const result = await get(
        "candles/" + m.symbol + "?" + params,
        history,
        signal,
      );
      if (result.symbol !== m.symbol || result.interval !== interval)
        throw Error("Unexpected candle series");
      return { cutoff, rows: result.candles };
    },
    refetchInterval: end ? false : 10000,
    retry: 1,
  });
  const bars = useMemo(
    () =>
      data
        ? mergeBars(
            m,
            data.rows,
            end ? [] : trades,
            data.cutoff,
            intervals[interval],
          )
        : [],
    [data, trades, end, interval, m],
  );
  useEffect(() => {
    const current = draw(container.current!, m, line);
    instance.current = current;
    const escape = (e: KeyboardEvent) => {
      if (e.key === "Escape" && !document.querySelector("dialog[open]"))
        setFull(false);
    };
    window.addEventListener("keydown", escape);
    return () => {
      current.chart.remove();
      instance.current = null;
      window.removeEventListener("keydown", escape);
    };
  }, [m, line, interval, end]);
  const previous = useRef<{
    series: ReturnType<typeof draw>;
    bars: Candle[];
  } | null>(null);
  useEffect(() => {
    const series = instance.current!;
    const prev = previous.current;
    const point = (c: Candle) => ({
      time: (Date.parse(c.ts) / 1000) as UTCTimestamp,
      open: +c.open,
      close: +c.close,
      high: +c.high,
      low: +c.low,
      value: +c.close,
    });
    const volumePoint = (c: Candle) => ({
      time: (Date.parse(c.ts) / 1000) as UTCTimestamp,
      value: +c.volume,
      color: (units(c.close, m.p) >= units(c.open, m.p) ? mint : red) + "66",
    });
    // Keep the user's viewport while trades change or append the newest bar.
    const last = bars.at(-1);
    if (
      last &&
      prev?.series === series &&
      prev.bars.length > 0 &&
      bars.length >= prev.bars.length &&
      bars.length <= prev.bars.length + 1 &&
      prev.bars.at(-1)?.ts === bars[prev.bars.length - 1].ts &&
      prev.bars.every((bar, i) => i === prev.bars.length - 1 || bars[i] === bar)
    ) {
      if (bars.length > prev.bars.length) {
        const prior = bars[bars.length - 2];
        series.price.update(point(prior));
        series.volume.update(volumePoint(prior));
      }
      series.price.update(point(last));
      series.volume.update(volumePoint(last));
    } else {
      series.price.setData(bars.map(point));
      series.volume.setData(bars.map(volumePoint));
    }
    previous.current = { series, bars };
  }, [bars, line, interval, end, m]);
  const [table, setTable] = useState<Candle[]>();
  const panel = useRef<HTMLElement>(null);
  useEffect(() => {
    if (!full || !panel.current) return;
    const outside: HTMLElement[] = [];
    for (
      let node: HTMLElement | null = panel.current;
      node && node.id !== "root";
      node = node.parentElement
    ) {
      for (const sibling of node.parentElement!.children) {
        if (
          sibling instanceof HTMLElement &&
          sibling !== node &&
          !sibling.inert
        ) {
          sibling.inert = true;
          outside.push(sibling);
        }
      }
    }
    return () => {
      for (const element of outside) element.inert = false;
    };
  }, [full]);
  const last = bars.at(-1);
  return (
    <section
      ref={panel}
      aria-label="Price chart"
      className={"chart panel " + (full ? "expanded" : "")}
    >
      <div className="panelTitle">
        <h2>Price chart</h2>
        <a
          className="sr-only focus:not-sr-only"
          href="https://www.tradingview.com/"
        >
          TradingView Lightweight Charts™ © 2026 TradingView, Inc.
        </a>
        <div className="tools">
          <button
            title="View candle data"
            disabled={!bars.length}
            onClick={() => setTable(bars)}
          >
            <Table2 />
          </button>
          <button
            title="Candlesticks"
            aria-pressed={!line}
            onClick={() => setLine(false)}
          >
            <ChartCandlestick />
          </button>
          <button
            title="Area chart"
            aria-pressed={line}
            onClick={() => setLine(true)}
          >
            <ChartSpline />
          </button>
          <button
            title="Reset zoom"
            onClick={() => instance.current?.chart.timeScale().resetTimeScale()}
          >
            <RotateCcw />
          </button>
          <button
            title={full ? "Exit full screen" : "Expand chart"}
            onClick={() => setFull(!full)}
          >
            {full ? <Minimize2 /> : <Maximize2 />}
          </button>
        </div>
      </div>
      <div className="periods">
        {(Object.keys(intervals) as Interval[]).map((i) => (
          <button
            key={i}
            aria-pressed={i === interval}
            onClick={() => {
              setInterval(i);
              setEnd(undefined);
            }}
          >
            {i}
          </button>
        ))}
        <button
          className="ml-auto"
          title="Older candles"
          disabled={!bars.length}
          onClick={() => setEnd(Date.parse(bars[0].ts))}
        >
          <ChevronLeft />
        </button>
        {end && (
          <button onClick={() => setEnd(undefined)}>
            Latest <ChevronRight />
          </button>
        )}
      </div>
      <div className="legend">
        {last && (
          <time dateTime={last.ts}>
            {last.ts.slice(5, 10)} {last.ts.slice(11, 16)} UTC
          </time>
        )}
        {last &&
          Object.entries({
            O: last.open,
            H: last.high,
            L: last.low,
            C: last.close,
            Vol: last.volume,
          }).map(([key, v]) => (
            <span key={key}>
              {key}{" "}
              <b
                className={
                  units(last.close, m.p) >= units(last.open, m.p)
                    ? "buy"
                    : "sell"
                }
              >
                {v}
              </b>
            </span>
          ))}
      </div>
      <div className="plot">
        <div
          ref={container}
          className="absolute inset-0"
          role="group"
          aria-label={
            m.symbol +
            " " +
            interval +
            " price and volume. Use View candle data for exact values."
          }
        />
        {table && (
          <Modal
            title={m.symbol + " · " + interval + " candles"}
            close={() => setTable(undefined)}
          >
            <div
              className="candleData"
              tabIndex={0}
              role="region"
              aria-label="Candle data"
            >
              <table>
                <caption>Snapshot at opening · Newest first · UTC</caption>
                <thead>
                  <tr>
                    {["Time", "Open", "High", "Low", "Close", "Volume"].map(
                      (h) => (
                        <th key={h} scope="col">
                          {h}
                        </th>
                      ),
                    )}
                  </tr>
                </thead>
                <tbody>
                  {table
                    .slice()
                    .reverse()
                    .map((c) => (
                      <tr key={c.ts}>
                        <th scope="row">
                          {c.ts.slice(0, 16).replace("T", " ")}
                        </th>
                        {[c.open, c.high, c.low, c.close, c.volume].map(
                          (v, i) => (
                            <td key={i}>{v}</td>
                          ),
                        )}
                      </tr>
                    ))}
                </tbody>
              </table>
            </div>
          </Modal>
        )}
        {(!last || isError) && (
          <div className="empty absolute inset-0">
            {isPending
              ? "Loading candles…"
              : isError
                ? "Candle history unavailable"
                : "No trades in this period"}
          </div>
        )}
      </div>
    </section>
  );
}
