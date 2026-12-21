import { useCallback, memo, lazy, Suspense, useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  BrowserRouter,
  Link,
  NavLink,
  Navigate,
  Route,
  Routes,
  useParams,
  useLocation,
  useSearchParams,
} from "react-router-dom";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import * as Popover from "@radix-ui/react-popover";
import { useStore } from "zustand";
import {
  ArrowDownRight,
  ArrowUpRight,
  ChevronDown,
  Search,
  Star,
  Activity,
  Clock3,
  Layers3,
  Radio,
} from "lucide-react";
import { markets, fmt, units, type Market, type Trade } from "./market";
import { makeFeed, connect } from "./feed";
const Chart = memo(lazy(() => import("./Chart")));
import "@fontsource-variable/inter";
import "./style.css";
import {
  Account,
  Auth,
  Orders as OrderPanel,
  Ticket as OrderForm,
} from "./Trading";
import "./trading.css";
import "./pages.css";
import { useAccount } from "./session";
import { Coin, useFavorites } from "./Pair";
const Markets = lazy(() => import("./Markets"));
const History = lazy(() => import("./History"));
const Profile = lazy(async () => ({
  default: (await import("./Profile")).Profile,
}));
const Clients = lazy(async () => ({
  default: (await import("./Profile")).Clients,
}));

const Tape = memo(TradeTape);
const Orders = memo(OrderPanel);
const Ticket = memo(OrderForm);
const PairPicker = memo(Picker);
const Depth = memo(Ladder);
const SiteHeader = memo(Header);

function Picker({ m }: { m: Market }) {
  const [query, search] = useState("");
  const { stars, toggle } = useFavorites();
  const matches = markets
    .filter((x) => x.symbol.includes(query.toUpperCase()))
    .sort((a, b) => Number(stars.has(b.symbol)) - Number(stars.has(a.symbol)));
  return (
    <div className="pair flex items-center gap-2">
      <Popover.Root onOpenChange={() => search("")}>
        <Popover.Trigger
          aria-label={"Choose market, " + m.symbol}
          className="selectPair"
        >
          <Coin base={m.base} />
          {m.base}
          <span>/{m.quote}</span>
          <ChevronDown />
        </Popover.Trigger>
        <Popover.Portal>
          <Popover.Content
            className="picker panel"
            aria-label="Choose market"
            align="start"
            sideOffset={14}
            collisionPadding={12}
          >
            <label className="flex items-center gap-2">
              <Search />
              <input
                placeholder="Search markets"
                aria-label="Search markets"
                value={query}
                onChange={(e) => search(e.target.value)}
              />
            </label>
            {matches.map((x) => (
              <div key={x.symbol} className="flex items-center">
                <Popover.Close asChild>
                  <Link
                    className="flex items-center gap-3 grow"
                    to={"/trade/" + x.symbol}
                  >
                    <Coin base={x.base} />
                    {x.symbol}
                  </Link>
                </Popover.Close>
                <button
                  title="Favorite"
                  aria-label={"Favorite " + x.symbol}
                  aria-pressed={stars.has(x.symbol)}
                  onClick={() => toggle(x.symbol)}
                >
                  <Star />
                </button>
              </div>
            ))}
            {!matches.length && <p>No matching markets</p>}
          </Popover.Content>
        </Popover.Portal>
      </Popover.Root>
      <button
        title="Favorite"
        aria-label={"Favorite " + m.symbol}
        aria-pressed={stars.has(m.symbol)}
        onClick={() => toggle(m.symbol)}
      >
        <Star />
      </button>
    </div>
  );
}
function Clock() {
  const [now, set] = useState(new Date());
  useEffect(() => {
    const timer = setInterval(() => set(new Date()), 1000);
    return () => clearInterval(timer);
  }, []);
  return (
    <span className="clock">
      <Clock3 />
      {now.toISOString().slice(11, 19)} UTC
    </span>
  );
}
const TradeRow = memo(function TradeRow({ t, m }: { t: Trade; m: Market }) {
  return (
    <div className="row">
      <span className={t.taker_side}>
        <span className="sr-only">{t.taker_side} </span>
        {t.taker_side === "buy" ? <ArrowUpRight /> : <ArrowDownRight />}
        {fmt(units(t.price, m.p), m.p)}
      </span>
      <span>{t.quantity}</span>
      <span className="muted">{t.ts.slice(11, 19)}</span>
    </div>
  );
});
function TradeTape({ trades, m }: { trades: Trade[]; m: Market }) {
  return (
    <section className="panel tape">
      <div className="panelTitle">
        <h2>Recent trades</h2>
        <Activity />
      </div>
      <div className="row labels">
        <span>Price ({m.quote})</span>
        <span>Size ({m.base})</span>
        <span>Time (UTC)</span>
      </div>
      <div
        className="overflow-auto grow"
        tabIndex={0}
        role="region"
        aria-label="Trade tape"
      >
        {trades.slice(0, 100).map((t) => (
          <TradeRow key={t.offset} t={t} m={m} />
        ))}
        {!trades.length && <div className="empty">Waiting for live trades</div>}
      </div>
    </section>
  );
}
type Feed = ReturnType<ReturnType<typeof makeFeed>["getState"]>;
function Ladder({
  m,
  bids,
  asks,
  spread,
  pick,
}: { m: Market; spread: string; pick: (p: string) => void } & Pick<
  Feed,
  "bids" | "asks"
>) {
  const [view, set] = useState("Both");
  const max = [bids, asks].reduce((max, r) => {
    const total = r.at(-1)?.total ?? 0n;
    return total > max ? total : max;
  }, 1n);
  const bidTotal = bids.at(-1)?.total ?? 0n,
    askTotal = asks.at(-1)?.total ?? 0n;
  const depth = bidTotal + askTotal;
  const balance = depth ? Number((bidTotal * 1000n) / depth) / 10 : 0;
  function rows(side: "buy" | "sell", levels: Feed["bids"]) {
    return (
      <div className={"levels " + side}>
        {levels.map((l) => (
          <button
            type="button"
            className="row"
            key={String(l.price)}
            onClick={() => pick(fmt(l.price, m.p, false))}
          >
            <i
              style={{ width: Number((l.total * 10000n) / max) / 100 + "%" }}
            />
            <span>
              <span className="sr-only">
                Use {side === "buy" ? "bid" : "ask"} price{" "}
              </span>
              {fmt(l.price, m.p)}
              <span className="sr-only"> {m.quote}</span>
            </span>
            <span>
              <span className="sr-only">Size </span>
              {fmt(l.size, m.q)}
              <span className="sr-only"> {m.base}</span>
            </span>
            <span>
              <span className="sr-only">Cumulative </span>
              {fmt(l.total, m.q)}
            </span>
          </button>
        ))}
        {!levels.length && (
          <div className="empty">No {side === "buy" ? "bids" : "asks"}</div>
        )}
      </div>
    );
  }
  return (
    <section className="panel book">
      <div className="panelTitle">
        <h2>Order book</h2>
        <div className="tools">
          {["Both", "Bids", "Asks"].map((v) => (
            <button
              key={v}
              title={v}
              aria-pressed={view === v}
              onClick={() => set(v)}
            >
              <i className={"depthIcon " + v} />
            </button>
          ))}
        </div>
      </div>
      <div className="row labels">
        <span>Price ({m.quote})</span>
        <span>Size ({m.base})</span>
        <span>Total ({m.base})</span>
      </div>
      {view !== "Bids" && rows("sell", asks)}
      <div className="spread">
        <Layers3 />
        Spread <strong>{spread}</strong>
      </div>
      {view !== "Asks" && rows("buy", bids)}
      {view === "Both" && depth > 0n && (
        <div className="balance" title="Share of displayed depth by quantity">
          <span className="buy">Bid {balance.toFixed(1)}%</span>
          <div aria-hidden="true">
            <i style={{ width: balance + "%" }} />
          </div>
          <span className="sell">{(100 - balance).toFixed(1)}% Ask</span>
        </div>
      )}
    </section>
  );
}
function Header({ status }: { status?: string }) {
  const live = status === "Live";
  const [params, setParams] = useSearchParams();
  const auth = params.get("auth");
  const signIn = () => {
    params.set("auth", "login");
    setParams(params, { replace: true });
  };
  return (
    <>
      <header>
        <a className="skip" href="#content">
          Skip to content
        </a>
        <div className="brand">
          <svg viewBox="0 0 32 32" width="32" height="32" aria-hidden="true">
            <path
              fill="currentColor"
              d="M1 14 12 3h19l-7 7H14l-4 4zM31 18 20 29H1l7-7h10l4-4zM10 19l6-6h7l-6 6z"
            />
          </svg>
          Exchange<span>.rs</span>
        </div>
        <div role="navigation" aria-label="Primary" className="siteLinks">
          <Link
            className={status ? "active" : ""}
            to={
              status
                ? "."
                : "/trade/" +
                  (sessionStorage.getItem("pair") || markets[0].symbol)
            }
          >
            Terminal
          </Link>
          <NavLink to="/markets">Markets</NavLink>
          <NavLink to="/orders">Orders</NavLink>
          <NavLink to="/account">Account</NavLink>
        </div>
        <div className="grow" />
        <span className="simulation">Simulated exchange</span>
        {status && (
          <span
            role="status"
            className={"status " + (live ? "buy" : "pending")}
          >
            <i />
            {status}
          </span>
        )}
        <Account signIn={signIn} />
      </header>
      {auth && (
        <Auth
          initialRegister={auth === "register"}
          close={() => {
            params.delete("auth");
            setParams(params, { replace: true });
          }}
        />
      )}
    </>
  );
}
function Directory({
  view,
}: {
  view: "history" | "account" | "clients" | "markets";
}) {
  const session = useAccount((s) => s.session);
  const [params, setParams] = useSearchParams();
  return (
    <>
      <Header />
      <main id="content" tabIndex={-1} className="directory">
        <Suspense fallback={<div className="empty">Loading…</div>}>
          {view === "markets" ? (
            <Markets />
          ) : !session ? (
            <section className="panel gate">
              <h1>{view === "history" ? "Order history" : "Account"}</h1>
              <p>Sign in to access your private exchange data.</p>
              <button
                className="action"
                onClick={() => {
                  params.set("auth", "login");
                  setParams(params, { replace: true });
                }}
              >
                Sign in to continue
              </button>
            </section>
          ) : view === "history" ? (
            <History session={session} />
          ) : view === "clients" ? (
            <Clients session={session} />
          ) : (
            <Profile session={session} />
          )}
        </Suspense>
      </main>
    </>
  );
}
function Terminal({ m }: { m: Market }) {
  const [store] = useState(makeFeed);
  useEffect(() => connect(m, store), [store, m]);
  const { status, bids, asks, trades, offset } = useStore(store);
  const bid = bids[0]?.price,
    ask = asks[0]?.price,
    last = trades[0];
  const spread =
    ask !== undefined && bid !== undefined && ask >= bid
      ? fmt(ask - bid, m.p)
      : "—";
  const [tab, setTab] = useState("Chart");
  const [price, setPrice] = useState("");
  const [, setParams] = useSearchParams();

  const signIn = useCallback(
    () => setParams({ auth: "login" }, { replace: true }),
    [setParams],
  );
  const choosePrice = useCallback((price: string) => {
    setPrice(price);
    setTab("Trade");
    requestAnimationFrame(() =>
      document.getElementById("limit-price")?.focus({ preventScroll: true }),
    );
  }, []);
  useEffect(() => {
    sessionStorage.setItem("pair", m.symbol);
  }, [m]);
  const live = status === "Live";
  return (
    <>
      <SiteHeader status={status} />
      <main id="content" tabIndex={-1}>
        <h1 className="sr-only">{m.symbol} trading terminal</h1>
        <div className="summary panel">
          <PairPicker m={m} />
          <div className="metrics">
            <div>
              <small>Last trade</small>
              <strong className={last?.taker_side}>
                {last ? fmt(units(last.price, m.p), m.p) : "—"}
              </strong>
            </div>
            <div>
              <small>Best bid</small>
              <strong className="buy">{bid ? fmt(bid, m.p) : "—"}</strong>
            </div>
            <div>
              <small>Best ask</small>
              <strong className="sell">{ask ? fmt(ask, m.p) : "—"}</strong>
            </div>
            <div>
              <small>Spread</small>
              <strong>{spread}</strong>
            </div>
            <div>
              <small>Tick size</small>
              <strong>{m.tick}</strong>
            </div>
            <div>
              <small>Lot size</small>
              <strong>{m.lot}</strong>
            </div>
          </div>
        </div>
        {!live && (
          <div className="notice">
            {status === "Quiet"
              ? "Connected • No market updates for 30s"
              : offset
                ? "Market data stale • Reconnecting…"
                : "Waiting for market data…"}
          </div>
        )}
        <nav aria-label="Terminal panels">
          {["Chart", "Book", "Trades", "Trade", "Orders"].map((t) => (
            <button key={t} aria-pressed={tab === t} onClick={() => setTab(t)}>
              {t}
            </button>
          ))}
        </nav>
        <div className={"workspace show" + tab}>
          <Suspense
            fallback={<section className="panel empty">Loading chart…</section>}
          >
            <Chart m={m} trades={trades} />
          </Suspense>
          <Depth
            pick={choosePrice}
            m={m}
            bids={bids}
            asks={asks}
            spread={spread}
          />
          <Ticket m={m} price={price} setPrice={setPrice} signIn={signIn} />
          <Orders signIn={signIn} />
          <Tape m={m} trades={trades} />
        </div>
      </main>
      <footer>
        <Radio />
        Public market data <span>·</span> Offset{" "}
        {offset?.toLocaleString("en-US") ?? "—"}
        <div className="grow" />
        <Clock />
      </footer>
    </>
  );
}
function PageTitle() {
  const { pathname } = useLocation();
  useEffect(() => {
    const [, section, pair] = pathname.split("/");
    const title =
      section === "trade"
        ? pair
        : pathname === "/account/clients"
          ? "OAuth clients"
          : section === "orders"
            ? "Order history"
            : section.charAt(0).toUpperCase() + section.slice(1);
    document.title = title + " · Exchange.rs";
  }, [pathname]);
  return null;
}
function App() {
  const { symbol } = useParams();
  const m = markets.find((x) => x.symbol === symbol);
  return m ? (
    <Terminal key={m.symbol} m={m} />
  ) : (
    <Navigate replace to={"/trade/" + markets[0].symbol} />
  );
}
const queryClient = new QueryClient();
createRoot(document.getElementById("root")!).render(
  <QueryClientProvider client={queryClient}>
    <BrowserRouter>
      <PageTitle />
      <Routes>
        <Route path="/markets" element={<Directory view="markets" />} />
        <Route
          path="/orders/:symbol?/:id?"
          element={<Directory view="history" />}
        />
        <Route path="/account" element={<Directory view="account" />} />
        <Route path="/account/clients" element={<Directory view="clients" />} />
        <Route path="/trade/:symbol" element={<App />} />
        {["login", "register"].map((mode) => (
          <Route
            key={mode}
            path={"/" + mode}
            element={
              <Navigate
                replace
                to={"/trade/" + markets[0].symbol + "?auth=" + mode}
              />
            }
          />
        ))}
        <Route path="*" element={<App />} />
      </Routes>
    </BrowserRouter>
  </QueryClientProvider>,
);
