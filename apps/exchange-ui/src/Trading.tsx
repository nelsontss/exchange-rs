import { useLayoutEffect, useEffect, useRef, useState } from "react";
import { LogOut, X, LockKeyhole } from "lucide-react";
import { useAccount, login, problem, type Session } from "./session";
import { amount, total, key, type Report } from "./orders";
import { type Market } from "./market";

export function Account({ signIn }: { signIn: () => void }) {
  const { session, notice } = useAccount();
  return session ? (
    <div className="account">
      <span title={session.user.participant_id}>{session.user.username}</span>
      <button
        aria-label="Sign out"
        title="Sign out"
        onClick={() => void session.logout()}
      >
        <LogOut />
      </button>
    </div>
  ) : (
    <>
      {notice && (
        <div role="alert" className="authNotice">
          {notice}
        </div>
      )}
      <button className="signin" onClick={signIn}>
        Sign in
      </button>
    </>
  );
}
export function Auth({
  close,
  initialRegister,
}: {
  close: () => void;
  initialRegister: boolean;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [register, setRegister] = useState(initialRegister),
    [busy, setBusy] = useState(false),
    [error, setError] = useState("");
  useLayoutEffect(() => {
    if (useAccount.getState().session) {
      close();
      return;
    }
    const element = dialog.current!;
    element.showModal();
    element.querySelector<HTMLInputElement>("input")?.focus();
    return () => element.close();
  }, []);
  return (
    <dialog
      ref={dialog}
      aria-labelledby="authTitle"
      onCancel={(e) => {
        e.preventDefault();
        if (!busy) close();
      }}
    >
      <form
        className="auth"
        onSubmit={async (e) => {
          e.preventDefault();
          if (busy) return;
          const data = new FormData(e.currentTarget);
          const password = String(data.get("password"));
          const bytes = new TextEncoder().encode(password).length;
          if (bytes < 8 || bytes > 128) {
            setError("Use 8–128 bytes for your password.");
            return;
          }
          setError("");
          setBusy(true);
          try {
            await login(
              String(data.get("username")).trim(),
              password,
              register,
            );
            close();
          } catch (err) {
            setError(problem(err));
            setBusy(false);
          }
        }}
      >
        <div className="flex items-center justify-between">
          <h2 id="authTitle">{register ? "Create account" : "Sign in"}</h2>
          <button
            disabled={busy}
            type="button"
            aria-label="Close"
            onClick={close}
          >
            <X />
          </button>
        </div>
        <p className="muted">
          Trade on the simulated exchange. Refreshing this page signs you out.
        </p>
        <label>
          Username
          <input
            autoComplete="username"
            required
            name="username"
            pattern="[A-Za-z0-9_.\-]{3,32}"
            title="3–32 letters, numbers, underscores, dots or hyphens"
          />
        </label>
        <label>
          Password
          <input
            required
            name="password"
            type="password"
            autoComplete={register ? "new-password" : "current-password"}
          />
        </label>
        {register && <small>Use 8–128 bytes for your password.</small>}
        {error && (
          <p role="alert" className="sell">
            {error}
          </p>
        )}
        <button className="action" disabled={busy}>
          {busy ? "Please wait…" : register ? "Create account" : "Sign in"}
        </button>
        <button
          type="button"
          disabled={busy}
          onClick={() => {
            setRegister(!register);
            setError("");
          }}
        >
          {register ? "Already registered? Sign in" : "Create account"}
        </button>
      </form>
    </dialog>
  );
}

const modes = {
  gtc: "Good till cancelled",
  post_only: "Post only · reject if crossing",
  ioc: "Immediate or cancel",
  fok: "Fill or kill",
};
export function Ticket({
  m,
  price,
  setPrice,
  signIn,
}: {
  m: Market;
  price: string;
  setPrice: (p: string) => void;
  signIn: () => void;
}) {
  const session = useAccount((s) => s.session);
  const [side, setSide] = useState<"buy" | "sell">("buy"),
    [qty, setQty] = useState(""),
    [mode, setMode] = useState("gtc");
  useEffect(
    () =>
      useAccount.subscribe((next, prev) => {
        if (prev.session && !next.session) {
          setQty("");
          setMode("gtc");
          setSide("buy");
          setPrice("");
        }
      }),
    [setPrice],
  );
  const notional = total(m, price, qty);
  const invalid =
    price && !amount(price, m.tick, m.p)
      ? "Price must be a positive multiple of " + m.tick
      : qty && !amount(qty, m.lot, m.q)
        ? "Size must be a positive multiple of " + m.lot
        : "";
  return (
    <section className="ticket panel">
      <div className="panelTitle">
        <h2>Limit order</h2>
        <small>{m.symbol}</small>
      </div>
      <form
        onSubmit={async (e) => {
          e.preventDefault();
          if (!session) {
            signIn();
            return;
          }
          if (!notional) return;
          const accepted = await session.command({
            symbol: m.symbol,
            side,
            price,
            quantity: qty,
            time_in_force: mode,
          });
          if (accepted) setQty((prev) => (prev === qty ? "" : prev));
        }}
      >
        <div className="sides">
          {(["buy", "sell"] as const).map((s) => (
            <button
              type="button"
              key={s}
              className={s}
              aria-pressed={side === s}
              onClick={() => setSide(s)}
            >
              {s === "buy" ? "Buy" : "Sell"}
            </button>
          ))}
        </div>
        <label>
          Price ({m.quote})
          <input
            id="limit-price"
            inputMode="decimal"
            aria-invalid={!!price && !amount(price, m.tick, m.p)}
            aria-describedby="order-validation"
            maxLength={50}
            placeholder={m.tick}
            value={price}
            onChange={(e) => setPrice(e.target.value)}
          />
        </label>
        <label>
          Quantity ({m.base})
          <input
            inputMode="decimal"
            aria-invalid={!!qty && !amount(qty, m.lot, m.q)}
            aria-describedby="order-validation"
            maxLength={50}
            placeholder={m.lot}
            value={qty}
            onChange={(e) => setQty(e.target.value)}
          />
        </label>
        <label>
          Time in force
          <select value={mode} onChange={(e) => setMode(e.target.value)}>
            {Object.entries(modes).map(([v, name]) => (
              <option key={v} value={v}>
                {name}
              </option>
            ))}
          </select>
        </label>
        <div className="flex justify-between gap-2">
          <span className="muted">Total</span>
          <strong>
            {notional ?? "—"} {m.quote}
          </strong>
        </div>
        <div id="order-validation" aria-live="polite" className="sell">
          {invalid}
        </div>
        {session ? (
          <Submit session={session} valid={!!notional} side={side} m={m} />
        ) : (
          <button className="action">Sign in to trade</button>
        )}
      </form>
    </section>
  );
}
function Submit({
  session,
  side,
  m,
  valid,
}: {
  session: Session;
  side: string;
  m: Market;
  valid: boolean;
}) {
  const { pending, feedback } = session.state();
  const allowed = session.user.scopes.includes("trade");
  return (
    <>
      <button
        disabled={!valid || !allowed || pending.includes("submit")}
        className={"action " + side}
      >
        {!allowed
          ? "Trade access required"
          : pending.includes("submit")
            ? "Submitting…"
            : (side === "buy" ? "Buy " : "Sell ") + m.base}
      </button>
      <div aria-live="polite" className="feedback">
        {feedback}
      </div>
    </>
  );
}
function describe(e: Report) {
  switch (e.type) {
    case "ack":
    case "cancel_ack":
      return (
        e.order.symbol +
        " #" +
        e.order.order_id +
        (e.type === "ack" ? " accepted" : " cancellation accepted")
      );
    case "reject":
      return e.symbol + " rejected · " + e.message;
    case "fill":
      return (
        e.symbol +
        " #" +
        e.order_id +
        " · " +
        e.side +
        " " +
        e.quantity +
        " @ " +
        e.price +
        " · " +
        e.role
      );
    case "done":
      return (
        e.symbol +
        " #" +
        e.order_id +
        " · " +
        e.reason +
        " · " +
        e.filled_quantity +
        " filled"
      );
  }
}
export function Orders({ signIn }: { signIn: () => void }) {
  const session = useAccount((s) => s.session);
  return (
    <section className="orders panel">
      {session ? (
        <Private session={session} />
      ) : (
        <div className="empty flex-col gap-2">
          <div className="lockIcon">
            <LockKeyhole />
          </div>
          <h2>Orders and executions</h2>
          <button className="signin" onClick={signIn}>
            Sign in to see orders and live reports
          </button>
        </div>
      )}
    </section>
  );
}
function Private({ session }: { session: Session }) {
  const { orders, activity, pending, connection, historyError, feedback } =
    session.state();
  const [reports, set] = useState(false);
  return (
    <>
      <div className="panelTitle">
        <button aria-pressed={!reports} onClick={() => set(false)}>
          Open orders ({orders.length})
        </button>
        <button aria-pressed={reports} onClick={() => set(true)}>
          Live reports
        </button>
        <small className={connection === "Connected" ? "buy" : "pending"}>
          Private · {connection}
        </small>
      </div>
      {feedback && <div className="md:hidden px-4 py-2">{feedback}</div>}
      {historyError && (
        <div className="pending px-4">Order history unavailable · Retrying</div>
      )}
      <div className="latest" aria-live="polite">
        {activity[0] ? describe(activity[0]) : "Waiting for private reports"}
      </div>
      <div
        className="overflow-auto"
        role="region"
        tabIndex={0}
        aria-label={reports ? "Execution reports" : "Open orders"}
      >
        {reports
          ? activity.map((e) => (
              <div className="report" key={e.event_id}>
                <time>{e.ts.slice(11, 19)} UTC</time>
                <b className={e.type === "reject" ? "sell" : "buy"}>
                  {e.type.replace("_", " ")}
                </b>
                <span>{describe(e)}</span>
              </div>
            ))
          : orders.map((o) => (
              <div key={key(o)} className="order">
                <span>
                  <b>{o.symbol}</b> #{o.order_id}
                </span>
                <span className={o.side}>
                  {o.side.toUpperCase()} · {o.time_in_force.toUpperCase()}
                </span>
                <span>Price {o.price}</span>
                <span>
                  Filled {o.filled} / {o.quantity}
                </span>
                <button
                  className="sell"
                  disabled={
                    !session.user.scopes.includes("trade") ||
                    pending.includes(key(o))
                  }
                  onClick={() => void session.command(o)}
                >
                  {pending.includes(key(o)) ? "Cancelling…" : "Cancel"}
                </button>
              </div>
            ))}
        {!reports && !orders.length && !historyError && (
          <div className="empty">No open orders</div>
        )}
      </div>
    </>
  );
}
