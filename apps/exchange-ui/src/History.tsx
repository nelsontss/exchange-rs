import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import {
  Link,
  useNavigate,
  useParams,
  useSearchParams,
} from "react-router-dom";
import { RefreshCw, ChevronRight } from "lucide-react";
import { markets } from "./market";
import { key, page, record } from "./orders";
import { problem, type Session } from "./session";
import type { z } from "zod";

import { Modal, utc } from "./Modal";
type Order = z.infer<typeof record>;
function Detail({
  session,
  symbol,
  id,
}: {
  session: Session;
  symbol: string;
  id: string;
}) {
  const { activity, orders, pending, feedback } = session.state();
  const result = useQuery({
    queryKey: [session.cacheId, "order", symbol, id],
    queryFn: async () =>
      record.parse(
        await session.read(
          "/v1/orders/" +
            encodeURIComponent(id) +
            "?symbol=" +
            encodeURIComponent(symbol),
        ),
      ),
    gcTime: 0,
    retry: false,
    refetchInterval: 5000,
  });
  const o = result.data;
  if (result.isError) return <p className="empty">{problem(result.error)}</p>;
  if (!o) return <p className="empty">Loading order…</p>;
  const open = orders.find((x) => key(x) === key(o));
  const reports = activity.filter(
    (e) => e.type !== "reject" && key("order" in e ? e.order : e) === key(o),
  );
  return (
    <div className="sheet">
      <dl>
        {Object.entries({
          Market: o.symbol,
          Side: o.side,
          Status: o.status.replace("_", " "),
          "Time in force": o.time_in_force.toUpperCase(),
          "Limit price": o.price,
          Quantity: o.quantity,
          Filled: o.filled_quantity,
          Remaining: o.remaining_quantity,
          Created: utc(o.created_at),
          Updated: utc(o.updated_at),
          "Request ID": o.request_id,
        }).map(([label, value]) => (
          <div key={label}>
            <dt>{label}</dt>
            <dd>{value}</dd>
          </div>
        ))}
      </dl>
      {open && session.user.scopes.includes("trade") && (
        <button
          className="danger"
          disabled={pending.includes(key(o))}
          onClick={async () => {
            await session.command(open);
            void result.refetch();
          }}
        >
          Cancel order
        </button>
      )}
      {feedback.includes(o.symbol + " #" + id + " ") && (
        <p aria-live="polite">{feedback}</p>
      )}
      <h2>Session reports</h2>
      {!reports.length && (
        <p>No reports observed for this order in this session.</p>
      )}
      {reports.map((e) => (
        <div key={e.event_id} className="event">
          {e.ts.slice(11, 19)} UTC · {e.type.replace("_", " ")}{" "}
          {e.type === "fill"
            ? e.quantity + " @ " + e.price
            : e.type === "done"
              ? e.reason
              : ""}
        </div>
      ))}
    </div>
  );
}
function Status({ order }: { order: Order }) {
  return (
    <span className={"badge " + order.status}>
      {order.status.replace("_", " ")}
    </span>
  );
}
export default function History({ session }: { session: Session }) {
  const { symbol, id } = useParams(),
    navigate = useNavigate();
  const [filters] = useSearchParams();
  const [cursors, setCursors] = useState<string[]>([]);
  const market = filters.get("symbol") || "",
    status = filters.get("status") || "";
  const params = new URLSearchParams({ limit: "20" });
  if (market) params.set("symbol", market);
  if (status) params.set("status", status);
  if (cursors.length) params.set("after", cursors.at(-1)!);
  const allowed = session.user.scopes.includes("read");
  const result = useQuery({
    queryKey: [session.cacheId, "history", params.toString()],
    queryFn: async () => page.parse(await session.read("/v1/orders?" + params)),
    gcTime: 0,
    retry: false,
    enabled: allowed,
    refetchInterval: 10000,
  });
  const next = result.data?.next_cursor;
  function filter(name: string, value: string) {
    const updated = new URLSearchParams(filters);
    if (value) updated.set(name, value);
    else updated.delete(name);
    setCursors([]);
    navigate("/orders?" + updated, { replace: true });
  }
  if (!allowed) return <p>Read access is required.</p>;
  return (
    <>
      <div className="pageTitle">
        <div>
          <h1>Order history</h1>
          <p>
            Oldest first · Times in UTC. Recent executions may take a moment to
            appear.
          </p>
        </div>
        <button
          className="outline"
          disabled={result.isFetching}
          onClick={() => void result.refetch()}
        >
          <RefreshCw />
          Refresh
        </button>
      </div>
      <div className="panel">
        <div className="filters">
          <select
            aria-label="Market"
            value={market}
            onChange={(e) => filter("symbol", e.target.value)}
          >
            <option value="">All markets</option>
            {markets.map((m) => (
              <option key={m.symbol}>{m.symbol}</option>
            ))}
          </select>
          <select
            aria-label="Status"
            value={status}
            onChange={(e) => filter("status", e.target.value)}
          >
            <option value="">All statuses</option>
            <option value="open">Open and partial</option>
            <option value="filled">Filled</option>
            <option value="cancelled">Cancelled</option>
          </select>
        </div>
        <div className="historyRow headings">
          {[
            "Created",
            "Market / ID",
            "Side",
            "Limit price",
            "Filled / Quantity",
            "Status",
            "",
          ].map((h) => (
            <span key={h}>{h}</span>
          ))}
        </div>
        {result.isError ? (
          <div className="empty">{problem(result.error)}</div>
        ) : result.isPending ? (
          <div className="empty">Loading orders…</div>
        ) : !result.data.orders.length ? (
          <div className="empty">No orders match these filters.</div>
        ) : (
          result.data.orders.map((o) => (
            <Link
              className="historyRow"
              key={key(o)}
              to={"/orders/" + key(o) + "?" + filters}
            >
              <time>{utc(o.created_at).slice(0, 19)}</time>
              <strong>
                {o.symbol} <small>#{o.order_id}</small>
              </strong>
              <span className={o.side}>{o.side.toUpperCase()}</span>
              <span data-label="Price">{o.price}</span>
              <span data-label="Filled">
                {o.filled_quantity} / {o.quantity}
              </span>
              <Status order={o} />
              <ChevronRight />
            </Link>
          ))
        )}
        <div className="pages">
          <button
            disabled={!cursors.length}
            onClick={() => setCursors((c) => c.slice(0, -1))}
          >
            Previous
          </button>{" "}
          Page {cursors.length + 1}{" "}
          <button
            disabled={!next}
            onClick={() => next && setCursors((c) => [...c, next])}
          >
            Next
          </button>
        </div>
      </div>
      {symbol && id && (
        <Modal
          title={"Order #" + id}
          close={() => {
            navigate("/orders?" + filters, { replace: true });
            void result.refetch();
          }}
        >
          <Detail session={session} symbol={symbol} id={id} />
        </Modal>
      )}
    </>
  );
}
