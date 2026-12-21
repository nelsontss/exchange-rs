import { createStore } from "zustand";
import {
  Book,
  get,
  message,
  snapshot,
  type Event,
  type Trade,
  type Market,
} from "./market";

export const makeFeed = () =>
  createStore<{
    status: string;
    bids: ReturnType<Book["rows"]>;
    asks: ReturnType<Book["rows"]>;
    trades: Trade[];
    offset?: number;
  }>(() => ({ status: "Connecting", bids: [], asks: [], trades: [] }));
export function connect(m: Market, store: ReturnType<typeof makeFeed>) {
  let lastUpdate = Date.now();
  let retry = 500,
    timer: number,
    cleanup = () => {};
  let trades: Trade[] = [],
    lastTrade = -1;
  function start() {
    const abort = new AbortController();
    const url = new URL("/v1/ws/market", location.href);
    url.protocol = location.protocol === "https:" ? "wss:" : "ws:";
    const socket = new WebSocket(url);
    let book: Book | undefined,
      buffer: Event[] = [],
      loading = false,
      frame = 0,
      lastSeen = Date.now();
    const heartbeat = window.setInterval(() => {
      if (Date.now() - lastSeen > 30000) return fail();
      if (book && Date.now() - lastUpdate > 30000)
        store.setState({ status: "Quiet" });
      if (socket.readyState === 1)
        socket.send(JSON.stringify({ op: "ping", id: "health" }));
    }, 10000);
    const refresh = window.setInterval(() => {
      if (book) void seed();
    }, 20000);
    cleanup = () => {
      abort.abort();
      clearInterval(heartbeat);
      clearInterval(refresh);
      cancelAnimationFrame(frame);
      socket.close();
    };
    function fail() {
      if (abort.signal.aborted) return;
      cleanup();
      store.setState({ status: "Reconnecting" });
      timer = window.setTimeout(start, retry + Math.random() * 300);
      retry = Math.min(retry * 2, 12000);
    }
    function publish() {
      if (frame) return;
      frame = requestAnimationFrame(() => {
        frame = 0;
        if (book)
          store.setState({
            status: Date.now() - lastUpdate > 30000 ? "Quiet" : "Live",
            bids: book.rows("buy"),
            asks: book.rows("sell"),
            offset: book.offset,
            trades,
          });
      });
    }
    async function seed() {
      if (loading) return;
      loading = true;
      try {
        const data = await get(
          "book/" + m.symbol + "?depth=100",
          snapshot,
          abort.signal,
        );
        if (abort.signal.aborted) return;
        const next = new Book(m, data);
        for (const event of buffer) next.apply(event);
        if (book && next.offset < book.offset) throw Error("Stale snapshot");
        if (next.offset !== store.getState().offset) lastUpdate = Date.now();
        book = next;
        buffer = [];
        loading = false;
        retry = 500;
        publish();
      } catch {
        fail();
      }
    }
    socket.onclose = socket.onerror = fail;
    socket.onopen = () => {
      socket.send(
        JSON.stringify({
          op: "subscribe",
          id: "pair",
          symbol: m.symbol,
          channels: ["book", "trades"],
        }),
      );
      // A pong fences subscription processing before the REST snapshot.
      socket.send(JSON.stringify({ op: "ping", id: "ready" }));
    };
    socket.onmessage = ({ data }) => {
      if (abort.signal.aborted) return;
      try {
        const e = message.parse(JSON.parse(data));
        lastSeen = Date.now();
        if (e.type === "pong") {
          if (!book) void seed();
          return;
        }
        if (e.type === "error" || e.symbol !== m.symbol) return fail();
        if (e.type === "trade" && e.offset > lastTrade) {
          lastTrade = e.offset;
          trades = [e, ...trades.slice(0, 499)];
        }
        if (!book || loading) buffer.push(e);
        if (buffer.length > 20000) return fail();
        if (book && e.offset > book.offset) lastUpdate = Date.now();
        book?.apply(e);
        publish();
      } catch {
        fail();
      }
    };
  }
  start();
  return () => {
    clearTimeout(timer);
    cleanup();
  };
}
