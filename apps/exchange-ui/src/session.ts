import { create } from "zustand";
import { z } from "zod";
import {
  Ledger,
  acceptance,
  key,
  page,
  record,
  report,
  type Open,
  type Report,
  type Terms,
} from "./orders";

const tokens = z.object({
  access_token: z.string(),
  refresh_token: z.string(),
  expires_in: z.number(),
  participant_id: z.string(),
});
const profile = z.object({
  username: z.string(),
  participant_id: z.string(),
  scopes: z.array(z.string()),
});
type Tokens = z.infer<typeof tokens>;
class Failure extends Error {
  constructor(
    public status: number,
    message: string,
  ) {
    super(message);
  }
}
async function request(
  path: string,
  body?: unknown,
  token?: string,
  signal?: AbortSignal,
  method = body ? "POST" : "GET",
) {
  const timeout = AbortSignal.timeout(10000);
  const res = await fetch(path, {
    method,
    cache: "no-store",
    signal: signal ? AbortSignal.any([timeout, signal]) : timeout,
    headers: {
      ...(body ? { "Content-Type": "application/json" } : {}),
      ...(token ? { Authorization: "Bearer " + token } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  if (!res.ok) {
    const problem = await res.json().catch(() => null);
    throw new Failure(
      res.status,
      problem?.error?.message || "Service unavailable",
    );
  }
  return res.status === 204 ? null : res.json();
}
export const useAccount = create<{ session?: Session; notice: string }>(() => ({
  notice: "",
}));
export async function login(
  username: string,
  password: string,
  register: boolean,
) {
  const credentials = { username, password };
  if (register) await request("/v1/auth/register", credentials);
  const auth = tokens.parse(await request("/v1/auth/login", credentials));
  const user = profile.parse(
    await request("/v1/auth/me", undefined, auth.access_token),
  );
  if (user.participant_id !== auth.participant_id)
    throw Error("Identity mismatch");
  const session = new Session(auth, user);
  useAccount.setState({ session, notice: "" });
  session.start();
}
export function problem(e: unknown) {
  return e instanceof Failure
    ? e.message
    : "Could not connect. Please try again.";
}
type State = {
  orders: Open[];
  activity: Report[];
  connection: string;
  historyError: boolean;
  pending: string[];
  feedback: string;
};
export class Session {
  private ledger = new Ledger();
  private drafts = new Map<string, Omit<Terms, "order_id">>();
  private controller = new AbortController();
  private socket?: WebSocket;
  private rotation?: Promise<void>;
  private refreshTimer = 0;
  private poll = 0;
  private ping = 0;
  private reconnect = 0;
  private delay = 500;
  private syncing = false;
  private again = false;
  readonly state = create<State>(() => ({
    orders: [],
    activity: [],
    connection: "Connecting",
    historyError: false,
    pending: [],
    feedback: "",
  }));
  constructor(
    private auth: Tokens,
    readonly user: z.infer<typeof profile>,
  ) {}
  get active() {
    return !this.controller.signal.aborted;
  }
  start() {
    this.schedule();
    if (this.user.scopes.includes("read")) {
      this.connect();
      void this.sync();
      this.poll = window.setInterval(() => void this.sync(), 12000);
    } else this.state.setState({ connection: "Read access required" });
  }
  private schedule() {
    this.refreshTimer = window.setTimeout(
      () => void this.refresh().catch(() => {}),
      Math.max(1000, (this.auth.expires_in - 60) * 1000),
    );
  }
  private refresh() {
    if (this.rotation) return this.rotation;
    clearTimeout(this.refreshTimer);
    this.rotation = (async () => {
      try {
        const next = tokens.parse(
          await request("/v1/auth/refresh", {
            refresh_token: this.auth.refresh_token,
          }),
        );
        if (next.participant_id !== this.user.participant_id)
          throw Error("Account changed");
        this.auth = next;
        if (this.active) this.schedule();
      } catch (e) {
        if (this.active) this.stop("Session expired. Sign in again.");
        throw e;
      } finally {
        this.rotation = undefined;
      }
    })();
    return this.rotation;
  }
  private stop(notice = "") {
    this.controller.abort();
    this.drafts.clear();
    this.socket?.close();
    clearInterval(this.poll);
    clearInterval(this.ping);
    clearTimeout(this.reconnect);
    clearTimeout(this.refreshTimer);
    this.ledger = new Ledger();
    useAccount.setState({ session: undefined, notice });
  }
  async logout() {
    this.stop();
    try {
      await this.rotation;
      await request("/v1/auth/logout", {
        refresh_token: this.auth.refresh_token,
      });
    } catch {
      if (!useAccount.getState().session)
        useAccount.setState({
          notice: "Signed out locally. Server logout could not be confirmed.",
        });
    }
  }
  readonly cacheId = crypto.randomUUID();
  async changeClient(
    action: { name: string; scopes: string[] } | { client_id: string },
  ) {
    await this.rotation;
    const revoke = "client_id" in action;
    return request(
      "/v1/oauth/clients" +
        (revoke ? "/" + encodeURIComponent(action.client_id) : ""),
      revoke ? undefined : action,
      this.auth.access_token,
      this.controller.signal,
      revoke ? "DELETE" : "POST",
    );
  }
  async read(path: string) {
    const token = this.auth.access_token;
    try {
      return await request(path, undefined, token, this.controller.signal);
    } catch (e) {
      if (!this.active || !(e instanceof Failure) || e.status !== 401) throw e;
      if (token === this.auth.access_token) await this.refresh();
      return request(
        path,
        undefined,
        this.auth.access_token,
        this.controller.signal,
      );
    }
  }
  private publish() {
    this.state.setState({
      orders: [...this.ledger.open.values()].reverse(),
      activity: this.ledger.activity,
    });
  }
  private async sync() {
    if (!this.active || !this.user.scopes.includes("read")) return;
    if (this.syncing) {
      this.again = true;
      return;
    }
    this.syncing = true;
    try {
      const missing = new Map(this.ledger.open);
      let cursor: string | null = null;
      do {
        const params = new URLSearchParams({ status: "open", limit: "1000" });
        if (cursor) params.set("after", cursor);
        const data = page.parse(await this.read("/v1/orders?" + params));
        if (!this.active) return;
        for (const o of data.orders) {
          missing.delete(key(o));
          this.ledger.reconcile(o);
        }
        cursor = data.next_cursor;
      } while (cursor);
      // Missing from the open projection can mean either done or not projected yet.
      for (const o of missing.values()) {
        try {
          const row = record.parse(
            await this.read(
              "/v1/orders/" +
                encodeURIComponent(o.order_id) +
                "?symbol=" +
                encodeURIComponent(o.symbol),
            ),
          );
          if (!this.active) return;
          this.ledger.reconcile(row);
        } catch (e) {
          if (!(e instanceof Failure && e.status === 404)) throw e;
        }
      }
      this.state.setState({ historyError: false });
      this.publish();
    } catch {
      this.state.setState({ historyError: true });
    } finally {
      this.syncing = false;
      if (this.again) {
        this.again = false;
        void this.sync();
      }
    }
  }
  private connect() {
    if (!this.active) return;
    const url = new URL("/v1/ws/private", location.href);
    url.protocol = location.protocol === "https:" ? "wss:" : "ws:";
    const ws = (this.socket = new WebSocket(url));
    let seen = Date.now(),
      ready = false;
    const token = this.auth.access_token;
    ws.onopen = () => ws.send(JSON.stringify({ op: "auth", token }));
    this.ping = window.setInterval(() => {
      if (!ready || Date.now() - seen > 30000) ws.close();
      else if (ws.readyState === 1)
        ws.send(JSON.stringify({ op: "ping", id: "health" }));
    }, 10000);
    ws.onmessage = ({ data }) => {
      if (!this.active) return;
      try {
        seen = Date.now();
        const msg = JSON.parse(data);
        if (!ready) {
          if (
            msg.type !== "auth_ok" ||
            msg.participant !== this.user.participant_id
          )
            return ws.close();
          ready = true;
          this.delay = 500;
          this.state.setState({ connection: "Connected" });
          void this.sync();
          return;
        }
        if (msg.type === "pong") return;
        const e = report.parse(msg);
        if (e.type === "fill") {
          const draft = this.drafts.get(e.request_id);
          if (draft && draft.symbol === e.symbol)
            this.ledger.accept({ ...draft, order_id: e.order_id });
        }
        if (this.ledger.apply(e)) {
          this.publish();
          if (
            e.type === "fill" &&
            !this.ledger.open.has(key(e)) &&
            !this.ledger.closed.has(key(e))
          )
            void this.sync();
        }
      } catch {
        ws.close();
      }
    };
    ws.onclose = async ({ code }) => {
      clearInterval(this.ping);
      if (!this.active) return;
      this.state.setState({ connection: "Reconnecting" });
      if (code === 4401 && token === this.auth.access_token) {
        try {
          await this.refresh();
        } catch {
          return;
        }
      }
      if (!this.active) return;
      this.reconnect = window.setTimeout(
        () => this.connect(),
        this.delay + Math.random() * 200,
      );
      this.delay = Math.min(this.delay * 2, 12000);
    };
  }
  async command(
    input: Omit<Terms, "order_id"> | Pick<Terms, "symbol" | "order_id">,
  ) {
    const cancel = "order_id" in input;
    const id = cancel ? key(input) : "submit";
    if (
      !this.active ||
      !this.user.scopes.includes("trade") ||
      this.state.getState().pending.includes(id)
    )
      return false;
    this.state.setState((s) => ({ pending: [...s.pending, id], feedback: "" }));
    const request_id = crypto.randomUUID();
    if (!cancel) this.drafts.set(request_id, input);
    const path =
      "/gateway/v1/orders" +
      (cancel ? "/" + encodeURIComponent(input.order_id) + "/cancel" : "");
    try {
      await this.rotation;
      const result = acceptance.parse(
        await request(
          path,
          { request_id, ...(cancel ? { symbol: input.symbol } : input) },
          this.auth.access_token,
          this.controller.signal,
        ),
      );
      if (!this.active) return false;
      if (
        result.request_id !== request_id ||
        result.order.symbol !== input.symbol ||
        (cancel && result.order.order_id !== input.order_id)
      )
        throw Error("Unexpected response");
      this.ledger.accept(result.order, cancel);
      this.publish();
      this.state.setState({
        feedback:
          input.symbol +
          " #" +
          result.order.order_id +
          (cancel ? " cancelled" : " accepted"),
      });
      return true;
    } catch (e) {
      if (!this.active) return false;
      const response = this.ledger.activity.find(
        (r) => "request_id" in r && r.request_id === request_id,
      );
      const feedback =
        response?.type === "reject"
          ? response.message
          : response
            ? "Confirmed by live report"
            : e instanceof Failure && e.status < 500 && e.status !== 408
              ? e.message
              : "Outcome unknown. Check orders and reports before retrying.";
      this.state.setState({
        feedback: cancel
          ? input.symbol + " #" + input.order_id + " · " + feedback
          : feedback,
      });
      if (e instanceof Failure && e.status === 401)
        void this.refresh().catch(() => {});
      return false;
    } finally {
      this.drafts.delete(request_id);
      this.state.setState((s) => ({
        pending: s.pending.filter((x) => x !== id),
      }));
      void this.sync();
    }
  }
}
