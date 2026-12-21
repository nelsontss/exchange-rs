import { useState } from "react";
import { Link } from "react-router-dom";
import { useQuery } from "@tanstack/react-query";
import { z } from "zod";
import { ChevronRight, Copy, KeyRound, Plus } from "lucide-react";
import { Modal, utc } from "./Modal";
import { problem, type Session } from "./session";

const client = z.object({
  name: z.string(),
  client_id: z.string(),
  created_at: z.string(),
  scopes: z.array(z.string()),
});
const list = z.object({ clients: z.array(client) });
const issued = client.extend({ client_secret: z.string() });
type Client = z.infer<typeof client>;
export function Profile({ session }: { session: Session }) {
  const { user } = session;
  const connection = session.state((s) => s.connection);
  return (
    <>
      <div className="pageTitle">
        <div>
          <h1>Account</h1>
          <p>Manage your session and access for trading bots.</p>
        </div>
      </div>
      <div className="profileGrid">
        <div className="panel sheet">
          <div className="identity">
            <span>{user.username[0].toUpperCase()}</span>
            <h2>{user.username}</h2>
          </div>
          <dl>
            <div>
              <dt>Participant ID</dt>
              <dd>{user.participant_id}</dd>
            </div>
            <div>
              <dt>Permissions</dt>
              <dd>{user.scopes.join(" · ")}</dd>
            </div>
            <div>
              <dt>Private reports</dt>
              <dd>{connection}</dd>
            </div>
          </dl>
          <p>
            Access renews automatically while this tab is open. Refreshing
            clears the local session.
          </p>
          <button className="outline" onClick={() => void session.logout()}>
            Sign out of this session
          </button>
        </div>
        <Link to="/account/clients" className="panel sheet manage">
          <KeyRound />
          <h2>OAuth clients</h2>
          <p>Create scoped credentials for bots and revoke access.</p>
          <span>
            Manage clients <ChevronRight />
          </span>
        </Link>
      </div>
    </>
  );
}
function CopyValue({ label, value }: { label: string; value: string }) {
  const [message, set] = useState("");
  return (
    <div>
      <small>{label}</small>
      <div className="copy">
        <code>{value}</code>
        <button
          aria-label={"Copy " + label}
          onClick={async () => {
            try {
              await navigator.clipboard.writeText(value);
              set("Copied");
            } catch {
              set("Select and copy manually");
            }
          }}
        >
          <Copy />
        </button>
      </div>
      <span aria-live="polite">{message}</span>
    </div>
  );
}
function ClientDialog({
  session,
  revoke,
  close,
  refresh,
}: {
  session: Session;
  revoke?: Client;
  close: () => void;
  refresh: () => void;
}) {
  const [busy, setBusy] = useState(false),
    [error, setError] = useState("");
  // Only this dialog holds the one-time response. Never put it in a query cache.
  const [secret, setSecret] = useState<z.infer<typeof issued>>();
  return (
    <Modal
      title={
        secret
          ? "Save your credentials"
          : revoke
            ? "Revoke client?"
            : "Create OAuth client"
      }
      busy={busy}
      close={close}
    >
      {secret ? (
        <div className="sheet">
          <p>
            Save the secret for <b>{secret.name}</b> now. You cannot retrieve it
            after closing this window.
          </p>
          <CopyValue label="Client ID" value={secret.client_id} />
          <CopyValue label="Client secret" value={secret.client_secret} />
          <button className="action" onClick={close}>
            I’ve saved the secret
          </button>
        </div>
      ) : (
        <form
          className="sheet"
          onSubmit={async (e) => {
            e.preventDefault();
            if (busy) return;
            const data = new FormData(e.currentTarget);
            const name = String(data.get("name") ?? "").trim(),
              scopes = data.getAll("scope").map(String);
            if (
              !revoke &&
              (!name || new TextEncoder().encode(name).length > 64)
            )
              return setError("Enter a name between 1 and 64 bytes.");
            if (!revoke && !scopes.length)
              return setError("Choose at least one permission.");
            setBusy(true);
            setError("");
            try {
              const response = await session.changeClient(
                revoke ? { client_id: revoke.client_id } : { name, scopes },
              );
              if (revoke) close();
              else setSecret(issued.parse(response));
            } catch (err) {
              setError(
                problem(err) + " Check the active client list before retrying.",
              );
            } finally {
              setBusy(false);
              refresh();
            }
          }}
        >
          {revoke ? (
            <>
              <strong>{revoke.name}</strong>
              <code>{revoke.client_id}</code>
              <p>
                This stops new tokens from being issued. Existing tokens remain
                valid until they expire.
              </p>
            </>
          ) : (
            <>
              <label>
                Client name
                <input
                  autoFocus
                  name="name"
                  required
                  maxLength={64}
                  placeholder="Market maker"
                />
              </label>
              <fieldset>
                <legend>Permissions</legend>
                {session.user.scopes.map((scope) => (
                  <label key={scope} className="scope">
                    <input
                      type="checkbox"
                      name="scope"
                      value={scope}
                      defaultChecked={scope === "read"}
                    />
                    <span>
                      {scope === "trade"
                        ? "Trade · Submit and cancel orders"
                        : scope === "read"
                          ? "Read · View orders and private reports"
                          : scope}
                    </span>
                  </label>
                ))}
              </fieldset>
            </>
          )}
          {error && (
            <p className="sell" role="alert">
              {error}
            </p>
          )}
          <button disabled={busy} className={revoke ? "danger" : "action"}>
            {busy ? "Working…" : revoke ? "Revoke client" : "Create client"}
          </button>
          <button type="button" disabled={busy} onClick={close}>
            Cancel
          </button>
        </form>
      )}
    </Modal>
  );
}
export function Clients({ session }: { session: Session }) {
  const [dialog, set] = useState<Client | "create">();
  const clients = useQuery({
    queryKey: [session.cacheId, "clients"],
    gcTime: 0,
    retry: false,
    queryFn: async () =>
      list.parse(await session.read("/v1/oauth/clients")).clients,
  });
  return (
    <>
      <Link className="back" to="/account">
        ← Account
      </Link>
      <div className="pageTitle">
        <div>
          <h1>OAuth clients</h1>
          <p>
            Active bot credentials for {session.user.username}. Secrets are
            shown once.
          </p>
        </div>
        <button className="action" onClick={() => set("create")}>
          <Plus />
          New client
        </button>
      </div>
      <div className="panel">
        {clients.isError ? (
          <div className="empty">
            {problem(clients.error)}
            <button onClick={() => void clients.refetch()}>Retry</button>
          </div>
        ) : clients.isPending ? (
          <div className="empty">Loading clients…</div>
        ) : !clients.data.length ? (
          <div className="empty">No active clients</div>
        ) : (
          clients.data.map((c) => (
            <div key={c.client_id} className="clientRow">
              <div>
                <h2>{c.name}</h2>
                <code>{c.client_id}</code>
              </div>
              <span>{c.scopes.join(" · ")}</span>
              <time>{utc(c.created_at)}</time>
              <button className="danger" onClick={() => set(c)}>
                Revoke
              </button>
            </div>
          ))
        )}
      </div>
      {dialog && (
        <ClientDialog
          session={session}
          revoke={dialog === "create" ? undefined : dialog}
          close={() => set(undefined)}
          refresh={() => void clients.refetch()}
        />
      )}
    </>
  );
}
