# Exchange UI

A browser trading terminal for [exchange-rs](../../README.md). Watch the order
book move, submit a simulated limit order and follow its execution from the
same screen. The terminal reads the exchange's REST APIs and WebSocket streams.
You can explore public markets without an account.

[Quick start](#quick-start) · [First trade](#first-trade) · [Development](#development) · [Testing](#testing) · [API contract](../../docs/api.md)

## Quick start

From the repository root, start the full stack with Docker Compose v2.
Stop any host-run exchange binaries using the same ports first.

```sh
docker compose --profile app up -d --build
docker compose --profile app ps
```

Open **[localhost:3000](http://localhost:3000)**. The default markets are
[BTC-USD](http://localhost:3000/trade/BTC-USD) and
[ETH-USD](http://localhost:3000/trade/ETH-USD). The simulator supplies order
flow. The trade tape starts empty and fills as new trades arrive.

To stop the stack and keep its volumes, run
`docker compose --profile app down`.

## First trade

1. Open **Markets**, choose a pair and select **Sign in → Create account**.
2. Select a bid or ask to populate the limit price. Enter a quantity and
   review the exact total. Selecting a level never submits an order.
3. Choose a time in force and submit. **Open orders** shows resting orders
   and lets you cancel the remaining quantity.
4. Check **Live reports** for acknowledgements, fills and rejections. Open
   **Orders** for persisted history, filters and individual order details.

| Time in force | Behavior |
| --- | --- |
| GTC | The unfilled quantity rests until filled or cancelled. |
| Post-only | The exchange rejects an order that would take liquidity. |
| IOC | Fill immediately up to the limit price and cancel any remainder. |
| FOK | Fill the entire quantity immediately or cancel it all. |

**If a request times out**, check orders and live reports before submitting
again. The gateway may already have accepted the command. History can lag
the live stream, and the UI never automatically retries an order write.

### Sessions and bot access

Access and refresh tokens stay in memory. Refreshing the page clears your
local session. Use **Sign out** to revoke the refresh token family.

Under **Account → OAuth clients**, select the permissions a bot needs.
Read access is selected by default. Copy the secret before closing the
dialog. Revocation blocks new tokens, while existing tokens expire normally.

## Development

Use Node.js 22.12+ and npm. With the [local services](../../docs/local-dev.md)
running, start Vite from the repository root.

```sh
npm ci --prefix apps/exchange-ui
./scripts/dev.sh ui
```

Open [localhost:5173](http://localhost:5173) for hot reload. The
[Vite proxy](vite.config.ts) and [Nginx configuration](nginx.conf) expose
the same browser paths. For remote development, set the relevant upstream
URL before starting Vite.

| Browser path | Vite variable | Default upstream |
| --- | --- | --- |
| `/v1/book/*`, `/v1/candles/*`, `/v1/ws/market` | `MARKET_DATA_URL` | `http://127.0.0.1:8082` |
| `/v1/auth/*`, `/v1/oauth/clients*` | `IDENTITY_URL` | `http://127.0.0.1:8084` |
| `/gateway/v1/orders*` | `ORDER_GATEWAY_URL` | `http://127.0.0.1:8081` |
| `/v1/orders*`, `/v1/ws/private` | `PRIVATE_DATA_URL` | `http://127.0.0.1:8083` |

Both proxies strip `/gateway` before forwarding submit and cancel requests.
Nginx resolves upstreams by Compose service name.

`MARKET_DATA_SYMBOLS` uses `SYMBOL:TICK:LOT` entries separated by commas.
Compose shares this setting with the gateway and both data services. Rebuild
the UI after changes because Vite embeds the values at build time. Keep
the engine and simulator pair lists aligned.

## How data reaches the screen

- [Public feed](src/feed.ts) subscribes to book and trade events, buffers
  them while fetching a snapshot, then applies newer offsets in sequence.
  A gap triggers a fresh subscription and snapshot.
- [Market arithmetic](src/market.ts) uses scaled integers for money.
  [Charts](src/Chart.tsx) merge recent trades with REST candles. Choose
  **View candle data** for a keyboard-accessible snapshot of exact values.
- [Sessions](src/session.ts) rotate tokens and reconnect the private socket.
  The [order ledger](src/orders.ts) deduplicates reports and reconciles
  live state with REST responses, including fills arriving before the
  submit response.

## Testing

Run these commands from `apps/exchange-ui`.

```sh
npm run format:check
npm test
npm run build
npx playwright install chromium
npm run test:smoke
```

The smoke suite runs the production preview on port 4173 with intercepted
public data. It checks keyboard navigation, narrow layouts and accessibility
with axe. Set `CHROME_CHANNEL=chrome` to use an installed Google Chrome.

**Live tests create accounts and submit simulated orders.** Run them only
against a development exchange with both default pairs and simulator traffic.

```sh
# Local services through Vite
npm run test:browser

# Running Compose stack through Nginx, including cache and routing checks
UI_BASE_URL=http://127.0.0.1:3000 npm run test:browser
```

The `@isolated` tests require a separate disposable stack with an empty BTC-USD
book and no simulator. Set `ISOLATED_UI_URL` to that terminal's origin.
See the [E2E workflow](../../.github/workflows/e2e.yml) for the setup.
