# Deploying exchange-rs

The public demo runs on AWS. Both deployment options use
[`compose.prod.yaml`](../compose.prod.yaml) to run the exchange, Kafka and
PostgreSQL on one host. For a workstation, see [local development](local-dev.md).

## AWS demo

For an existing installation, run **Actions → AWS exchange → Run workflow**
on `main`. The workflow also runs after successful CI on pushes to `main`.
Open the terminal link in the successful run summary. The Cloudflare Quick
Tunnel URL can change after a restart.

### GitHub Pages showcase

Share [the showcase](https://nelsontss.github.io/exchange-rs/) as the stable
portfolio link. Select GitHub Actions as the Pages source. The owner-only
[showcase workflow](../.github/workflows/showcase.yml) reads the verified
tunnel address from the private S3 status object with a read-only session.
It publishes only `showcase/` with a generated `live.json` after successful
AWS releases. A scheduled check every 15 minutes picks up tunnel changes
after restarts and skips unchanged deployments. Scheduled runs can be delayed.
Run **Exchange showcase** manually on main to refresh immediately.

The visible page checks the public BTC-USD book every 30 seconds. A failed
check disables launch but leaves the preview and documentation available.
This checks market data availability only. If the Pages hostname changes,
update the workflow, links, smoke test and Nginx CORS origin together.

The AWS bundle enables `compose.metrics.yaml` and installs
`exchange-metrics.service` on the host. It samples Docker stats and
[anonymous service counters](local-dev.md#interactive-architecture-preview)
independently of page traffic. The page polls `/showcase/metrics.json`
over HTTPS every ten seconds. Anyone can read this endpoint without a login.
CORS permits the Pages origin and does not authenticate clients. Nginx
mounts the output directory read-only. Keep Docker access on the host.
The `disk` field reports the root filesystem’s total, used and available MiB
and percent used. This capacity is shared by Docker, Kafka, PostgreSQL and
release staging. The ARM64 build logs the staging bytes needed for each release
before accounting for newly loaded image layers. Individual service disk
counters measure cumulative I/O, not available space. Keep the public data
limited to aggregate measurements, fixed service names and a timestamp. The WAL and checkpoints share
engine resources in this deployment.

### First deployment

1. Review the [AWS setup and costs](../deploy/aws/README.md). In AWS CloudShell,
   run `bash deploy/aws/setup.sh` from the repository root. This creates the
   `exchange-demo` stack in `us-east-1` with a T4g.small instance, an encrypted
   18 GiB gp3 root volume, a private S3 bucket and IAM roles.
2. Set repository Actions variables `AWS_EXCHANGE_ROLE` and
   `AWS_EXCHANGE_BUCKET` to the stack's `Role` and `Bucket` outputs.
   With both variables absent, a manual run only validates the build.
3. Run [AWS exchange](../.github/workflows/aws.yml) on `main`. Jobs are
   restricted to the repository owner. The release role trusts the immutable
   GitHub owner and repository IDs in [setup.sh](../deploy/aws/setup.sh).
   Forks need to configure their own IDs and workflow guards.
4. To configure [monthly alerts and automatic shutdown](../deploy/aws/README.md#monthly-aws-budget),
   run `bash deploy/aws/budget.sh` in CloudShell. The stop threshold is USD 2
   of account-wide monthly spending. Billing updates can lag and storage charges
   continue while stopped.

### How releases work

GitHub Actions builds ARM64 images and authenticates with OIDC to publish the
bundle to S3. The host checks for releases every minute, verifies the bundle
checksum and starts Compose. It provisions the simulator's OAuth clients and
checks the public BTC-USD order book. The VM uses outbound IPv6 and a tunnel
for public HTTPS, with no inbound ports or SSH key.

S3 holds release files. PostgreSQL, Kafka, the engine WAL and checkpoints live
on the instance disk. They survive reboots and deployments, but terminating the
instance deletes that disk. Arrange backups before storing important data.
See the [local ARM64 sizing test](t4g-small-benchmark.md) for measured resource
usage and the [AWS guide](../deploy/aws/README.md) for retrieving the current
URL and tearing down the stack.

## Self-hosted Docker Compose

The remaining sections cover a Linux VM you manage directly. Choose Caddy or
a named Cloudflare Tunnel for HTTPS. Nginx binds to loopback. Keep the
databases, Kafka, gRPC and backend HTTP ports inside the Compose network.

## 1. Prepare the VM

1. Choose a Linux VM with persistent storage. Allow extra memory and disk
   space if you build Rust images on the VM.
2. Connect over SSH and check available resources.

   ```sh
   uname -m
   free -h
   df -h
   ```

3. Install Docker Engine and the Docker Compose plugin.
4. Add swap (for example 4 GB) if you plan to build the Rust release images on
   the VM; the release build is CPU/RAM heavy on 2 cores. Alternatively build
   images elsewhere and pull them.
5. Restrict inbound traffic in your cloud firewall / security group:
   - SSH (22) from your own IP only.
   - With Cloudflare Tunnel: no public HTTP/HTTPS ports are needed.
   - With Caddy: allow 80/tcp and 443/tcp (and 443/udp for HTTP/3).
   - Never open 9092, 55432, 50051 or 8081–8084.

## 2. Choose checkpoint storage

For a new demo, keep the example file URL. The named volume survives Compose
recreates and VM reboots. Losing the volume also loses local checkpoints.
Back up the VM disk and never use `down -v` on this deployment. Keep existing
R2 deployments pointed at their original bucket and prefix.

For optional external checkpoints, complete these steps after preparing the
environment file in section 3. Monitor usage to avoid overage charges.

1. Create a bucket, for example `exchange-checkpoints`.
2. Create an R2 API token with **Object Read & Write** for that bucket.
3. Note the S3 endpoint `https://<ACCOUNT_ID>.r2.cloudflarestorage.com`, the
   access key ID and the secret access key.
4. Set in `.env.prod`:

   ```dotenv
   ENGINE_POD_CHECKPOINT_URL=s3://exchange-checkpoints/engine-pod
   R2_ENDPOINT_URL=https://<ACCOUNT_ID>.r2.cloudflarestorage.com
   R2_ACCESS_KEY_ID=...
   R2_SECRET_ACCESS_KEY=...
   R2_REGION=auto
   ```

`engine-pod` passes these to `object_store` as `AWS_*` variables. Do not set
`AWS_ALLOW_HTTP`; R2 is HTTPS-only.

## 3. Configure the environment

```sh
cp .env.prod.example .env.prod
chmod 600 .env.prod
```

Fill in every placeholder:

- **`EXCHANGE_PUBLIC_URL`**: public HTTPS origin with no trailing slash. It is
  used as the JWT `iss` by identity, order-gateway and private-market-data. All
  three must agree.
- **`IDENTITY_SIGNING_KEY`**: base64url-encoded 32-byte Ed25519 seed:

  ```sh
  openssl rand -base64 32 | tr '+/' '-_' | tr -d '='
  ```

  Keep it secret and stable. Losing it invalidates existing tokens.
- **`POSTGRES_PASSWORD`**: use letters/digits only (it is embedded in the
  service `DATABASE_URL`).
- **`MARKET_DATA_SYMBOLS`** (`SYMBOL:TICK:LOT`) and **`ENGINE_POD_SYMBOLS`**
  (symbol names only): keep them in sync with `MARKET_SIM_MARKETS` when adding
  pairs. The UI embeds the symbol list at build time; rebuild after changing it.
- Keep `IDENTITY_SEED_CLIENTS` unset. It is dev/E2E-only.

Validate the rendered configuration before starting:

```sh
docker compose -f compose.prod.yaml --env-file .env.prod config >/dev/null
```

## 4. Choose ingress

Only enable one of the two ingress profiles. The UI Nginx container already
proxies REST and WebSocket routes on one origin.

### Option A: Cloudflare Tunnel (recommended; no open inbound ports)

1. In the Cloudflare dashboard, create a tunnel and add a public hostname
   routed to `http://exchange-ui:80`.
2. Put the tunnel token in `CLOUDFLARE_TUNNEL_TOKEN` and set
   `EXCHANGE_PUBLIC_URL=https://<your-hostname>`.
3. Start with `--profile tunnel`.

### Option B: Caddy on the VM public IP

1. Point a hostname at the VM. With no domain, use an sslip.io name such as
   `exchange.203.0.113.10.sslip.io` (or the dash form) and verify it resolves.
2. Set `EXCHANGE_HOSTNAME` and `EXCHANGE_PUBLIC_URL=https://<hostname>`.
3. Open ports 80/443 in your cloud firewall / security group and start with
   `--profile caddy`.

Caddy obtains and renews certificates automatically and proxies HTTP and
WebSocket upgrades to `exchange-ui:80`.

## 5. Start the stack

```sh
COMPOSE="docker compose -f compose.prod.yaml --env-file .env.prod"

# Core stack, with Caddy:
$COMPOSE --profile caddy up -d --build

# Or with Cloudflare Tunnel:
$COMPOSE --profile tunnel up -d --build
```

The core services are `kafka`, `kafka-init`, `postgres`, `identity`,
`engine-pod`, `order-gateway`, `market-data`, `private-market-data` and
`exchange-ui`. The UI is also bound to `127.0.0.1:3000` for debugging over SSH
(`ssh -L 3000:127.0.0.1:3000 <vm>`), but the ingress profile is the public
entrypoint.

Check status and logs:

```sh
$COMPOSE ps
$COMPOSE logs -f identity engine-pod order-gateway market-data private-market-data exchange-ui
```

Then open `EXCHANGE_PUBLIC_URL`, register an account, and verify JWKS is served
at `<EXCHANGE_PUBLIC_URL>/.well-known/jwks.json`.

## 6. Optional simulator

The simulator is opt-in. It generates demo order flow through the real OAuth
and gateway APIs, so it needs OAuth clients; do not re-enable
`IDENTITY_SEED_CLIENTS` in production.

1. Register a user in the UI and create three OAuth clients under
   `/account/clients` with `read` and `trade` scopes: two for spread bots and
   one for flow.
2. Copy each one-time `client_id:client_secret` into `.env.prod`:

   ```dotenv
   MARKET_SIM_FEED_MODE=synthetic
   MARKET_SIM_BINANCE_CLIENT=off
   MARKET_SIM_COINBASE_CLIENT=off
   MARKET_SIM_SPREAD_CLIENTS=<id>:<secret>,<id2>:<secret2>
   MARKET_SIM_FLOW_CLIENTS=<id>:<secret>
   ```

   `synthetic` avoids Binance/Coinbase geo-blocks on cloud IPs and only needs
   the spread and flow clients. For `hybrid`/`external`, also provide venue
   client credentials.
3. Start it:

   ```sh
   $COMPOSE --profile simulator up -d
   ```

If you enable the simulator profile without configuring the clients, it fails
fast at startup.

## 7. Backups

- **PostgreSQL** (identity users/sessions, public trade history, private order
  history): run [`scripts/backup-prod.sh`](../scripts/backup-prod.sh), which
  dumps via `docker compose exec postgres pg_dump`, gzips locally and uploads
  to `BACKUP_S3_URL` when the `aws` CLI is installed. Schedule it with cron, for
  example daily:

  ```cron
  15 3 * * * /path/to/exchange-rs/scripts/backup-prod.sh >> /var/log/exchange-backup.log 2>&1
  ```

  Add an R2 lifecycle rule to expire old `backups/` objects.
- **Engine checkpoints** share the engine volume unless you configure R2. WAL/Kafka stay on the VM disk, so
  keep Kafka retention long enough (`KAFKA_RETENTION_HOURS`, default 168) to
  cover the interval between checkpoints and the tail needed for node-loss
  recovery.
- **VM disk**: take regular cloud volume backups or snapshots of the boot volume.

## 8. Operations

- **Upgrades:** `git pull` then rebuild and restart:

  ```sh
  $COMPOSE --profile caddy up -d --build
  ```

  (or `--profile tunnel`). Rebuild `exchange-ui` whenever symbols change.
- **Disk usage:** watch `docker system df`, Kafka/WAL volume usage and the
  Postgres data volume. Docker logs are capped at 3 × 10 MB per service. Prune
  unused images occasionally with `docker image prune -f`.
- **Recovery:** removing the `engine-pod-data` volume while keeping the R2
  checkpoint and Kafka topic triggers node-loss fallback recovery. Do not run
  multiple `engine-pod` replicas for the same symbols.
- **Limits:** single-node Kafka and PostgreSQL, no HA, no internal TLS/SASL
  (traffic stays inside the Compose network). Keep off-box backups.

## 9. Optional SSH deployment with GitHub Actions

GitHub Actions can SSH to the VM and run the same Compose deployment. The
workflow lives in [`.github/workflows/deploy.yml`](../.github/workflows/deploy.yml)
and runs:

- automatically after successful main CI when Actions variable `SSH_AUTO_DEPLOY` is `true`
- manually from **Actions → deploy → Run workflow**

It connects over SSH, checks out the triggering revision if still at the tip of main,
runs `docker compose -f compose.prod.yaml --env-file .env.prod ... up -d --build --remove-orphans`,
waits for health checks and requests the first order book through Nginx. The VM builds the images locally.

### VM preparation

1. Clone the repository on the VM at a stable path (for example
   `~/exchange-rs`).
2. Create `.env.prod` there. Start with `caddy`, provision OAuth clients as described
   above, then set `DEPLOY_PROFILES` to `caddy simulator` and deploy again.
3. Create a dedicated SSH key for deployments, add the public key to the VM
   user's `~/.ssh/authorized_keys`, and use key-only SSH (disable password
   authentication).
4. Capture the host keys for verification:

   ```sh
   ssh-keyscan -p 22 -H <vm-ip-or-hostname>
   ```

### Repository secrets

Add these under **Settings → Secrets and variables → Actions**:

| Secret | Required | Purpose |
| --- | --- | --- |
| `DEPLOY_HOST` | yes | VM IP or hostname |
| `DEPLOY_USER` | yes | SSH user (for example `ubuntu`) |
| `DEPLOY_SSH_KEY` | yes | Private key matching the VM `authorized_keys` entry |
| `DEPLOY_KNOWN_HOSTS` | yes | SSH known_hosts entry verified against the VM console host key fingerprint |
| `DEPLOY_PORT` | no | SSH port (default `22`) |
| `DEPLOY_PATH` | no | VM checkout path (default `$HOME/exchange-rs`) |
| `DEPLOY_PROFILES` | no | Ingress profile(s), e.g. `caddy` or `tunnel`; leave unset if none |

The VM checkout must be able to `git fetch` without interactive credentials
(public repository over HTTPS, or a read-only deploy key for a private repo).
The GitHub-hosted runner needs network access to the VM's SSH port; if your
cloud firewall / security group restricts SSH to your own IP, allow GitHub
Actions runner addresses or run a self-hosted runner on the VM instead.

## Troubleshooting

- **Compose fails with `required variable ... is missing`:** `.env.prod` is
  incomplete; see `.env.prod.example`.
- **Identity tokens rejected by gateway/private-data:** `EXCHANGE_PUBLIC_URL`
  must exactly match the issuer used when tokens were issued (scheme + host, no
  trailing slash).
- **UI shows API errors through the tunnel:** the tunnel public hostname must
  route to `http://exchange-ui:80`, not directly to individual services.
- **Engine pod cannot write checkpoints:** check `R2_ENDPOINT_URL`, the bucket
  name in `ENGINE_POD_CHECKPOINT_URL`, and that the R2 token has Object Read &
  Write for that bucket.
- **Simulator exits at startup:** create the OAuth clients and set
  `MARKET_SIM_SPREAD_CLIENTS`/`MARKET_SIM_FLOW_CLIENTS`; see section 6.
