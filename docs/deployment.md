# Production deployment on a single free VM

`compose.prod.yaml` runs the whole exchange on one small host (for example an
Oracle Cloud Always Free Ampere A1 VM) and uses the persistent engine volume for
checkpoints. It is intended for demos and low-traffic public instances, not
high availability.

Unlike [`compose.yaml`](../compose.yaml) (local development), it:

- keeps Kafka, PostgreSQL, gRPC, REST and WebSocket app ports internal to the
  Compose network; only the UI Nginx is bound to loopback
- requires explicit secrets and a public HTTPS origin (`EXCHANGE_PUBLIC_URL`)
- stores checkpoints on disk by default, with optional external R2 storage
- omits Kafka UI and `IDENTITY_SEED_CLIENTS`
- makes the simulator opt-in (`--profile simulator`)
- provides Caddy (`--profile caddy`) or Cloudflare Tunnel (`--profile tunnel`)
  ingress instead of exposing backend ports

For AWS, follow the [CloudShell and Actions setup](../deploy/aws/README.md).
For measured resource use with three synthetic bots, see the [local ARM64 sizing test](t4g-small-benchmark.md).

## Recommended free layout

| Resource | Free option | Notes |
| --- | --- | --- |
| VM for all apps + Kafka + PostgreSQL | Oracle Cloud Always Free Ampere A1: 2 OCPU / 12 GB RAM, 200 GB block storage, 10 TB egress/month | Home region only; ARM capacity can be scarce; idle instances may be reclaimed. Keep backups. |
| Checkpoints | Local volume, or Cloudflare R2 free: 10 GB storage, 1M Class A and 10M Class B ops/month, free egress | S3-compatible; bucket `exchange-checkpoints`, prefix `engine-pod/` |
| Ingress / TLS | Cloudflare Tunnel free, or Caddy + Let's Encrypt on the VM public IP | Only expose one ingress; never publish Kafka/PostgreSQL/gRPC/REST directly |
| Images / CI | Build on the VM, or GitHub Actions + GHCR (public repo) | The VM is ARM64; build natively or use `docker buildx --platform linux/arm64` |
| Domain | Optional; `*.sslip.io`/`*.nip.io` with Caddy works without buying one | A Cloudflare-managed domain is needed for a named tunnel |

Managed Kafka free tiers are not usable as-is: the Rust clients currently
connect with plaintext Kafka only (no SASL/TLS environment options), and the
free managed offerings either require auth, cap partitions, or are retiring.
Self-host single-node Kafka on the VM.

## 1. Prepare the VM

1. Create an Ubuntu ARM64 VM in your Oracle Always Free home region with about
   2 OCPU, 12 GB RAM and a 100–200 GB boot volume.
2. Install Docker Engine and the Docker Compose plugin.
3. Add swap (for example 4 GB) if you plan to build the Rust release images on
   the VM; the release build is CPU/RAM heavy on 2 cores. Alternatively build
   images elsewhere and pull them.
4. Restrict inbound traffic in the Oracle VCN security list:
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
3. Open ports 80/443 in the VCN security list and start with `--profile caddy`.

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

Bot traffic does not guarantee protection from Oracle idle reclamation. If you enable the simulator profile
without configuring the clients, it fails fast at startup.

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
- **VM disk**: use Oracle's included volume backups for the boot/block volume.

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
  (traffic stays inside the Compose network). Oracle may reclaim idle Always
  Free VMs and free-tier terms can change; keep off-box backups.

## 9. Continuous deployment with GitHub Actions

The deploy target is the Oracle VM.
GitHub Actions can SSH to the VM and run the same Compose deployment. The
workflow lives in [`.github/workflows/deploy.yml`](../.github/workflows/deploy.yml)
and runs:

- automatically after successful main CI when Actions variable `SSH_AUTO_DEPLOY` is `true`
- manually from **Actions → deploy → Run workflow**

It connects over SSH, checks out the triggering revision if still at the tip of main,
runs `docker compose -f compose.prod.yaml --env-file .env.prod ... up -d --build --remove-orphans`,
waits for health checks and requests the first order book through Nginx. Images are built on the VM (ARM native), so no
registry, QEMU or ARM runner is needed.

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
| `DEPLOY_USER` | yes | SSH user (for example `ubuntu` or `opc`) |
| `DEPLOY_SSH_KEY` | yes | Private key matching the VM `authorized_keys` entry |
| `DEPLOY_KNOWN_HOSTS` | yes | SSH known_hosts entry verified against the VM console host key fingerprint |
| `DEPLOY_PORT` | no | SSH port (default `22`) |
| `DEPLOY_PATH` | no | VM checkout path (default `$HOME/exchange-rs`) |
| `DEPLOY_PROFILES` | no | Ingress profile(s), e.g. `caddy` or `tunnel`; leave unset if none |

The VM checkout must be able to `git fetch` without interactive credentials
(public repository over HTTPS, or a read-only deploy key for a private repo).
The GitHub-hosted runner needs network access to the VM's SSH port; if the VCN
security list restricts SSH to your own IP, allow GitHub Actions runner
addresses or run a self-hosted runner on the VM instead.

### Faster image-based CD (optional upgrade)

If rebuilding on the 2-core VM becomes too slow, switch to building
`linux/arm64` images in GitHub Actions (native ARM runner for public repos, or
`docker buildx --platform linux/arm64`) and pushing them to GHCR, then have the
deploy job run `docker compose pull` and `up -d --no-build` on the VM. That
requires adding `image:` names to `compose.prod.yaml` and a GHCR login on the
VM. The SSH workflow above remains the simplest zero-extra-service option.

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
