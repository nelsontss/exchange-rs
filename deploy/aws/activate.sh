#!/usr/bin/env bash
# Called by the host poller in /opt/exchange after verifying the release.
set -euo pipefail
umask 077
id=$1
if ! docker inspect --format '{{.State.Running}}' exchange-quick 2>/dev/null | grep -qx true; then
  docker run -d --rm --name exchange-quick --network host \
    --log-opt max-size=5m --log-opt max-file=2 \
    cloudflare/cloudflared:latest tunnel --no-autoupdate --edge-ip-version 6 \
    --protocol http2 --url http://127.0.0.1:3000
fi
for i in {1..30}; do
  url=$(docker logs exchange-quick 2>&1 | grep -Eo 'https://[a-z0-9-]+\.trycloudflare\.com' | tail -1 || true)
  [[ -n "$url" ]] && break
  sleep 1
done
if [[ -z "$url" ]]; then
  docker stop exchange-quick
  exit 1
fi
if [[ -f active && $(cat active) == "$id $url" ]]; then
  exit 0
fi
python3 configure.py "$url"
install -d -m 755 .dev/metrics/public
# Regenerate interpolated configuration on the host. Never upload secrets.
stack=(docker compose -p exchange-rs-prod -f compose.prod.yaml -f tuning.yaml -f compose.metrics.yaml -f images.yaml --env-file .env.prod)
"${stack[@]}" up -d --no-build --pull never --wait --wait-timeout 360 exchange-ui
curl -fsS --retry 10 --retry-all-errors --retry-delay 3 --max-time 10 \
  http://127.0.0.1:3000/v1/book/BTC-USD -o /dev/null
python3 configure.py bots
"${stack[@]}" --profile simulator up -d --no-build --pull never --no-deps market-simulator
curl -fsS --retry 10 --retry-all-errors --retry-delay 5 --max-time 10 \
  "$url/v1/book/BTC-USD" -o /dev/null
# Separate lifecycle from the trading services. A failed sample must not
# make the exchange unavailable.
install -m 644 exchange-metrics.service /etc/systemd/system/exchange-metrics.service
systemctl daemon-reload
systemctl enable exchange-metrics.service
systemctl restart exchange-metrics.service
printf '%s %s\n' "$id" "$url" >ready
aws s3 cp ready "$STORE/status" --only-show-errors
mv ready active
