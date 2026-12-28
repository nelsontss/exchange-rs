#!/usr/bin/env bash
# Run on a native ARM64 runner. Ship all images, including infrastructure,
# because the instance has no IPv4 route to container registries.
set -euo pipefail
cd "$(dirname "$0")/../.."
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
cp compose.prod.yaml deploy/aws/{configure.py,activate.sh} "$out"
install -D -m 644 scripts/showcase_metrics.py "$out/scripts/showcase_metrics.py"
cp deploy/aws/exchange-metrics.service "$out"
# GitHub Pages serves the HTML in production. Mount only the metrics file directory.
sed '/^      - \.\/showcase:/d' compose.metrics.yaml >"$out/compose.metrics.yaml"
cp .env.prod.example "$out/env.example"
cp deploy/aws/compose.yaml "$out/tuning.yaml"
stack=(docker compose -p exchange-aws --profile simulator --env-file .env.prod.example -f compose.prod.yaml -f deploy/aws/compose.yaml -f "$out/compose.metrics.yaml")
"${stack[@]}" build
printf 'services:\n' >"$out/images.yaml"
images=(postgres:17-alpine apache/kafka:3.9.0 cloudflare/cloudflared:latest)
for image in "${images[@]}"; do docker pull "$image"; done
for service in engine-pod identity market-data private-market-data order-gateway exchange-ui market-simulator; do
  images+=("exchange-aws-$service:latest")
  printf '  %s:\n    image: exchange-aws-%s:latest\n    build: !reset null\n' "$service" "$service" >>"$out/images.yaml"
done
"${stack[@]}" -f "$out/images.yaml" config --quiet
docker image save -o "$out/images.tar" "${images[@]}"
plugin=$(docker info --format '{{range .ClientInfo.Plugins}}{{if eq .Name "compose"}}{{.Path}}{{end}}{{end}}')
cp -L "$plugin" "$out/compose"
file "$out/compose" | grep -qi 'ELF.*aarch64'
tar -C "$out" -czf bundle.tgz .
# Both copies coexist on the VM until docker load finishes.
echo "Release staging bytes (archive + extracted files): $(($(stat -c %s bundle.tgz) + $(du -sb "$out" | cut -f1)))"
