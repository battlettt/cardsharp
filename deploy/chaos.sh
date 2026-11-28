#!/usr/bin/env bash
# Local chaos run: kill scorer replicas six times and the broker once while
# the simulator pushes 300 transactions a second, then prove exactly-once.
set -euo pipefail
cd "$(dirname "$0")/.."
C="docker compose -f deploy/docker-compose.yml"
$C down -v >/dev/null 2>&1 || true
$C up -d --build
echo "warming up for 45s"; sleep 45
for i in 1 2 3 4 5 6; do
  sleep 12
  c="cardsharp-scorer-$(( (i % 2) + 1 ))"
  docker kill -s KILL "$c" >/dev/null && echo "$(date +%T) SIGKILL $c"
  sleep 6
  docker start "$c" >/dev/null
done
docker kill -s KILL cardsharp-redpanda-1 >/dev/null && echo "$(date +%T) SIGKILL redpanda"
sleep 3; docker start cardsharp-redpanda-1 >/dev/null
sleep 25
$C stop simulator
go run ./cmd/audit -wait 3m
