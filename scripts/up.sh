#!/usr/bin/env bash
set -euo pipefail

MODE="${1:-default}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

if [ ! -f .env ]; then
  cp .env.example .env
  echo "[up.sh] .env créé depuis .env.example"
fi

ARGS=(-f docker-compose.yml)
case "${MODE}" in
  default)
    docker compose -f docker-compose.yml -f docker-compose.cassandra-cluster.yml rm -sf cassandra-1 cassandra-2 cassandra-3 2>/dev/null || true
    ;;
  bench)
    docker compose -f docker-compose.yml -f docker-compose.cassandra-cluster.yml rm -sf cassandra-1 cassandra-2 cassandra-3 2>/dev/null || true
    ARGS+=(--profile benchmark)
    ;;
  cluster)
    docker compose -f docker-compose.yml rm -sf cassandra cassandra-init 2>/dev/null || true
    ARGS+=(-f docker-compose.cassandra-cluster.yml --profile benchmark)
    ;;
  minimal)
    ARGS+=(-f docker-compose.minimal.yml)
    ;;
  *)
    echo "Usage: $0 [default|bench|cluster|minimal]" >&2
    exit 1
    ;;
esac

echo "[up.sh] docker compose ${ARGS[*]} up -d --wait"
docker compose "${ARGS[@]}" up -d --wait --remove-orphans
docker compose "${ARGS[@]}" ps -a
