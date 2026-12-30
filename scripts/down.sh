#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

if [ "${1:-}" = "--volumes" ] || [ "${1:-}" = "-v" ]; then
  docker compose -f docker-compose.yml -f docker-compose.cassandra-cluster.yml --profile benchmark down -v --remove-orphans
else
  docker compose -f docker-compose.yml -f docker-compose.cassandra-cluster.yml --profile benchmark down --remove-orphans
fi
