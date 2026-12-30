#!/usr/bin/env bash
set -euo pipefail

CASSANDRA_HOST="${CASSANDRA_HOST:-cassandra}"
CASSANDRA_PORT="${CASSANDRA_PORT:-9042}"
CASSANDRA_RF="${CASSANDRA_REPLICATION_FACTOR:-1}"
CASSANDRA_TTL="${CASSANDRA_DEFAULT_TTL_SECONDS:-7776000}"
CASSANDRA_DC="${CASSANDRA_DC:-dc1}"

echo "[cassandra-init] Attente de Cassandra sur ${CASSANDRA_HOST}:${CASSANDRA_PORT}..."
for i in $(seq 1 60); do
  if cqlsh "${CASSANDRA_HOST}" "${CASSANDRA_PORT}" -e "DESCRIBE KEYSPACES;" >/dev/null 2>&1; then
    echo "[cassandra-init] Cassandra prêt."
    break
  fi
  if [ "${i}" -eq 60 ]; then
    echo "[cassandra-init] ERREUR: timeout d'attente Cassandra" >&2
    exit 1
  fi
  sleep 3
done

RENDERED="/tmp/01_schema.cql"
sed -e "s/__RF__/${CASSANDRA_RF}/g" \
    -e "s/__TTL__/${CASSANDRA_TTL}/g" \
    -e "s/__DC__/${CASSANDRA_DC}/g" \
    /init/01_schema.cql.tmpl > "${RENDERED}"

echo "[cassandra-init] Application du schéma (DC=${CASSANDRA_DC}, RF=${CASSANDRA_RF}, TTL=${CASSANDRA_TTL}s)..."
cqlsh "${CASSANDRA_HOST}" "${CASSANDRA_PORT}" -f "${RENDERED}"

# Assurer l'idempotence si le keyspace existait déjà avec un autre RF
cqlsh "${CASSANDRA_HOST}" "${CASSANDRA_PORT}" -e \
  "ALTER KEYSPACE fraud_ks WITH replication = {'class': 'NetworkTopologyStrategy', '${CASSANDRA_DC}': ${CASSANDRA_RF}};"

echo "[cassandra-init] Vérification des tables :"
cqlsh "${CASSANDRA_HOST}" "${CASSANDRA_PORT}" -k fraud_ks -e "DESCRIBE TABLES;"
echo "[cassandra-init] Terminé avec succès."
