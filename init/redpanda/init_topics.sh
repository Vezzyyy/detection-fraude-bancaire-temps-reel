#!/usr/bin/env bash
set -euo pipefail

BROKER="${REDPANDA_BOOTSTRAP_INTERNAL:-redpanda:9092}"
PARTITIONS="${REDPANDA_PARTITIONS:-3}"
RF="${REDPANDA_REPLICATION_FACTOR:-1}"
TOPIC_RAW="${REDPANDA_TOPIC_RAW:-transactions.raw}"
TOPIC_ALERTS="${REDPANDA_TOPIC_ALERTS:-fraud.alerts}"
TOPIC_DLQ="${REDPANDA_TOPIC_DLQ:-transactions.dlq}"

echo "[redpanda-init] Attente du broker ${BROKER}..."
for i in $(seq 1 40); do
  if rpk cluster info --brokers "${BROKER}" >/dev/null 2>&1; then
    echo "[redpanda-init] Redpanda prêt."
    break
  fi
  if [ "${i}" -eq 40 ]; then
    echo "[redpanda-init] ERREUR: timeout d'attente Redpanda" >&2
    exit 1
  fi
  sleep 2
done

create_topic() {
  local name="$1"
  local parts="$2"
  local retention_ms="$3"
  if rpk topic list --brokers "${BROKER}" | awk '{print $1}' | grep -qx "${name}"; then
    echo "[redpanda-init] Topic '${name}' déjà existant (idempotent)."
  else
    echo "[redpanda-init] Création du topic '${name}' (partitions=${parts}, rf=${RF}, retention=${retention_ms}ms)..."
    rpk topic create "${name}" \
      --brokers "${BROKER}" \
      -p "${parts}" \
      -r "${RF}" \
      -c "cleanup.policy=delete" \
      -c "retention.ms=${retention_ms}"
  fi
}

# 24h pour raw, 7j pour alerts, 14j pour DLQ (audit des erreurs)
create_topic "${TOPIC_RAW}"    "${PARTITIONS}" 86400000
create_topic "${TOPIC_ALERTS}" "${PARTITIONS}" 604800000
create_topic "${TOPIC_DLQ}"    1               1209600000

echo "[redpanda-init] Liste finale des topics :"
rpk topic list --brokers "${BROKER}"
echo "[redpanda-init] Terminé avec succès."
