#!/usr/bin/env bash
set -euo pipefail

MONGO_USER="${MONGO_ROOT_USER:-fraud_admin}"
MONGO_PWD="${MONGO_ROOT_PASSWORD:-fraud_mongo_local_pwd_change_me}"
MONGO_RS="${MONGO_RS_NAME:-rs0}"
MONGO_DB="${MONGO_DB:-fraud_detection}"

wait_mongo() {
  local host="$1"
  for i in $(seq 1 45); do
    if mongosh --host "${host}:27017" --quiet --eval "db.adminCommand('ping').ok" >/dev/null 2>&1; then
      echo "[mongo-init] ${host}:27017 prêt."
      return 0
    fi
    sleep 2
  done
  echo "[mongo-init] ERREUR: timeout attente ${host}:27017" >&2
  return 1
}

wait_mongo mongo-1
wait_mongo mongo-2
wait_mongo mongo-3

echo "[mongo-init] Initialisation idempotente du Replica Set '${MONGO_RS}'..."
mongosh --host mongo-1:27017 \
  -u "${MONGO_USER}" -p "${MONGO_PWD}" --authenticationDatabase admin \
  --quiet --eval "
    const rsName = '${MONGO_RS}';
    try {
      const st = rs.status();
      if (st.ok === 1) {
        print('[mongo-init] Replica Set déjà initialisé : ' + st.set);
      }
    } catch (e) {
      if (e.codeName === 'NotYetInitialized' || /no replset config/i.test(e.message)) {
        const res = rs.initiate({
          _id: rsName,
          members: [
            { _id: 0, host: 'mongo-1:27017', priority: 2 },
            { _id: 1, host: 'mongo-2:27017', priority: 1 },
            { _id: 2, host: 'mongo-3:27017', priority: 1 }
          ]
        });
        print('[mongo-init] rs.initiate() => ' + JSON.stringify(res));
      } else {
        throw e;
      }
    }
  "

echo "[mongo-init] Attente de l'élection du PRIMARY..."
for i in $(seq 1 45); do
  IS_PRIMARY=$(mongosh --host mongo-1:27017 \
    -u "${MONGO_USER}" -p "${MONGO_PWD}" --authenticationDatabase admin \
    --quiet --eval "
      try {
        const st = rs.status();
        const p = st.members.find(m => m.stateStr === 'PRIMARY');
        const ready = st.members.filter(m => m.stateStr === 'PRIMARY' || m.stateStr === 'SECONDARY').length;
        print(p && ready === 3 ? 'READY:' + p.name : 'WAITING:' + ready);
      } catch (e) { print('ERR:' + e.message); }
    " 2>/dev/null || echo "WAITING:0")
  if [[ "${IS_PRIMARY}" == READY:* ]]; then
    echo "[mongo-init] Cluster complet ! PRIMARY=${IS_PRIMARY#READY:}"
    break
  fi
  if [ "${i}" -eq 45 ]; then
    echo "[mongo-init] ERREUR: Replica Set non convergé (${IS_PRIMARY})" >&2
    exit 1
  fi
  sleep 2
done

echo "[mongo-init] Application du schéma \$jsonSchema et des index ESR/partiel/TTL..."
mongosh "mongodb://${MONGO_USER}:${MONGO_PWD}@mongo-1:27017,mongo-2:27017,mongo-3:27017/${MONGO_DB}?authSource=admin&replicaSet=${MONGO_RS}" \
  --quiet /init/init_schema.js

echo "[mongo-init] Terminé avec succès."
