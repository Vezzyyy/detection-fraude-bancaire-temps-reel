# Guide de Soutenance « Live » (10–15 minutes)

Ce déroulé chronologique est conçu pour démontrer la maîtrise de la gestion des données et de l'administration des 4 moteurs NoSQL en direct devant le jury.

---

## Préparation (avant d'entrer en salle — 2 min)

```powershell
# 1. Vérifier que la stack complète est healthy (avec PostgreSQL pour démo comparative)
.\scripts\up.ps1 -Mode bench

# 2. Afficher un snapshot d'état des 4 moteurs + Replica Set MongoDB
.\.venv\Scripts\python.exe demos\monitor_cli.py --once
```

---

## Déroulé minuté (12 min)

### 00:00 – 01:30 | Architecture & État du cluster
- Montrer le schéma de `docs/architecture.md`.
- Exécuter :
  ```powershell
  .\.venv\Scripts\python.exe demos\monitor_cli.py --once
  ```
- Insister sur : **Redpanda** (pas de *dual-write*), **MongoDB en Replica Set 3 nœuds** par défaut, **ports isolés**, limites mémoire explicites.

### 01:30 – 03:30 | Démo 01 — Chaos Engineering & Failover MongoDB `rs0`
```powershell
.\.venv\Scripts\python.exe demos\demo_01_chaos_mongo_failover.py
```
- **Ce que voit le jury** : topologie `PRIMARY + 2 SECONDARY`, arrêt brutal du `PRIMARY` (`docker stop`), ré-élection automatique du nouveau `PRIMARY`, poursuite des écritures en `writeConcern: majority` (**0 perte de données**), redémarrage du nœud et rattrapage `oplog`.

### 03:30 – 05:30 | Démo 02 — Cassandra : Hot Partition, Salt Bucket & `TRACING ON`
```powershell
.\.venv\Scripts\python.exe demos\demo_02_cassandra_cap_and_hot_partition.py --rows 800
```
- **Ce que voit le jury** : 100 % concentré sur 1 partition sans salting vs ~12,5 % par bucket avec `salt_bucket` (0..7), puis trace `TRACING ON` montrant le coordinateur et les lectures memtable/SSTable.
- *Option bonus CAP 3 nœuds* (si RAM libre > 7 Go) :
  ```powershell
  .\scripts\up.ps1 -Mode cluster
  .\.venv\Scripts\python.exe -m benchmarks.bench_05_cassandra_cap --with-node-failure
  ```

### 05:30 – 07:00 | Démo 03 — Redis Internals (Lua, HyperLogLog, `volatile-lru`)
```powershell
.\.venv\Scripts\python.exe demos\demo_03_redis_internals.py
```
- **Ce que voit le jury** : `SET` exact O(N) vs `HyperLogLog` O(1) (~12 Ko avec < 1 % d'erreur), déduplication atomique Lua (`ZCARD=1` après rejeu), et protection des clés `blacklist:*` (TTL `-1`) face à `volatile-lru`.

### 07:00 – 08:30 | Démo 04 — MongoDB : `$jsonSchema` & `explain("executionStats")`
```powershell
.\.venv\Scripts\python.exe demos\demo_04_mongo_explain_and_validation.py
```
- **Ce que voit le jury** : rejet natif d'un document invalide (`risk_score=142`, `status='BOGUS'`), puis comparaison `COLLSCAN` → `IXSCAN` (ESR) → **Index partiel `OPEN`** (documents examinés réduits drastiquement + taille index divisée).

### 08:30 – 10:15 | Démo 05 — Neo4j : Anneau de fraude circulaire & `PROFILE` Cypher
```powershell
.\.venv\Scripts\python.exe demos\demo_05_neo4j_fraud_ring.py
```
- **Ce que voit le jury** : détection d'un anneau `A→B→C→D→A` avec *layering* et d'un réseau de mules, métriques `dbHits` du `PROFILE` Cypher.

### 10:15 – 11:30 | Démo 06 — Résilience Redpanda : Idempotence & DLQ
```powershell
.\.venv\Scripts\python.exe demos\demo_06_dlq_and_idempotence.py
```
- **Ce que voit le jury** : 3 copies du même `tx_id` + 1 JSON corrompu → `ZCARD=1` dans Redis et enveloppe d'audit complète dans la DLQ.

### 11:30 – 12:30 | Preuves quantitatives (Benchmarks vs PostgreSQL)
- Ouvrir `benchmarks/results/summary.md` et les graphiques `benchmarks/results/plots/*.png` (multi-sauts Neo4j vs PostgreSQL, débit Cassandra vs PostgreSQL, vélocité Redis vs Cassandra vs PostgreSQL, qualité de détection).
