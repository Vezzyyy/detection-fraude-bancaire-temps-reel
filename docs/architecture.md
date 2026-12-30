# Architecture Globale — Détection de Fraude Bancaire en Temps Réel

## 1. Vue d'ensemble (Persistance Polyglotte + Event-Driven)

Le système repose sur une architecture **événementielle asynchrone** découplée autour de **Redpanda** (broker compatible API Kafka, écrit en C++ / Seastar, sans ZooKeeper, faible empreinte mémoire). Chaque transaction financière est publiée une seule fois dans le topic `transactions.raw`, puis consommée indépendamment par des *consumer groups* spécialisés alimentant **4 moteurs NoSQL complémentaires** (plus **PostgreSQL 17** uniquement comme base témoin pour les benchmarks).

```text
[Générateur synthétique Python (déterministe, seed=42)]
            │  (95–97 % légitime Zipf + 5 scénarios de fraude)
            ▼
   [Redpanda : topic transactions.raw (3 partitions, clé=account_id)]
            │
            ├──▶ Consumer Cassandra   (batch async)  → Historique immuable + salting anti-hot-partition
            ├──▶ Consumer Redis       (Lua atomique) → Vélocité ZSET, HLL, HASH état, dédup, blacklists
            ├──▶ Consumer Neo4j       (MERGE batch)  → Graphe d'entités (comptes, devices, IPs, commerçants)
            ├──▶ Consumer PostgreSQL  (optionnel)    → Témoin 3NF pour benchmarks SQL vs NoSQL
            └──▶ Moteur de scoring    (Python)       → Lit Redis + Neo4j → risk_score [0..100] + règles explicables
                       │
                       ▼ (si score >= 50)
   [Redpanda : topic fraud.alerts (3 partitions)]
                       │
                       ▼
   [Consumer MongoDB (RS rs0, 3 nœuds, w=majority)] → Dossiers d'alertes, KYC client, audit logs

   [Redpanda : topic transactions.dlq (1 partition)] ← JSON corrompus / échecs après retries
```

## 2. Justification stricte de la persistance polyglotte

Aucun moteur n'est ajouté « pour faire joli » : chacun résout une classe de requêtes où les autres atteignent leurs limites structurelles.

| Moteur | Famille NoSQL | Problème métier résolu | Pourquoi lui ? |
| :--- | :--- | :--- | :--- |
| **Apache Cassandra 5.0** | Orientée colonnes (*Wide-Column*) | Journal immuable *append-only* à très haut débit, requêtes par compte/mois et par commerçant | Architecture LSM-Tree (CommitLog + Memtable + SSTables), partitionnement distribué, `TWCS`, TTL natif, tolérance pannes (AP/tunable) |
| **Redis 8** | Clé-Valeur en mémoire | Contrôles sub-milliseconde : vélocité glissante, voyage impossible, blacklists, dédoublonnage | Exécution mono-threadée + scripts **Lua atomiques**, structures `ZSET`, `HyperLogLog`, `HASH`, `SET`, éviction `volatile-lru` |
| **Neo4j 5.26** | Orientée graphe | Anneaux de transferts circulaires (3–5 sauts), réseaux de mules (device/IP partagés), contagion par proximité | *Index-free adjacency* : coût de traversée proportionnel aux arêtes locales visitées et non à la taille globale des tables |
| **MongoDB 8.0** | Orientée document | Dossiers d'alertes hétérogènes, référentiel KYC riche, journal d'audit des analystes | Documents BSON flexibles, validation `$jsonSchema`, indexation ESR/partielle/TTL, haute disponibilité via **Replica Set 3 nœuds** |
| **PostgreSQL 17** | Relationnel (témoin) | Référence comparative objective (`benchmarks/`) | Normalisation 3NF, intégrité ACID stricte, CTE récursives, index B-Tree |

## 3. Découplage événementiel, idempotence et résilience

### Pourquoi Redpanda au lieu d'écritures synchrones multi-bases (*dual-write*) ?
Écrire en séquence synchrone dans Cassandra, Redis, Neo4j et MongoDB depuis un seul service crée le problème classique du **dual-write** : si la 3e base tombe en panne ou timeout, les deux premières ont déjà validé la transaction, provoquant une divergence irréversible entre moteurs.

Avec **Redpanda** :
1. **Commit journalisé unique** : le producteur publie avec `acks=all` et `enable.idempotence=true`.
2. **Clé de partitionnement `account_id`** : garantit l'ordre *event-time/arrivée* pour toutes les transactions d'un même compte au sein d'une partition.
3. **Isolation des pannes** : si Neo4j ralentit ou redémarre, Cassandra et Redis continuent d'ingérer normalement ; le *consumer group* `neo4j-graph-writer` rattrape son *lag* au retour du service.
4. **Sémantique *at-least-once* + consommateurs idempotents** :
   - **Redis** : clé `dedup:{tx_id}` via `SET ... NX EX <ttl>` dans le script Lua atomique (0 double-comptage de vélocité).
   - **Cassandra** : `INSERT` idempotent par clé primaire déterministe (`tx_id` dans la PK).
   - **Neo4j** : `MERGE` sur `:ProcessedTx {tx_id}`, relations `TRANSFERRED`/`PAID_AT` dédupliquées sur `tx_id`, compteurs `count` incrémentés uniquement lorsque `seen.is_new = true`.
   - **MongoDB** : index unique `ux_alert_tx_id` sur `tx_id` + `$setOnInsert`.
5. **Dead-Letter Queue (`transactions.dlq`)** :
   - Erreurs structurelles non récupérables (`JSONDecodeError`, `ValidationError` Pydantic) → routage **immédiat** (`retries=0`) avec enveloppe d'audit (`partition`, `offset`, `error_type`, `raw_payload`).
   - Erreurs transitoires → `retry_with_backoff` exponentiel (3 tentatives), puis isolation unitaire et routage DLQ.
   - Commit manuel des offsets Redpanda uniquement après succès DB **ou** publication DLQ confirmée.

## 4. Cohérence, théorème CAP et propagation

- **Cohérence inter-moteurs : cohérence éventuelle (*eventual consistency*)**. Un délai bref (*ingestion lag*) existe entre la publication dans `transactions.raw` et la visibilité dans chaque base.
- **Synchronisation douce du scoring** : le moteur de scoring lit un snapshot point-in-time `tx:feat:{tx_id}` écrit par `redis-velocity-writer` (évite les *race conditions* et relectures erronées d'un `vel:{account_id}` déjà avancé) et vérifie la présence de `:ProcessedTx {tx_id}` dans Neo4j avant d'exécuter les requêtes de graphe.
- **MongoDB Replica Set (`rs0`)** : orienté **CP** lors d'une partition réseau (une majorité de 2/3 est requise pour élire un `PRIMARY` et accepter les écritures avec `writeConcern: "majority"`).
- **Apache Cassandra** : orienté **AP** par défaut, mais **configurable par requête** (*tunable consistency* : `ONE`, `LOCAL_QUORUM`, `QUORUM`, `ALL`) :
  - `R + W > RF` garantit une cohérence forte en lecture/écriture (ex. `RF=3`, `W=LOCAL_QUORUM (2)`, `R=LOCAL_QUORUM (2)` ⇒ `2 + 2 = 4 > 3`).

## 5. Cycle de vie des données (Hot / Warm / Cold)

| Tier | Fenêtre temporelle | Stockage | Politique d'expiration / compaction |
| :--- | :--- | :--- | :--- |
| **Hot** | Secondes → 24 h | **Redis 8** (RAM) + **Neo4j** (page cache) | `vel:*` (TTL 15 min), `tx:feat:*` (TTL 5 min), `dedup:*` & `hll:*` (TTL 24 h), `acct:state:*` (TTL 7 j). Éviction `volatile-lru` protégeant les `blacklist:*` sans TTL. |
| **Warm** | 1 jour → 90 jours | **Cassandra 5.0** (`fraud_ks`) + **MongoDB `rs0`** (`fraud_alerts`, `customers`) | `default_time_to_live = 7776000` (90 j) + `TimeWindowCompactionStrategy` (`1 DAY`) permettant la suppression d'anciennes SSTables entières sans *tombstones* massifs. Logs techniques `analyst_audit_logs` purgés par index TTL (`expireAfterSeconds: 0`). |
| **Cold** | > 90 jours (cible prod) | Archivage objet **S3 / MinIO** en format **Apache Parquet** (hors scope local) | Export périodique par bucket `(year_month)` pour conformité réglementaire (5 à 10 ans bancaire), ré-interrogeable via DuckDB / Trino / Spark. |
