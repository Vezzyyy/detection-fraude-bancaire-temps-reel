# Modélisation Orientée Requêtes (Query-Driven Data Modeling)

Contrairement au modèle relationnel 3NF qui modélise d'abord les **entités** puis compte sur les jointures (`JOIN`) pour répondre aux requêtes, la modélisation NoSQL part des **requêtes métier** (en volume et latence cible) pour concevoir des schémas sur mesure.

---

## 1. Apache Cassandra 5.0 (Wide-Column)

### Tables et clés de partition / clustering

| Table | Clé primaire | Requête servie | Justification |
| :--- | :--- | :--- | :--- |
| `transactions_by_account_month` | `((account_id, year_month), tx_ts, tx_id)` `CLUSTERING ORDER BY (tx_ts DESC, tx_id ASC)` | *« Les N dernières transactions du compte X sur le mois YYYY-MM »* | Le **time-bucketing** (`year_month`) borne chaque partition et empêche les *unbounded partitions* (> 100 Mo). Le tri `DESC` sur `tx_ts` évite tout tri côté coordinateur. |
| `transactions_by_merchant_bucket` | `((merchant_id, year_month, salt_bucket), tx_ts, tx_id)` | *« Transactions de l'hyper-commerçant M sur YYYY-MM »* | Résout le problème des **hot partitions** (loi de Zipf) : `salt_bucket = blake2b(tx_id) % 8` répartit la charge sur 8 partitions distinctes (au prix d'un *scatter-gather* parallèle à la lecture). |
| `transactions_by_merchant_unbucketed` | `((merchant_id, year_month), tx_ts, tx_id)` | Contre-exemple pédagogique (`demo_02`) | Démontre expérimentalement la concentration à 100 % sur une seule partition. |
| `transactions_by_id` | `(tx_id)` | *« Audit ponctuel / réconciliation d'une transaction »* | Lecture O(1) en un seul saut sur le token ring Murmur3. |

### Compaction `TWCS` vs `STCS` et TTL
- Les transactions financières sont **immuables (*append-only*)** et toutes les lignes partagent un **TTL identique de 90 jours** (`7776000 s`).
- Avec `SizeTieredCompactionStrategy` (`STCS`), des SSTables d'âges différents sont fusionnées ensemble : une donnée expirée reste bloquée dans une grosse SSTable avec des données récentes, consommant inutilement du disque et de l'I/O.
- Avec `TimeWindowCompactionStrategy` (`TWCS`, fenêtre `1 DAY`), chaque fenêtre temporelle regroupe ses propres SSTables. Dès que la fenêtre dépasse le TTL, Cassandra supprime les **fichiers SSTables entiers** quasi gratuitement.

### Distribution, Cohérence Accordable & `TRACING ON`
- Profil par défaut : 1 nœud (`RF=1`, `mem_limit: 1536m`, `MAX_HEAP_SIZE=512M`, `HEAP_NEWSIZE=128M`).
- Profil `cassandra-cluster` (`docker-compose.cassandra-cluster.yml`) : 3 nœuds (`rack1`, `rack2`, `rack3`, `NetworkTopologyStrategy`, `RF=3`).
- `TRACING ON` met en évidence le rôle du **coordinateur**, la lecture en mémoire (**memtable** + bloom filter + key cache) et sur disque (**SSTables**), ainsi que le *read repair* / échanges inter-nœuds.

---

## 2. Redis 8 (Clé-Valeur en mémoire)

### Structures avancées utilisées

| Pattern de clé | Type Redis | TTL | Rôle exact |
| :--- | :--- | :--- | :--- |
| `dedup:{tx_id}` | `STRING` (`SET NX EX`) | 24 h | Idempotence stricte contre les rejeux Redpanda |
| `vel:{account_id}` | `ZSET` (score=`tx_ts_ms`, membre=`tx_id:amount`) | 15 min | Fenêtre glissante de vélocité (comptage sur 60 s, somme sur 5 min) |
| `hll:devices:{account_id}` | `HyperLogLog` | 24 h | Cardinalité approximative d'appareils distincts en mémoire constante **O(1)** (~12 Ko max) |
| `hll:accounts:{ip}` | `HyperLogLog` | 24 h | Cardinalité approximative de comptes distincts par IP |
| `acct:state:{account_id}` | `HASH` (`last_lat`, `last_lon`, `last_ts`, `last_country`, `max_ts`, `mean_amount`, `tx_count`) | 7 j | Calcul de distance/vitesse **Haversine** (voyage impossible) + moyenne mobile |
| `blacklist:accounts`, `blacklist:devices`, `blacklist:ips` | `SET` | **Aucun** | Lookup exact O(1) ; **protégées contre l'éviction** |
| `tx:feat:{tx_id}` | `HASH` | 5 min | Instantané point-in-time consommé par `scoring-engine` |

### Atomicité Lua (`process_tx.lua`)
Exécuter séparément `ZREMRANGEBYSCORE`, `ZADD`, `ZCOUNT` et `HMGET`/`HSET` depuis Python exposerait le pipeline à des *race conditions* et à 7–10 allers-retours réseau par transaction. Le script Lua s'exécute **de façon atomique en un seul aller-retour réseau**.
*(Note protocole RESP2 : les flottants `vel_sum`, `dist_km`, `speed_kmh` sont renvoyés via `tostring()` / `string.format()` pour éviter toute troncature entière par Redis.)*

### Mémoire & Persistance Hybride
- `maxmemory 256mb` + **`maxmemory-policy volatile-lru`** : sous pression mémoire, seules les clés portant un TTL (`vel:*`, `dedup:*`, `tx:feat:*`, `hll:*`, `acct:state:*`) peuvent être évincées. Les `blacklist:*` (sans TTL) ne sont **jamais** évincées silencieusement — contrairement à `allkeys-lru` qui pourrait créer une faille de sécurité critique !
- **Persistance hybride** : `appendonly yes` + `appendfsync everysec` + `aof-use-rdb-preamble yes` + snapshots RDB (`save 900 1 300 10 60 10000`). Compromis optimal : perte max ≤ 1 s en cas de crash brutal et redémarrage rapide grâce au préambule RDB.

---

## 3. Neo4j 5.26 (Orientée Graphe)

### Schéma de graphe
- **Nœuds** : `(:Customer {customer_id, risk_tier})`, `(:Account {account_id, status, created_at})`, `(:Device {device_id, fingerprint})`, `(:IP {address, country, is_proxy})`, `(:Merchant {merchant_id, category, name})`, `(:ProcessedTx {tx_id, ts, is_new})` (garde d'idempotence).
- **Relations** : `OWNS`, `TRANSFERRED {tx_id, amount, ts, currency}`, `USED_DEVICE {first_seen, last_seen, count}`, `CONNECTED_FROM {last_seen, count}`, `PAID_AT {tx_id, amount, ts, currency}`.
- **Contraintes & index** : 5 contraintes d'unicité métier (`customer_id`, `account_id`, `device_id`, `ip.address`, `merchant_id`) + `processed_tx_id_unique`, et index `RANGE` sur `Account.status`, `IP.is_proxy`, `TRANSFERRED.ts/tx_id`, `PAID_AT.ts/tx_id`, `USED_DEVICE.last_seen`, `CONNECTED_FROM.last_seen`.

### Requêtes de fraude (index-free adjacency)
1. **Anneaux circulaires (`CYPHER_CIRCULAR_RING`)** : motif `MATCH p = (a:Account {account_id: $account_id})-[:TRANSFERRED*3..5]->(a)` filtré sur fenêtre glissante, nœuds intermédiaires distincts et conservation des montants (`min_amt >= max_amt * 0.70`, **indépendant de l'arête de fermeture** du cycle).
2. **Partage d'appareils / IPs mules (`CYPHER_MULE_SHARING`)** : compte en un motif local les comptes actifs ayant partagé le même `:Device` ou la même `:IP` (avec drapeau `is_proxy`).
3. **Contagion par proximité (`CYPHER_BLACKLIST_PROXIMITY`)** : `shortestPath((a)-[:TRANSFERRED|USED_DEVICE|CONNECTED_FROM*1..4]-(b:Account {status: 'BLACKLISTED'}))`.

---

## 4. MongoDB 8.0 (Orientée Document)

### Embed vs Reference

| Collection | Choix | Justification |
| :--- | :--- | :--- |
| `customers` | **Embed** (`kyc`, `addresses` max 5, `thresholds`, `accounts` max 20) | Données bornées lues ensemble atomiquement (< 10 Ko). Aucune jointure nécessaire. |
| `fraud_alerts` | **Reference** vers `customer_id` / `account_id` + **Embed** d'instantanés figés (`transaction_snapshot`, `triggered_rules`, `evidence`, `status_history` max 50) | Évite la croissance non bornée d'un document client (limite **16 Mo** BSON). Fige la preuve judiciaire au moment de la détection (auditabilité). |
| `analyst_audit_logs` | **Reference** vers `alert_id` (collection *append-only*) | Flux potentiellement illimité isolé de `fraud_alerts` ; purge automatique des logs techniques expirables via index TTL (`expires_at`, `expireAfterSeconds: 0`). |

### Gouvernance & Indexation ESR
- Validation stricte **`$jsonSchema`** (`validationLevel: "strict"`, `validationAction: "error"`) imposée **au niveau moteur** sur les 3 collections.
- **Règle ESR (Equality, Sort, Range)** sur `fraud_alerts` :
  - `{ status: 1, risk_score: -1, created_at: -1 }` (`ix_alerts_esr_status_score_date`).
- **Index partiel** ultra-compact pour la file active des analystes :
  - `{ risk_score: -1, created_at: -1 }` avec `partialFilterExpression: { status: "OPEN" }` (`ix_alerts_partial_open`). Lorsque 95 % des alertes historiques sont closes, l'index ne couvre que 5 % des documents et tient facilement en RAM.
- **Haute disponibilité** : Replica Set `rs0` à 3 nœuds (`mongo-1` priorité 2, `mongo-2` et `mongo-3` priorité 1), authentification par `keyfile`, `writeConcern: "majority"`, `retryWrites: true`.
