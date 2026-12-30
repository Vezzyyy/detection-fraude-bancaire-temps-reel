# Questions Pièges du Jury — Réponses Techniques Argumentées

### 1. « Pourquoi ne pas tout faire dans PostgreSQL ? »
PostgreSQL est excellent pour les transactions OLTP ACID et les requêtes relationnelles modérées. Mais sur ce cas d'usage précis, il cumule 4 goulots d'étranglement :
- **Multi-sauts (anneaux / mules)** : les `JOIN` / `WITH RECURSIVE` explosent combinatoirement à 3–4+ sauts (cf. `benchmarks/results/01_graph_vs_sql.csv`), alors que Neo4j utilise l'*index-free adjacency*.
- **Vélocité sub-milliseconde sous forte concurrence** : des `COUNT/SUM` glissants sur B-Tree disque créent de la contention et des latences supérieures à un `ZSET` Redis + Lua en mémoire.
- **Ingestion massive & haute disponibilité sans SPOF** : l'architecture LSM-Tree + distribution peer-to-peer de Cassandra absorbe des rafales d'écriture sans verrous de table ni *master* unique.
- **Schémas hétérogènes d'alertes** : embarquer des preuves variables (chemin de graphe, vélocité, géo) et un historique borné dans MongoDB évite une explosion de tables d'extension/jointures.

### 2. « Comment gérez-vous une panne partielle d'un moteur ? »
Grâce au bus **Redpanda** (pas de *dual-write* synchrone) :
- Si **Neo4j** tombe, les transactions restent durablement stockées dans `transactions.raw` ; Cassandra et Redis continuent de fonctionner. Au retour de Neo4j, son *consumer group* consomme son *lag* sans perte.
- Si **1 nœud MongoDB** tombe, le Replica Set `rs0` élit automatiquement un nouveau `PRIMARY` (démontré par `demo_01_chaos_mongo_failover.py`) sans perte grâce à `writeConcern: "majority"`.
- Si un message est irrécupérable (JSON corrompu ou échec après 3 retries exponentiels), il est envoyé dans `transactions.dlq` avec ses métadonnées afin de ne **jamais** bloquer une partition.

### 3. « Qu'est-ce que le problème du *dual-write* et comment l'évitez-vous ? »
Un service qui écrit directement dans DB1 puis DB2 peut réussir sur DB1 et échouer sur DB2 (crash, timeout), laissant les deux bases incohérentes. Ici, le producteur ne publie qu'à **un seul endroit** (le log distribué Redpanda). La propagation vers les 4 bases repose sur des *consumer groups* indépendants avec sémantique *at-least-once* et **opérations idempotentes** (`SET NX`, PK déterministe, `MERGE`, index unique `tx_id`).

### 4. « Pourquoi `volatile-lru` plutôt que `allkeys-lru` dans Redis ? »
Avec `allkeys-lru`, sous saturation mémoire, Redis peut évincer **n'importe quelle clé**, y compris `blacklist:accounts`, `blacklist:devices` ou `blacklist:ips` : un fraudeur connu passerait alors silencieusement ! Avec `volatile-lru`, seules les clés dotées d'un **TTL** (`vel:*`, `dedup:*`, `hll:*`, `tx:feat:*`, `acct:state:*`) sont évinçables, tandis que les blacklists (sans TTL) restent strictement protégées.

### 5. « Pourquoi ajouter `salt_bucket` dans Cassandra ? Quel est le compromis ? »
Sur un hyper-commerçant (loi de Zipf), une clé de partition `(merchant_id, year_month)` envoie des millions de lignes sur le **même nœud propriétaire** (*hot partition* : saturation CPU/disque, compactions lentes). Ajouter `salt_bucket = blake2b(tx_id) % 8` répartit la charge sur 8 partitions / nœuds différents.
**Compromis** : à la lecture mensuelle globale d'un commerçant, l'application doit exécuter 8 requêtes en parallèle (*scatter-gather*) puis fusionner les résultats côté client. C'est un arbitrage écriture/lecture assumé.

### 6. « Pourquoi `TWCS` surpasse `STCS` pour les transactions ? »
Avec `STCS`, la compaction fusionne des SSTables contenant des données d'âges très variés. Avec un TTL de 90 jours, des lignes expirées cohabitent avec des lignes actives dans d'énormes SSTables et ne sont purgées qu'après réécriture coûteuse (*tombstones*). `TWCS` regroupe les écritures par fenêtre de 1 jour ; une fois toute la fenêtre expirée, Cassandra supprime simplement les fichiers SSTables entiers sur disque.

### 7. « Votre détecteur temps réel ne rate-t-il pas des fraudes lors d'un anneau circulaire ? »
Oui, et c'est **honnête et réaliste** : dans un flux en continu, tant que les transferts `A→B`, `B→C` et `C→D` ne sont pas refermés par `D→A`, il n'existe pas encore de cycle ! C'est exactement au moment où la **dernière arête (`D→A`)** arrive que Neo4j détecte le cycle en quelques ms (et notre requête `CYPHER_CIRCULAR_RING` est conçue pour être indépendante de l'arête de fermeture). Pour détecter les schémas encore plus tardifs, une passe batch analytique asynchrone (ex. toutes les 10 min) complète le scoring temps réel.

### 8. « Quelles sont les limites actuelles et les évolutions vers la production ? »
1. **Redpanda mono-broker** en local (`RF=1`) → en prod : cluster 3 brokers minimum (`RF=3`, `min.insync.replicas=2`).
2. **Stockage froid (Cold tier)** : ajouter un job périodique d'export des buckets Cassandra expirant vers **MinIO/S3 en Parquet** (requêtable via Trino/DuckDB).
3. **Sécurité & observabilité** : TLS mutuel (mTLS), Vault/KMS pour les secrets, export Prometheus + dashboards Grafana d'infrastructure (CPU/GC JVM, *compaction pending*, *replication lag*, `evicted_keys`).
4. **Détection hybride ML + règles** : enrichir le moteur de règles explicables par un modèle de ML (ex. *Graph Neural Network* / *Gradient Boosting*) entraîné sur les cas labellisés par les analystes dans MongoDB.
