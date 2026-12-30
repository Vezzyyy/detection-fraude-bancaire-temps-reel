# Rapport de projet — Détection de fraude bancaire en temps réel

**Projet :** persistance polyglotte NoSQL, pipeline événementiel et console d'investigation  
**Périmètre examiné :** dépôt fourni, en particulier `docker-compose*.yml`, `init/`, `scripts/`, `src/`, `webapp/`, `demos/`, `benchmarks/`, `tests/`, `docs/`, [README.md](README.md) et [TEST_REPORT.md](TEST_REPORT.md). Les répertoires de données et de dépendances n'ont pas été inspectés pour ce rapport.  
**Précaution :** aucun mot de passe n'est reproduit ici.

## Comment lire ce rapport

- **Implémenté** : le mécanisme existe dans le code ou la configuration.
- **Testé** : une assertion ou une exécution enregistrée apporte une preuve. Le périmètre exact est précisé.
- **Envisagé** : décrit comme évolution, mais pas réalisé dans le dépôt.
- **Non vérifié** : les fichiers consultés ne suffisent pas à prouver le comportement ou la mesure.

Les explications de CAP, des arbres LSM ou de l'index-free adjacency sont des rappels théoriques. Les faits propres au projet sont rattachés aux vrais fichiers et noms du dépôt.

## 1. Présentation et problématique

Une banque reçoit des paiements et transferts, doit repérer rapidement les comportements suspects et fournir des éléments qu'un analyste peut vérifier. Le projet construit un **prototype de détection** : il ingère des événements, calcule des signaux, attribue un score, publie une alerte et conserve les preuves utiles à l'investigation.

Le projet n'est pas un serveur d'autorisation bancaire : le moteur émet une alerte dans `fraud.alerts`, et l'analyste peut ensuite modifier le statut ou inscrire un compte/appareil en blacklist. **Aucun code examiné ne refuse directement un paiement au moment où la banque l'autorise.** La notion de « blocage en temps réel » doit donc être présentée comme une cible métier, pas comme une fonction déjà réalisée.

La persistance est dite **polyglotte** parce que plusieurs moteurs spécialisés coopèrent au lieu de demander à une seule base de servir toutes les requêtes :

| Besoin | Moteur retenu | Pourquoi ce choix est cohérent avec le code |
|---|---|---|
| Historique volumineux, écritures et lectures par clés connues | Cassandra | Tables conçues autour des requêtes par compte/mois, commerçant/mois et `tx_id`. |
| Indicateurs chauds et recherches rapides de clés | Redis | `ZSET`, script Lua, `HASH`, `HyperLogLog` et `SET` répondent à des besoins différents. |
| Relations multi-sauts | Neo4j | Les relations account/device/IP/transfert se parcourent directement depuis les nœuds. |
| Dossier d'alerte variable, KYC et audit | MongoDB | Documents validés par `$jsonSchema`, avec snapshot et historique intégrés. |
| Comparaison relationnelle | PostgreSQL | Témoin 3NF destiné aux benchmarks, pas moteur central de détection. |

Cette séparation évite une suite d'écritures synchrones du producteur dans toutes les bases. Le compromis est une cohérence **éventuelle** : les consommateurs indépendants mettent les données à jour à des instants différents.

## 2. Architecture et flux de données

### Schéma de bout en bout

Le flux réellement codé est représenté ci-dessous. Les consommateurs lisent `transactions.raw` indépendamment. Le scoring lit Redis et Neo4j, puis publie une alerte; le consommateur MongoDB écrit l'alerte et le journal d'audit. PostgreSQL est optionnel.

```mermaid
flowchart LR
    G["Générateur Python"] --> RAW["Redpanda<br/>transactions.raw"]
    RAW --> CASS["Consumer Cassandra"]
    RAW --> REDC["Consumer Redis"]
    RAW --> NEO["Consumer Neo4j"]
    RAW --> SCORE["Moteur de scoring"]
    REDC --> REDIS["Redis<br/>features point-in-time"]
    NEO --> GRAPH["Neo4j<br/>ProcessedTx et graphe"]
    REDIS --> SCORE
    GRAPH --> SCORE
    SCORE --> ALERTS["Redpanda<br/>fraud.alerts"]
    ALERTS --> MONGO["Consumer MongoDB"]
    MONGO --> DOCS["MongoDB<br/>fraud_alerts et audit"]
    RAW -. "message invalide ou échec définitif" .-> DLQ["Redpanda<br/>transactions.dlq"]
    ALERTS -. "alerte invalide ou échec" .-> DLQ
    RAW -. "optionnel, benchmarks" .-> PG["Consumer PostgreSQL"]
```

La publication et les groupes de consommateurs se trouvent notamment dans [src/common/kafka_utils.py](src/common/kafka_utils.py), [src/consumers/run_all.py](src/consumers/run_all.py) et les consumers Cassandra, Redis, Neo4j et MongoDB. Les noms de groupes utilisés pour la supervision sont `cassandra-writer`, `redis-velocity-writer`, `neo4j-graph-writer`, `scoring-engine` et `mongo-alerts-writer`.

### Redpanda, partitions et DLQ

La configuration par défaut est un broker Redpanda en mode développement. [init/redpanda/init_topics.sh](init/redpanda/init_topics.sh) crée ou reconnaît :

| Topic | Partitions configurées par défaut | Rétention configurée | Usage |
|---|---:|---:|---|
| `transactions.raw` | 3 | 24 h | Événements source consommés en parallèle. |
| `fraud.alerts` | 3 | 7 jours | Résultats du scoring consommés par MongoDB. |
| `transactions.dlq` | 1 | 14 jours | Messages mal formés ou échecs définitifs. |

La clé de publication est `account_id`, ce qui conserve l'ordre d'arrivée pour un compte donné dans sa partition. Le facteur de réplication par défaut est **1** : trois partitions ne signifient pas trois copies ni trois brokers.

Le producteur utilise `acks=all`, `enable.idempotence=true`, une compression LZ4 et un petit délai de regroupement. Les consumers désactivent l'auto-commit et commitent explicitement les offsets. Le socle [src/consumers/base.py](src/consumers/base.py) valide les événements, réessaie un lot avec backoff exponentiel, isole ensuite les messages en échec et publie une enveloppe DLQ contenant topic, groupe, partition, offset, type d'erreur et payload tronqué.

L'idempotence est spécifique à chaque moteur :

- Redis : `dedup:{tx_id}` avec `SET NX EX`, dans `process_tx.lua`.
- Cassandra : `tx_id` fait partie de la clé primaire ou constitue la clé primaire.
- Neo4j : `:ProcessedTx {tx_id}` et relations transactionnelles portant `tx_id`.
- MongoDB : upsert `$setOnInsert` et index unique sur `tx_id`.

Cela rend les rejeux sûrs dans les cas testés, mais ne transforme pas tout le pipeline en transaction distribuée. L'architecture documentée et le code utilisent une sémantique de consommation **au moins une fois** avec déduplication locale.

### Cycle de vie : chaud, tiède et froid

```mermaid
flowchart LR
    HOT["Chaud<br/>Redis et signaux Neo4j"] --> WARM["Tiède<br/>Cassandra et dossiers MongoDB"]
    WARM -. "archivage objet prévu, non codé" .-> COLD["Froid<br/>S3 ou MinIO + Parquet envisagé"]
```

| Tier | Ce qui est en place | Limite à annoncer |
|---|---|---|
| Chaud | Redis a des TTL sur vélocité, déduplication, état et features. Les blacklists n'ont pas de TTL. | Les données du graphe Neo4j ne sont pas soumises à une expiration générale dans le code examiné. |
| Tiède | Les tables Cassandra ont un TTL par défaut de 90 jours et `TimeWindowCompactionStrategy`. Les topics Redpanda ont leurs rétentions propres. | `customers` et `fraud_alerts` MongoDB n'ont pas d'index TTL général. |
| Froid | S3/MinIO, Parquet, DuckDB/Trino sont proposés dans [docs/architecture.md](docs/architecture.md). | **Non implémenté** : aucun export froid n'a été trouvé. |

L'index TTL MongoDB de `analyst_audit_logs` porte sur `expires_at` avec `expireAfterSeconds: 0`. Le champ est optionnel; les documents d'audit créés par les consumers et les actions web utilisent `created_at` mais ne définissent pas `expires_at`. L'index ne suffit donc pas, à lui seul, à faire expirer ces documents.

### Docker, profils et initialisation

[docker-compose.yml](docker-compose.yml) démarre Redpanda, un Replica Set MongoDB à trois membres, un Cassandra à un nœud, Redis et Neo4j. PostgreSQL est sous le profil `benchmark`. [docker-compose.cassandra-cluster.yml](docker-compose.cassandra-cluster.yml) remplace le Cassandra unique par trois nœuds et configure le facteur de réplication à 3. [docker-compose.minimal.yml](docker-compose.minimal.yml) réduit les limites mémoire. Les limites sont posées par service; ce ne sont pas des réservations globales de RAM.

Les principaux services persistants ont des healthchecks Docker. Les jobs d'initialisation sont des conteneurs one-shot dépendant de l'état healthy des bases; ils sont contrôlés par les scripts de démarrage. Les fichiers de `init/` appliquent les topics, le Replica Set et le schéma Mongo, les tables Cassandra, la configuration Redis, les contraintes/index Neo4j et le schéma PostgreSQL.

| Mode | Effet |
|---|---|
| `default` | Bases NoSQL, Cassandra à un nœud, sans PostgreSQL. |
| `bench` | Mode par défaut plus PostgreSQL. |
| `cluster` | Cassandra à trois nœuds, RF=3. |
| `minimal` | Limites mémoire réduites. |

Les scripts PowerShell sont dans [scripts/up.ps1](scripts/up.ps1) et [scripts/down.ps1](scripts/down.ps1); les variantes shell et les cibles Make sont dans [scripts/up.sh](scripts/up.sh), [scripts/down.sh](scripts/down.sh) et [Makefile](Makefile). L'arrêt normal conserve les volumes. La cible `make clean` et l'option `-PurgeVolumes` suppriment les volumes : ce sont des opérations de remise à zéro, pas des commandes normales d'arrêt.

## 3. Les bases de données

### Cassandra — historique écrit pour les requêtes connues

Le keyspace est `fraud_ks`. Le schéma est dans [init/cassandra/01_schema.cql.tmpl](init/cassandra/01_schema.cql.tmpl); le consumer d'écriture est [src/consumers/cassandra_consumer.py](src/consumers/cassandra_consumer.py).

| Table | Clé primaire exacte | Rôle |
|---|---|---|
| `transactions_by_account_month` | `((account_id, year_month), tx_ts, tx_id)` | Historique d'un compte pour un mois, tri récent (`tx_ts DESC`). |
| `transactions_by_merchant_bucket` | `((merchant_id, year_month, salt_bucket), tx_ts, tx_id)` | Requêtes commerçant réparties en huit buckets par défaut. |
| `transactions_by_merchant_unbucketed` | `((merchant_id, year_month), tx_ts, tx_id)` | Contre-exemple sans salting. |
| `transactions_by_id` | `(tx_id)` | Retrouver une transaction par son identifiant. |

Le **time-bucketing** ajoute `year_month` à la partition de compte ou commerçant pour borner la croissance d'une partition dans le temps. Le **salting** ajoute `salt_bucket = BLAKE2b(tx_id) % 8` pour répartir un hyper-commerçant sur plusieurs partitions; en échange, une lecture complète du mois doit interroger plusieurs buckets et fusionner les résultats (*scatter-gather*).

Les tables sont append-only dans le flux normal, utilisent `TimeWindowCompactionStrategy` avec une fenêtre d'un jour et le TTL par défaut de 7 776 000 secondes (90 jours). La cohérence est `ONE` lorsque le RF configuré est inférieur à 3, sinon `LOCAL_QUORUM`. La démo de tolérance et de latence est [demos/demo_02_cassandra_cap_and_hot_partition.py](demos/demo_02_cassandra_cap_and_hot_partition.py).

**Écart de conception à signaler :** le commentaire CQL présente `transactions_by_merchant_unbucketed` comme table de démo/benchmark, mais le consumer Cassandra y écrit également toutes les transactions ayant un commerçant. Elle fait donc partie du chemin normal et duplique des écritures.

Le test d'intégration vérifie les quatre tables, les clés de lecture et leur TTL : [tests/test_cassandra_integration.py](tests/test_cassandra_integration.py). Le dernier benchmark CAP enregistré a toutefois `cluster_nodes=1` et aucune phase dégradée; il ne prouve pas le comportement d'un cluster RF=3 en panne.

### Redis — signaux chauds et opérations atomiques

Le traitement principal est [src/consumers/redis_lua/process_tx.lua](src/consumers/redis_lua/process_tx.lua), invoqué par [src/consumers/redis_consumer.py](src/consumers/redis_consumer.py). Redis exécute un script Lua sans intercaler une autre commande Redis au milieu : purge, insertion, comptage et mise à jour de l'état forment une opération atomique côté serveur.

| Clés | Type / opération | TTL par défaut | Rôle codé |
|---|---|---:|---|
| `dedup:{tx_id}` | String, `SET NX EX` | 24 h | Empêcher un rejeu de compter une seconde fois. |
| `vel:{account_id}` | ZSET, score `timestamp_ms` | 15 min | Fenêtre glissante; le code compte par compte. |
| `hll:devices:{account_id}` | HyperLogLog | 24 h | Estimer les appareils distincts par compte. |
| `hll:accounts:{ip}` | HyperLogLog | 24 h | Estimer les comptes associés à une IP. |
| `acct:state:{account_id}` | HASH | 7 jours | Dernière position/heure/pays et statistiques du compte. |
| `blacklist:accounts`, `blacklist:devices`, `blacklist:ips` | SET | Aucun | Recherche exacte de blacklists permanentes. |
| `tx:feat:{tx_id}` | HASH | 5 min | Snapshot lu par le scorer pour la transaction. |

La distance entre deux positions est calculée avec Haversine; la vitesse est ensuite comparée au seuil configuré. `check_velocity.lua` sert aux lectures de vélocité ponctuelles et au benchmark.

`volatile-lru` n'évince que des clés ayant un TTL; cela évite l'éviction LRU silencieuse des sets de blacklist. La configuration est dans [init/redis/redis.conf](init/redis/redis.conf) : 256 Mo de mémoire cible, AOF avec `appendfsync everysec`, préambule RDB et sauvegardes RDB. Ce compromis favorise la reprise et limite la perte AOF théorique à environ une seconde; il ne remplace pas une réplication Redis, qui n'est pas configurée ici.

**Écart important au cahier de charge :** la fenêtre de comptage effective est 60 000 ms par défaut; la fenêtre de somme est 300 000 ms. Le champ `channel` est présent, mais le script ne reçoit pas de `card_id` et n'exclut pas les transferts ou retraits du ZSET. Il ne calcule pas non plus le nombre de pays distincts en une heure : `last_country` est un état de dernière position, pas un historique cardinalisé des pays. La cible « paiements par carte en cinq minutes et pays distincts en une heure » n'est donc pas entièrement réalisée.

### Neo4j — relations et détection de motifs

Le consumer construit notamment les nœuds `Customer`, `Account`, `Device`, `IP`, `Merchant` et `ProcessedTx`, ainsi que les relations `OWNS`, `TRANSFERRED`, `USED_DEVICE`, `CONNECTED_FROM` et `PAID_AT`. Le code d'écriture est dans [src/consumers/neo4j_consumer.py](src/consumers/neo4j_consumer.py). Les contraintes et index sont initialisés par [init/neo4j/01_constraints.cypher](init/neo4j/01_constraints.cypher); le consumer ajoute en outre la contrainte unique `processed_tx_id_unique` sur `ProcessedTx.tx_id`.

Une contrainte d'unicité évite deux nœuds ayant le même identifiant métier. `MERGE` retrouve ou crée un motif; les compteurs de relations sont incrémentés seulement quand `ProcessedTx.is_new` indique un nouvel événement. Cela permet les rejeux sans dupliquer le transfert, le paiement, ou les compteurs dans les tests.

Les requêtes réellement utilisées sont dans [src/scoring/neo4j_queries.py](src/scoring/neo4j_queries.py) :

1. **Anneau** — `CYPHER_CIRCULAR_RING` cherche `(a:Account)-[:TRANSFERRED*3..5]->(a)`, borne les transferts par timestamp, exige des comptes intermédiaires distincts et garde les cycles dont le montant minimum est au moins 70 % du maximum.
2. **Mules / identifiants partagés** — `CYPHER_MULE_SHARING` compte les comptes ayant récemment utilisé le même `Device` ou la même `IP`, puis rapporte si l'IP est proxy.
3. **Proximité blacklistée** — `CYPHER_BLACKLIST_PROXIMITY` utilise `shortestPath` sur `TRANSFERRED`, `USED_DEVICE` et `CONNECTED_FROM`, jusqu'à quatre sauts, vers un compte `BLACKLISTED`.

L'**index-free adjacency** est une propriété de stockage des graphes : après avoir trouvé le nœud de départ, Neo4j peut parcourir ses relations locales sans reconstruire une jointure globale entre tables. Cela ne rend pas toute requête constante en temps; la profondeur, le degré des nœuds et le nombre de chemins comptent toujours.

**Non trouvé :** aucune requête ni règle ne détecte un commerçant compromis. Les commerçants et `PAID_AT` sont stockés et visibles dans l'explorateur, mais ne figurent pas dans les requêtes analytiques de scoring. Le graphe n'a pas non plus de nœud `Card` ni de relations vers les adresses KYC physiques. Le partage d'appareil/IP est un proxy utile, pas une détection complète d'identité partagée.

### MongoDB — dossiers d'alerte, KYC et audit

La base est `fraud_detection`, sur le Replica Set `rs0` à trois nœuds. L'initialisation est définie dans [init/mongo/init_rs.sh](init/mongo/init_rs.sh) et [init/mongo/init_schema.js](init/mongo/init_schema.js). Le client [src/common/mongo_client.py](src/common/mongo_client.py) utilise le SDAM natif lorsque les noms Docker sont résolubles; sur Windows il route vers les ports directs, redécouvre le PRIMARY et configure `WriteConcern(w="majority")`.

| Collection | Modèle | Validation / clés utiles |
|---|---|---|
| `customers` | KYC, adresses, seuils et liste bornée de comptes embarqués. | `$jsonSchema` strict; index uniques `customer_id`, `email`; index `kyc.status` + `risk_tier`. |
| `fraud_alerts` | Références `customer_id` et `account_id`; snapshot, signaux, règles et historique de statut embarqués. | `$jsonSchema`; `alert_id` et `tx_id` uniques; index ESR `{status:1, risk_score:-1, created_at:-1}`; index partiel `OPEN`; index client/compte + date. |
| `analyst_audit_logs` | Journal des actions, référencé par `alert_id`. | `log_id` unique; index `alert_id` + date; index TTL `expires_at`. |

**Embed vs reference** signifie ici : embarquer ensemble les petits éléments lus avec le client (KYC), mais séparer les listes qui peuvent croître sans borne (alertes et audit). L'index ESR signifie **Equality, Sort, Range** : on ordonne les champs d'index pour favoriser égalités, tri puis plage selon la requête visée. L'index partiel ne contient que les alertes `OPEN`.

Le `writeConcern: "majority"` demande que l'écriture soit confirmée par la majorité du Replica Set. C'est plus durable qu'une confirmation d'un seul membre, au prix d'une disponibilité réduite si la majorité est inaccessible. Le test et la démo de failover prouvent des scénarios limités, pas une garantie de production sous toute panne réseau.

### PostgreSQL — témoin relationnel

Le schéma 3NF est dans [init/postgres/01_schema.sql](init/postgres/01_schema.sql). Il comprend `customers`, `accounts`, `devices`, `ips`, `merchants`, `account_devices`, `account_ips` et `transactions`, avec clés étrangères, clés primaires et index B-Tree. Le consumer PostgreSQL est facultatif; le service est activé par le profil Docker `benchmark`. Il fournit le point de comparaison relationnel pour les CTE récursives, les écritures, les fenêtres glissantes et la normalisation. Il n'est pas un second moteur de scoring en production dans ce projet.

## 4. Le pipeline dans `src/`

### Génération des données

[src/generator/catalog.py](src/generator/catalog.py) définit les tailles `small=20 000`, `medium=100 000` et `large=500 000`, ainsi que les nombres de groupes par scénario. [src/generator/synthetic.py](src/generator/synthetic.py) produit un jeu déterministe avec seed par défaut 42, commerçants pondérés selon une loi de Zipf/Pareto, événements triés par timestamp, `entities.json`, `transactions.jsonl` et un `ground_truth.jsonl` séparé.

Les scénarios étiquetés sont `CARDING_VELOCITY`, `IMPOSSIBLE_TRAVEL`, `FRAUD_RING_CIRCULAR`, `MULE_NETWORK` et `PROXIMITY_CONTAGION`. Le moteur ne reçoit pas le label de fraude : le champ `ground_truth_fraud_scenario` est absent de `TransactionEvent`. `--inject-errors` du producteur ajoute des rejeux et des payloads JSON corrompus; ce drapeau ne remplace pas la génération des scénarios de fraude.

Il n'y a pas d'échelle générateur dédiée exactement à 200 000. Le producteur accepte `--limit`, donc une publication de 200 000 peut être préparée à partir d'un jeu large, mais **aucune mesure de bout en bout sur 200 000 n'est consignée dans les résultats examinés**.

### Consumers, erreurs et déduplication

| Consumer / groupe | Travail |
|---|---|
| `CassandraTransactionConsumer` / `cassandra-writer` | Écrit l'historique par compte/mois, commerçant buckété, commerçant non buckété et `tx_id`; utilise des lots concurrents. |
| `RedisTransactionConsumer` / `redis-velocity-writer` | Exécute le script `process_tx.lua` pour vélocité, cardinalités, état géographique et blacklist. |
| `Neo4jTransactionConsumer` / `neo4j-graph-writer` | Upsert en lot avec `MERGE`, relations de transfert, appareil, IP et commerçant. |
| `ScoringEngine` / `scoring-engine` | Lit `transactions.raw`, Redis et Neo4j, puis publie les alertes. |
| `MongoAlertConsumer` / `mongo-alerts-writer` | Consomme `fraud.alerts`, valide et upsert l'alerte et l'événement d'audit. |
| `PostgresTransactionConsumer` / `postgres-bench-writer` | Consumer facultatif pour comparaison. |

`BaseTransactionConsumer` traite les messages mal formés en DLQ immédiatement; les erreurs de traitement des consumers qui héritent de cette base bénéficient de retries avec backoff exponentiel puis d'une isolation message par message. `MongoAlertConsumer` a son propre loop et son propre traitement d'erreur, distinct de cette classe.

**Nuance de résilience :** le consumer Mongo confie les tentatives de changement de PRIMARY à `MongoReplicaRouter`, puis envoie ses exceptions vers la DLQ; il n'utilise pas directement le même backoff de lot que `BaseTransactionConsumer`. Le scorer attend jusqu'à deux secondes pour le snapshot Redis et jusqu'à deux secondes pour `ProcessedTx`. Si ces attentes expirent, le code continue le scoring avec les features disponibles; le résultat booléen du wait Neo4j n'est pas utilisé pour bloquer le scoring. La latence affichée ne doit donc pas être interprétée comme une borne absolue.

### Scoring explicable

[src/scoring/rules.py](src/scoring/rules.py) additionne les poids Redis et Neo4j, plafonne le total à 100 et [src/config/settings.py](src/config/settings.py) fixe par défaut le seuil d'alerte à 50.

| Signal codé | Poids ajouté au score |
|---|---:|
| `BLACKLIST_HIT` | 100 |
| `CARDING_VELOCITY_COUNT` | 55 |
| `CARDING_VELOCITY_SUM` | 40 |
| `IMPOSSIBLE_TRAVEL` | 65 |
| `HLL_DEVICE_SPIKE` | 20 |
| `CIRCULAR_FRAUD_RING` | 75 |
| `MULE_SHARED_DEVICE` | 55 |
| `MULE_SHARED_PROXY_IP` / `MULE_SHARED_IP` | 40 / 25 |
| `PROXIMITY_BLACKLISTED` | 60, 50 ou 30 selon la distance en sauts |

Le scorer envoie le `risk_score`, les règles déclenchées, un snapshot transactionnel et les éléments de preuve Redis/Neo4j dans `FraudAlertEvent`. Le nom de règle réellement utilisé est `CIRCULAR_FRAUD_RING`; ce n'est pas `FRAUD_RING_CIRCULAR`.

Les métriques de composant comprennent compteurs de messages, doublons, erreurs, DLQ et alertes, ainsi que p50/p95/p99/max de latence et lag. Les buffers de latence gardent au plus 50 000 valeurs. La mesure `score_latency_ms` est arrêtée avant l'envoi du message d'alerte Kafka : elle ne mesure pas l'intégralité du chemin jusqu'à MongoDB.

## 5. Application web `webapp/`

Le backend [webapp/app.py](webapp/app.py) est une API FastAPI; [webapp/services.py](webapp/services.py) contient les accès aux bases. Le `lifespan` initialise une seule fois les clients Mongo, Redis, Neo4j et Cassandra, les réutilise, puis les ferme à l'arrêt. Dashboard et supervision ont un cache mémoire de 2,5 secondes. Une réponse de supervision issue du cache rafraîchit néanmoins le probe Redis, afin qu'un Redis arrêté ne soit pas présenté comme sain pendant toute la durée du cache.

### Routes REST réellement présentes

| Route | Fonction |
|---|---|
| `GET /api/health` | Réponse statique `{"status":"ok"}`; ce n'est pas le contrôle détaillé des moteurs. |
| `GET /api/dashboard` | KPIs, alertes récentes et distributions. |
| `GET /api/supervision` | État Redpanda, MongoDB/rs0, Cassandra, Redis, Neo4j, PostgreSQL et lags. Le résumé des moteurs principaux compte cinq moteurs; PostgreSQL est rapporté séparément. |
| `GET /api/alerts` | Liste paginée; filtres `status`, `rule`, `min_score`, `search`, `page`, `page_size`. `search` couvre des IDs compte, transaction, alerte et client; il n'existe pas de paramètres séparés `scenario`, `account_id` et `tx_id`. |
| `GET /api/alerts/{alert_id}` | Dossier de l'alerte, KYC et derniers audits. |
| `POST /api/alerts/{alert_id}/action` | Statut, analyste, commentaire, blacklist optionnelle compte/appareil. |
| `GET /api/audit-logs` | Journal récent, avec limite. |
| `GET /api/graph/samples` | Comptes exemples tirés des règles d'alerte, avec repli sur des transferts. |
| `GET /api/graph/{account_id}?depth=1..3` | Graphe local de comptes, appareils, IP et commerçants, Cypher renvoyé et temps en ms. |
| `POST /api/simulate` | Publie LEGIT, CARDING, IMPOSSIBLE_TRAVEL, CIRCULAR_RING ou CORRUPT_DLQ; traitement automatique optionnel. |
| `POST /api/pipeline/process` | Lance un cycle court de consumers et du scoring. |
| `GET /api/dlq` | Lit les derniers messages de DLQ. |
| `GET /api/benchmarks` | Lit `summary.json`, `summary.md` et les PNG disponibles. |

### Les cinq vues

1. **Dashboard** : KPIs Cassandra, alertes Mongo, F1/précision/rappel depuis le JSON de benchmark, latence Redis et état du cluster; graphiques Chart.js par règle, score et statut.
2. **Investigation** : alertes paginées, filtres exposés ci-dessus, détail KYC, preuves et journal; l'analyste peut changer le statut et demander des blacklists.
3. **Graphe** : explore le voisinage Neo4j, affiche nœuds, relations, requête Cypher, durée et inspecteur.
4. **Simulateur** : publie sur Redpanda, lance éventuellement un cycle de pipeline et montre les messages DLQ.
5. **Supervision & Benchmarks** : état des moteurs, membres Mongo, lags, résultats et images de benchmarks.

Les ressources frontales sont dans [webapp/static/index.html](webapp/static/index.html), [webapp/static/app.js](webapp/static/app.js) et [webapp/static/styles.css](webapp/static/styles.css). Playwright a testé les cinq vues à 1920×1080, 1366×768 et 390×844 : les largeurs client et scroll sont égales pour chaque vue. Le rapport d'essai compte zéro erreur console, zéro réponse HTTP ≥400 et zéro requête échouée; Chart.js affiche trois graphiques, le graphe Cytoscape trois canvas et les six PNG de benchmark sont chargés. Un graphe réel a renvoyé 9 nœuds et 9 arêtes avec des IDs uniques. Les captures fraîches ont été affichées dans la conversation; les PNG locaux `test-artifacts/phase1/` consignés dans le rapport sont antérieurs au correctif d'identité du simulateur et ne constituent pas les captures finales.

### Comportement en cas de panne et réserves

La supervision Redis utilise des timeouts de connexion et socket de 1,5 s ainsi qu'une politique de zéro retry. L'essai réel documenté a obtenu HTTP 200 avec `redis.ok=false` en 66,5 ms pendant l'arrêt de Redis, puis a confirmé son retour healthy. Les clients partagés et le cache réduisent les coûts répétés.

À ne pas surinterpréter :

- `/api/health` dit `ok` sans sonder les bases; utiliser `/api/supervision` pour leur santé.
- Le code de l'action d'alerte capture silencieusement des exceptions Redis/Neo4j de blacklist. Une action Mongo peut donc réussir alors qu'une blacklist demandée n'a pas été appliquée; il faut contrôler le champ `blacklisted` et les bases.
- Des exceptions de lecture Dashboard ou de recherche d'échantillons sont aussi tolérées par repli. Le résultat d'une vue peut alors être incomplet.
- L'API et le frontend n'implémentent pas d'authentification applicative. Le script web se lie par défaut à `127.0.0.1`; ne pas l'exposer telle quelle à un réseau de production.
- Tailwind, Chart.js, Cytoscape et les polices sont chargés par CDN : cela dépend d'un accès réseau et Tailwind signale qu'il s'agit d'un mode de développement.

## 6. Benchmarks, tests et résilience

### Benchmarks disponibles

Les scripts sont dans [benchmarks/](benchmarks/), les résultats consolidés dans [benchmarks/results/summary.md](benchmarks/results/summary.md) et `summary.json`. Le notebook [benchmarks/analysis.ipynb](benchmarks/analysis.ipynb) charge ces fichiers; ses cellules examinées ont `execution_count: null`, donc le notebook n'est pas une preuve d'exécution en lui-même.

| Mesure enregistrée | Résultat | Interprétation prudente |
|---|---|---|
| Neo4j vs PostgreSQL, 2 sauts | p95 5,020 ms vs 4,032 ms; speedup 0,80× | Neo4j n'est pas plus rapide sur ce cas précis. |
| Neo4j vs PostgreSQL, 3/4 sauts | p95 4,668/4,156 ms vs 6,905/5,687 ms; 1,48×/1,37× | Avantage mesuré aux profondeurs 3 et 4, sur les comptes et le volume testés. |
| Écriture, 5 000 événements | Cassandra 2 643,3 tx/s; PostgreSQL 616,9 tx/s | Résultat d'un benchmark et d'une configuration locale, pas un SLO de production. |
| Lecture de fenêtre, 100 requêtes | Redis p95 1,536 ms; Cassandra 14,052 ms; PostgreSQL 3,773 ms | Mesure de latence de requête, pas une charge soutenue à 200k. |
| Explain Mongo, 20 000 documents | sans index : 20 000 examinés; ESR/partiel : 25 examinés pour 25 retournés | `IXSCAN` est cohérent avec les assertions de test; mesures d'un jeu synthétique. |
| Cassandra cohérence/CAP | `cluster_nodes=1`, résultats nominaux `ONE`, `LOCAL_QUORUM`, `ALL`; aucun résultat dégradé | Ne démontre pas le compromis d'un cluster 3 nœuds avec panne. Le benchmark peut arrêter un nœud si demandé et si le cluster a au moins trois nœuds. |
| Qualité du scoring | 5 000 prédictions : précision 0,8551; rappel 0,9752; F1 0,9112 | Qualité mesurée sur cet échantillon seulement; cela ne prouve pas les mêmes chiffres sur 200 000 événements. |

Dans les résultats de qualité, 118 vrais positifs, 20 faux positifs, 3 faux négatifs et 4 859 vrais négatifs sont rapportés. Les taux détectés sont 92,31 % pour Carding et 100 % pour chacun des quatre autres scénarios de fraude de cet échantillon. Les 20 faux positifs sont des transactions légitimes alertées.

La latence de scoring de cet échantillon est p50 8,223 ms, p95 17,956 ms, p99 39,252 ms et **maximum 759,342 ms**. Le p95 est sous 100 ms, mais le maximum démontre qu'on ne peut pas affirmer « chaque transaction est scorée sous 100 ms ». De plus, la métrique se termine avant l'envoi Kafka de l'alerte.

### Tests et preuves consignés

Le parcours de démonstration complet a été exécuté **deux fois de suite** après correction du simulateur. Le rapport d'essais décrit un appel au vrai producteur Redpanda et aux vrais consumers, avec polling borné à 30 secondes :

| Étape réelle | Preuve enregistrée |
|---|---|
| Transaction légitime | 1 événement écrit dans Cassandra, sans alerte. |
| Carding | 8 transactions publiées, 3 alertes `CARDING_VELOCITY_COUNT` persistées dans MongoDB. |
| Voyage impossible | 2 transactions publiées, 1 alerte `IMPOSSIBLE_TRAVEL` persistée. |
| JSON corrompu | Message `TEST_FINAL_CORRUPT_<tag>` retrouvé dans `transactions.dlq`; les consumers ont ensuite traité les transactions métier. |
| Investigation | Une alerte Carding passe `OPEN → INVESTIGATING → CONFIRMED_FRAUD`; le commentaire de test apparaît dans `analyst_audit_logs`. |
| Blacklist | Le compte et l'appareil de l'alerte sont retrouvés dans `blacklist:accounts` et `blacklist:devices`. |
| Répétition | Parcours avec tags `1593A469` puis `251A7820`, sans erreur pipeline. |

Ces résultats viennent des deux parcours consignés dans [TEST_REPORT.md](TEST_REPORT.md), et non d'un mock. Le rapport conserve néanmoins un résidu contrôlé : l'état initial de `DEV-SIM-001` n'étant pas connu, une entrée préexistante dans `blacklist:devices` a été laissée inchangée au lieu d'être supprimée. Les tests doivent donc être rejoués dans un environnement dont l'état de départ est connu.

La dernière exécution complète inscrite dans le rapport de tests est :

```text
.\.venv\Scripts\python.exe -m pytest -v
25 passed, 1 warning in 6.75s
```

Le warning est une dépréciation du Cassandra Driver sur les paramètres d'exécution legacy. La campagne du [TEST_REPORT.md](TEST_REPORT.md) documente aussi `ruff check src demos benchmarks tests webapp` avec `All checks passed!`. Mypy et Pyright étaient absents de l'environnement examiné; aucune validation de types par ces outils n'est revendiquée.

Les tests couvrent notamment : Lua sous concurrence, rejeu et HLL 10 000 éléments; clés blacklist sans TTL; Cassandra time-bucket/salt/TTL; rejet Mongo code 121 et index `IXSCAN`; Cypher anneau/mules/proximité et faux positif sur compte isolé; idempotence Neo4j/Mongo; JSON corrompu vers DLQ; contrat HTTP et caches web. Ce sont des preuves sur les scénarios assertés, pas une preuve exhaustive de toutes les entrées ou de 200k transactions.

### Résilience enregistrée

| Essai du TEST_REPORT | Résultat consigné | Ce que cela prouve / ne prouve pas |
|---|---|---|
| Redémarrage des consumers en cours d'envoi | Pas de perte ni double comptage final; reprise complète en 35,14 s. | Intégrité vérifiée, mais délai supérieur au polling cible de 30 s. |
| Arrêt du PRIMARY Mongo | Élection d'un nouveau PRIMARY; API d'alertes restée HTTP 200; retour à trois membres. | Un scénario de failover, pas toutes les pannes réseau. |
| Arrêt Redis | Supervision HTTP 200, `redis.ok=false` en 66,5 ms; redémarrage healthy. | Bon signal fail-fast testé dans cette configuration. |
| Arrêt Neo4j | API disponible; supervision signale Neo4j down; exploration ne fait pas crasher le serveur. | Réponse de dégradation, mais le graphe n'est pas disponible. |
| Cassandra 3 nœuds en panne | **Non vérifié dans les derniers résultats du benchmark**; le fichier récapitulatif rapporte un nœud. | La présence d'un script optionnel n'est pas une preuve d'essai. |

## 7. Démarrage et démonstrations

Commandes Windows documentées :

```powershell
.\scripts\up.ps1 -Mode default
.\scripts\up.ps1 -Mode bench
.\scripts\up.ps1 -Mode cluster
.\scripts\up.ps1 -Mode minimal

.\.venv\Scripts\python.exe -m src.generator.producer --scale small --seed-stores --limit 5000 --inject-errors
.\.venv\Scripts\python.exe -m src.consumers.run_all --idle-stop 6 --predictions-out data/small/predictions_val.jsonl
.\.venv\Scripts\python.exe -m src.scoring.evaluate --ground-truth data/small/ground_truth.jsonl --predictions data/small/predictions_val.jsonl

.\webapp\run.ps1
.\scripts\down.ps1
```

Lancement shell : `make up`, `make up-bench`, `make up-cluster`, `make up-minimal`; le [Makefile](Makefile) est présent. Pour l'arrêt courant, utiliser `make down` ou `scripts/down.ps1`, qui conservent les volumes. Éviter `make clean` / `-PurgeVolumes` sauf demande explicite de remise à zéro.

| Démo | Ce qu'elle illustre | Réserve |
|---|---|---|
| [demos/monitor_cli.py](demos/monitor_cli.py) | Santé Redpanda/DB, état `rs0` et lag des groupes. | Le snapshot n'est pas une métrique historique ni un monitoring Prometheus. |
| [demos/demo_01_chaos_mongo_failover.py](demos/demo_01_chaos_mongo_failover.py) | Écritures majority, arrêt/reprise du PRIMARY et réélection. | Exécute réellement `docker stop/start`; à lancer seulement quand l'interruption est acceptable. |
| [demos/demo_02_cassandra_cap_and_hot_partition.py](demos/demo_02_cassandra_cap_and_hot_partition.py) | Partitions avec/sans salt, trace CQL et niveaux de cohérence. | Les lignes injectées ne sont pas supprimées dans le `finally`; elles restent jusqu'au TTL. |
| [demos/demo_03_redis_internals.py](demos/demo_03_redis_internals.py) | Mémoire HLL vs SET, idempotence Lua, TTL/blacklist et config Redis. | Nettoie les clés de démonstration créées. |
| [demos/demo_04_mongo_explain_and_validation.py](demos/demo_04_mongo_explain_and_validation.py) | Validation `$jsonSchema`, COLLSCAN/ESR/partiel. | Le benchmark temporaire supprime sa collection après exécution. |
| [demos/demo_05_neo4j_fraud_ring.py](demos/demo_05_neo4j_fraud_ring.py) | Cycle de transferts, partage d'appareil/IP et `PROFILE`/`dbHits`. | Nettoie les nœuds temporaires dans `finally`. |
| [demos/demo_06_dlq_and_idempotence.py](demos/demo_06_dlq_and_idempotence.py) | Trois rejeux d'un `tx_id`, JSON corrompu, DLQ et `ZCARD`. | Les topics temporaires portent un suffixe aléatoire et ne sont pas supprimés par le script. |

## 8. Préparation à la soutenance

### Vingt questions probables

1. **Pourquoi plusieurs bases ?**  
   Parce que l'historique, les compteurs chauds, les parcours de graphe et les dossiers d'audit ont des formes de requête différentes. Le code les affecte à Cassandra, Redis, Neo4j et MongoDB; PostgreSQL sert de témoin.

2. **Pourquoi un broker au milieu ?**  
   Le producteur publie sur un journal Redpanda; plusieurs groupes alimentent leurs bases indépendamment. Cela évite que le producteur fasse une séquence d'écritures multi-bases fragile.

3. **Que garantit `acks=all` ?**  
   Le producteur attend l'acquittement demandé par le broker pour ses réplicas configurés. Ici le facteur de réplication par défaut vaut 1 : cela ne signifie pas une réplication entre plusieurs brokers.

4. **Pourquoi parler de cohérence éventuelle ?**  
   Cassandra, Redis et Neo4j sont écrits par des groupes distincts. Un message peut être visible dans une base avant une autre.

5. **À quoi sert `year_month` dans la clé Cassandra ?**  
   Il sépare l'historique en partitions temporelles et limite la croissance d'une partition par compte ou commerçant.

6. **Pourquoi le `salt_bucket` ?**  
   Un hash déterministe du `tx_id` répartit les écritures d'un hyper-commerçant; le prix est de lire et fusionner plusieurs buckets.

7. **Pourquoi TWCS ?**  
   C'est une stratégie adaptée aux données temporelles à TTL : les SSTables sont regroupées par fenêtre, ce qui facilite la purge des périodes expirées.

8. **Que démontre le test CAP existant ?**  
   Le test enregistré compare `ONE`, `LOCAL_QUORUM` et `ALL` sur un Cassandra à un nœud. Il ne démontre pas une panne sur un cluster trois nœuds.

9. **Pourquoi Lua dans Redis ?**  
   Le script rend indivisibles le contrôle de déduplication et les mises à jour de vélocité/état, sans laisser un autre client s'intercaler.

10. **HyperLogLog donne-t-il un compte exact ?**  
    Non. Il estime une cardinalité avec peu de mémoire. Le test de 10 000 valeurs vérifie une erreur relative maximale de 2 % dans ce cas.

11. **Comment le projet repère-t-il un voyage impossible ?**  
    Redis conserve la dernière position et son timestamp dans un HASH; le code calcule distance Haversine puis vitesse.

12. **Que signifie `index-free adjacency` ?**  
    Après l'ancrage du nœud, le moteur peut suivre ses relations directement plutôt que de refaire des jointures relationnelles globales. La profondeur et le degré du graphe restent importants.

13. **Comment l'anneau est-il reconnu ?**  
    `CYPHER_CIRCULAR_RING` suit 3 à 5 relations `TRANSFERRED` vers le compte de départ et filtre temps, répétitions de nœuds et conservation approximative des montants.

14. **Comment une mule est-elle reconnue ?**  
    Le code compte les comptes qui ont partagé le même appareil ou la même IP; une IP proxy partagée renforce le signal.

15. **Pourquoi ne pas stocker le KYC dans Neo4j ?**  
    Dans le dépôt, le KYC est embarqué dans `customers` MongoDB; le graphe conserve les relations utiles aux parcours. C'est cohérent avec les accès montrés, mais le code ne fournit pas une justification métier exhaustive.

16. **Pourquoi `$jsonSchema` dans MongoDB ?**  
    Pour faire respecter côté moteur les champs requis, les types, plages et énumérations des alertes, clients et logs, y compris si un autre client écrit.

17. **Que veut dire ESR ?**  
    Equality, Sort, Range : ordonner un index composé en fonction des égalités, tris et plages de la requête ciblée.

18. **Que protège `writeConcern: majority` ?**  
    Il demande une confirmation par la majorité du Replica Set. Il améliore la durabilité d'une écriture mais peut échouer si la majorité n'est pas disponible.

19. **Comment interpréter précision et rappel ?**  
    La précision répond « parmi les alertes, combien sont frauduleuses ? »; le rappel répond « parmi les fraudes labellisées, combien sont détectées ? ». Les résultats mesurés sont ceux d'un jeu de 5 000 prédictions, pas une garantie générale.

20. **Le système bloque-t-il actuellement chaque fraude en moins de 100 ms ?**  
    Non démontré : il produit un score et une alerte, pas une réponse d'autorisation bancaire. Le benchmark de 5 000 scores a un p95 sous 100 ms, mais un maximum de 759,342 ms et ne couvre pas tout le trajet jusqu'à MongoDB.

### Cinq points faibles qu'un jury peut attaquer

1. **Le SLO est trop facilement résumé par le p95.** Le maximum enregistré dépasse 100 ms; la mesure exclut la publication de l'alerte et aucun essai 200k n'est fourni.
2. **Les règles Redis ne correspondent pas exactement au besoin formulé.** La fenêtre de comptage par compte est une minute, pas cinq minutes par carte; l'historique des pays distincts sur une heure est absent.
3. **La couverture de fraude organisée est incomplète.** Les anneaux et appareils/IP partagés sont implémentés; le commerçant compromis, les cartes et les identités KYC dans le graphe ne sont pas détectés par une règle dédiée.
4. **La haute disponibilité est asymétrique.** MongoDB a trois membres, mais Redpanda est mono-broker RF=1, Cassandra démarre par défaut avec un nœud et Redis/Neo4j n'ont pas de réplication configurée dans le compose de base.
5. **La preuve d'exploitation et de mesure reste partielle.** La reprise consumer mesurée est 35,14 s, le test CAP sauvegardé est mono-nœud, les mesures qualité portent sur 5 000 prédictions et le pipeline froid est seulement envisagé.

## Incohérences et éléments non vérifiés

| Sujet | Constat au regard du code |
|---|---|
| Version Python minimale | `README.md` et `pyproject.toml` indiquent Python ≥3.11, mais [src/common/retry.py](src/common/retry.py) utilise la syntaxe de paramètre de type `def retry_with_backoff[T]`, introduite en Python 3.12; Ruff cible aussi `py312`. Le plancher Python 3.11 est donc à revalider ou le code à adapter. |
| Noms des règles | Le code et les tests utilisent `CIRCULAR_FRAUD_RING`, `MULE_SHARED_DEVICE` et `PROXIMITY_BLACKLISTED`; ne pas les renommer oralement en supposant des alias. |
| Résumé de supervision | L'interface montre six moteurs en comptant PostgreSQL; `cluster_summary` compte cinq moteurs principaux et renvoie PostgreSQL séparément. |
| Fenêtres Redis | La configuration par défaut montre `velocity_window_ms=60 000` et `velocity_sum_window_ms=300 000`; ne pas présenter ces deux valeurs comme une seule fenêtre de cinq minutes. |
| 200k et blocage effectif | Non vérifiés/réalisés : les presets code sont 20k/100k/500k et l'application écrit des alertes, pas une décision de refus de paiement. |
| Commerçant compromis / pays distincts | Non trouvés dans le moteur de scoring; ne pas les présenter comme fonctionnalités. |
| Expiration Mongo TTL | L'index `expires_at` existe, mais les writes applicatifs consultés ne définissent pas cette date. |
| CAP sur trois nœuds | Le fichier de résultat enregistré indique un nœud et aucune phase dégradée. La présence de l'option `--with-node-failure` ne prouve pas qu'elle a été exécutée. |
| Archivage froid | S3/MinIO/Parquet est une proposition documentaire, pas une brique présente. |
| Exhaustivité API | Le rapport de test indique que toutes les combinaisons de filtres/limites n'ont pas été testées; les filtres `scenario`, `account_id` et `tx_id` séparés n'existent pas. |
| Analyse notebook | Les cellules du notebook consulté ne portent pas de résultat d'exécution; les preuves sont les JSON/CSV/PNG sauvegardés. |
| Fichiers et lisibilité | Tous les répertoires demandés et leurs fichiers applicatifs examinés sont présents et lisibles. Les données et dépendances ont été ignorées comme demandé. `RAPPORT_PROJET.md` n'existait pas au début de cette mission et est le seul fichier créé ici. |

## Conclusion à défendre

La formulation honnête est : **« J'ai construit et testé un prototype événementiel polyglotte qui calcule un score explicable, détecte plusieurs motifs de fraude et conserve des preuves d'investigation. Les intégrations et les scénarios testés sont fonctionnels dans l'environnement local. La cible stricte de décision bancaire en moins de 100 ms, le traitement de 200 000 transactions, la détection des commerçants compromis et certaines règles Redis ne sont pas encore démontrés ou implémentés. »**
