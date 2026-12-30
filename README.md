# Détection de Fraude Bancaire en Temps Réel — Persistance Polyglotte NoSQL

Projet académique (Master Data & IA, **INPT**) démontrant la maîtrise de la gestion distribuée, de la modélisation orientée requêtes et de l'administration de **4 moteurs NoSQL** complémentaires (**Apache Cassandra 5.0**, **Redis 8**, **Neo4j 5.26**, **MongoDB 8.0 Replica Set**) orchestrés par **Redpanda** (API Kafka sans ZooKeeper), avec **PostgreSQL 17** comme base témoin pour les benchmarks comparatifs.

---

## Architecture

- **Redpanda** (`transactions.raw`, `fraud.alerts`, `transactions.dlq`) : découplage asynchrone, élimination du *dual-write*, gestion des pannes partielles et DLQ.
- **Apache Cassandra 5.0** (*Wide-Column*) : historique immuable *append-only*, *time-bucketing* `(account_id, year_month)`, *salting* anti-*hot-partition* `(merchant_id, year_month, salt_bucket)`, `TWCS`, TTL 90 j, profil cluster 3 nœuds (`RF=3`, CAP).
- **Redis 8** (*Clé-Valeur*) : scripts **Lua atomiques**, `ZSET` (vélocité glissante), `HyperLogLog` (cardinalité O(1)), `HASH` (état compte + Haversine), `SET` (blacklists permanentes protégées par `volatile-lru`), déduplication `SET NX EX`, persistance hybride AOF + RDB.
- **Neo4j 5.26** (*Graphe*) : *index-free adjacency*, anneaux circulaires de transferts (3–5 sauts), réseaux de comptes mules (device/IP partagés), `shortestPath` vers compte blacklisté, `MERGE` idempotent.
- **MongoDB 8.0** (*Document*, **Replica Set `rs0` à 3 nœuds par défaut**) : *Embed vs Reference*, validation stricte `$jsonSchema`, indexation **ESR**, index partiel `OPEN`, index TTL sur les logs d'audit, `writeConcern: "majority"`, failover automatique.
- **PostgreSQL 17** (*Relationnel 3NF*, profil `benchmark`) : témoin SQL pour benchmarks objectifs.

Voir [docs/architecture.md](docs/architecture.md), [docs/data_modeling.md](docs/data_modeling.md), [docs/demo_guide.md](docs/demo_guide.md) et [docs/defense_qa.md](docs/defense_qa.md).

---

## Prérequis & Ports

- Docker Desktop (WSL 2) — cible 16 Go RAM (profil minimal 8 Go disponible via `docker-compose.minimal.yml`).
- Python ≥ 3.11 (`.venv` configuré en Python 3.15 avec pilotes compatibles pur Python pour Cassandra et PostgreSQL).
- Ports hôte par défaut (configurables dans `.env`) :
  - Redpanda : `19092` (Kafka), `9644` (Admin)
  - MongoDB Replica Set `rs0` : `27027`, `27028`, `27029`
  - Cassandra : `9042` (`9043`, `9044` en mode cluster 3 nœuds)
  - Redis : `6379`
  - Neo4j : `7476` (HTTP), `7689` (Bolt)
  - PostgreSQL (`benchmark`) : `5432`

---

## Démarrage rapide

### 1. Lancer l'infrastructure Docker

```powershell
# Windows PowerShell :
Copy-Item .env.example .env
.\scripts\up.ps1 -Mode default   # Stack NoSQL (Mongo RS 3 nœuds, Redpanda, Cassandra 1, Redis, Neo4j)
.\scripts\up.ps1 -Mode bench     # + PostgreSQL 17 pour les benchmarks
.\scripts\up.ps1 -Mode cluster   # Bascule Cassandra en cluster 3 nœuds (RF=3, CAP)
.\scripts\up.ps1 -Mode minimal   # Profil allégé (machine 8 Go RAM)
```

*(Sous Linux / macOS / Git Bash : `make up`, `make up-bench`, `make up-cluster`, `make up-minimal` ou `./scripts/up.sh`.)*

### 2. Générer les données synthétiques et lancer le pipeline

```powershell
.\.venv\Scripts\python.exe -m src.generator.producer --scale small --seed-stores --limit 5000 --inject-errors
.\.venv\Scripts\python.exe -m src.consumers.run_all --idle-stop 6 --predictions-out data/small/predictions_val.jsonl
.\.venv\Scripts\python.exe -m src.scoring.evaluate --ground-truth data/small/ground_truth.jsonl --predictions data/small/predictions_val.jsonl
```

Échelles disponibles : `--scale small` (20k tx), `--scale medium` (100k tx), `--scale large` (500k tx).

### 3. Lancer les tests et la suite de benchmarks

```powershell
.\.venv\Scripts\python.exe -m pytest -v
.\.venv\Scripts\python.exe -m benchmarks.run_all --scale small --write-limit 5000 --mongo-docs 20000
```

Les résultats sont générés dans `benchmarks/results/` (`summary.md`, JSON, CSV et graphiques PNG dans `plots/`).

### 4. Démonstrations « Live » pour la soutenance

```powershell
.\.venv\Scripts\python.exe demos\monitor_cli.py --once
.\.venv\Scripts\python.exe demos\demo_01_chaos_mongo_failover.py
.\.venv\Scripts\python.exe demos\demo_02_cassandra_cap_and_hot_partition.py --rows 800
.\.venv\Scripts\python.exe demos\demo_03_redis_internals.py
.\.venv\Scripts\python.exe demos\demo_04_mongo_explain_and_validation.py
.\.venv\Scripts\python.exe demos\demo_05_neo4j_fraud_ring.py
.\.venv\Scripts\python.exe demos\demo_06_dlq_and_idempotence.py
```

### 5. Console Web Anti-Fraude & Supervision NoSQL

Une interface web légère (**FastAPI** + **Tailwind / Chart.js / Cytoscape.js**) est disponible dans `webapp/` *(nécessite `fastapi` et `uvicorn` installés dans `.venv`)* :

```powershell
.\webapp\run.ps1
```

Ouvrir ensuite **http://localhost:8000** :
1. **Dashboard Exécutif** : KPIs en direct (volume Cassandra, alertes `OPEN`, F1, latence Redis, état cluster) et graphiques.
2. **Centre d'Investigation (MongoDB)** : filtrage d'alertes, dossier KYC embarqué, preuves Redis/Neo4j et actions persistées (`fraud_alerts` + `analyst_audit_logs`, mise en blacklist optionnelle).
3. **Explorateur de Réseau (Neo4j)** : graphe interactif multi-sauts, requête Cypher et temps de réponse en ms.
4. **Simulateur Redpanda & DLQ** : injection de transactions ou scénarios de fraude (`CARDING`, `IMPOSSIBLE_TRAVEL`, `CIRCULAR_RING`, `CORRUPT_DLQ`) et suivi DLQ.
5. **Supervision & Benchmarks** : état temps réel des 6 moteurs (y compris membres `rs0`, lag Redpanda, état `DOWN` toléré) et résultats/graphiques `benchmarks/results/`.

### Arrêt & nettoyage

```powershell
.\scripts\down.ps1                # Arrêt (volumes conservés)
.\scripts\down.ps1 -PurgeVolumes  # Arrêt + suppression complète des volumes
```

---

## Arborescence

```text
docker-compose.yml                    # Stack principale (Mongo RS 3 nœuds, Redpanda, Cassandra, Redis, Neo4j, PG benchmark)
docker-compose.cassandra-cluster.yml  # Override cluster Cassandra 3 nœuds (RF=3)
docker-compose.minimal.yml            # Override machine 8 Go RAM
init/                                 # Scripts d'initialisation idempotents (6 services)
src/
  config/                             # Chargement centralisé .env
  common/                             # Clients résilients, schémas Pydantic, geo, hashing, retries, DLQ
  generator/                          # Générateur synthétique Zipf + 5 scénarios + ground truth séparé
  consumers/                          # Cassandra, Redis (+ scripts Lua), Neo4j, MongoDB, PostgreSQL
  scoring/                            # Requêtes Cypher, règles explicables, moteur temps réel, évaluation
  monitoring/                         # Sondes de santé et lag Redpanda
benchmarks/                           # 6 benchmarks reproductibles, notebook analysis.ipynb, results/
demos/                                # 6 démos interactives + monitor_cli.py (rich)
docs/                                 # Documentation complète en français
tests/                                # Tests unitaires et d'intégration pytest
webapp/                               # Console web FastAPI + HTML/JS (Dashboard, Investigation, Graphe, Simulateur, Supervision)
```
