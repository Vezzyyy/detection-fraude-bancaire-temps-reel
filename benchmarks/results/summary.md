# Rapport de Benchmarks (Résultats réellement mesurés)

- **Date (UTC)** : `2026-12-22T22:14:01.965724+00:00`
- **Échelle** : `small`

## 1. Multi-sauts : Neo4j (Cypher) vs PostgreSQL (CTE récursive)

| Sauts | Neo4j p50 (ms) | Neo4j p95 (ms) | PG p50 (ms) | PG p95 (ms) | Speedup p95 | Écarts |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 2.711 | 5.02 | 3.105 | 4.032 | **0.8×** | 0 |
| 3 | 3.539 | 4.668 | 4.663 | 6.905 | **1.48×** | 0 |
| 4 | 3.056 | 4.156 | 4.29 | 5.687 | **1.37×** | 0 |

## 2. Débit d'écriture massif : Cassandra vs PostgreSQL

| Moteur | Transactions | Temps (s) | Débit (tx/s) | Batch p95 (ms) | Disque (Mo) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Cassandra 5.0 | 5000 | 1.892 | **2643.3** | 53.564 | 0.63 |
| PostgreSQL 17 | 5000 | 8.105 | 616.9 | 253.817 | 2.19 |

## 3. Fenêtre glissante vélocité : Redis vs Cassandra vs PostgreSQL

| Moteur | p50 (ms) | p95 (ms) | p99 (ms) |
| :--- | ---: | ---: | ---: |
| Redis (ZSET + Lua) | **0.999** | **1.536** | **2.481** |
| Cassandra (range) | 11.94 | 14.052 | 15.957 |
| PostgreSQL (B-Tree) | 2.557 | 3.773 | 4.91 |

## 4. Impact de l'indexation MongoDB (`explain("executionStats")`)

| Stratégie | Plan | Docs examinés | Retournés | Temps (ms) | Taille index (Ko) |
| :--- | :--- | ---: | ---: | ---: | ---: |
| Sans index | `SORT -> COLLSCAN` | 20000 | 25 | 4.0 | 0 |
| Index ESR | `LIMIT -> FETCH -> IXSCAN` | 25 | 25 | 1.0 | 312.0 |
| Index partiel `OPEN` | `LIMIT -> FETCH -> IXSCAN` | 25 | 25 | 1.0 | 36.0 |

## 5. Cassandra Tunable Consistency (1 nœud(s))

| Cohérence | Écriture OK % | Écriture p95 (ms) | Lecture OK % | Lecture p95 (ms) |
| :--- | ---: | ---: | ---: | ---: |
| `ONE` | 100.0% | 16.484 | 100.0% | 17.957 |
| `LOCAL_QUORUM` | 100.0% | 17.017 | 100.0% | 18.409 |
| `ALL` | 100.0% | 16.067 | 100.0% | 16.715 |

## 6. Qualité de détection & latence de scoring

- **Précision** : `0.8551` | **Rappel** : `0.9752` | **F1** : `0.9112`
- **Latence scoring** : p50=`8.223 ms`, p95=`17.956 ms`

| Scénario | Total | Détectés | Taux (%) |
| :--- | ---: | ---: | ---: |
| `CARDING_VELOCITY` | 39 | 36 | 92.31% |
| `FRAUD_RING_CIRCULAR` | 11 | 11 | 100.0% |
| `IMPOSSIBLE_TRAVEL` | 15 | 15 | 100.0% |
| `LEGIT` | 4879 | 20 | 0.41% |
| `MULE_NETWORK` | 20 | 20 | 100.0% |
| `PROXIMITY_CONTAGION` | 36 | 36 | 100.0% |
