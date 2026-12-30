# Rapport de campagne de tests

Campagne exécutée le 23 décembre 2026. Ce rapport distingue les contrôles réellement
exécutés des contrôles encore à effectuer. Aucun volume ni conteneur n'a été supprimé.

## Phase 0 — État initial

| Test | Statut | Preuve |
|---|---|---|
| Services Docker demandés | PASS | `docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"` : `fraud-redpanda`, `fraud-mongo-1/2/3`, `fraud-cassandra`, `fraud-redis`, `fraud-neo4j` et `fraud-postgres` tous `Up ... (healthy)`. PostgreSQL est actif. |
| Healthchecks | PASS | `docker inspect --format ...` sur les 8 conteneurs : tous répondent `healthcheck=configured healthy`. |
| Replica set MongoDB | PASS | Contrôle `MongoReplicaRouter.replica_status()` : `rs0`, `mongo-1 PRIMARY`, `mongo-2 SECONDARY`, `mongo-3 SECONDARY`, santé `1.0` chacun. |
| Ressources | INFO | `docker stats --no-stream` : Cassandra `1.301 GiB / 1.5 GiB` (86,73 %), Neo4j `739,3 MiB / 1,25 GiB` (57,76 %), MongoDB `229–279 MiB / 512 MiB`; les autres services du projet sous 22 %. |
| Pytest pré-changement | PASS | `.venv\Scripts\python.exe -m pytest -v` : `8 passed in 20.17s`. |
| Ruff pré-changement | PASS | `.venv\Scripts\python.exe -m ruff check src demos benchmarks tests webapp` : `All checks passed!`. |
| Vérification de types | BLOQUÉ | `.venv\Scripts\python.exe -m mypy src demos benchmarks tests webapp` et `.venv\Scripts\python.exe -m pyright ...` : `No module named mypy` / `No module named pyright`; `Get-Command pyright` ne trouve pas de commande. Aucune vérification de types revendiquée. |

## Phases suivantes

## Phase 1 — Parcours de démonstration

| Test | Statut | Preuve |
|---|---|---|
| Parcours complet répété deux fois après le correctif commerçant | PASS | Commande PowerShell `@'…'@ \| .\.venv\Scripts\python.exe -` : invoque le service du simulateur, le vrai producteur Redpanda et `drain_pipeline_once()`, puis attend les résultats par polling borné à 30 s. Deux parcours consécutifs, tags `1593A469` et `251A7820`. Chacun : 11 transactions légitimes/fraudes écrites (1 LEGIT sans alerte, 8 CARDING → 3 alertes `CARDING_VELOCITY_COUNT`, 2 IMPOSSIBLE_TRAVEL → 1 alerte `IMPOSSIBLE_TRAVEL`), plus 1 JSON corrompu livré à la DLQ; aucune erreur pipeline. Les 11 IDs sont lisibles dans Cassandra. |
| Consumer continue après JSON corrompu | PASS | Dans chaque parcours final, le JSON tagué `TEST_FINAL_CORRUPT_<tag>` est publié avant les transactions métier. Logs : `JSONDecodeError`/`Message routé vers DLQ`, puis les consumers traitent les transactions suivantes; les alertes Carding/Voyage sont persistées. Le payload tagué est retrouvé dans `transactions.dlq`. |
| Investigation et blacklist après le correctif | PASS | Dans les deux parcours finaux, une alerte Carding passe `OPEN → INVESTIGATING → CONFIRMED_FRAUD`; le commentaire `TEST_FINAL_<tag>_investigation` est dans `analyst_audit_logs`. Le compte et le device correspondant apparaissent dans `blacklist:accounts` / `blacklist:devices`. |
| Investigation et blacklist « 1 clic » | PASS | Même commande : `ALT-9DA3A4C9-B32` passe de `OPEN` à `INVESTIGATING` puis `CONFIRMED_FRAUD`; Mongo conserve 3 entrées d'audit avec commentaires `TEST_`; l'account `TEST_SIM_1_CARDING_B3262A85` et son appareil `DEV-SIM-BA03FDB5F6A6` sont présents dans les deux sets Redis. |
| JSON corrompu et DLQ | PASS | Publication sur `transactions.raw`; consumer live route `JSONDecodeError` à `transactions.dlq`. Logs : Cassandra/Redis/Neo4j chacun `errors=1, dlq_sent=1`; pipeline `errors={}` et arrêt normal après inactivité. L'enveloppe a été retrouvée par polling borné à 30 s. Les messages DLQ sont conservés dans le topic Kafka append-only. |
| Cinq vues web et ressources | PASS | Playwright sur `http://127.0.0.1:8000/`: Dashboard 5 KPI et 3 graphiques Chart.js ; Investigation 12 lignes et fiche détail ; Graphe 3 canvases, échantillons présents ; Simulateur 3 entrées DLQ ; Supervision 6 moteurs et 6 PNG chargés. Console errors=0, erreurs page=0, réponses HTTP ≥400=0, requêtes échouées=0. Avertissement non bloquant Tailwind CDN (« should not be used in production »). |
| Graphe réel affiché | PASS | `GET /api/graph/ACC-000058` : `found=true`, 9 nœuds, 9 arêtes, 9 IDs uniques de chaque type, Cypher renvoyé, `elapsed_ms=76.45`. |
| Captures d'écran | PASS avec réserve | Cinq captures fraîches après nettoyage ont été affichées dans la conversation via Playwright (`screenshotPage`) : Dashboard, Investigation, Graphe réel recentré, Simulateur/DLQ, Supervision. Les PNG locaux [dashboard.png](test-artifacts/phase1/dashboard.png), [investigation.png](test-artifacts/phase1/investigation.png), [graph.png](test-artifacts/phase1/graph.png), [simulator.png](test-artifacts/phase1/simulator.png), [supervision.png](test-artifacts/phase1/supervision.png) datent d'avant le correctif commerçant et ne sont pas les captures finales. |
| Défaut trouvé avant correction | FAIL → corrigé et retesté | Une exécution initiale du simulateur réutilisait `DEV-SIM-001` et `41.105.20.42`. Après blacklist du device par le scénario Carding, un compte simulé `LEGIT` était alerté (`BLACKLIST_HIT`, `MULE_SHARED_DEVICE`, `MULE_SHARED_IP`, `PROXIMITY_BLACKLISTED`). Correction minimale dans `webapp/services.py` : identité appareil/IP unique par invocation, stable entre les transactions d'un même scénario. Non-régression `tests/test_webapp_simulator.py` : `1 passed`; le rejeu réel après blacklisting ne déclenche pas d'alerte légitime. |

## Phase 2 — Tests automatisés

| Test | Statut | Preuve |
|---|---|---|
| Redis Lua sous concurrence et rejeu du même `tx_id` | PASS | `.\.venv\Scripts\python.exe -m pytest -v tests\test_redis_lua_and_utils.py ...` : `test_redis_lua_velocity_is_atomic_under_concurrent_replays PASSED`; 32 événements distincts envoyés deux fois simultanément, 32 nouveaux + 32 doublons, fenêtre et compteur d'état restent à 32. Le test existant vérifie aussi `ZCARD=6` et `tx_count=6` après rejeu. |
| Redis HyperLogLog 10 000 éléments | PASS | Test automatisé impose erreur relative ≤2 %. Mesure indépendante : `PFCOUNT=10016`, erreur `0.16 %`. |
| Redis `SET NX EX` et clés blacklist sans TTL | PASS | `test_redis_set_nx_ex_is_idempotent_and_blacklists_have_no_ttl PASSED` : premier `SET` réussi, rejeu refusé, TTL fini de la clé de déduplication ; clés blacklist `accounts`, `devices`, `ips` à `TTL=-1`. Les membres `TEST_` sont retirés en fin de test. |
| MongoDB `$jsonSchema` | PASS | `test_mongo_json_schema_rejects_invalid_alert PASSED` vérifie maintenant explicitement `WriteError.code == 121`. |
| MongoDB `explain()` ESR et partiel | PASS | `test_mongo_explain_uses_esr_and_open_partial_indexes PASSED` : plans forcés sur `ix_alerts_esr_status_score_date` et `ix_alerts_partial_open`, présence vérifiée de `IXSCAN` et du nom d’index dans le plan gagnant. |
| Neo4j anneau, mule, proximité et compte légitime isolé | PASS / INFO | `test_neo4j_ring_mule_and_proximity_queries PASSED` : ring 3 sauts, partage device/IP à 3 comptes, proximité blacklistée à 2 sauts; compte isolé sans ring/proximité, device/IP chacun à 1 compte, IP non proxy. Le code réel est `CIRCULAR_FRAUD_RING`, pas le nom demandé `FRAUD_RING_CIRCULAR`; le projet utilise aussi `MULE_SHARED_DEVICE` et `PROXIMITY_BLACKLISTED`. |
| Neo4j `MERGE` idempotent | PASS | `test_neo4j_merge_replay_does_not_duplicate_nodes_or_relationships PASSED` : rejeu d'un transfert `TEST_` laisse un seul `ProcessedTx`, une arête transfert/paiement et un compteur device/IP égal à 1. |
| Cassandra time bucket, `salt_bucket`, TTL | PASS | `test_cassandra_time_bucket_salt_bucket_and_table_ttl PASSED` : écritures/lectures par compte/mois, commerçant/mois/salt et `tx_id`; les 4 tables ont `default_time_to_live` égal à la configuration. |
| Mongo alerte rejouée | PASS | `test_mongo_alert_upsert_is_idempotent_for_replayed_tx_id PASSED` : premier upsert nouveau, second non nouveau, un document d'alerte et un audit. |
| JSON invalide vers DLQ | PASS | `test_corrupt_redpanda_message_reaches_transactions_dlq PASSED` : message `TEST_CORRUPT_` publié à Redpanda, consumer Redis routant vers `transactions.dlq`; enveloppe vérifiée avec `source_topic` et `JSONDecodeError` sous timeout de 30 s. Le message Kafka est append-only et reste conservé. |
| Suite d'intégration ciblée | PASS | Commande pytest ci-dessus : `16 passed, 1 warning in 38.17s`. Avertissement Cassandra Driver : paramètres d'exécution legacy dépréciés. Le test de non-régression du simulateur a aussi passé séparément (`1 passed in 1.12s`). |
| Ruff après ajouts | PASS | `.\.venv\Scripts\python.exe -m ruff check src demos benchmarks tests webapp` : `All checks passed!` (après suppression de deux imports inutilisés signalés par le premier lint). |
| Suite complète finale | PASS | `.venv\Scripts\python.exe -m pytest -v` : `22 passed, 1 warning in 42.13s`, y compris tests d'intégration live, contrat API et régression du simulateur. Avertissement Cassandra Driver : paramètres d'exécution legacy dépréciés. |
| Ruff final | PASS | `.venv\Scripts\python.exe -m ruff check src demos benchmarks tests webapp` : `All checks passed!`. |

## Phase 3 — API

| Test | Statut | Preuve |
|---|---|---|
| Routes nominales et structure JSON | PASS | Requêtes HTTP réelles avec `urllib` à `127.0.0.1:8000` : `/api/health`, `/api/dashboard`, `/api/supervision`, `/api/alerts`, détail, `/api/audit-logs`, `/api/graph/samples`, graphe, `/api/simulate`, `/api/pipeline/process`, `/api/dlq`, `/api/benchmarks` et ressources statiques répondent avec les structures attendues. |
| Codes invalides et limites | PASS | HTTP observés : détail/action d'alerte absente `404`; statut query/action invalide, scénario inconnu, montant nul, `min_score=101`, `page=0`, `page_size=101`, `depth=0/4`, `dlq limit=0/51`, audit `limit=201` → `422`; limite valide `page_size=100`, profondeur 1/3, DLQ 1/50, audit 1/200 → `200`. Aucun `500` pour ces entrées. |
| Statuts de création et d'action | PASS | POST simulate légitime et carding → `201`; traitement pipeline → `200`; action → `200`, `OPEN → INVESTIGATING → FALSE_POSITIVE` persisté. |
| Pagination et filtres combinés | PASS | `page=1&page_size=1` et page 2 ont des IDs distincts; filtre combiné `OPEN + CARDING_VELOCITY_COUNT + min_score=50 + account_id/search` retourne 3 résultats correspondant au compte demandé. |
| KPI comparés directement aux bases | PASS | Avant simulation : API `alerts=168`, `open=163`, `cassandra_tx=5066`; requêtes Mongo/Cassandra directes : `168`, `163`, `5066`. Simulateur arrêté lors de cette comparaison. |
| Graphe ring/mule/légitime/inexistant | PASS | Ring réel : 9 nœuds / 9 arêtes; mule : 50 / 60; compte légitime simulé isolé : 4 / 3 avec un seul nœud `Account`; inexistant → `found=false`, listes vides. Cypher et `elapsed_ms` présents; IDs uniques vérifiés. Le compte légitime après correction a `63.97 ms`. |
| Supervision et ressources bench | PASS | `/api/supervision` : 5/5 moteurs UP; `rs0` montre 1 PRIMARY et 2 SECONDARY. Les 6 routes `/plots/*.png` répondent toutes HTTP 200; fichier absent → 404 attendu. |
| Non-régression contrat API | PASS | `pytest -v tests\test_webapp_api_contract.py tests\test_webapp_simulator.py` : `6 passed in 2.97s`; Ruff complet : `All checks passed!`. |
| Défaut trouvé/corrigé : graphe simulé partagé | FAIL → corrigé et retesté | Première requête graphe d'un compte `LEGIT` renvoyait 47 nœuds/60 arêtes, causé par le commerçant partagé `MRC-0000`. `webapp/services.py` attribue maintenant aussi un commerçant propre à l'invocation. Rejeu HTTP : compte légitime 4 nœuds/3 arêtes, sans autre compte; régression ajoutée à `tests/test_webapp_simulator.py`. |
| Temps de réponse >1 s | PASS après correctif (FAIL avant) | Les mesures historiques étaient `/api/dashboard` 14 833 ms et `/api/supervision` 7 447 ms; le diagnostic, les corrections et les nouvelles mesures sous 200 ms figurent dans « Correctifs ciblés — latence, Redis et responsive ». Le délai du pipeline (`/api/pipeline/process` 17 740 ms) n'a pas été modifié. |
| Exhaustivité du contrat API demandé | NON TESTÉ / écart d'API | Routes et cas représentatifs ci-dessus ont été testés, mais pas chaque combinaison nominale/erreur/limite de chaque endpoint. Investigation expose `rule` et `search` générique, pas des filtres distincts `scenario`, `account_id` et `tx_id`; le test combiné utilisait `rule` + `search`. Ces paramètres distincts ne sont pas ajoutés sans accord. |

## Phase 4 — Résilience

| Test | Statut | Preuve |
|---|---|---|
| Consumer tué pendant l'envoi, puis redémarré | PASS intégrité / FAIL délai 30 s | Producteur a envoyé 40 messages pour 20 `tx_id` `TEST_RESTART_8A4DF880_*`; processus `python -m src.consumers.run_all` arrêté par `Stop-Process -Id <PID>` après le début de l'envoi. Reprise `python -m src.consumers.run_all --idle-stop 16` → code 0, `errors={}`. Vérifications directes : Cassandra 20/20 IDs, Redis 20 clés avec `ZCARD=1` et `tx_count=1`, Neo4j 20 `ProcessedTx`, Mongo 0 alerte légitime. Aucune perte ni double comptage final. Le redémarrage complet a pris 35,14 s (>30 s); un essai `--idle-stop 1.2` s'est terminé avant le timeout de session Kafka de 15 s et a laissé du lag jusqu'à la reprise plus longue. |
| Arrêt du PRIMARY MongoDB | PASS | `docker stop fraud-mongo-1`; `rs.status()` a élu `mongo-2:27017` PRIMARY (mongo-3 SECONDARY, mongo-1 indisponible). GET `/api/alerts?page=1&page_size=1` → 200 pendant l'élection. `docker start fraud-mongo-1`; les 3 membres sont revenus `health=1`, un PRIMARY/deux SECONDARY (mongo-2 reste PRIMARY). |
| Arrêt puis reprise Redis | PASS après correctif (FAIL avant) | Historique pré-correctif : `/api/supervision` dépassait 22 s. Nouvel essai réel `docker stop fraud-redis` après préchauffage : HTTP 200 en 66,5 ms, `redis.ok=false`, `cluster=4/5`; `docker start fraud-redis` puis healthcheck `healthy`. Les tentatives intermédiaires ont révélé le retry par défaut, détails dans « Correctifs ciblés ». |
| Arrêt puis reprise Neo4j | PASS | `docker stop fraud-neo4j`; `/api/health` 200, `/api/supervision` 200 avec `cluster_summary=4/5` et `neo4j.ok=false`; graphe d'un compte inexistant renvoie HTTP 200, `ok=false`, erreur de connexion et listes `nodes`/`edges` vides (4 062 ms), sans crash. Après `docker start fraud-neo4j`, supervision 200 et 5/5 moteurs UP. |

## Phase 5 — Affichage responsive

| Test | Statut | Preuve |
|---|---|---|
| Cinq vues à 1920×1080 | PASS | Playwright via CDP, viewport navigateur exactement `innerWidth=1920`, `innerHeight=1080`; Dashboard, Investigation, Graphe, Simulateur ont `documentScrollWidth=1920`, Supervision 1914 (scrollbar), sans débordement horizontal. |
| Cinq vues à 1366×768 | PASS après correctif (FAIL partiel avant) | Playwright via CDP, `innerWidth=1366`, `innerHeight=768`; pour chacune des cinq vues `documentClientWidth=documentScrollWidth=1366`. |
| Cinq vues à 390×844 | PASS après correctif (FAIL avant) | Playwright via CDP, `innerWidth=390`, `innerHeight=844`; pour chacune des cinq vues `documentClientWidth=documentScrollWidth=390`. Le menu burger ouvre le panneau et la sélection d'une vue le replie. |
| Graphiques et erreurs navigateur après nettoyage | PASS | Sur les cinq vues : Chart.js 3/3 graphiques, Graphe Cytoscape 3 canvas, Supervision 6 PNG chargés; `consoleErrors=[]`, `failedResponses=[]`. Les cinq vues ont été capturées après nettoyage et affichées dans la conversation. |

## Correctifs ciblés — latence, Redis et responsive (23 décembre 2026)

| Vérification | Statut | Preuve |
|---|---|---|
| Cause des latences Mongo | PASS — cause isolée | Diagnostic Python de `socket.getaddrinfo("mongo-1", 27017)` : `gaierror`, `mongo_dns_ms=7282.5`; constructeur `MongoReplicaRouter=7329.4 ms`, puis `replica_status=0.8 ms` et requête Mongo `2.7 ms`. La résolution DNS Docker bloquait chaque nouveau routeur depuis Windows. |
| Routeur Mongo et pools partagés | PASS | Après routage direct Windows et création des clients une fois dans le lifespan FastAPI : `router_init_ms=86.7; mode=direct-router`, `rs0_members=3`, `status_ms=2.0`. Redis, Neo4j et Cassandra partagent aussi leurs clients/sessions jusqu'au shutdown. |
| Latences HTTP finales | PASS — toutes <200 ms | Commande de mesure Python via `urllib.request` sur `/api/dashboard`, `/api/supervision`, `/api/alerts?page=1&page_size=20`, `/api/audit-logs?limit=40`, puis Dashboard/Supervision à nouveau : HTTP 200, respectivement `141.6`, `21.6`, `8.3`, `22.2`, `4.4` ms. Mesure avant l'optimisation de concurrence : le premier Dashboard avait atteint `229.6 ms`; les probes des consumer groups ont ensuite été lancées en parallèle des autres moteurs. Profil direct après optimisation : supervision `98.2 ms`, agrégations Dashboard avec supervision en cache `9.5 ms`. |
| Redis supervision à l'arrêt | PASS après correctif | Essai réel avec `docker stop fraud-redis` après préchauffage : `HTTP 200; wall_ms=66.5; redis.ok=False; cluster={'up': 4, 'total': 5}`. Puis `docker start fraud-redis`; `restored_health=healthy`; contrôle après reprise : supervision HTTP 200 en `192.5 ms`, `redis.ok=True`, `cluster=5/5`. |
| Cause du délai Redis initial | FAIL → corrigé et retesté | Avec `redis-py 8.2.1`, `retry_on_timeout=False` seul laissait `Retry._retries=10`; probe direct sur une connexion déjà utilisée : `latency_ms=20114.18`. L'API dépassait alors le timeout client de 5 s. Le client de supervision fixe maintenant `socket_connect_timeout=1.5`, `socket_timeout=1.5`, `retry_on_timeout=False` et une politique explicite `max_retries=0`; vérification de configuration : `socket_connect_timeout=1.5; socket_timeout=1.5; retries=0`. |
| Layout Dashboard et navigation mobile | PASS | Playwright via CDP sur les cinq vues. À 1366×768 : toutes `clientWidth=scrollWidth=1366`; à 390×844 : toutes `clientWidth=scrollWidth=390`, burger `menuOpened=true`, sélection `menuClosed=true`. `consoleErrors=[]`, réponses HTTP ≥400 `[]`, requêtes échouées `[]`. |
| Non-régressions et lint | PASS | `.venv\Scripts\python.exe -m pytest -v` : `25 passed, 1 warning in 6.75s` (warning Cassandra Driver préexistant sur les paramètres d'exécution legacy). `.venv\Scripts\python.exe -m ruff check src demos benchmarks tests webapp` : `All checks passed!`. Pylance : aucun diagnostic de type dans les fichiers modifiés; un avertissement non bloquant d'itérateur `_port` non utilisé demeure dans `src/common/mongo_client.py`. |

## Bilan, nettoyage et checklist de soutenance

Les deux parcours de démonstration finaux ont maintenant réussi deux fois de suite après les correctifs device/IP/merchant; leurs données, ainsi que les données `TEST_` antérieures identifiées, ont ensuite été nettoyées et vérifiées. Aucun résultat n'est présenté comme « 100 % sans bug ».

### Défauts bloquants corrigés

- **Identités partagées par le simulateur** — chaque invocation réutilisait le même device/IP, puis le même merchant `MRC-0000`; blacklist ou graphe d'un test contaminait les scénarios suivants. `webapp/services.py` génère maintenant un device, une IP et un merchant propres à chaque invocation et stables au sein de celle-ci. Non-régression dans `tests/test_webapp_simulator.py`; le graphe légitime final est isolé.
- **Contrat HTTP imprécis** — certaines entrées invalide/missing-alert ne donnaient pas le code attendu. `webapp/app.py` valide les paramètres et mappe la création à 201, l'alerte absente à 404 et l'entrée invalide à 422; `webapp/services.py` renvoie `not_found` explicitement. Couverture `tests/test_webapp_api_contract.py` et requêtes HTTP réelles décrites en phase 3.
- **Noms de règles** — aucun correctif requis : le code ring existant est `CIRCULAR_FRAUD_RING`; c'est différent du libellé `FRAUD_RING_CIRCULAR` dans la demande.
- **Latence API** — `socket.getaddrinfo` tentait de résoudre le nom Docker-only `mongo-1` pendant 7,28 s à chaque création du routeur. Sur Windows, le routeur utilise directement les ports déjà configurés; les clients Mongo/Redis/Neo4j/Cassandra sont réutilisés via lifespan. Dashboard et supervision ont un cache mémoire de 2,5 s; les probes de consumer lag se chevauchent avec les autres checks. Nouvelles latences HTTP : 4,4–141,6 ms.
- **Redis fail-fast** — le client Redis 8 appliquait dix retries malgré `retry_on_timeout=False`. Le probe de supervision a désormais les timeouts 1,5 s et zéro retry explicite. L'arrêt réel du conteneur a donné HTTP 200 / `redis.ok=false` en 66,5 ms; Redis a été redémarré et contrôlé healthy.
- **Responsive** — menu latéral tiroir avec burger sous 1024 px; conteneurs de grilles/graphiques contraints par `min-w-0` et overflow horizontal masqué. Mesures CDP : aucune largeur de scroll supplémentaire dans les cinq vues à 1366×768 et 390×844.

### Éléments restant explicitement incomplets

- **FAIL** — consumer récupère les données sans perte/doublon, mais délai de reprise complet mesuré 35,14 s, au-delà de la cible de polling 30 s.
- **RISQUE** — les données de supervision autres que Redis peuvent dater de 2,5 s au maximum; le probe Redis, lui, est exécuté à chaque appel.
- **NON TESTÉ** — chaque combinaison nominale/erreur/limite de tous les endpoints; filtres distincts `scenario`, `account_id`, `tx_id` non exposés par l'API actuelle.
- **BLOQUÉ / résidu contrôlé** — baseline pré-campagne de `DEV-SIM-001` inconnue. Aucun seed correspondant trouvé dans `data/`; le membre est conservé inchangé (`SISMEMBER=1`) au lieu d'être supprimé.
- **NON TESTÉ** — captures locales finales dans `test-artifacts/`; les cinq nouvelles captures sont affichées dans la conversation, mais les PNG locaux restent pré-correctif.
- **BLOQUÉ** — mypy et pyright absents du venv/chemin; aucune validation de types revendiquée.

### Checklist du jour J

1. Démarrer Docker Desktop et vérifier `docker compose ps` (tous les moteurs healthy, PostgreSQL si utilisé).
2. Vérifier `rs0` : exactement 1 PRIMARY et 2 SECONDARY; confirmer lag consommateur à 0.
3. Démarrer l'API/webapp et vérifier `/api/health`, puis la page Dashboard.
4. Ouvrir les vues requises et confirmer les graphiques/Cytoscape; les cinq vues ont été contrôlées à 1366×768 et 390×844.
5. Faire un essai LEGIT, un Carding et un Voyage impossible; vérifier les transactions en base et les alertes avant la soutenance.
6. Pour les alertes : ouvrir détail, commenter/changer le statut, puis confirmer audit et blacklist si nécessaire.
7. La supervision détecte maintenant l'indisponibilité Redis en moins de 2 s; éviter néanmoins tout arrêt de moteur pendant la démo.

### Nettoyage vérifié

| Données ciblées | Statut | Preuve |
|---|---|---|
| MongoDB `fraud_alerts` et `analyst_audit_logs` | PASS | Suppression ciblée pour les comptes `TEST*`/`SIM-VERIFY-001` : 41 alertes et 55 logs; vérification ensuite : 0 alerte et 0 audit pour ces comptes/alertes. |
| Cassandra | PASS | 117 lignes identifiées dans les partitions des comptes test supprimées avec leurs clés primaires dans les tables compte, `tx_id`, commerçant bucketé et non bucketé; relecture des partitions ciblées : 0 ligne. |
| Neo4j | PASS | 47 nœuds Account test et 117 `ProcessedTx` supprimés; 142 nœuds adjacents supprimés uniquement s'ils étaient devenus orphelins. Vérification : 0 Account test. Nœuds partagés non orphelins conservés. |
| Redis | PASS avec résidu | 100 clés avec identifiants exacts de test supprimées; 5 memberships account et 4 device de test retirés. 0 clé d'état test restante. `DEV-SIM-001` conservé volontairement (baseline inconnue). |
| Redpanda Kafka | BLOQUÉ pour nettoyage | Les messages déjà publiés dans `transactions.raw` et `transactions.dlq` restent dans les topics append-only; aucun topic ou volume supprimé. |
| État final services / données de référence | PASS | `docker ps`: les 8 conteneurs projet sont healthy; webapp `/api/health` → HTTP 200. Supervision après nettoyage : 5/5 moteurs UP, `rs0` un PRIMARY/deux SECONDARY, lag des cinq consumer groups à 0; Cassandra 5 000 transactions, Mongo 138 alertes. |
