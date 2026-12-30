# =============================================================================
# Makefile — Détection de fraude bancaire temps réel (Linux / macOS / Git Bash)
# Sous Windows PowerShell sans make, utiliser .\scripts\up.ps1 et .\scripts\down.ps1
# =============================================================================

COMPOSE      = docker compose
BASE         = -f docker-compose.yml
CASS_CLUSTER = -f docker-compose.cassandra-cluster.yml
MINIMAL      = -f docker-compose.minimal.yml
PYTHON      ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)

.PHONY: help env up up-bench up-cluster up-minimal down clean ps status \
        venv install test bench-small demo-monitor

help:
	@echo "Cibles disponibles :"
	@echo "  make env          - Copie .env.example vers .env s'il n'existe pas"
	@echo "  make up           - Démarre le profil default (Mongo RS 3 nœuds, Redpanda, Cassandra 1, Redis, Neo4j)"
	@echo "  make up-bench     - Démarre le profil default + PostgreSQL 17 (benchmarks)"
	@echo "  make up-cluster   - Bascule Cassandra en cluster 3 nœuds (RF=3, CAP)"
	@echo "  make up-minimal   - Démarre le profil allégé pour machine 8 Go RAM"
	@echo "  make down         - Arrête tous les conteneurs (données conservées)"
	@echo "  make clean        - Arrête et supprime les volumes (reset complet)"
	@echo "  make status       - État des conteneurs et Replica Set MongoDB"
	@echo "  make venv         - Crée .venv et installe les dépendances Python"
	@echo "  make test         - Lance pytest"
	@echo "  make bench-small  - Lance la suite complète de benchmarks (échelle small)"

env:
	@test -f .env || (cp .env.example .env && echo ".env créé depuis .env.example")

up: env
	$(COMPOSE) $(BASE) up -d --wait
	@$(MAKE) --no-print-directory status

up-bench: env
	$(COMPOSE) $(BASE) --profile benchmark up -d --wait
	@$(MAKE) --no-print-directory status

up-cluster: env
	-$(COMPOSE) $(BASE) stop cassandra cassandra-init && $(COMPOSE) $(BASE) rm -f cassandra
	$(COMPOSE) $(BASE) $(CASS_CLUSTER) --profile benchmark up -d --wait
	@$(MAKE) --no-print-directory status

up-minimal: env
	$(COMPOSE) $(BASE) $(MINIMAL) up -d --wait
	@$(MAKE) --no-print-directory status

down:
	-$(COMPOSE) $(BASE) $(CASS_CLUSTER) --profile benchmark down

clean:
	-$(COMPOSE) $(BASE) $(CASS_CLUSTER) --profile benchmark down -v --remove-orphans

status:
	$(COMPOSE) $(BASE) $(CASS_CLUSTER) --profile benchmark ps

venv:
	python3 -m venv .venv
	.venv/bin/pip install --upgrade pip
	.venv/bin/pip install -e ".[dev]"

test:
	$(PYTHON) -m pytest -v

bench-small:
	$(PYTHON) -m benchmarks.run_all --scale small

demo-monitor:
	$(PYTHON) demos/monitor_cli.py
