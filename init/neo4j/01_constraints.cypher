// =============================================================================
// Neo4j 5.26 — Contraintes d'unicité et index d'ancrage (idempotents)
// =============================================================================

// --- Contraintes d'unicité (créent automatiquement des index RANGE sous-jacents) ---
CREATE CONSTRAINT customer_id_unique IF NOT EXISTS
FOR (c:Customer) REQUIRE c.customer_id IS UNIQUE;

CREATE CONSTRAINT account_id_unique IF NOT EXISTS
FOR (a:Account) REQUIRE a.account_id IS UNIQUE;

CREATE CONSTRAINT device_id_unique IF NOT EXISTS
FOR (d:Device) REQUIRE d.device_id IS UNIQUE;

CREATE CONSTRAINT ip_address_unique IF NOT EXISTS
FOR (i:IP) REQUIRE i.address IS UNIQUE;

CREATE CONSTRAINT merchant_id_unique IF NOT EXISTS
FOR (m:Merchant) REQUIRE m.merchant_id IS UNIQUE;

// --- Index d'ancrage sur nœuds ---
CREATE INDEX account_status_idx IF NOT EXISTS
FOR (a:Account) ON (a.status);

CREATE INDEX account_created_at_idx IF NOT EXISTS
FOR (a:Account) ON (a.created_at);

CREATE INDEX customer_risk_tier_idx IF NOT EXISTS
FOR (c:Customer) ON (c.risk_tier);

CREATE INDEX ip_is_proxy_idx IF NOT EXISTS
FOR (i:IP) ON (i.is_proxy);

CREATE INDEX merchant_category_idx IF NOT EXISTS
FOR (m:Merchant) ON (m.category);

// --- Index sur propriétés de relations (Neo4j 5) ---
CREATE INDEX transferred_ts_idx IF NOT EXISTS
FOR ()-[r:TRANSFERRED]-() ON (r.ts);

CREATE INDEX transferred_tx_id_idx IF NOT EXISTS
FOR ()-[r:TRANSFERRED]-() ON (r.tx_id);

CREATE INDEX paid_at_ts_idx IF NOT EXISTS
FOR ()-[r:PAID_AT]-() ON (r.ts);

CREATE INDEX paid_at_tx_id_idx IF NOT EXISTS
FOR ()-[r:PAID_AT]-() ON (r.tx_id);

CREATE INDEX used_device_last_seen_idx IF NOT EXISTS
FOR ()-[r:USED_DEVICE]-() ON (r.last_seen);

CREATE INDEX connected_from_last_seen_idx IF NOT EXISTS
FOR ()-[r:CONNECTED_FROM]-() ON (r.last_seen);
