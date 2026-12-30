-- =============================================================================
-- PostgreSQL 17 — Schéma témoin normalisé en 3NF (Benchmarks SQL vs NoSQL)
-- Strictement utilisé comme référence comparative dans benchmarks/.
-- =============================================================================

CREATE TABLE IF NOT EXISTS customers (
    customer_id  VARCHAR(64) PRIMARY KEY,
    full_name    VARCHAR(128) NOT NULL,
    email        VARCHAR(160) NOT NULL,
    risk_tier    VARCHAR(16)  NOT NULL CHECK (risk_tier IN ('LOW', 'MEDIUM', 'HIGH')),
    country      CHAR(2)      NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS accounts (
    account_id   VARCHAR(64) PRIMARY KEY,
    customer_id  VARCHAR(64) NOT NULL REFERENCES customers(customer_id),
    status       VARCHAR(24) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'FROZEN', 'BLACKLISTED')),
    currency     CHAR(3)     NOT NULL DEFAULT 'EUR',
    opened_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS devices (
    device_id    VARCHAR(64) PRIMARY KEY,
    fingerprint  VARCHAR(128) NOT NULL,
    device_type  VARCHAR(32)  NOT NULL DEFAULT 'MOBILE',
    first_seen   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ips (
    ip_address   VARCHAR(45) PRIMARY KEY,
    country      CHAR(2)     NOT NULL,
    is_proxy     BOOLEAN     NOT NULL DEFAULT FALSE,
    first_seen   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS merchants (
    merchant_id       VARCHAR(64) PRIMARY KEY,
    name              VARCHAR(128),
    merchant_category VARCHAR(48) NOT NULL,
    country           CHAR(2)     NOT NULL DEFAULT 'FR'
);

-- Tables de jonction N:M normalisées (équivalent des relations graphe Neo4j)
CREATE TABLE IF NOT EXISTS account_devices (
    account_id   VARCHAR(64) NOT NULL REFERENCES accounts(account_id),
    device_id    VARCHAR(64) NOT NULL REFERENCES devices(device_id),
    first_seen   TIMESTAMPTZ NOT NULL,
    last_seen    TIMESTAMPTZ NOT NULL,
    usage_count  INTEGER     NOT NULL DEFAULT 1,
    PRIMARY KEY (account_id, device_id)
);

CREATE TABLE IF NOT EXISTS account_ips (
    account_id   VARCHAR(64) NOT NULL REFERENCES accounts(account_id),
    ip_address   VARCHAR(45) NOT NULL REFERENCES ips(ip_address),
    first_seen   TIMESTAMPTZ NOT NULL,
    last_seen    TIMESTAMPTZ NOT NULL,
    usage_count  INTEGER     NOT NULL DEFAULT 1,
    PRIMARY KEY (account_id, ip_address)
);

CREATE TABLE IF NOT EXISTS transactions (
    tx_id                   UUID PRIMARY KEY,
    event_type              VARCHAR(32)    NOT NULL,
    account_id              VARCHAR(64)    NOT NULL REFERENCES accounts(account_id),
    counterparty_account_id VARCHAR(64)    REFERENCES accounts(account_id),
    customer_id             VARCHAR(64)    NOT NULL REFERENCES customers(customer_id),
    merchant_id             VARCHAR(64)    REFERENCES merchants(merchant_id),
    merchant_category       VARCHAR(48),
    device_id               VARCHAR(64)    NOT NULL REFERENCES devices(device_id),
    ip_address              VARCHAR(45)    NOT NULL REFERENCES ips(ip_address),
    amount                  NUMERIC(14, 2) NOT NULL CHECK (amount > 0),
    currency                CHAR(3)        NOT NULL,
    channel                 VARCHAR(16)    NOT NULL CHECK (channel IN ('CARD', 'TRANSFER', 'MOBILE', 'ATM')),
    city                    VARCHAR(80)    NOT NULL,
    country                 CHAR(2)        NOT NULL,
    lat                     DOUBLE PRECISION NOT NULL,
    lon                     DOUBLE PRECISION NOT NULL,
    tx_ts                   TIMESTAMPTZ    NOT NULL,
    tx_epoch_ms             BIGINT         NOT NULL,
    ingested_at             TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

-- Index B-Tree standards pour requêtes de benchmark équitables
CREATE INDEX IF NOT EXISTS idx_tx_account_ts ON transactions (account_id, tx_ts DESC);
CREATE INDEX IF NOT EXISTS idx_tx_account_epoch ON transactions (account_id, tx_epoch_ms DESC);
CREATE INDEX IF NOT EXISTS idx_tx_counterparty_ts ON transactions (counterparty_account_id, tx_ts DESC)
    WHERE counterparty_account_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_tx_merchant_ts ON transactions (merchant_id, tx_ts DESC)
    WHERE merchant_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_tx_device ON transactions (device_id);
CREATE INDEX IF NOT EXISTS idx_tx_ip ON transactions (ip_address);
CREATE INDEX IF NOT EXISTS idx_acc_dev_device ON account_devices (device_id, account_id);
CREATE INDEX IF NOT EXISTS idx_acc_ip_ip ON account_ips (ip_address, account_id);
CREATE INDEX IF NOT EXISTS idx_accounts_status ON accounts (status);
