// =============================================================================
// MongoDB 8.0 — Gouvernance $jsonSchema, Embed vs Reference & Indexation ESR
// Script idempotent exécuté sur le Replica Set rs0 par init/mongo/init_rs.sh
// =============================================================================

const dbName = db.getName();
print(`[mongo-schema] Initialisation base '${dbName}'...`);

function ensureCollection(name, validator) {
  const existing = db.getCollectionInfos({ name });
  if (existing.length === 0) {
    db.createCollection(name, {
      validator,
      validationLevel: "strict",
      validationAction: "error",
    });
    print(`[mongo-schema] Collection '${name}' créée avec \$jsonSchema strict.`);
  } else {
    db.runCommand({
      collMod: name,
      validator,
      validationLevel: "strict",
      validationAction: "error",
    });
    print(`[mongo-schema] Validator mis à jour sur '${name}' (idempotent).`);
  }
}

// -----------------------------------------------------------------------------
// 1. Collection `customers` — EMBED des données KYC bornées
// Justification : l'identité, l'adresse, les documents de vérification et les
// préférences sont lus ensemble en une seule opération atomique (<10 Ko).
// Les transactions/alertes ne sont JAMAIS embarquées (croissance non bornée).
// -----------------------------------------------------------------------------
ensureCollection("customers", {
  $jsonSchema: {
    bsonType: "object",
    required: ["customer_id", "full_name", "email", "risk_tier", "kyc", "accounts", "created_at"],
    properties: {
      customer_id: { bsonType: "string", minLength: 3, maxLength: 64 },
      full_name: { bsonType: "string", minLength: 2, maxLength: 128 },
      email: { bsonType: "string", pattern: "^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$" },
      risk_tier: { enum: ["LOW", "MEDIUM", "HIGH"] },
      kyc: {
        bsonType: "object",
        required: ["status", "country", "id_document_type"],
        properties: {
          status: { enum: ["VERIFIED", "PENDING", "REJECTED"] },
          country: { bsonType: "string", minLength: 2, maxLength: 2 },
          id_document_type: { enum: ["PASSPORT", "NATIONAL_ID", "RESIDENCE_PERMIT"] },
          verified_at: { bsonType: ["date", "null"] },
          addresses: {
            bsonType: "array",
            maxItems: 5,
            items: {
              bsonType: "object",
              required: ["city", "country"],
              properties: {
                street: { bsonType: "string" },
                city: { bsonType: "string" },
                postal_code: { bsonType: "string" },
                country: { bsonType: "string", minLength: 2, maxLength: 2 },
              },
            },
          },
        },
      },
      thresholds: {
        bsonType: "object",
        properties: {
          daily_limit: { bsonType: ["int", "long", "double", "decimal"], minimum: 0 },
          alert_opt_in: { bsonType: "bool" },
        },
      },
      accounts: {
        bsonType: "array",
        maxItems: 20,
        items: { bsonType: "string" },
      },
      created_at: { bsonType: "date" },
      updated_at: { bsonType: "date" },
    },
  },
});

// -----------------------------------------------------------------------------
// 2. Collection `fraud_alerts` — REFERENCE vers customer_id / account_id
// Embarque un instantané figé de la transaction, les preuves multi-moteurs
// (Redis + Neo4j) et un historique borné de changements de statut.
// -----------------------------------------------------------------------------
ensureCollection("fraud_alerts", {
  $jsonSchema: {
    bsonType: "object",
    required: [
      "alert_id",
      "tx_id",
      "customer_id",
      "account_id",
      "risk_score",
      "severity",
      "status",
      "triggered_rules",
      "transaction_snapshot",
      "evidence",
      "status_history",
      "created_at",
      "updated_at",
    ],
    properties: {
      alert_id: { bsonType: "string", minLength: 4, maxLength: 80 },
      tx_id: { bsonType: "string", minLength: 32, maxLength: 64 },
      customer_id: { bsonType: "string", minLength: 3, maxLength: 64 },
      account_id: { bsonType: "string", minLength: 3, maxLength: 64 },
      risk_score: {
        bsonType: ["int", "long", "double"],
        minimum: 0,
        maximum: 100,
      },
      severity: { enum: ["LOW", "MEDIUM", "HIGH", "CRITICAL"] },
      status: { enum: ["OPEN", "INVESTIGATING", "CONFIRMED_FRAUD", "FALSE_POSITIVE"] },
      triggered_rules: {
        bsonType: "array",
        minItems: 1,
        maxItems: 25,
        items: {
          bsonType: "object",
          required: ["rule_code", "weight", "description"],
          properties: {
            rule_code: { bsonType: "string" },
            weight: { bsonType: ["int", "long", "double"], minimum: 0, maximum: 100 },
            description: { bsonType: "string" },
          },
        },
      },
      transaction_snapshot: {
        bsonType: "object",
        required: ["tx_id", "amount", "currency", "channel", "country", "tx_ts"],
        properties: {
          tx_id: { bsonType: "string" },
          amount: { bsonType: ["int", "long", "double", "decimal"], minimum: 0 },
          currency: { bsonType: "string", minLength: 3, maxLength: 3 },
          channel: { enum: ["CARD", "TRANSFER", "MOBILE", "ATM"] },
          merchant_id: { bsonType: ["string", "null"] },
          counterparty_account_id: { bsonType: ["string", "null"] },
          device_id: { bsonType: ["string", "null"] },
          ip_address: { bsonType: ["string", "null"] },
          city: { bsonType: ["string", "null"] },
          country: { bsonType: "string", minLength: 2, maxLength: 2 },
          tx_ts: { bsonType: "date" },
        },
      },
      evidence: {
        bsonType: "object",
        properties: {
          redis: { bsonType: "object" },
          neo4j: { bsonType: "object" },
          cassandra: { bsonType: "object" },
          pipeline_lag_ms: { bsonType: ["int", "long", "double"], minimum: 0 },
        },
      },
      status_history: {
        bsonType: "array",
        maxItems: 50,
        items: {
          bsonType: "object",
          required: ["status", "changed_by", "changed_at"],
          properties: {
            status: { enum: ["OPEN", "INVESTIGATING", "CONFIRMED_FRAUD", "FALSE_POSITIVE"] },
            changed_by: { bsonType: "string" },
            changed_at: { bsonType: "date" },
            note: { bsonType: "string" },
          },
        },
      },
      created_at: { bsonType: "date" },
      updated_at: { bsonType: "date" },
    },
  },
});

// -----------------------------------------------------------------------------
// 3. Collection `analyst_audit_logs` — Journal append-only (réf. alert_id)
// Les logs techniques temporaires définissent `expires_at` (purgés par TTL).
// -----------------------------------------------------------------------------
ensureCollection("analyst_audit_logs", {
  $jsonSchema: {
    bsonType: "object",
    required: ["log_id", "alert_id", "action", "actor", "created_at"],
    properties: {
      log_id: { bsonType: "string" },
      alert_id: { bsonType: "string" },
      action: { bsonType: "string" },
      actor: { bsonType: "string" },
      details: { bsonType: "object" },
      created_at: { bsonType: "date" },
      expires_at: { bsonType: ["date", "null"] },
    },
  },
});

// -----------------------------------------------------------------------------
// Indexation orientée requêtes (ESR : Equality, Sort, Range + Partiel + TTL)
// -----------------------------------------------------------------------------
db.customers.createIndex({ customer_id: 1 }, { unique: true, name: "ux_customer_id" });
db.customers.createIndex({ email: 1 }, { unique: true, name: "ux_customer_email" });
db.customers.createIndex({ "kyc.status": 1, risk_tier: 1 }, { name: "ix_customer_kyc_risk" });

// Idempotence stricte : une transaction ne crée qu'une seule alerte
db.fraud_alerts.createIndex({ alert_id: 1 }, { unique: true, name: "ux_alert_id" });
db.fraud_alerts.createIndex({ tx_id: 1 }, { unique: true, name: "ux_alert_tx_id" });

// Index composé ESR : Equality (status), Sort (risk_score DESC), Range/Sort (created_at DESC)
db.fraud_alerts.createIndex(
  { status: 1, risk_score: -1, created_at: -1 },
  { name: "ix_alerts_esr_status_score_date" }
);

// Index partiel ultra-compact pour la file active des analystes (alertes OPEN uniquement)
db.fraud_alerts.createIndex(
  { risk_score: -1, created_at: -1 },
  {
    name: "ix_alerts_partial_open",
    partialFilterExpression: { status: "OPEN" },
  }
);

db.fraud_alerts.createIndex(
  { customer_id: 1, created_at: -1 },
  { name: "ix_alerts_customer_date" }
);
db.fraud_alerts.createIndex(
  { account_id: 1, created_at: -1 },
  { name: "ix_alerts_account_date" }
);

// Audit logs + index TTL (expireAfterSeconds: 0 → purge à la date stockée dans expires_at)
db.analyst_audit_logs.createIndex({ log_id: 1 }, { unique: true, name: "ux_audit_log_id" });
db.analyst_audit_logs.createIndex({ alert_id: 1, created_at: -1 }, { name: "ix_audit_alert_date" });
db.analyst_audit_logs.createIndex(
  { expires_at: 1 },
  { name: "ix_audit_ttl", expireAfterSeconds: 0 }
);

print("[mongo-schema] Index créés/vérifiés avec succès sur customers, fraud_alerts, analyst_audit_logs.");
