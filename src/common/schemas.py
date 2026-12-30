"""Schémas Pydantic du contrat d'événement (`transactions.raw` et `fraud.alerts`).

NOTE : `ground_truth_fraud_scenario` est volontairement ABSENT de `TransactionEvent`
et n'est jamais publié dans `transactions.raw` ni lu par le moteur de détection.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator

Channel = Literal["CARD", "TRANSFER", "MOBILE", "ATM"]
Severity = Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
AlertStatus = Literal["OPEN", "INVESTIGATING", "CONFIRMED_FRAUD", "FALSE_POSITIVE"]


class Location(BaseModel):
    city: str = Field(min_length=1, max_length=80)
    country: str = Field(min_length=2, max_length=2)
    lat: float = Field(ge=-90.0, le=90.0)
    lon: float = Field(ge=-180.0, le=180.0)

    @field_validator("country")
    @classmethod
    def upper_country(cls, v: str) -> str:
        return v.upper()


class TransactionEvent(BaseModel):
    tx_id: str = Field(description="UUID v4, clé d'idempotence")
    event_type: str = Field(default="PAYMENT", min_length=2, max_length=32)
    account_id: str = Field(min_length=3, max_length=64)
    counterparty_account_id: str | None = Field(default=None, max_length=64)
    customer_id: str = Field(min_length=3, max_length=64)
    merchant_id: str | None = Field(default=None, max_length=64)
    merchant_category: str | None = Field(default=None, max_length=48)
    device_id: str = Field(min_length=3, max_length=64)
    ip_address: str = Field(min_length=7, max_length=45)
    amount: float = Field(gt=0.0)
    currency: str = Field(default="EUR", min_length=3, max_length=3)
    channel: Channel
    location: Location
    timestamp: str = Field(description="ISO-8601 UTC")
    timestamp_ms: int = Field(gt=0, description="Epoch milliseconds UTC")
    produced_at_ms: int | None = Field(
        default=None, description="Horodatage réel d'émission dans Redpanda (mesure du lag)"
    )

    @field_validator("tx_id")
    @classmethod
    def valid_uuid(cls, v: str) -> str:
        UUID(v)
        return v

    @field_validator("currency")
    @classmethod
    def upper_currency(cls, v: str) -> str:
        return v.upper()

    @property
    def dt_utc(self) -> datetime:
        return datetime.fromtimestamp(self.timestamp_ms / 1000.0, tz=UTC)

    @property
    def year_month(self) -> str:
        return self.dt_utc.strftime("%Y-%m")


class TriggeredRule(BaseModel):
    rule_code: str
    weight: float = Field(ge=0.0, le=100.0)
    description: str


class FraudAlertEvent(BaseModel):
    alert_id: str
    tx_id: str
    customer_id: str
    account_id: str
    risk_score: float = Field(ge=0.0, le=100.0)
    severity: Severity
    triggered_rules: list[TriggeredRule] = Field(min_length=1)
    transaction_snapshot: dict
    evidence: dict
    scored_at_ms: int
    scored_at_iso: str


def severity_from_score(score: float) -> Severity:
    if score >= 85:
        return "CRITICAL"
    if score >= 65:
        return "HIGH"
    if score >= 50:
        return "MEDIUM"
    return "LOW"
