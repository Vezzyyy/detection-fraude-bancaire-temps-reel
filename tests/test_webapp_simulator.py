"""Tests du cloisonnement des identités dans le simulateur de la console web."""

from __future__ import annotations

import json
from typing import Any

from src.config.settings import get_settings
from webapp.services import PolyglotService


class _CaptureProducer:
    def __init__(self, messages: list[dict[str, Any]]) -> None:
        self.messages = messages

    def produce(self, topic: str, key: bytes, value: bytes) -> None:
        self.messages.append(json.loads(value))

    def flush(self, timeout: float) -> int:
        return 0


def test_simulator_isolates_entities_per_invocation(monkeypatch: Any) -> None:
    messages: list[dict[str, Any]] = []
    producer = _CaptureProducer(messages)
    monkeypatch.setattr("webapp.services.make_producer", lambda *args, **kwargs: producer)
    service = PolyglotService(get_settings())

    for account in ("TEST_SIM_A", "TEST_SIM_B"):
        assert service.simulate_scenario("LEGIT", account_id=account)["ok"]
    assert service.simulate_scenario("CARDING", account_id="TEST_SIM_CARD")["ok"]

    identities = {
        (message["device_id"], message["ip_address"], message["merchant_id"])
        for message in messages
    }
    assert len(identities) == 3
    carding_identities = {
        (message["device_id"], message["ip_address"], message["merchant_id"])
        for message in messages
        if message["account_id"] == "TEST_SIM_CARD"
    }
    assert len(carding_identities) == 1
