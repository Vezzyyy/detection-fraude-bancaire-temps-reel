"""Tests du contrat HTTP de la console web."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from webapp import app as webapp_module
from webapp.app import AlertActionPayload, SimulatePayload, api_alert_action, api_alert_detail


@pytest.mark.parametrize(
    "payload",
    [
        lambda: AlertActionPayload(status="INVALID"),
        lambda: SimulatePayload(scenario="INVALID"),
        lambda: SimulatePayload(scenario="LEGIT", amount=0),
    ],
)
def test_invalid_request_payloads_fail_validation(payload: Any) -> None:
    with pytest.raises(ValidationError):
        payload()


def test_missing_alert_detail_maps_to_http_404(monkeypatch: Any) -> None:
    monkeypatch.setattr(
        webapp_module.service,
        "get_alert_detail",
        lambda _alert_id: {"ok": False, "not_found": True, "error": "Alerte absente"},
    )

    with pytest.raises(HTTPException) as error:
        api_alert_detail("TEST_MISSING_ALERT")

    assert error.value.status_code == 404


def test_missing_alert_action_maps_to_http_404(monkeypatch: Any) -> None:
    monkeypatch.setattr(
        webapp_module.service,
        "apply_alert_action",
        lambda **_kwargs: {"ok": False, "not_found": True, "error": "Alerte absente"},
    )

    with pytest.raises(HTTPException) as error:
        api_alert_action("TEST_MISSING_ALERT", AlertActionPayload(status="INVESTIGATING"))

    assert error.value.status_code == 404
