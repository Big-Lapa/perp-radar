import json
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from perp_radar import kafka
from perp_radar.events import Alert
from tests.alerting import alert

CONNECTOR = Path(__file__).resolve().parents[1] / "deploy" / "debezium" / "outbox-connector.json"


def test_alert_survives_json() -> None:
    original = alert("liquidations")

    assert Alert.model_validate_json(original.model_dump_json()) == original


def test_values_travel_as_strings() -> None:
    payload = json.loads(alert("funding").model_dump_json())

    assert payload["values"] == {"funding_rate": "0.0006"}


def test_key_keeps_one_symbol_in_one_partition() -> None:
    assert alert().key == "bybit:BTCUSDT"


def test_unknown_rule_is_rejected() -> None:
    with pytest.raises(ValidationError):
        Alert(
            id=alert().id,
            rule="moon",
            exchange="bybit",
            symbol="BTCUSDT",
            ts=alert().ts,
            values={"x": Decimal("1")},
        )


def test_connector_routes_the_outbox_into_the_alerts_topic() -> None:
    config = json.loads(CONNECTOR.read_text(encoding="utf-8"))["config"]

    assert config["connector.class"] == "io.debezium.connector.postgresql.PostgresConnector"
    assert config["plugin.name"] == "pgoutput"
    assert config["table.include.list"] == "public.outbox"
    assert config["publication.autocreate.mode"] == "filtered"
    assert config["transforms.outbox.type"] == "io.debezium.transforms.outbox.EventRouter"
    assert config["transforms.outbox.route.topic.replacement"] == kafka.ALERTS
    # the topic must carry the alert itself: no envelope, not a string with json inside
    assert config["transforms.outbox.table.expand.json.payload"] == "true"
    assert config["value.converter"] == "org.apache.kafka.connect.json.JsonConverter"
    assert config["value.converter.schemas.enable"] == "false"
    assert config["key.converter"] == "org.apache.kafka.connect.storage.StringConverter"
    assert config["tombstones.on.delete"] == "false"
