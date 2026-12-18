"""Tests de l'écouteur MQTT en lecture seule."""

import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

from pawrise_data.scripts import mqtt_listener as ml


def test_format_message_json_indente() -> None:
    out = ml.format_message("pawrise/abc/telemetry", b'{"temperature": 38.5}')
    assert out.startswith("pawrise/abc/telemetry\n")
    assert '"temperature": 38.5' in out


def test_format_message_texte_brut() -> None:
    assert ml.format_message("t", b"pas du json") == "t\npas du json"
    assert ml.format_message("t", b"\xff\xfe").startswith("t\n")


def test_env_bool(monkeypatch) -> None:
    monkeypatch.setenv("X_TLS", "True")
    assert ml.env_bool("X_TLS") is True
    monkeypatch.delenv("X_TLS")
    assert ml.env_bool("X_TLS") is False


def test_client_abonne_et_s_arrete_apres_max(monkeypatch) -> None:
    done = threading.Event()
    client = ml.build_client("h", 8883, "u", "p", True, None, "a/+/b", 2, done)
    client.subscribe = MagicMock()
    client.on_connect(client, None, None, SimpleNamespace(is_failure=False))
    client.subscribe.assert_called_once_with("a/+/b", qos=1)
    msg = SimpleNamespace(topic="a/1/b", payload=b"{}")
    client.on_message(client, None, msg)
    assert not done.is_set()
    client.on_message(client, None, msg)
    assert done.is_set()


def test_connexion_refusee_arrete_l_ecoute() -> None:
    done = threading.Event()
    client = ml.build_client("h", 1883, None, None, False, None, "t", 0, done)
    client.on_connect(client, None, None, SimpleNamespace(is_failure=True))
    assert done.is_set()
