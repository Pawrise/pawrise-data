"""Écoute un broker MQTT en lecture seule et affiche les messages bruts reçus.

Sert à vérifier la connexion (TLS, identifiants, ACL) et à voir le payload réel
du collier, sans passer par le pont, Kafka ni la base de données.

Configuration (variables d'environnement, lues aussi depuis le `.env` du shell) :
    MQTT_HOST, MQTT_PORT, MQTT_USERNAME, MQTT_PASSWORD, MQTT_USE_TLS, MQTT_CA_CERT, MQTT_TOPIC

Usage :
    set -a; source .env; set +a
    uv run python -m pawrise_data.scripts.mqtt_listener [--topic 'pawrise/+/telemetry'] [--max 10]
"""

import argparse
import json
import os
import threading
from typing import Any

import paho.mqtt.client as mqtt
from rich.console import Console

console = Console()

DEFAULT_TOPIC = "pawrise/+/telemetry"


def env_bool(name: str) -> bool:
    """Lit une variable d'environnement booléenne (`1`, `true`, `yes`)."""
    return os.getenv(name, "false").lower() in ("1", "true", "yes")


def format_message(topic: str, payload: bytes) -> str:
    """Met en forme un message reçu : topic, puis JSON indenté, ou texte brut si ce n'est pas du JSON."""
    try:
        body = json.dumps(json.loads(payload), indent=2, ensure_ascii=False)
    except (ValueError, UnicodeDecodeError):
        body = payload.decode("utf-8", errors="replace")
    return f"{topic}\n{body}"


def build_client(
    host: str,
    port: int,
    username: str | None,
    password: str | None,
    use_tls: bool,
    ca_cert: str | None,
    topic: str,
    max_messages: int,
    done: threading.Event,
) -> mqtt.Client:
    """Crée le client MQTT : abonnement au topic, affichage de chaque message, arrêt après `max_messages` (0 = illimité)."""
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    if username:
        client.username_pw_set(username, password)
    if use_tls:
        client.tls_set(ca_certs=ca_cert)
    received = 0

    def on_connect(
        cl: mqtt.Client,
        userdata: Any,
        flags: Any,
        reason_code: Any,
        properties: Any = None,
    ) -> None:
        if reason_code.is_failure:
            console.print(f"[red]Connexion refusée : {reason_code}[/red]")
            done.set()
            return
        console.print(f"[green]Connecté à {host}:{port}, abonné à[/green] {topic}")
        cl.subscribe(topic, qos=1)

    def on_message(cl: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        nonlocal received
        received += 1
        console.print(
            f"[cyan]#{received}[/cyan] {format_message(msg.topic, msg.payload)}"
        )
        if max_messages and received >= max_messages:
            done.set()

    client.on_connect = on_connect
    client.on_message = on_message
    return client


def main() -> None:
    """Point d'entrée : se connecte, affiche les messages jusqu'à Ctrl+C ou `--max` messages."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--topic", default=os.getenv("MQTT_TOPIC", DEFAULT_TOPIC))
    parser.add_argument(
        "--max", type=int, default=0, help="Arrêt après N messages (0 = illimité)"
    )
    args = parser.parse_args()

    host = os.getenv("MQTT_HOST", "localhost")
    port = int(os.getenv("MQTT_PORT", "1883"))
    done = threading.Event()
    client = build_client(
        host,
        port,
        os.getenv("MQTT_USERNAME"),
        os.getenv("MQTT_PASSWORD"),
        env_bool("MQTT_USE_TLS"),
        os.getenv("MQTT_CA_CERT") or None,
        args.topic,
        args.max,
        done,
    )
    console.print(f"Connexion à {host}:{port} (TLS : {env_bool('MQTT_USE_TLS')})...")
    try:
        client.connect(host, port, keepalive=60)
    except OSError as exc:
        console.print(f"[red]Connexion impossible : {exc}[/red]")
        raise SystemExit(1) from exc
    client.loop_start()
    try:
        done.wait()
    except KeyboardInterrupt:
        pass
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
