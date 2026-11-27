"""MQTT over TLS (port 8883) publisher for ThingsBoard with exponential backoff."""

from __future__ import annotations

import json
import logging
import os
import ssl
import threading
import time
from pathlib import Path
from typing import Any

LOG = logging.getLogger("publisher")

try:
    import paho.mqtt.client as mqtt  # type: ignore
except ImportError:  # pragma: no cover - surfaced clearly when running live cloud mode
    mqtt = None


class PublisherError(Exception):
    """Base error for ThingsBoard MQTT transport failures."""


class AuthError(PublisherError):
    """Raised when ThingsBoard rejects a device Access Token (MQTT RC 4 or 5)."""


class NetworkError(PublisherError):
    """Raised on TCP, DNS, TLS handshake, or PUBACK timeout failures."""


def load_dotenv(env_path: str | Path) -> dict[str, str]:
    """Load simple KEY=VALUE pairs from a .env file without overriding os.environ."""
    loaded: dict[str, str] = {}
    path = Path(env_path)
    if not path.exists():
        return loaded
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        loaded[key] = value
        os.environ.setdefault(key, value)
    return loaded


def next_backoff_delay(current_sec: float, min_sec: float, max_sec: float) -> float:
    """Compute next exponential backoff delay, clamped to [min_sec, max_sec].

    Power-cost justification for ESP32-S3 cellular nodes:
      A SIM7600/NB-IoT modem draws ~180-350 mA during TLS handshake and cell
      registration. Starting at 2 s recovers transient micro-drops quickly, while
      doubling up to a 60 s ceiling avoids draining a 12 V / LiFePO4 solar battery
      during multi-hour post-flood tower outages.
    """
    if current_sec < min_sec:
        return min_sec
    return min(max_sec, current_sec * 2.0)


def classify_connack_rc(rc: Any) -> tuple[bool, str, str]:
    """Classify MQTT CONNACK return code into (ok, error_kind, message)."""
    code = getattr(rc, "value", rc)
    text = str(rc)
    if code == 0 or "Success" in text:
        return True, "ok", "Connected"
    if code in (4, 5) or "Bad user name" in text or "Not authorized" in text or "Bad username" in text:
        return False, "auth", f"Authentication rejected by ThingsBoard (rc={rc}): verify device access token"
    return False, "network", f"MQTT broker connection refused (rc={rc})"


class ThingsBoardMQTTPublisher:
    """Manages per-node MQTT/TLS connections to ThingsBoard (`v1/devices/me/telemetry`)."""

    TELEMETRY_TOPIC = "v1/devices/me/telemetry"

    def __init__(
        self,
        host: str,
        port: int,
        node_tokens: dict[str, str],
        ca_cert: str | None = None,
        keepalive_sec: int = 30,
        puback_timeout_sec: float = 5.0,
    ) -> None:
        if mqtt is None:
            raise ImportError("paho-mqtt is not installed. Run: pip install -r requirements.txt")
        if not host:
            raise ValueError("TB_HOST is empty. Set TB_HOST in .env or environment variables.")

        self.host = host
        self.port = int(port)
        self.node_tokens = node_tokens
        self.ca_cert = ca_cert or None
        self.keepalive_sec = int(keepalive_sec)
        self.puback_timeout_sec = float(puback_timeout_sec)

        self._clients: dict[str, Any] = {}
        self._connected: dict[str, bool] = {nid: False for nid in node_tokens}
        self._connect_events: dict[str, threading.Event] = {
            nid: threading.Event() for nid in node_tokens
        }
        self._last_error: dict[str, PublisherError | None] = {nid: None for nid in node_tokens}

    @classmethod
    def from_env(cls, config: dict[str, Any], env_path: str | Path | None = None) -> "ThingsBoardMQTTPublisher":
        """Construct publisher strictly from environment variables (and optional .env)."""
        if env_path is None:
            env_path = Path(__file__).resolve().parent.parent / ".env"
        load_dotenv(env_path)

        host = os.environ.get("TB_HOST", "").strip()
        port = int(os.environ.get("TB_PORT", "8883").strip() or "8883")
        ca_cert = os.environ.get("TB_CA_CERT", "").strip() or None

        node_tokens: dict[str, str] = {}
        for node in config["nodes"]:
            nid = node["node_id"]
            var_name = node["env_token_var"]
            token = os.environ.get(var_name, "").strip()
            if not token:
                raise ValueError(
                    f"Missing access token for {nid}: environment variable {var_name} is blank."
                )
            node_tokens[nid] = token

        mqtt_cfg = config["mqtt"]
        return cls(
            host=host,
            port=port,
            node_tokens=node_tokens,
            ca_cert=ca_cert,
            keepalive_sec=int(mqtt_cfg.get("keepalive_sec", 30)),
            puback_timeout_sec=float(mqtt_cfg.get("puback_timeout_sec", 5.0)),
        )

    def _build_client(self, node_id: str, token: str) -> Any:
        if hasattr(mqtt, "CallbackAPIVersion"):
            client = mqtt.Client(
                callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                client_id=f"esp32s3-{node_id.lower()}",
                protocol=mqtt.MQTTv311,
            )
        else:  # paho-mqtt 1.x compatibility
            client = mqtt.Client(client_id=f"esp32s3-{node_id.lower()}", protocol=mqtt.MQTTv311)

        client.username_pw_set(username=token, password="")
        if self.port == 8883:
            client.tls_set(
                ca_certs=self.ca_cert,
                cert_reqs=ssl.CERT_REQUIRED,
                tls_version=ssl.PROTOCOL_TLS_CLIENT,
            )

        def on_connect(_client: Any, _userdata: Any, _flags: Any, rc: Any, _props: Any = None) -> None:
            ok, kind, msg = classify_connack_rc(rc)
            if ok:
                self._connected[node_id] = True
                self._last_error[node_id] = None
                LOG.info("MQTT_CONNECTED node=%s host=%s port=%d tls=%s", node_id, self.host, self.port, self.port == 8883)
            elif kind == "auth":
                self._connected[node_id] = False
                self._last_error[node_id] = AuthError(msg)
                LOG.error("AUTH_ERROR node=%s %s", node_id, msg)
            else:
                self._connected[node_id] = False
                self._last_error[node_id] = NetworkError(msg)
                LOG.warning("NETWORK_ERROR node=%s %s", node_id, msg)
            self._connect_events[node_id].set()

        def on_disconnect(_client: Any, _userdata: Any, *args: Any) -> None:
            self._connected[node_id] = False
            LOG.warning("MQTT_DISCONNECTED node=%s args=%s", node_id, args)

        client.on_connect = on_connect
        client.on_disconnect = on_disconnect
        return client

    def is_connected(self, node_id: str) -> bool:
        return self._connected.get(node_id, False)

    def connect(self, node_id: str) -> bool:
        """Connect one virtual node over MQTT/TLS; logs auth vs network failures distinctly."""
        if self.is_connected(node_id):
            return True
        token = self.node_tokens[node_id]
        event = self._connect_events[node_id]
        event.clear()

        old = self._clients.pop(node_id, None)
        if old is not None:
            try:
                old.loop_stop()
                old.disconnect()
            except Exception:
                pass

        client = self._build_client(node_id, token)
        self._clients[node_id] = client
        try:
            client.connect(self.host, self.port, keepalive=self.keepalive_sec)
            client.loop_start()
        except ssl.SSLError as exc:
            self._last_error[node_id] = NetworkError(f"TLS handshake failure: {exc}")
            LOG.error("NETWORK_ERROR (TLS) node=%s err=%s", node_id, exc)
            return False
        except OSError as exc:
            self._last_error[node_id] = NetworkError(f"TCP/DNS failure: {exc}")
            LOG.warning("NETWORK_ERROR (TCP/DNS) node=%s err=%s", node_id, exc)
            return False

        if not event.wait(timeout=self.puback_timeout_sec):
            self._last_error[node_id] = NetworkError("CONNACK timed out")
            LOG.warning("NETWORK_ERROR (CONNACK timeout) node=%s", node_id)
            return False

        return self._connected.get(node_id, False)

    def disconnect_all(self) -> None:
        """Cleanly close all MQTT client network loops."""
        for nid, client in list(self._clients.items()):
            try:
                client.loop_stop()
                client.disconnect()
            except Exception:
                pass
            self._connected[nid] = False
        self._clients.clear()

    def publish_batch(self, node_id: str, payload: list[dict[str, Any]]) -> bool:
        """Publish a timestamped batch array with QoS 1 and wait for PUBACK."""
        if not self.is_connected(node_id):
            return False
        client = self._clients.get(node_id)
        if client is None:
            return False
        body = json.dumps(payload, separators=(",", ":"))
        try:
            info = client.publish(self.TELEMETRY_TOPIC, payload=body, qos=1)
            info.wait_for_publish(timeout=self.puback_timeout_sec)
            if not info.is_published():
                LOG.warning("NETWORK_ERROR node=%s PUBACK not received within %.1fs", node_id, self.puback_timeout_sec)
                return False
            return True
        except (RuntimeError, ValueError, OSError) as exc:
            LOG.warning("NETWORK_ERROR node=%s publish exception=%s", node_id, exc)
            self._connected[node_id] = False
            return False

