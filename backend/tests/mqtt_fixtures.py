"""MQTT broker integration test fixtures.

Provides fixtures that connect to a real Mosquitto broker for integration tests.
Tests auto-skip when MQTT_TEST_BROKER env var is not set (i.e. running outside Docker).
"""

import json
import os
import threading
import time

import paho.mqtt.client as mqtt
import pytest

from backend.app.services.mqtt_relay import MQTTRelayService


@pytest.fixture
def mqtt_broker_url():
    """Return the MQTT test broker hostname, or skip if not available."""
    broker = os.environ.get("MQTT_TEST_BROKER")
    if not broker:
        pytest.skip("MQTT_TEST_BROKER not set (run in Docker with Mosquitto)")
    return broker


class MQTTSubscriber:
    """Test helper that subscribes to a topic and collects messages."""

    def __init__(self, broker: str, topic: str, port: int = 1883):
        self.broker = broker
        self.topic = topic
        self.port = port
        self.messages: list[mqtt.MQTTMessage] = []
        self._lock = threading.Lock()
        self._event = threading.Event()

        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            protocol=mqtt.MQTTv311,
        )
        self.client.on_message = self._on_message
        self.client.on_connect = self._on_connect
        self.client.connect(broker, port)
        self.client.loop_start()
        # Wait for connection and subscription to be established
        time.sleep(0.5)

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        # Subscribe on connect (handles reconnection too)
        client.subscribe(self.topic, qos=1)

    def _on_message(self, client, userdata, message):
        with self._lock:
            self.messages.append(message)
            self._event.set()

    def wait_for(self, count: int, timeout: float = 5.0) -> list[mqtt.MQTTMessage]:
        """Block until at least `count` messages arrive or timeout."""
        deadline = time.time() + timeout
        while True:
            with self._lock:
                if len(self.messages) >= count:
                    return list(self.messages)
            remaining = deadline - time.time()
            if remaining <= 0:
                with self._lock:
                    return list(self.messages)
            self._event.wait(timeout=min(remaining, 0.1))
            self._event.clear()

    def payloads_json(self) -> list[dict]:
        """Return all collected message payloads decoded as JSON dicts."""
        results = []
        with self._lock:
            for msg in self.messages:
                try:
                    results.append(json.loads(msg.payload.decode("utf-8")))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    results.append({"_raw": msg.payload})
        return results

    def disconnect(self):
        try:
            self.client.loop_stop()
            self.client.disconnect()
        except Exception:
            pass


@pytest.fixture
def mqtt_subscriber(mqtt_broker_url):
    """Factory fixture: creates subscribers that collect messages on a topic.

    Usage:
        sub = mqtt_subscriber("bambuddy/printers/+/status")
        # ... trigger some publishes ...
        msgs = sub.wait_for(1, timeout=3.0)
    """
    subscribers: list[MQTTSubscriber] = []

    def _create(topic: str, port: int = 1883) -> MQTTSubscriber:
        sub = MQTTSubscriber(mqtt_broker_url, topic, port)
        subscribers.append(sub)
        return sub

    yield _create

    for sub in subscribers:
        sub.disconnect()


@pytest.fixture
async def relay_connected_to_broker(mqtt_broker_url):
    """Create a real MQTTRelayService connected to the test broker.

    Yields the relay instance once connected. Disconnects on teardown.
    """
    relay = MQTTRelayService()
    settings = {
        "mqtt_enabled": True,
        "mqtt_broker": mqtt_broker_url,
        "mqtt_port": 1883,
        "mqtt_username": "",
        "mqtt_password": "",
        "mqtt_topic_prefix": "bambuddy",
        "mqtt_use_tls": False,
    }
    await relay.configure(settings)

    # Poll until connected (up to 5s)
    for _ in range(50):
        if relay.connected:
            break
        await _async_sleep(0.1)
    assert relay.connected, "MQTTRelayService failed to connect to test broker"

    yield relay

    await relay.disconnect()


@pytest.fixture
async def discovery_relay_connected(mqtt_broker_url):
    """Create a real MQTTRelayService with HA discovery enabled.

    Yields the relay instance once connected. Disconnects on teardown.
    """
    relay = MQTTRelayService()
    settings = {
        "mqtt_enabled": True,
        "mqtt_broker": mqtt_broker_url,
        "mqtt_port": 1883,
        "mqtt_username": "",
        "mqtt_password": "",
        "mqtt_topic_prefix": "bambuddy",
        "mqtt_use_tls": False,
        "mqtt_ha_discovery_enabled": True,
        "mqtt_ha_discovery_prefix": "homeassistant",
    }
    await relay.configure(settings)

    # Poll until connected (up to 5s)
    for _ in range(50):
        if relay.connected:
            break
        await _async_sleep(0.1)
    assert relay.connected, "MQTTRelayService failed to connect to test broker"

    yield relay

    await relay.disconnect()


async def _async_sleep(seconds: float):
    """Async sleep helper."""
    import asyncio

    await asyncio.sleep(seconds)
