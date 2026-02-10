"""MQTT Broker Integration Tests.

These tests connect to a real Mosquitto broker to verify that MQTT messages
actually reach the wire. They require the MQTT_TEST_BROKER env var (set
automatically when running via docker-compose.test.yml).

Outside Docker the tests auto-skip.
"""

import asyncio
import json
import time
from unittest.mock import MagicMock

import paho.mqtt.client as mqtt
import pytest

# Register MQTT fixtures from the shared module
pytest_plugins = ["backend.tests.mqtt_fixtures"]

pytestmark = pytest.mark.mqtt


# =========================================================================
# Helpers
# =========================================================================


def _make_printer_state(**overrides):
    """Build a mock PrinterState-like object with sensible defaults."""
    defaults = {
        "connected": True,
        "state": "IDLE",
        "progress": 0.0,
        "remaining_time": 0,
        "layer_num": 0,
        "total_layers": 0,
        "current_print": "",
        "subtask_name": "",
        "gcode_file": "",
        "temperatures": {"nozzle": 25.0, "bed": 25.0, "chamber": 25.0},
        "wifi_signal": -45,
        "chamber_light": True,
        "speed_level": 2,
        "cooling_fan_speed": 0,
        "big_fan1_speed": 0,
        "big_fan2_speed": 0,
        "heatbreak_fan_speed": 0,
    }
    defaults.update(overrides)
    state = MagicMock()
    for k, v in defaults.items():
        setattr(state, k, v)
    return state


# =========================================================================
# TestRelayBrokerConnection
# =========================================================================


class TestRelayBrokerConnection:
    """Prove real TCP lifecycle against Mosquitto."""

    async def test_connect_succeeds(self, relay_connected_to_broker):
        """Relay reports connected=True after configure()."""
        assert relay_connected_to_broker.connected is True

    async def test_online_status_published(self, relay_connected_to_broker, mqtt_subscriber):
        """The 'online' status message is published on connect."""
        sub = mqtt_subscriber("bambuddy/status")
        # The relay already published on connect; re-publish to ensure subscriber gets it
        relay_connected_to_broker._publish_status("online")
        msgs = sub.wait_for(1, timeout=3.0)
        assert len(msgs) >= 1
        payload = json.loads(msgs[-1].payload)
        assert payload["status"] == "online"

    async def test_disconnect_sets_connected_false(self, relay_connected_to_broker):
        """After disconnect(), connected is False."""
        await relay_connected_to_broker.disconnect()
        assert relay_connected_to_broker.connected is False

    async def test_reconnect_works(self, mqtt_broker_url):
        """Disconnecting and reconfiguring reconnects successfully."""
        from backend.app.services.mqtt_relay import MQTTRelayService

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
        for _ in range(50):
            if relay.connected:
                break
            await asyncio.sleep(0.1)
        assert relay.connected

        await relay.disconnect()
        assert not relay.connected

        # Reconnect
        await relay.configure(settings)
        for _ in range(50):
            if relay.connected:
                break
            await asyncio.sleep(0.1)
        assert relay.connected

        await relay.disconnect()


# =========================================================================
# TestRelayPublishDelivery
# =========================================================================


class TestRelayPublishDelivery:
    """Prove messages arrive on the wire through subscriber assertions."""

    async def test_subscriber_receives_printer_status(self, relay_connected_to_broker, mqtt_subscriber):
        """Printer status message arrives on the correct topic."""
        sub = mqtt_subscriber("bambuddy/printers/+/status")
        state = _make_printer_state(state="RUNNING", progress=42.0)
        await relay_connected_to_broker.on_printer_status(1, state, "X1C", "ABC123")
        msgs = sub.wait_for(1, timeout=3.0)
        assert len(msgs) >= 1

    async def test_status_payload_is_valid_json(self, relay_connected_to_broker, mqtt_subscriber):
        """The status payload is valid JSON with expected keys."""
        sub = mqtt_subscriber("bambuddy/printers/JSON01/status")
        state = _make_printer_state(state="RUNNING", progress=55.0)
        await relay_connected_to_broker.on_printer_status(1, state, "X1C", "JSON01")
        msgs = sub.wait_for(1, timeout=3.0)
        assert len(msgs) >= 1
        payload = json.loads(msgs[0].payload)
        assert payload["printer_serial"] == "JSON01"
        assert payload["state"] == "RUNNING"
        assert payload["progress"] == 55.0
        assert "temperatures" in payload
        assert "timestamp" in payload

    async def test_retain_works(self, relay_connected_to_broker, mqtt_subscriber):
        """A late-joining subscriber gets the retained status message."""
        state = _make_printer_state(state="IDLE")
        # Publish BEFORE subscribing (retained)
        await relay_connected_to_broker.on_printer_status(1, state, "X1C", "RETAIN01")
        # Small delay for broker to process retain
        await asyncio.sleep(0.5)
        # Now subscribe — should get the retained message
        sub = mqtt_subscriber("bambuddy/printers/RETAIN01/status")
        msgs = sub.wait_for(1, timeout=3.0)
        assert len(msgs) >= 1
        payload = json.loads(msgs[0].payload)
        assert payload["printer_serial"] == "RETAIN01"

    async def test_qos1_delivery(self, relay_connected_to_broker, mqtt_subscriber):
        """QoS 1 messages are delivered (published with qos=1)."""
        sub = mqtt_subscriber("bambuddy/printers/QOS01/status")
        state = _make_printer_state()
        await relay_connected_to_broker.on_printer_status(1, state, "QoS Test", "QOS01")
        msgs = sub.wait_for(1, timeout=3.0)
        assert len(msgs) >= 1
        # paho stores QoS on the message
        assert msgs[0].qos >= 1

    async def test_multiple_printers_independent_topics(self, relay_connected_to_broker, mqtt_subscriber):
        """Messages for different printers land on different topics."""
        sub1 = mqtt_subscriber("bambuddy/printers/SERIAL_A/status")
        sub2 = mqtt_subscriber("bambuddy/printers/SERIAL_B/status")
        state_a = _make_printer_state(state="RUNNING")
        state_b = _make_printer_state(state="IDLE")
        # Clear throttle by using different printer_ids
        await relay_connected_to_broker.on_printer_status(1, state_a, "Printer A", "SERIAL_A")
        await relay_connected_to_broker.on_printer_status(2, state_b, "Printer B", "SERIAL_B")
        msgs_a = sub1.wait_for(1, timeout=3.0)
        msgs_b = sub2.wait_for(1, timeout=3.0)
        assert len(msgs_a) >= 1
        assert len(msgs_b) >= 1
        assert json.loads(msgs_a[0].payload)["state"] == "RUNNING"
        assert json.loads(msgs_b[0].payload)["state"] == "IDLE"


# =========================================================================
# TestRelayEventDelivery
# =========================================================================


class TestRelayEventDelivery:
    """Prove event messages for prints, queue, and maintenance arrive correctly."""

    async def test_print_start_event(self, relay_connected_to_broker, mqtt_subscriber):
        """Print start event is received by subscriber."""
        sub = mqtt_subscriber("bambuddy/printers/EVT01/print/started")
        await relay_connected_to_broker.on_print_start(1, "X1C", "EVT01", "benchy.3mf", "benchy")
        msgs = sub.wait_for(1, timeout=3.0)
        assert len(msgs) >= 1
        payload = json.loads(msgs[0].payload)
        assert payload["filename"] == "benchy.3mf"
        assert payload["subtask_name"] == "benchy"

    async def test_print_complete_event(self, relay_connected_to_broker, mqtt_subscriber):
        """Print complete event is received on the correct topic."""
        sub = mqtt_subscriber("bambuddy/printers/EVT02/print/completed")
        await relay_connected_to_broker.on_print_complete(1, "X1C", "EVT02", "model.3mf", "model", "completed")
        msgs = sub.wait_for(1, timeout=3.0)
        assert len(msgs) >= 1
        payload = json.loads(msgs[0].payload)
        assert payload["status"] == "completed"

    async def test_queue_job_added_event(self, relay_connected_to_broker, mqtt_subscriber):
        """Queue job added event arrives."""
        sub = mqtt_subscriber("bambuddy/queue/job_added")
        await relay_connected_to_broker.on_queue_job_added(42, "part.3mf", 1, "X1C")
        msgs = sub.wait_for(1, timeout=3.0)
        assert len(msgs) >= 1
        payload = json.loads(msgs[0].payload)
        assert payload["job_id"] == 42
        assert payload["filename"] == "part.3mf"

    async def test_maintenance_alert_event(self, relay_connected_to_broker, mqtt_subscriber):
        """Maintenance alert event arrives with correct payload."""
        sub = mqtt_subscriber("bambuddy/maintenance/alert")
        await relay_connected_to_broker.on_maintenance_alert(1, "X1C", "nozzle_wear", 500.0, 400.0)
        msgs = sub.wait_for(1, timeout=3.0)
        assert len(msgs) >= 1
        payload = json.loads(msgs[0].payload)
        assert payload["maintenance_type"] == "nozzle_wear"
        assert payload["current_value"] == 500.0
        assert payload["threshold"] == 400.0


# =========================================================================
# TestDiscoveryBrokerIntegration
# =========================================================================


class TestDiscoveryBrokerIntegration:
    """Prove HA discovery payloads reach the broker correctly."""

    async def test_discovery_configs_published(self, discovery_relay_connected, mqtt_subscriber):
        """All 14 discovery configs arrive on homeassistant/... topics."""
        sub = mqtt_subscriber("homeassistant/+/bambuddy_DISC01/+/config")
        discovery_relay_connected.discovery_service.publish_printer_discovery(
            serial="DISC01", name="Discovery Test", model="X1C", firmware_version="1.0.0"
        )
        msgs = sub.wait_for(14, timeout=5.0)
        assert len(msgs) >= 14
        # Verify we got configs for the expected components
        topics = {m.topic for m in msgs}
        assert any("sensor" in t for t in topics)
        assert any("binary_sensor" in t for t in topics)

    async def test_discovery_payloads_valid_json(self, discovery_relay_connected, mqtt_subscriber):
        """Each discovery payload is valid JSON with required HA fields."""
        sub = mqtt_subscriber("homeassistant/+/bambuddy_DISC02/+/config")
        discovery_relay_connected.discovery_service.publish_printer_discovery(
            serial="DISC02", name="JSON Test", model="P1S", firmware_version="2.0.0"
        )
        msgs = sub.wait_for(14, timeout=5.0)
        assert len(msgs) == 14
        for msg in msgs:
            payload = json.loads(msg.payload)
            assert "unique_id" in payload
            assert "device" in payload
            assert "origin" in payload
            assert "state_topic" in payload
            assert payload["device"]["manufacturer"] == "Bambu Lab"
            assert "bambuddy_DISC02" in payload["unique_id"]

    async def test_removal_sends_empty_payloads(self, discovery_relay_connected, mqtt_subscriber):
        """Removing discovery publishes empty retained payloads."""
        # First publish configs
        discovery_relay_connected.discovery_service.publish_printer_discovery(
            serial="DISC03", name="Remove Test", model="X1C", firmware_version="1.0.0"
        )
        await asyncio.sleep(0.5)

        # Subscribe BEFORE removal so we catch both retained configs + removal messages
        sub = mqtt_subscriber("homeassistant/+/bambuddy_DISC03/+/config")
        # Wait for the 14 retained configs to arrive first
        sub.wait_for(14, timeout=3.0)

        # Now remove — publishes 14 empty payloads
        discovery_relay_connected.discovery_service.remove_printer_discovery(serial="DISC03")
        # Wait for the 14 removal messages (total 28 = 14 configs + 14 removals)
        msgs = sub.wait_for(28, timeout=5.0)
        assert len(msgs) >= 28
        # The last 14 messages should be empty
        empty_count = sum(1 for m in msgs if m.payload == b"" or m.payload == b'""')
        assert empty_count >= 14

    async def test_retained_discovery_for_late_subscriber(self, discovery_relay_connected, mqtt_subscriber):
        """A late-joining subscriber gets retained discovery configs."""
        discovery_relay_connected.discovery_service.publish_printer_discovery(
            serial="DISC04", name="Retain Test", model="A1", firmware_version="3.0.0"
        )
        await asyncio.sleep(0.5)
        # Subscribe AFTER publish — retained messages should arrive
        sub = mqtt_subscriber("homeassistant/+/bambuddy_DISC04/+/config")
        msgs = sub.wait_for(14, timeout=5.0)
        assert len(msgs) == 14
        for msg in msgs:
            payload = json.loads(msg.payload)
            assert payload["device"]["name"] == "Retain Test"


# =========================================================================
# TestHABirthFlow
# =========================================================================


class TestHABirthFlow:
    """Prove end-to-end HA birth → re-discovery flow."""

    async def test_ha_birth_triggers_rediscovery(self, discovery_relay_connected, mqtt_subscriber):
        """Publishing 'online' to homeassistant/status triggers discovery re-publish."""
        # Register known printers first
        discovery_relay_connected.discovery_service.publish_all_discoveries(
            [{"serial": "BIRTH01", "name": "Birth Test", "model": "X1C", "firmware_version": "1.0.0"}]
        )
        await asyncio.sleep(0.5)

        # Subscribe to discovery topics to catch the re-publish
        sub = mqtt_subscriber("homeassistant/+/bambuddy_BIRTH01/+/config")
        await asyncio.sleep(0.5)

        # Simulate HA birth message — publish "online" to homeassistant/status
        birth_client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            protocol=mqtt.MQTTv311,
        )
        birth_client.connect(discovery_relay_connected._broker, discovery_relay_connected._port)
        birth_client.loop_start()
        time.sleep(0.5)
        birth_client.publish("homeassistant/status", "online", qos=1)
        time.sleep(0.5)
        birth_client.loop_stop()
        birth_client.disconnect()

        # The relay's _on_message should have triggered on_ha_birth → re-publish
        msgs = sub.wait_for(14, timeout=5.0)
        assert len(msgs) >= 14

    async def test_ha_birth_with_multiple_printers(self, discovery_relay_connected, mqtt_subscriber):
        """Birth re-publishes discovery for all known printers."""
        discovery_relay_connected.discovery_service.publish_all_discoveries(
            [
                {"serial": "MULTI01", "name": "Printer 1", "model": "X1C", "firmware_version": "1.0.0"},
                {"serial": "MULTI02", "name": "Printer 2", "model": "P1S", "firmware_version": "2.0.0"},
            ]
        )
        await asyncio.sleep(0.5)

        sub1 = mqtt_subscriber("homeassistant/+/bambuddy_MULTI01/+/config")
        sub2 = mqtt_subscriber("homeassistant/+/bambuddy_MULTI02/+/config")
        await asyncio.sleep(0.5)

        # Simulate HA birth
        birth_client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            protocol=mqtt.MQTTv311,
        )
        birth_client.connect(discovery_relay_connected._broker, discovery_relay_connected._port)
        birth_client.loop_start()
        time.sleep(0.5)
        birth_client.publish("homeassistant/status", "online", qos=1)
        time.sleep(0.5)
        birth_client.loop_stop()
        birth_client.disconnect()

        msgs1 = sub1.wait_for(14, timeout=5.0)
        msgs2 = sub2.wait_for(14, timeout=5.0)
        assert len(msgs1) >= 14
        assert len(msgs2) >= 14

    async def test_ha_birth_ignored_when_payload_not_online(self, discovery_relay_connected, mqtt_subscriber):
        """Only 'online' payload triggers re-discovery, not 'offline' or other."""
        discovery_relay_connected.discovery_service.publish_all_discoveries(
            [{"serial": "IGNORE01", "name": "Ignore Test", "model": "X1C", "firmware_version": "1.0.0"}]
        )
        await asyncio.sleep(0.5)

        sub = mqtt_subscriber("homeassistant/+/bambuddy_IGNORE01/+/config")
        await asyncio.sleep(0.5)

        # Send "offline" — should NOT trigger re-publish
        birth_client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            protocol=mqtt.MQTTv311,
        )
        birth_client.connect(discovery_relay_connected._broker, discovery_relay_connected._port)
        birth_client.loop_start()
        time.sleep(0.3)
        birth_client.publish("homeassistant/status", "offline", qos=1)
        time.sleep(1.0)
        birth_client.loop_stop()
        birth_client.disconnect()

        # Subscriber should have received the initial 14 retained configs, but
        # no additional re-publish (so still exactly 14, not 28)
        msgs = sub.wait_for(14, timeout=2.0)
        # If birth triggered a re-publish, we'd see 28. We expect exactly 14.
        assert len(msgs) == 14
