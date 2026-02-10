"""TDD tests for MQTTDiscoveryService.

These tests define the expected API for the new HA MQTT Discovery service.
They should all FAIL until the implementation is created.
"""

import json
from unittest.mock import MagicMock, call

import pytest

from backend.app.services.mqtt_discovery import (
    ALL_ENTITIES,
    BINARY_SENSOR_ENTITIES,
    MQTTDiscoveryService,
    SENSOR_ENTITIES,
)


@pytest.fixture
def mock_relay():
    """MQTTRelayService mock with _publish and topic_prefix."""
    relay = MagicMock()
    relay.topic_prefix = "bambuddy"
    relay.connected = True
    relay.enabled = True
    relay.client = MagicMock()
    return relay


@pytest.fixture
def discovery(mock_relay):
    """MQTTDiscoveryService instance with mock relay."""
    return MQTTDiscoveryService(mock_relay)


@pytest.fixture
def enabled_discovery(discovery):
    """Enabled MQTTDiscoveryService."""
    discovery.enabled = True
    return discovery


SERIAL = "00M09A123456789"
PRINTER_NAME = "My X1C"
MODEL = "X1C"
FIRMWARE = "01.07.00.00"


# =========================================================================
# TestMQTTDiscoveryInit
# =========================================================================


class TestMQTTDiscoveryInit:
    """Tests for __init__ and default state."""

    def test_accepts_mqtt_relay(self, mock_relay):
        svc = MQTTDiscoveryService(mock_relay)
        assert svc._mqtt_relay is mock_relay

    def test_default_disabled(self, discovery):
        assert discovery.enabled is False

    def test_default_ha_prefix(self, discovery):
        assert discovery.ha_prefix == "homeassistant"


# =========================================================================
# TestMQTTDiscoveryConfigure
# =========================================================================


class TestMQTTDiscoveryConfigure:
    """Tests for configure() method."""

    def test_reads_enabled_setting(self, discovery):
        discovery.configure({"mqtt_ha_discovery_enabled": True, "mqtt_ha_discovery_prefix": "homeassistant"})
        assert discovery.enabled is True

    def test_reads_prefix_setting(self, discovery):
        discovery.configure({"mqtt_ha_discovery_enabled": True, "mqtt_ha_discovery_prefix": "my_ha"})
        assert discovery.ha_prefix == "my_ha"

    def test_defaults_prefix_to_homeassistant(self, discovery):
        discovery.configure({"mqtt_ha_discovery_enabled": True})
        assert discovery.ha_prefix == "homeassistant"


# =========================================================================
# TestPublishPrinterDiscovery
# =========================================================================


class TestPublishPrinterDiscovery:
    """Tests for publish_printer_discovery()."""

    def test_publishes_14_entities(self, enabled_discovery, mock_relay):
        """Should publish 11 sensors + 3 binary sensors = 14 entities."""
        enabled_discovery.publish_printer_discovery(SERIAL, PRINTER_NAME, MODEL, FIRMWARE)
        assert mock_relay._publish.call_count == 14

    def test_correct_topic_format(self, enabled_discovery, mock_relay):
        """Topics follow {ha_prefix}/{component}/bambuddy_{serial}/{entity_id}/config."""
        enabled_discovery.publish_printer_discovery(SERIAL, PRINTER_NAME, MODEL, FIRMWARE)
        topics = [c.args[0] for c in mock_relay._publish.call_args_list]
        for topic in topics:
            assert topic.startswith("homeassistant/")
            assert f"bambuddy_{SERIAL}" in topic
            assert topic.endswith("/config")

    def test_uses_custom_prefix(self, enabled_discovery, mock_relay):
        """Topics use the configured HA prefix."""
        enabled_discovery.ha_prefix = "my_ha"
        enabled_discovery.publish_printer_discovery(SERIAL, PRINTER_NAME, MODEL, FIRMWARE)
        topics = [c.args[0] for c in mock_relay._publish.call_args_list]
        for topic in topics:
            assert topic.startswith("my_ha/")

    def test_all_retained(self, enabled_discovery, mock_relay):
        """All discovery publishes are retained."""
        enabled_discovery.publish_printer_discovery(SERIAL, PRINTER_NAME, MODEL, FIRMWARE)
        for c in mock_relay._publish.call_args_list:
            assert c.kwargs.get("retain") is True or (len(c.args) > 2 and c.args[2] is True)

    def test_skips_when_disabled(self, discovery, mock_relay):
        """No publishes when discovery is disabled."""
        discovery.enabled = False
        discovery.publish_printer_discovery(SERIAL, PRINTER_NAME, MODEL, FIRMWARE)
        mock_relay._publish.assert_not_called()

    def test_sensor_count(self):
        """11 sensor entities are defined."""
        assert len(SENSOR_ENTITIES) == 11

    def test_binary_sensor_count(self):
        """3 binary sensor entities are defined."""
        assert len(BINARY_SENSOR_ENTITIES) == 3

    def test_all_entities_count(self):
        """Total is 14 entities."""
        assert len(ALL_ENTITIES) == 14


# =========================================================================
# TestDiscoveryPayloadCommon
# =========================================================================


class TestDiscoveryPayloadCommon:
    """Tests for common fields in discovery payloads."""

    def _get_payloads(self, enabled_discovery, mock_relay):
        enabled_discovery.publish_printer_discovery(SERIAL, PRINTER_NAME, MODEL, FIRMWARE)
        return [c.args[1] for c in mock_relay._publish.call_args_list]

    def test_unique_id_format(self, enabled_discovery, mock_relay):
        """unique_id is bambuddy_{serial}_{entity_id}."""
        payloads = self._get_payloads(enabled_discovery, mock_relay)
        for p in payloads:
            assert p["unique_id"].startswith(f"bambuddy_{SERIAL}_")

    def test_human_readable_name(self, enabled_discovery, mock_relay):
        """name includes printer name and entity name."""
        payloads = self._get_payloads(enabled_discovery, mock_relay)
        for p in payloads:
            assert isinstance(p["name"], str)
            assert len(p["name"]) > 0

    def test_state_topic(self, enabled_discovery, mock_relay):
        """state_topic points to relay status topic."""
        payloads = self._get_payloads(enabled_discovery, mock_relay)
        for p in payloads:
            assert p["state_topic"] == f"bambuddy/printers/{SERIAL}/status"

    def test_device_block(self, enabled_discovery, mock_relay):
        """device block has identifiers, name, manufacturer, model, sw_version."""
        payloads = self._get_payloads(enabled_discovery, mock_relay)
        for p in payloads:
            device = p["device"]
            assert f"bambuddy_{SERIAL}" in device["identifiers"]
            assert device["name"] == PRINTER_NAME
            assert device["manufacturer"] == "Bambu Lab"
            assert device["model"] == MODEL
            assert device["sw_version"] == FIRMWARE

    def test_origin_block(self, enabled_discovery, mock_relay):
        """origin block has name='Bambuddy' and support_url."""
        payloads = self._get_payloads(enabled_discovery, mock_relay)
        for p in payloads:
            origin = p["origin"]
            assert origin["name"] == "Bambuddy"
            assert "support_url" in origin

    def test_availability_block(self, enabled_discovery, mock_relay):
        """availability references the relay status topic."""
        payloads = self._get_payloads(enabled_discovery, mock_relay)
        for p in payloads:
            assert "availability" in p
            avail = p["availability"]
            assert isinstance(avail, list)
            assert len(avail) > 0


# =========================================================================
# TestSensorEntityPayloads
# =========================================================================


class TestSensorEntityPayloads:
    """Tests for individual sensor entity payloads."""

    def _get_payload_by_entity_id(self, enabled_discovery, mock_relay, entity_id):
        enabled_discovery.publish_printer_discovery(SERIAL, PRINTER_NAME, MODEL, FIRMWARE)
        for c in mock_relay._publish.call_args_list:
            payload = c.args[1]
            if payload["unique_id"] == f"bambuddy_{SERIAL}_{entity_id}":
                return payload
        pytest.fail(f"Entity {entity_id} not found in published payloads")

    def test_nozzle_temperature(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "nozzle_temperature")
        assert p["device_class"] == "temperature"
        assert p["unit_of_measurement"] == "°C"
        assert p["state_class"] == "measurement"

    def test_bed_temperature(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "bed_temperature")
        assert p["device_class"] == "temperature"
        assert p["unit_of_measurement"] == "°C"

    def test_chamber_temperature(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "chamber_temperature")
        assert p["device_class"] == "temperature"
        assert p["unit_of_measurement"] == "°C"

    def test_print_progress(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "print_progress")
        assert p["unit_of_measurement"] == "%"

    def test_remaining_time(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "remaining_time")
        assert p["device_class"] == "duration"
        assert p["unit_of_measurement"] == "s"

    def test_current_layer(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "current_layer")
        assert p["state_class"] == "measurement"

    def test_wifi_signal(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "wifi_signal")
        assert p["device_class"] == "signal_strength"
        assert p["unit_of_measurement"] == "dBm"

    def test_cooling_fan_speed(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "cooling_fan_speed")
        assert p["unit_of_measurement"] == "%"

    def test_current_print(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "current_print")
        assert "device_class" not in p or p.get("device_class") is None
        assert "unit_of_measurement" not in p or p.get("unit_of_measurement") is None

    def test_speed_level(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "speed_level")
        assert "value_template" in p

    def test_total_layers(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "total_layers")
        assert p["state_class"] == "measurement"


# =========================================================================
# TestBinarySensorPayloads
# =========================================================================


class TestBinarySensorPayloads:
    """Tests for binary sensor entity payloads."""

    def _get_payload_by_entity_id(self, enabled_discovery, mock_relay, entity_id):
        enabled_discovery.publish_printer_discovery(SERIAL, PRINTER_NAME, MODEL, FIRMWARE)
        for c in mock_relay._publish.call_args_list:
            payload = c.args[1]
            if payload["unique_id"] == f"bambuddy_{SERIAL}_{entity_id}":
                return payload
        pytest.fail(f"Entity {entity_id} not found in published payloads")

    def test_printer_online(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "printer_online")
        assert p["device_class"] == "connectivity"
        assert "payload_on" in p
        assert "payload_off" in p
        assert "value_template" in p

    def test_printing(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "printing")
        assert "payload_on" in p
        assert "payload_off" in p
        assert "value_template" in p

    def test_has_errors(self, enabled_discovery, mock_relay):
        p = self._get_payload_by_entity_id(enabled_discovery, mock_relay, "has_errors")
        assert p["device_class"] == "problem"
        assert "payload_on" in p
        assert "payload_off" in p
        assert "value_template" in p


# =========================================================================
# TestRemovePrinterDiscovery
# =========================================================================


class TestRemovePrinterDiscovery:
    """Tests for remove_printer_discovery()."""

    def test_publishes_empty_payloads(self, enabled_discovery, mock_relay):
        """Removing discovery publishes empty string for all 14 entities."""
        enabled_discovery.remove_printer_discovery(SERIAL)
        assert mock_relay._publish.call_count == 14
        for c in mock_relay._publish.call_args_list:
            assert c.args[1] == ""

    def test_all_retained(self, enabled_discovery, mock_relay):
        """Removal publishes are retained."""
        enabled_discovery.remove_printer_discovery(SERIAL)
        for c in mock_relay._publish.call_args_list:
            assert c.kwargs.get("retain") is True or (len(c.args) > 2 and c.args[2] is True)

    def test_skips_when_disabled(self, discovery, mock_relay):
        """No publishes when disabled."""
        discovery.enabled = False
        discovery.remove_printer_discovery(SERIAL)
        mock_relay._publish.assert_not_called()


# =========================================================================
# TestPublishAllDiscoveries
# =========================================================================


class TestPublishAllDiscoveries:
    """Tests for publish_all_discoveries()."""

    def test_calls_per_printer(self, enabled_discovery, mock_relay):
        """Publishes discovery for each printer in list."""
        printers = [
            {"serial": "AAA111", "name": "Printer A", "model": "X1C", "firmware_version": "01.07"},
            {"serial": "BBB222", "name": "Printer B", "model": "P1S", "firmware_version": "01.06"},
        ]
        enabled_discovery.publish_all_discoveries(printers)
        # 14 entities * 2 printers = 28
        assert mock_relay._publish.call_count == 28


# =========================================================================
# TestOnHABirth
# =========================================================================


class TestOnHABirth:
    """Tests for on_ha_birth()."""

    def test_republishes_known_printers(self, enabled_discovery, mock_relay):
        """HA birth triggers republish for known printers."""
        printers = [
            {"serial": "AAA111", "name": "Printer A", "model": "X1C", "firmware_version": "01.07"},
        ]
        enabled_discovery.publish_all_discoveries(printers)
        mock_relay._publish.reset_mock()

        enabled_discovery.on_ha_birth()
        # Should republish all 14 entities
        assert mock_relay._publish.call_count == 14

    def test_skips_when_disabled(self, discovery, mock_relay):
        """HA birth does nothing when disabled."""
        discovery.enabled = False
        discovery.on_ha_birth()
        mock_relay._publish.assert_not_called()

    def test_noop_when_no_printers_known(self, enabled_discovery, mock_relay):
        """HA birth does nothing when no printers registered."""
        enabled_discovery.on_ha_birth()
        mock_relay._publish.assert_not_called()
