"""MQTT Discovery Service for Home Assistant auto-discovery.

Publishes HA MQTT Discovery config payloads so Bambuddy printers
appear automatically as devices in Home Assistant.
"""

import logging
from typing import Any

from backend.app.core.config import APP_VERSION

logger = logging.getLogger(__name__)

# =========================================================================
# Entity Definitions
# =========================================================================

SENSOR_ENTITIES: list[dict[str, Any]] = [
    {
        "entity_id": "nozzle_temperature",
        "name": "Nozzle Temperature",
        "component": "sensor",
        "device_class": "temperature",
        "unit_of_measurement": "°C",
        "state_class": "measurement",
        "value_template": "{{ value_json.temperatures.nozzle | default(0) }}",
    },
    {
        "entity_id": "bed_temperature",
        "name": "Bed Temperature",
        "component": "sensor",
        "device_class": "temperature",
        "unit_of_measurement": "°C",
        "state_class": "measurement",
        "value_template": "{{ value_json.temperatures.bed | default(0) }}",
    },
    {
        "entity_id": "chamber_temperature",
        "name": "Chamber Temperature",
        "component": "sensor",
        "device_class": "temperature",
        "unit_of_measurement": "°C",
        "state_class": "measurement",
        "value_template": "{{ value_json.temperatures.chamber | default(0) }}",
    },
    {
        "entity_id": "print_progress",
        "name": "Print Progress",
        "component": "sensor",
        "unit_of_measurement": "%",
        "state_class": "measurement",
        "value_template": "{{ value_json.progress | default(0) }}",
    },
    {
        "entity_id": "remaining_time",
        "name": "Remaining Time",
        "component": "sensor",
        "device_class": "duration",
        "unit_of_measurement": "s",
        "state_class": "measurement",
        "value_template": "{{ value_json.remaining_time | default(0) }}",
    },
    {
        "entity_id": "current_layer",
        "name": "Current Layer",
        "component": "sensor",
        "state_class": "measurement",
        "value_template": "{{ value_json.layer_num | default(0) }}",
    },
    {
        "entity_id": "total_layers",
        "name": "Total Layers",
        "component": "sensor",
        "state_class": "measurement",
        "value_template": "{{ value_json.total_layers | default(0) }}",
    },
    {
        "entity_id": "speed_level",
        "name": "Speed Level",
        "component": "sensor",
        "state_class": "measurement",
        "value_template": "{{ value_json.speed_level | default(2) }}",
    },
    {
        "entity_id": "wifi_signal",
        "name": "WiFi Signal",
        "component": "sensor",
        "device_class": "signal_strength",
        "unit_of_measurement": "dBm",
        "state_class": "measurement",
        "value_template": "{{ value_json.wifi_signal | default(0) }}",
    },
    {
        "entity_id": "cooling_fan_speed",
        "name": "Cooling Fan Speed",
        "component": "sensor",
        "unit_of_measurement": "%",
        "state_class": "measurement",
        "value_template": "{{ value_json.cooling_fan_speed | default(0) }}",
    },
    {
        "entity_id": "current_print",
        "name": "Current Print",
        "component": "sensor",
        "value_template": "{{ value_json.current_print | default('') }}",
    },
]

BINARY_SENSOR_ENTITIES: list[dict[str, Any]] = [
    {
        "entity_id": "printer_online",
        "name": "Printer Online",
        "component": "binary_sensor",
        "device_class": "connectivity",
        "payload_on": "ON",
        "payload_off": "OFF",
        "value_template": "{{ 'ON' if value_json.connected else 'OFF' }}",
    },
    {
        "entity_id": "printing",
        "name": "Printing",
        "component": "binary_sensor",
        "payload_on": "ON",
        "payload_off": "OFF",
        "value_template": "{{ 'ON' if value_json.state == 'RUNNING' else 'OFF' }}",
    },
    {
        "entity_id": "has_errors",
        "name": "Has Errors",
        "component": "binary_sensor",
        "device_class": "problem",
        "payload_on": "ON",
        "payload_off": "OFF",
        "value_template": "{{ 'ON' if value_json.state == 'FAILED' else 'OFF' }}",
    },
]

ALL_ENTITIES = SENSOR_ENTITIES + BINARY_SENSOR_ENTITIES


# =========================================================================
# MQTTDiscoveryService
# =========================================================================


class MQTTDiscoveryService:
    """Publishes HA MQTT Discovery config payloads for Bambuddy printers."""

    def __init__(self, mqtt_relay):
        self._mqtt_relay = mqtt_relay
        self.enabled = False
        self.ha_prefix = "homeassistant"
        self._known_printers: list[dict] = []

    def configure(self, settings: dict):
        """Configure from settings dict."""
        self.enabled = settings.get("mqtt_ha_discovery_enabled", False)
        self.ha_prefix = settings.get("mqtt_ha_discovery_prefix", "homeassistant")

    def _build_device_block(self, serial: str, name: str, model: str, firmware: str) -> dict:
        """Build HA device block."""
        return {
            "identifiers": [f"bambuddy_{serial}"],
            "name": name,
            "manufacturer": "Bambu Lab",
            "model": model,
            "sw_version": firmware,
        }

    def _build_origin_block(self) -> dict:
        """Build HA origin block."""
        return {
            "name": "Bambuddy",
            "sw_version": APP_VERSION,
            "support_url": "https://wiki.bambuddy.cool",
        }

    def _build_availability(self, serial: str) -> list[dict]:
        """Build availability config referencing the relay status topic."""
        return [
            {
                "topic": f"{self._mqtt_relay.topic_prefix}/printers/{serial}/status",
                "value_template": "{{ 'online' if value_json.connected else 'offline' }}",
                "payload_available": "online",
                "payload_not_available": "offline",
            }
        ]

    def _build_discovery_payload(
        self, entity: dict, serial: str, name: str, model: str, firmware: str
    ) -> dict:
        """Assemble full discovery config payload for one entity."""
        payload: dict[str, Any] = {
            "unique_id": f"bambuddy_{serial}_{entity['entity_id']}",
            "name": entity["name"],
            "state_topic": f"{self._mqtt_relay.topic_prefix}/printers/{serial}/status",
            "device": self._build_device_block(serial, name, model, firmware),
            "origin": self._build_origin_block(),
            "availability": self._build_availability(serial),
        }

        if "value_template" in entity:
            payload["value_template"] = entity["value_template"]
        if entity.get("device_class"):
            payload["device_class"] = entity["device_class"]
        if entity.get("unit_of_measurement"):
            payload["unit_of_measurement"] = entity["unit_of_measurement"]
        if entity.get("state_class"):
            payload["state_class"] = entity["state_class"]
        if "payload_on" in entity:
            payload["payload_on"] = entity["payload_on"]
        if "payload_off" in entity:
            payload["payload_off"] = entity["payload_off"]

        return payload

    def _discovery_topic(self, entity: dict, serial: str) -> str:
        """Build the HA discovery config topic."""
        return f"{self.ha_prefix}/{entity['component']}/bambuddy_{serial}/{entity['entity_id']}/config"

    def publish_printer_discovery(self, serial: str, name: str, model: str, firmware_version: str):
        """Publish discovery configs for all entities of a printer."""
        if not self.enabled:
            return

        for entity in ALL_ENTITIES:
            topic = self._discovery_topic(entity, serial)
            payload = self._build_discovery_payload(entity, serial, name, model, firmware_version)
            self._mqtt_relay._publish(topic, payload, retain=True)

        logger.info("Published HA discovery for printer %s (%s)", name, serial)

    def remove_printer_discovery(self, serial: str):
        """Remove discovery configs by publishing empty payloads."""
        if not self.enabled:
            return

        for entity in ALL_ENTITIES:
            topic = self._discovery_topic(entity, serial)
            self._mqtt_relay._publish(topic, "", retain=True)

        logger.info("Removed HA discovery for printer %s", serial)

    def publish_all_discoveries(self, printers: list[dict]):
        """Publish discovery for all printers. Stores list for re-publish on HA birth."""
        self._known_printers = printers
        for printer in printers:
            self.publish_printer_discovery(
                serial=printer["serial"],
                name=printer["name"],
                model=printer["model"],
                firmware_version=printer.get("firmware_version", ""),
            )

    def on_ha_birth(self):
        """Re-publish discoveries for all known printers (triggered by HA birth message)."""
        if not self.enabled:
            return
        for printer in self._known_printers:
            self.publish_printer_discovery(
                serial=printer["serial"],
                name=printer["name"],
                model=printer["model"],
                firmware_version=printer.get("firmware_version", ""),
            )
        if self._known_printers:
            logger.info("Re-published HA discovery for %d printers (HA birth)", len(self._known_printers))
