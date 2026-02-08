"""Regression tests for existing MQTTRelayService.

Tests the existing MQTTRelayService functionality to ensure no regressions
when adding HA MQTT Discovery support.
"""

import json
import time
from dataclasses import dataclass, field
from unittest.mock import MagicMock, patch

import pytest


@dataclass
class FakePrinterState:
    """Minimal PrinterState stand-in for relay tests."""

    connected: bool = True
    state: str = "RUNNING"
    progress: float = 42.0
    remaining_time: int = 3600
    layer_num: int = 50
    total_layers: int = 200
    current_print: str = "benchy.3mf"
    subtask_name: str = "benchy"
    gcode_file: str = "benchy.gcode"
    temperatures: dict = field(
        default_factory=lambda: {"nozzle": 210.0, "bed": 60.0, "chamber": 35.0}
    )
    wifi_signal: int = -45
    chamber_light: bool = True
    speed_level: int = 2
    cooling_fan_speed: int = 100
    big_fan1_speed: int = 50
    big_fan2_speed: int = 30
    heatbreak_fan_speed: int = 70


@pytest.fixture
def service():
    """Fresh MQTTRelayService instance."""
    from backend.app.services.mqtt_relay import MQTTRelayService

    return MQTTRelayService()


@pytest.fixture
def connected_service():
    """MQTTRelayService with mocked client, enabled and connected."""
    from backend.app.services.mqtt_relay import MQTTRelayService

    svc = MQTTRelayService()
    svc.client = MagicMock()
    svc.enabled = True
    svc.connected = True
    svc.topic_prefix = "bambuddy"
    return svc


@pytest.fixture
def printer_state():
    """Representative PrinterState with typical values."""
    return FakePrinterState()


# =========================================================================
# TestMQTTRelayConfiguration
# =========================================================================


class TestMQTTRelayConfiguration:
    """Tests for configure() method."""

    @pytest.mark.asyncio
    async def test_configure_disabled(self, service):
        """When mqtt_enabled is False, service should be disabled."""
        with patch.object(service, "_configure_smart_plug_service", return_value=None):
            await service.configure({"mqtt_enabled": False})
        assert service.enabled is False

    @pytest.mark.asyncio
    async def test_configure_enabled_no_broker(self, service):
        """When enabled but no broker, configure returns False."""
        with patch.object(service, "_configure_smart_plug_service", return_value=None):
            result = await service.configure({"mqtt_enabled": True, "mqtt_broker": ""})
        assert result is False

    @pytest.mark.asyncio
    async def test_configure_stores_broker(self, service):
        """Broker and port are stored on successful configure."""
        with (
            patch.object(service, "_connect", return_value=True),
            patch.object(service, "_configure_smart_plug_service", return_value=None),
        ):
            await service.configure(
                {
                    "mqtt_enabled": True,
                    "mqtt_broker": "mqtt.local",
                    "mqtt_port": 8883,
                    "mqtt_username": "",
                    "mqtt_password": "",
                    "mqtt_topic_prefix": "test",
                    "mqtt_use_tls": False,
                }
            )
        assert service._broker == "mqtt.local"
        assert service._port == 8883

    @pytest.mark.asyncio
    async def test_configure_stores_prefix(self, service):
        """Topic prefix is stored from settings."""
        with (
            patch.object(service, "_connect", return_value=True),
            patch.object(service, "_configure_smart_plug_service", return_value=None),
        ):
            await service.configure(
                {
                    "mqtt_enabled": True,
                    "mqtt_broker": "mqtt.local",
                    "mqtt_port": 1883,
                    "mqtt_username": "",
                    "mqtt_password": "",
                    "mqtt_topic_prefix": "custom_prefix",
                    "mqtt_use_tls": False,
                }
            )
        assert service.topic_prefix == "custom_prefix"

    @pytest.mark.asyncio
    async def test_configure_defaults_prefix(self, service):
        """Topic prefix defaults to 'bambuddy' when not specified."""
        with (
            patch.object(service, "_connect", return_value=True),
            patch.object(service, "_configure_smart_plug_service", return_value=None),
        ):
            await service.configure(
                {
                    "mqtt_enabled": True,
                    "mqtt_broker": "mqtt.local",
                    "mqtt_username": "",
                    "mqtt_password": "",
                }
            )
        assert service.topic_prefix == "bambuddy"


# =========================================================================
# TestPublish
# =========================================================================


class TestPublish:
    """Tests for _publish() method."""

    def test_publish_noop_when_no_client(self, service):
        """_publish does nothing when client is None."""
        service.enabled = True
        service.connected = True
        service.client = None
        # Should not raise
        service._publish("test/topic", {"key": "value"})

    def test_publish_noop_when_disconnected(self, connected_service):
        """_publish does nothing when not connected."""
        connected_service.connected = False
        connected_service._publish("test/topic", {"key": "value"})
        connected_service.client.publish.assert_not_called()

    def test_publish_serializes_json(self, connected_service):
        """_publish serializes payload as JSON with QoS 1."""
        connected_service._publish("test/topic", {"key": "value"})
        connected_service.client.publish.assert_called_once()
        args, kwargs = connected_service.client.publish.call_args
        assert args[0] == "test/topic"
        parsed = json.loads(args[1])
        assert parsed["key"] == "value"
        assert kwargs["qos"] == 1

    def test_publish_passes_retain_flag(self, connected_service):
        """_publish passes retain flag to client."""
        connected_service._publish("test/topic", {"key": "value"}, retain=True)
        _, kwargs = connected_service.client.publish.call_args
        assert kwargs["retain"] is True

    def test_publish_no_retain_by_default(self, connected_service):
        """_publish defaults retain to False."""
        connected_service._publish("test/topic", {"key": "value"})
        _, kwargs = connected_service.client.publish.call_args
        assert kwargs["retain"] is False

    def test_publish_handles_exception(self, connected_service):
        """_publish handles publish exceptions gracefully."""
        connected_service.client.publish.side_effect = Exception("network error")
        # Should not raise
        connected_service._publish("test/topic", {"key": "value"})


# =========================================================================
# TestPublishStatus
# =========================================================================


class TestPublishStatus:
    """Tests for _publish_status() method."""

    def test_publish_online(self, connected_service):
        """Publishes 'online' to {prefix}/status with retain."""
        connected_service._publish_status("online")
        args, kwargs = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/status"
        payload = json.loads(args[1])
        assert payload["status"] == "online"
        assert "timestamp" in payload
        assert kwargs["retain"] is True

    def test_publish_offline(self, connected_service):
        """Publishes 'offline' to {prefix}/status with retain."""
        connected_service._publish_status("offline")
        args, kwargs = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["status"] == "offline"
        assert kwargs["retain"] is True


# =========================================================================
# TestGetStatus
# =========================================================================


class TestGetStatus:
    """Tests for get_status() method."""

    def test_get_status_enabled(self, connected_service):
        """Returns correct dict when enabled."""
        connected_service._broker = "mqtt.local"
        connected_service._port = 1883
        status = connected_service.get_status()
        assert status["enabled"] is True
        assert status["connected"] is True
        assert status["broker"] == "mqtt.local"
        assert status["port"] == 1883
        assert status["topic_prefix"] == "bambuddy"

    def test_get_status_disabled(self, service):
        """Returns correct dict when disabled."""
        status = service.get_status()
        assert status["enabled"] is False
        assert status["connected"] is False
        assert status["broker"] == ""
        assert status["port"] == 0


# =========================================================================
# TestOnPrinterStatus
# =========================================================================


class TestOnPrinterStatus:
    """Tests for on_printer_status() method."""

    @pytest.mark.asyncio
    async def test_correct_topic(self, connected_service, printer_state):
        """Publishes to {prefix}/printers/{serial}/status."""
        await connected_service.on_printer_status(1, printer_state, "My Printer", "ABC123")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/printers/ABC123/status"

    @pytest.mark.asyncio
    async def test_payload_shape(self, connected_service, printer_state):
        """Payload contains all expected keys."""
        await connected_service.on_printer_status(1, printer_state, "My Printer", "ABC123")
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        expected_keys = {
            "printer_id",
            "printer_name",
            "printer_serial",
            "timestamp",
            "connected",
            "state",
            "progress",
            "remaining_time",
            "layer_num",
            "total_layers",
            "current_print",
            "subtask_name",
            "gcode_file",
            "temperatures",
            "wifi_signal",
            "chamber_light",
            "speed_level",
            "cooling_fan_speed",
            "big_fan1_speed",
            "big_fan2_speed",
            "heatbreak_fan_speed",
        }
        assert expected_keys.issubset(set(payload.keys()))

    @pytest.mark.asyncio
    async def test_retained(self, connected_service, printer_state):
        """Status publishes are retained."""
        await connected_service.on_printer_status(1, printer_state, "My Printer", "ABC123")
        _, kwargs = connected_service.client.publish.call_args
        assert kwargs["retain"] is True

    @pytest.mark.asyncio
    async def test_throttle_suppresses(self, connected_service, printer_state):
        """Rapid status updates within 1s are suppressed."""
        await connected_service.on_printer_status(1, printer_state, "My Printer", "ABC123")
        connected_service.client.publish.reset_mock()
        # Immediate second call should be suppressed
        await connected_service.on_printer_status(1, printer_state, "My Printer", "ABC123")
        connected_service.client.publish.assert_not_called()

    @pytest.mark.asyncio
    async def test_throttle_allows_after_interval(self, connected_service, printer_state):
        """Status updates are allowed after throttle interval."""
        await connected_service.on_printer_status(1, printer_state, "My Printer", "ABC123")
        # Manually set last publish timestamp to the past
        connected_service._last_printer_status[1] = time.time() - 2.0
        connected_service.client.publish.reset_mock()
        await connected_service.on_printer_status(1, printer_state, "My Printer", "ABC123")
        connected_service.client.publish.assert_called_once()

    @pytest.mark.asyncio
    async def test_skips_when_disabled(self, connected_service, printer_state):
        """No publish when service is disabled."""
        connected_service.enabled = False
        await connected_service.on_printer_status(1, printer_state, "My Printer", "ABC123")
        connected_service.client.publish.assert_not_called()

    @pytest.mark.asyncio
    async def test_skips_when_disconnected(self, connected_service, printer_state):
        """No publish when not connected."""
        connected_service.connected = False
        await connected_service.on_printer_status(1, printer_state, "My Printer", "ABC123")
        connected_service.client.publish.assert_not_called()


# =========================================================================
# TestOnPrinterOnlineOffline
# =========================================================================


class TestOnPrinterOnlineOffline:
    """Tests for on_printer_online() and on_printer_offline()."""

    @pytest.mark.asyncio
    async def test_online_topic(self, connected_service):
        """Publishes to correct online topic."""
        await connected_service.on_printer_online(1, "My Printer", "ABC123")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/printers/ABC123/online"

    @pytest.mark.asyncio
    async def test_offline_topic(self, connected_service):
        """Publishes to correct offline topic."""
        await connected_service.on_printer_offline(1, "My Printer", "ABC123")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/printers/ABC123/offline"

    @pytest.mark.asyncio
    async def test_online_not_retained(self, connected_service):
        """Online event is not retained."""
        await connected_service.on_printer_online(1, "My Printer", "ABC123")
        _, kwargs = connected_service.client.publish.call_args
        assert kwargs["retain"] is False

    @pytest.mark.asyncio
    async def test_offline_not_retained(self, connected_service):
        """Offline event is not retained."""
        await connected_service.on_printer_offline(1, "My Printer", "ABC123")
        _, kwargs = connected_service.client.publish.call_args
        assert kwargs["retain"] is False


# =========================================================================
# TestOnPrintStartComplete
# =========================================================================


class TestOnPrintStartComplete:
    """Tests for on_print_start() and on_print_complete()."""

    @pytest.mark.asyncio
    async def test_start_topic(self, connected_service):
        """Print start publishes to correct topic."""
        await connected_service.on_print_start(1, "My Printer", "ABC123", "benchy.3mf", "benchy")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/printers/ABC123/print/started"

    @pytest.mark.asyncio
    async def test_start_payload(self, connected_service):
        """Print start payload includes filename and subtask_name."""
        await connected_service.on_print_start(1, "My Printer", "ABC123", "benchy.3mf", "benchy")
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["filename"] == "benchy.3mf"
        assert payload["subtask_name"] == "benchy"

    @pytest.mark.asyncio
    async def test_complete_completed_topic(self, connected_service):
        """Completed print goes to /print/completed."""
        await connected_service.on_print_complete(
            1, "My Printer", "ABC123", "benchy.3mf", "benchy", "completed"
        )
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/printers/ABC123/print/completed"

    @pytest.mark.asyncio
    async def test_complete_failed_topic(self, connected_service):
        """Failed print goes to /print/failed."""
        await connected_service.on_print_complete(
            1, "My Printer", "ABC123", "benchy.3mf", "benchy", "failed"
        )
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/printers/ABC123/print/failed"

    @pytest.mark.asyncio
    async def test_complete_payload(self, connected_service):
        """Print complete payload includes filename and subtask_name."""
        await connected_service.on_print_complete(
            1, "My Printer", "ABC123", "benchy.3mf", "benchy", "completed"
        )
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["filename"] == "benchy.3mf"
        assert payload["subtask_name"] == "benchy"
        assert payload["status"] == "completed"


# =========================================================================
# TestAmsAndErrors
# =========================================================================


class TestAmsAndErrors:
    """Tests for on_ams_change() and on_printer_error()."""

    @pytest.mark.asyncio
    async def test_ams_topic(self, connected_service):
        """AMS change publishes to correct topic."""
        await connected_service.on_ams_change(1, "My Printer", "ABC123", [{"slot": 1}])
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/printers/ABC123/ams/changed"

    @pytest.mark.asyncio
    async def test_ams_payload(self, connected_service):
        """AMS change payload includes ams_units."""
        ams_data = [{"slot": 1, "filament": "PLA"}]
        await connected_service.on_ams_change(1, "My Printer", "ABC123", ams_data)
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["ams_units"] == ams_data

    @pytest.mark.asyncio
    async def test_error_topic(self, connected_service):
        """Printer error publishes to correct topic."""
        await connected_service.on_printer_error(1, "My Printer", "ABC123", [{"code": "0500"}])
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/printers/ABC123/error"

    @pytest.mark.asyncio
    async def test_error_payload(self, connected_service):
        """Error payload includes errors list."""
        errors = [{"code": "0500", "msg": "nozzle clog"}]
        await connected_service.on_printer_error(1, "My Printer", "ABC123", errors)
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["errors"] == errors


# =========================================================================
# TestQueueEvents
# =========================================================================


class TestQueueEvents:
    """Tests for queue event methods."""

    @pytest.mark.asyncio
    async def test_job_added_topic(self, connected_service):
        await connected_service.on_queue_job_added(1, "benchy.3mf", 1, "My Printer")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/queue/job_added"

    @pytest.mark.asyncio
    async def test_job_added_payload(self, connected_service):
        await connected_service.on_queue_job_added(1, "benchy.3mf", 1, "My Printer")
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["job_id"] == 1
        assert payload["filename"] == "benchy.3mf"

    @pytest.mark.asyncio
    async def test_job_started_topic(self, connected_service):
        await connected_service.on_queue_job_started(1, "benchy.3mf", 1, "My Printer", "ABC123")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/queue/job_started"

    @pytest.mark.asyncio
    async def test_job_completed_topic(self, connected_service):
        await connected_service.on_queue_job_completed(1, "benchy.3mf", 1, "My Printer", "completed")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/queue/job_completed"

    @pytest.mark.asyncio
    async def test_job_failed_topic(self, connected_service):
        await connected_service.on_queue_job_completed(1, "benchy.3mf", 1, "My Printer", "failed")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/queue/job_failed"

    @pytest.mark.asyncio
    async def test_job_completed_payload(self, connected_service):
        await connected_service.on_queue_job_completed(1, "benchy.3mf", 1, "My Printer", "completed")
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["job_id"] == 1
        assert payload["status"] == "completed"


# =========================================================================
# TestMaintenanceEvents
# =========================================================================


class TestMaintenanceEvents:
    """Tests for maintenance event methods."""

    @pytest.mark.asyncio
    async def test_alert_topic(self, connected_service):
        await connected_service.on_maintenance_alert(1, "My Printer", "nozzle_clean", 500.0, 400.0)
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/maintenance/alert"

    @pytest.mark.asyncio
    async def test_alert_payload(self, connected_service):
        await connected_service.on_maintenance_alert(1, "My Printer", "nozzle_clean", 500.0, 400.0)
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["maintenance_type"] == "nozzle_clean"
        assert payload["current_value"] == 500.0
        assert payload["threshold"] == 400.0

    @pytest.mark.asyncio
    async def test_acknowledged_topic(self, connected_service):
        await connected_service.on_maintenance_acknowledged(1, "My Printer", "nozzle_clean")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/maintenance/acknowledged"

    @pytest.mark.asyncio
    async def test_reset_topic(self, connected_service):
        await connected_service.on_maintenance_reset(1, "My Printer", "nozzle_clean")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/maintenance/reset"


# =========================================================================
# TestArchiveEvents
# =========================================================================


class TestArchiveEvents:
    """Tests for archive event methods."""

    @pytest.mark.asyncio
    async def test_created_topic(self, connected_service):
        await connected_service.on_archive_created(1, "benchy", "My Printer", "completed")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/archive/created"

    @pytest.mark.asyncio
    async def test_created_payload(self, connected_service):
        await connected_service.on_archive_created(1, "benchy", "My Printer", "completed")
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["archive_id"] == 1
        assert payload["print_name"] == "benchy"
        assert payload["status"] == "completed"

    @pytest.mark.asyncio
    async def test_updated_topic(self, connected_service):
        await connected_service.on_archive_updated(1, "benchy", "completed")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/archive/updated"

    @pytest.mark.asyncio
    async def test_updated_payload(self, connected_service):
        await connected_service.on_archive_updated(1, "benchy", "completed")
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["archive_id"] == 1
        assert payload["print_name"] == "benchy"


# =========================================================================
# TestFilamentAndSmartPlugEvents
# =========================================================================


class TestFilamentAndSmartPlugEvents:
    """Tests for filament and smart plug event methods."""

    @pytest.mark.asyncio
    async def test_filament_low_topic(self, connected_service):
        await connected_service.on_filament_low(1, "PLA Black", 50.0, 10.0)
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/filament/low"

    @pytest.mark.asyncio
    async def test_filament_low_payload(self, connected_service):
        await connected_service.on_filament_low(1, "PLA Black", 50.0, 10.0)
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["spool_id"] == 1
        assert payload["remaining_weight"] == 50.0
        assert payload["remaining_percent"] == 10.0

    @pytest.mark.asyncio
    async def test_smart_plug_on_topic(self, connected_service):
        await connected_service.on_smart_plug_state(1, "Printer Plug", "on", 1, "My Printer")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/smart_plugs/on"

    @pytest.mark.asyncio
    async def test_smart_plug_off_topic(self, connected_service):
        await connected_service.on_smart_plug_state(1, "Printer Plug", "off", 1, "My Printer")
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/smart_plugs/off"

    @pytest.mark.asyncio
    async def test_smart_plug_energy_topic(self, connected_service):
        await connected_service.on_smart_plug_energy(1, "Printer Plug", 150.0, 2.5, 100.0)
        args, _ = connected_service.client.publish.call_args
        assert args[0] == "bambuddy/smart_plugs/energy"

    @pytest.mark.asyncio
    async def test_smart_plug_energy_payload(self, connected_service):
        await connected_service.on_smart_plug_energy(1, "Printer Plug", 150.0, 2.5, 100.0)
        args, _ = connected_service.client.publish.call_args
        payload = json.loads(args[1])
        assert payload["power_watts"] == 150.0
        assert payload["energy_today_kwh"] == 2.5
        assert payload["energy_total_kwh"] == 100.0
