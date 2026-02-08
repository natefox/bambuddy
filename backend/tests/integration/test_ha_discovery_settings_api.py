"""Integration tests for HA MQTT Discovery settings API.

Tests the /api/v1/settings/ endpoints for the new
mqtt_ha_discovery_enabled and mqtt_ha_discovery_prefix fields.
"""

import pytest
from httpx import AsyncClient


class TestHADiscoverySettingsAPI:
    """Integration tests for HA Discovery settings in /api/v1/settings/."""

    @pytest.mark.asyncio
    @pytest.mark.integration
    async def test_ha_discovery_default_values(self, async_client: AsyncClient):
        """GET /settings/ returns mqtt_ha_discovery_enabled=False and prefix='homeassistant'."""
        response = await async_client.get("/api/v1/settings/")
        assert response.status_code == 200
        result = response.json()
        assert result["mqtt_ha_discovery_enabled"] is False
        assert result["mqtt_ha_discovery_prefix"] == "homeassistant"

    @pytest.mark.asyncio
    @pytest.mark.integration
    async def test_update_ha_discovery_enabled(self, async_client: AsyncClient):
        """PUT sets mqtt_ha_discovery_enabled to True, response confirms."""
        response = await async_client.put(
            "/api/v1/settings/",
            json={"mqtt_ha_discovery_enabled": True},
        )
        assert response.status_code == 200
        assert response.json()["mqtt_ha_discovery_enabled"] is True

    @pytest.mark.asyncio
    @pytest.mark.integration
    async def test_update_ha_discovery_prefix(self, async_client: AsyncClient):
        """PUT sets custom prefix."""
        response = await async_client.put(
            "/api/v1/settings/",
            json={"mqtt_ha_discovery_prefix": "my_homeassistant"},
        )
        assert response.status_code == 200
        assert response.json()["mqtt_ha_discovery_prefix"] == "my_homeassistant"

    @pytest.mark.asyncio
    @pytest.mark.integration
    async def test_ha_discovery_settings_persist(self, async_client: AsyncClient):
        """PUT then GET confirms persistence."""
        await async_client.put(
            "/api/v1/settings/",
            json={
                "mqtt_ha_discovery_enabled": True,
                "mqtt_ha_discovery_prefix": "custom_ha",
            },
        )
        response = await async_client.get("/api/v1/settings/")
        assert response.status_code == 200
        result = response.json()
        assert result["mqtt_ha_discovery_enabled"] is True
        assert result["mqtt_ha_discovery_prefix"] == "custom_ha"

    @pytest.mark.asyncio
    @pytest.mark.integration
    async def test_ha_discovery_with_mqtt_settings(self, async_client: AsyncClient):
        """Both MQTT and HA discovery settings update in one request."""
        response = await async_client.put(
            "/api/v1/settings/",
            json={
                "mqtt_enabled": True,
                "mqtt_broker": "mqtt.local",
                "mqtt_ha_discovery_enabled": True,
                "mqtt_ha_discovery_prefix": "ha_test",
            },
        )
        assert response.status_code == 200
        result = response.json()
        assert result["mqtt_enabled"] is True
        assert result["mqtt_broker"] == "mqtt.local"
        assert result["mqtt_ha_discovery_enabled"] is True
        assert result["mqtt_ha_discovery_prefix"] == "ha_test"
