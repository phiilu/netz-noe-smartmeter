"""Tests for the button platform."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

from homeassistant.core import HomeAssistant
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er

from custom_components.netz_noe_smartmeter.button import NetzNoeRefreshButton
from custom_components.netz_noe_smartmeter.const import DOMAIN
from custom_components.netz_noe_smartmeter.coordinator import NetzNoeCoordinator

from .conftest import MOCK_METER_ID
from .simulation import Simulation


def _make_button(hass: HomeAssistant) -> tuple[NetzNoeRefreshButton, MagicMock]:
    """Create a refresh button with a mocked coordinator."""
    coordinator = MagicMock(spec=NetzNoeCoordinator)
    coordinator.async_request_refresh = AsyncMock()
    button = NetzNoeRefreshButton(coordinator, MOCK_METER_ID)
    return button, coordinator


async def test_button_press_triggers_refresh(hass: HomeAssistant) -> None:
    """Test pressing the button triggers a coordinator refresh."""
    button, coordinator = _make_button(hass)

    await button.async_press()

    coordinator.async_request_refresh.assert_awaited_once()


def test_button_unique_id(hass: HomeAssistant) -> None:
    """Test button has correct unique_id."""
    button, _ = _make_button(hass)

    assert button.unique_id == f"{MOCK_METER_ID}_refresh"


def test_button_translation_key(hass: HomeAssistant) -> None:
    """Test button uses correct translation key."""
    button, _ = _make_button(hass)

    assert button.translation_key == "refresh"


async def test_button_is_on_the_smart_meter_device(hass: HomeAssistant, sim: Simulation) -> None:
    """Test the button is on the smart meter's device."""
    await sim.start("2026-11-11 10:00")

    entity_id = er.async_get(hass).async_get_entity_id("button", DOMAIN, f"{MOCK_METER_ID}_refresh")
    assert entity_id is not None
    entity = er.async_get(hass).async_get(entity_id)
    assert entity is not None
    assert entity.device_id is not None
    device = dr.async_get(hass).async_get(entity.device_id)
    assert device is not None
    assert (DOMAIN, MOCK_METER_ID) in device.identifiers
