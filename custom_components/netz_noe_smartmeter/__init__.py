"""The Netz NÖ Smart Meter integration."""

from __future__ import annotations

import logging
from typing import cast

import aiohttp
from homeassistant.const import CONF_PASSWORD, CONF_USERNAME, Platform
from homeassistant.core import HomeAssistant
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.typing import ConfigType

from .api import NetzNoeApi
from .connector import async_create_connector
from .const import CONF_METER_ID, CONF_STATISTIC_ID, DOMAIN, LEGACY_STATISTIC_ID, NetzNoeConfigData
from .coordinator import NetzNoeConfigEntry, NetzNoeCoordinator
from .services import async_setup_services
from .statistics import async_apply_statistic_names, async_statistic_has_data, statistic_id_for

_LOGGER = logging.getLogger(__name__)

PLATFORMS = [Platform.BUTTON, Platform.SENSOR]
CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]

# 5-minute timeout for API requests (the Netz NÖ API can be slow)
API_REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=300)


async def async_setup(hass: HomeAssistant, _config: ConfigType) -> bool:
    """Set up the Netz NÖ Smart Meter domain (register its actions)."""
    async_setup_services(hass)
    return True


async def async_migrate_entry(hass: HomeAssistant, entry: NetzNoeConfigEntry) -> bool:
    """Migrate an entry step by step to the config flow's current minor version."""
    if entry.minor_version < 2:
        # 1.2 stores the statistic ID. The first meter to migrate keeps the statistic all
        # meters shared before 0.2.0, so its history and Energy Dashboard selection survive.
        # No await between the claim check and the update, so two entries migrating at
        # the same time cannot both claim it.
        meter_id = cast(NetzNoeConfigData, cast(object, entry.data))[CONF_METER_ID]
        legacy_has_data = await async_statistic_has_data(hass, LEGACY_STATISTIC_ID)
        statistic_id = (
            LEGACY_STATISTIC_ID if legacy_has_data and not _legacy_claimed(hass) else statistic_id_for(meter_id)
        )
        _LOGGER.info("%s keeps the legacy statistic: %s", entry.title, statistic_id == LEGACY_STATISTIC_ID)
        _ = hass.config_entries.async_update_entry(
            entry, data={**entry.data, CONF_STATISTIC_ID: statistic_id}, minor_version=2
        )
    return True


def _legacy_claimed(hass: HomeAssistant) -> bool:
    """Return whether an entry already uses the statistic all meters shared before 0.2.0."""
    return any(
        cast(NetzNoeConfigData, cast(object, e.data)).get(CONF_STATISTIC_ID) == LEGACY_STATISTIC_ID
        for e in hass.config_entries.async_entries(DOMAIN)
    )


async def async_setup_entry(hass: HomeAssistant, entry: NetzNoeConfigEntry) -> bool:
    """Set up Netz NÖ Smart Meter from a config entry."""
    # Create a persistent cookie jar + session for this entry
    jar = aiohttp.CookieJar(unsafe=True)
    connector = await async_create_connector(hass)
    session = aiohttp.ClientSession(connector=connector, cookie_jar=jar, timeout=API_REQUEST_TIMEOUT)
    config_data = cast(NetzNoeConfigData, cast(object, entry.data))
    api = NetzNoeApi(session, config_data[CONF_USERNAME], config_data[CONF_PASSWORD])

    coordinator = NetzNoeCoordinator(hass, entry, api, session)

    try:
        await coordinator.async_config_entry_first_refresh()
    except Exception:
        await session.close()
        raise

    # Store coordinator as runtime_data
    entry.runtime_data = coordinator

    await async_apply_statistic_names(hass, coordinator.meter_id)
    entry.async_on_unload(entry.add_update_listener(_async_entry_updated))

    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    # Full refresh (including raw data + statistics) now that setup is done. In the background, because
    # it can take minutes after an outage: Home Assistant's start doesn't wait for it, an unload cancels it.
    _ = entry.async_create_background_task(hass, coordinator.async_refresh(), f"{DOMAIN} full refresh")

    return True


async def _async_entry_updated(hass: HomeAssistant, entry: NetzNoeConfigEntry) -> None:
    """Apply a new entry title to the statistics."""
    await async_apply_statistic_names(hass, entry.runtime_data.meter_id)


async def async_unload_entry(hass: HomeAssistant, entry: NetzNoeConfigEntry) -> bool:
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)

    if unload_ok:
        coordinator: NetzNoeCoordinator = entry.runtime_data
        await coordinator.session.close()

    return unload_ok
