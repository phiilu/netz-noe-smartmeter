"""Tests for integration setup, unload, and service registration."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Generator
from datetime import UTC, datetime
from typing import cast
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from freezegun.api import FrozenDateTimeFactory
from homeassistant.components.recorder.models import StatisticData, StatisticMeanType, StatisticMetaData
from homeassistant.components.recorder.statistics import async_add_external_statistics
from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import (
    Event,
    EventStateChangedData,
    HomeAssistant,
    State,
    callback,
)
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.event import async_track_state_change_event

from custom_components.netz_noe_smartmeter.api import NetzNoeApiError, NetzNoeAuthError
from custom_components.netz_noe_smartmeter.connector import IssuerFetchingConnector
from custom_components.netz_noe_smartmeter.const import CONF_STATISTIC_ID, DOMAIN, LEGACY_STATISTIC_ID
from custom_components.netz_noe_smartmeter.sensor import ENERGY_COMMUNITY_SENSORS
from custom_components.netz_noe_smartmeter.statistics import statistic_id_for

from .common import MockConfigEntry, async_wait_recording_done, mock_restore_cache_with_extra_data
from .conftest import (
    MOCK_CONFIG_DATA,
    MOCK_EEG_RESPONSES,
    MOCK_METER_ID,
)

PATCH_API_CLS = "custom_components.netz_noe_smartmeter.NetzNoeApi"
PATCH_SESSION_CLS = "custom_components.netz_noe_smartmeter.aiohttp.ClientSession"
PATCH_COOKIE_JAR = "custom_components.netz_noe_smartmeter.aiohttp.CookieJar"
PATCH_BACKFILL = "custom_components.netz_noe_smartmeter.services.async_backfill_statistics"
PATCH_EC_BACKFILL = "custom_components.netz_noe_smartmeter.services.async_backfill_energy_community_statistics"


def _mock_entry(meter_id: str = MOCK_METER_ID) -> MockConfigEntry:
    """Return a MockConfigEntry for the integration."""
    data = {**MOCK_CONFIG_DATA, "meter_id": meter_id}
    return MockConfigEntry(
        domain=DOMAIN,
        title="Smart Meter",
        data=data,
        unique_id=meter_id,
    )


@pytest.fixture
def _patch_aiohttp() -> Generator[AsyncMock]:
    """Patch aiohttp session creation used in async_setup_entry."""
    mock_session = AsyncMock()
    mock_session.close = AsyncMock()
    with (
        patch(PATCH_COOKIE_JAR),
        patch(PATCH_SESSION_CLS, return_value=mock_session) as mock_cls,
    ):
        mock_cls.return_value = mock_session
        yield mock_session


@pytest.fixture
def _patch_api() -> Generator[MagicMock]:
    """Patch the NetzNoeApi to avoid real network calls."""
    with patch(PATCH_API_CLS) as mock_cls:
        api = mock_cls.return_value
        api.get_day = AsyncMock(return_value={"meteredValues": [0.1], "peakDemandTimes": ["2025-01-15T00:15:00"]})
        api.get_week = AsyncMock(return_value={"meteredValues": [1.0]})
        api.get_year = AsyncMock(return_value={"values": [10.0] + [None] * 11})
        api.get_raw = AsyncMock(return_value=[])
        yield api


# -- async_setup: service registration --


async def test_async_setup_registers_service(hass: HomeAssistant) -> None:
    """Test that async_setup registers the backfill_statistics service."""
    from custom_components.netz_noe_smartmeter import async_setup

    result = await async_setup(hass, {})

    assert result is True
    assert hass.services.has_service(DOMAIN, "backfill_statistics")


# -- async_setup_entry / async_unload_entry --


async def test_full_refresh_runs_in_the_background(
    hass: HomeAssistant, _patch_aiohttp: AsyncMock, _patch_api: MagicMock
) -> None:
    """Test a slow full refresh after setup does not hold up Home Assistant's start, and an unload ends it."""
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def _slow(*_args: object, **_kwargs: object) -> None:
        started.set()
        try:
            _ = await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    _patch_api.get_raw = AsyncMock(side_effect=_slow)
    entry = _mock_entry()
    entry.add_to_hass(hass)

    async with asyncio.timeout(10):
        assert await hass.config_entries.async_setup(entry.entry_id)
        _ = await started.wait()
        await hass.async_block_till_done()
        assert not cancelled.is_set()

        assert await hass.config_entries.async_unload(entry.entry_id)
        _ = await cancelled.wait()


async def test_setup_and_unload_entry(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test setting up and unloading a config entry."""
    entry = _mock_entry()
    entry.add_to_hass(hass)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    assert entry.state is ConfigEntryState.LOADED
    assert entry.runtime_data is not None
    session_kwargs = cast(MagicMock, aiohttp.ClientSession).call_args.kwargs
    assert isinstance(session_kwargs["connector"], IssuerFetchingConnector)

    # Energy sensors must not trip HA's device class / state class validation
    entity_id = er.async_get(hass).async_get_entity_id("sensor", DOMAIN, f"{MOCK_METER_ID}_daily_consumption")
    assert entity_id is not None
    state = hass.states.get(entity_id)
    assert state is not None
    assert state.attributes["state_class"] == "total"
    assert "last_reset" in state.attributes
    assert "impossible considering device class" not in caplog.text

    # Unload
    await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    assert entry.state is ConfigEntryState.NOT_LOADED
    # Session should be closed
    _patch_aiohttp.close.assert_awaited_once()


def _energy_community_entity_ids(hass: HomeAssistant) -> dict[str, str | None]:
    """Return the entity id of each energy community sensor, None if it is not registered."""
    registry = er.async_get(hass)
    return {
        description.key: registry.async_get_entity_id("sensor", DOMAIN, f"{MOCK_METER_ID}_{description.key}")
        for description in ENERGY_COMMUNITY_SENSORS
    }


def _return_energy_community_split(api: MagicMock) -> None:
    """Make the mocked API answer like the portal does for an energy community member."""
    for method, response in MOCK_EEG_RESPONSES.items():
        setattr(api, method, AsyncMock(return_value=response))


async def test_setup_without_energy_community_adds_no_community_sensors(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: MagicMock,
) -> None:
    """Test meters outside an energy community get no extra sensors."""
    entry = _mock_entry()
    entry.add_to_hass(hass)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    assert entry.state is ConfigEntryState.LOADED
    assert all(entity_id is None for entity_id in _energy_community_entity_ids(hass).values())


async def test_setup_with_energy_community_adds_community_sensors(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: MagicMock,
) -> None:
    """Test energy community members get the community share, with the remaining grid consumption disabled."""
    _return_energy_community_split(_patch_api)
    entry = _mock_entry()
    entry.add_to_hass(hass)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    registry = er.async_get(hass)
    entity_ids = _energy_community_entity_ids(hass)
    enabled = set()
    for key, entity_id in entity_ids.items():
        assert entity_id is not None, key
        registry_entry = registry.async_get(entity_id)
        assert registry_entry is not None
        if registry_entry.disabled_by is None:
            enabled.add(key)
    assert enabled == {"daily_self_coverage", "weekly_self_coverage", "monthly_self_coverage", "yearly_self_coverage"}

    daily_id = entity_ids["daily_self_coverage"]
    assert daily_id is not None
    state = hass.states.get(daily_id)
    assert state is not None
    assert float(state.state) == pytest.approx(9.673)


async def test_community_sensors_added_when_split_appears(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: MagicMock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test the community sensors appear on the first poll with a split, without a reload."""
    entry = _mock_entry()
    entry.add_to_hass(hass)
    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert _energy_community_entity_ids(hass)["daily_self_coverage"] is None

    _return_energy_community_split(_patch_api)
    with patch("custom_components.netz_noe_smartmeter.coordinator.async_import_raw_statistics"):
        await entry.runtime_data.async_refresh()
        await hass.async_block_till_done(wait_background_tasks=True)
        await entry.runtime_data.async_refresh()
        await hass.async_block_till_done(wait_background_tasks=True)

    assert all(entity_id is not None for entity_id in _energy_community_entity_ids(hass).values())
    assert "already exists" not in caplog.text

    assert await hass.config_entries.async_unload(entry.entry_id)
    assert entry.state is ConfigEntryState.NOT_LOADED


async def test_setup_entry_auth_failure(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test that setup fails when the portal rejects the credentials."""
    _patch_api.get_day = AsyncMock(side_effect=NetzNoeAuthError("bad creds"))

    entry = _mock_entry()
    entry.add_to_hass(hass)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    assert entry.state is ConfigEntryState.SETUP_ERROR


async def test_setup_entry_api_partial_failure(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test that setup succeeds even when individual API calls fail.

    The first refresh only logs warnings, so the entry loads; the full refresh
    right after it fails and is retried.
    """
    _patch_api.get_day = AsyncMock(side_effect=NetzNoeApiError("timeout"))
    _patch_api.get_week = AsyncMock(side_effect=NetzNoeApiError("timeout"))
    _patch_api.get_year = AsyncMock(side_effect=NetzNoeApiError("timeout"))
    _patch_api.get_raw = AsyncMock(side_effect=NetzNoeApiError("timeout"))

    entry = _mock_entry()
    entry.add_to_hass(hass)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    # Individual API failures are non-fatal; entry still loads with empty data
    assert entry.state is ConfigEntryState.LOADED


_PEAK_RAW = [{"MeasuredValue": 0.9, "Endtime": "2026-11-07T12:15:00-08:00"}]


@pytest.mark.parametrize(
    ("raw", "expected_peaks", "expected_times"),
    [
        pytest.param(
            AsyncMock(return_value=_PEAK_RAW),
            ["2.832", "3.6"],
            ["2026-11-02T21:45:00+00:00", "2026-11-07T20:00:00+00:00"],
            id="full_refresh_replaces_restored",
        ),
        pytest.param(
            AsyncMock(side_effect=NetzNoeApiError("timeout")),
            ["2.832"],
            ["2026-11-02T21:45:00+00:00"],
            id="failed_raw_request_keeps_restored",
        ),
    ],
)
async def test_peak_sensors_restore_until_full_refresh(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    _patch_aiohttp: AsyncMock,
    _patch_api: MagicMock,
    raw: AsyncMock,
    expected_peaks: list[str],
    expected_times: list[str],
) -> None:
    """Test the peak sensors show their last value after a restart instead of unknown.

    The first refresh skips raw data, so without the restored value the sensors
    would go unknown and back, and a numeric state trigger would fire again.
    The full refresh replaces it, unless its raw request fails.
    """
    freezer.move_to("2026-11-10 12:00:00-08:00")  # test timezone is US/Pacific
    _patch_api.get_raw = raw
    entry = _mock_entry()
    entry.add_to_hass(hass)
    registry = er.async_get(hass)
    peak_id = registry.async_get_or_create(
        "sensor", DOMAIN, f"{MOCK_METER_ID}_monthly_peak_demand", suggested_object_id="peak", config_entry=entry
    ).entity_id
    time_id = registry.async_get_or_create(
        "sensor",
        DOMAIN,
        f"{MOCK_METER_ID}_monthly_peak_demand_time",
        suggested_object_id="peak_time",
        config_entry=entry,
    ).entity_id
    stored_peak = {"demand": 2.832, "start": "2026-11-02T21:45:00+00:00"}
    mock_restore_cache_with_extra_data(
        hass,
        [
            (
                State(peak_id, "2.832"),
                {"native_value": 2.832, "native_unit_of_measurement": "kW", "peak": stored_peak},
            ),
            (
                State(time_id, "2026-11-02T21:45:00+00:00"),
                {
                    "native_value": {"__type": "<class 'datetime.datetime'>", "isoformat": "2026-11-02T21:45:00+00:00"},
                    "native_unit_of_measurement": None,
                    "peak": stored_peak,
                },
            ),
        ],
    )
    written: dict[str, list[str]] = {peak_id: [], time_id: []}

    @callback
    def _record(event: Event[EventStateChangedData]) -> None:
        if (new_state := event.data["new_state"]) is not None:
            written[new_state.entity_id].append(new_state.state)

    _ = async_track_state_change_event(hass, [peak_id, time_id], _record)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    assert written[peak_id] == expected_peaks
    assert written[time_id] == expected_times


# -- backfill_statistics service --


async def test_backfill_service_no_entries(hass: HomeAssistant) -> None:
    """Test backfill service raises when no integration is configured."""
    from custom_components.netz_noe_smartmeter import async_setup

    await async_setup(hass, {})

    with pytest.raises(ServiceValidationError, match="No loaded Netz NÖ"):
        await hass.services.async_call(
            DOMAIN,
            "backfill_statistics",
            {},
            blocking=True,
            return_response=True,
        )


async def test_backfill_service_success(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test backfill service calls async_backfill_statistics successfully."""
    entry = _mock_entry()
    entry.add_to_hass(hass)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    with (
        patch(PATCH_BACKFILL, new_callable=AsyncMock) as mock_backfill,
        patch(PATCH_EC_BACKFILL, new_callable=AsyncMock) as mock_ec_backfill,
    ):
        mock_backfill.return_value = {"imported_count": 42}

        result = await hass.services.async_call(
            DOMAIN,
            "backfill_statistics",
            {"start_year": 2023},
            blocking=True,
            return_response=True,
        )

    assert result == {"imported_count": 42}
    mock_backfill.assert_awaited_once()
    mock_ec_backfill.assert_not_awaited()
    # Verify start_year was passed through
    call_kwargs = mock_backfill.call_args
    assert call_kwargs[1]["start_year"] == 2023


async def test_backfill_service_energy_community(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test energy_community backfills the energy community statistics instead of the consumption."""
    entry = _mock_entry()
    entry.add_to_hass(hass)
    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)
    ec_result = {"total_entries": 48, "days_fetched": 2, "self_coverage_kwh": 1.5, "grid_leftover_kwh": 3.0}

    with (
        patch(PATCH_BACKFILL, new_callable=AsyncMock) as mock_backfill,
        patch(PATCH_EC_BACKFILL, new_callable=AsyncMock, return_value=ec_result) as mock_ec_backfill,
    ):
        result = await hass.services.async_call(
            DOMAIN,
            "backfill_statistics",
            {"start_year": 2025, "energy_community": True},
            blocking=True,
            return_response=True,
        )

    assert result == ec_result
    mock_backfill.assert_not_awaited()
    assert mock_ec_backfill.call_args.kwargs["start_year"] == 2025
    coordinator = entry.runtime_data
    assert coordinator.backfill_progress.state == "completed"
    assert coordinator.backfill_progress.result_summary == "48 entries, 1.5 kWh energy community share"


async def test_backfill_service_energy_community_error(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test an energy community backfill error fails the service."""
    entry = _mock_entry()
    entry.add_to_hass(hass)
    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    with (
        patch(PATCH_EC_BACKFILL, new_callable=AsyncMock, return_value={"error": "No energy community data found"}),
        pytest.raises(HomeAssistantError, match="No energy community data found"),
    ):
        await hass.services.async_call(
            DOMAIN, "backfill_statistics", {"energy_community": True}, blocking=True, return_response=True
        )

    assert entry.runtime_data.backfill_progress.state == "failed"


async def test_backfill_service_progress_callback_updates_coordinator_status(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test backfill progress callback updates coordinator backfill state."""
    entry = _mock_entry()
    entry.add_to_hass(hass)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    async def _backfill_with_progress(*args: object, **kwargs: object) -> dict[str, float | int]:
        progress_callback = cast(Callable[[str, int, int, int, str], None], kwargs["progress_callback"])
        progress_callback("running", 2, 4, 123, "2024-01-01 to 2024-01-31")
        return {"total_entries": 12, "total_kwh": 3.5}

    with patch(PATCH_BACKFILL, new_callable=AsyncMock) as mock_backfill:
        mock_backfill.side_effect = _backfill_with_progress

        result = await hass.services.async_call(
            DOMAIN,
            "backfill_statistics",
            {},
            blocking=True,
            return_response=True,
        )

    assert result == {"total_entries": 12, "total_kwh": 3.5}

    coordinator = entry.runtime_data
    assert coordinator.backfill_progress.state == "completed"
    assert coordinator.backfill_progress.current_chunk == 2
    assert coordinator.backfill_progress.total_chunks == 4
    assert coordinator.backfill_progress.records_processed == 123
    assert coordinator.backfill_progress.current_date_range == "2024-01-01 to 2024-01-31"
    assert coordinator.backfill_progress.result_summary == "12 entries, 3.5 kWh"


async def test_backfill_service_multiple_entries_require_config_entry_id(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test service requires config_entry_id when multiple entries are loaded."""
    entry1 = _mock_entry(MOCK_METER_ID)
    entry2 = _mock_entry("AT0020000000000000001000000000002")
    entry1.add_to_hass(hass)
    entry2.add_to_hass(hass)

    await hass.config_entries.async_setup(entry1.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    with patch(PATCH_BACKFILL, new_callable=AsyncMock) as mock_backfill:
        mock_backfill.return_value = {"imported_count": 1}

        with pytest.raises(ServiceValidationError, match="Multiple meters loaded"):
            await hass.services.async_call(
                DOMAIN,
                "backfill_statistics",
                {},
                blocking=True,
                return_response=True,
            )

        result = await hass.services.async_call(
            DOMAIN,
            "backfill_statistics",
            {"config_entry_id": entry2.entry_id},
            blocking=True,
            return_response=True,
        )

    assert result == {"imported_count": 1}
    mock_backfill.assert_awaited_once()
    assert mock_backfill.call_args.args[2] == "AT0020000000000000001000000000002"


async def test_backfill_service_invalid_config_entry_id(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test service raises when config_entry_id does not match loaded entries."""
    entry = _mock_entry()
    entry.add_to_hass(hass)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    with pytest.raises(ServiceValidationError, match="config_entry_id is not loaded"):
        await hass.services.async_call(
            DOMAIN,
            "backfill_statistics",
            {"config_entry_id": "not-a-real-entry"},
            blocking=True,
            return_response=True,
        )


@pytest.mark.parametrize(
    ("return_value", "side_effect"),
    [
        ({"error": "Something went wrong"}, None),
        (None, NetzNoeAuthError("Something went wrong")),
    ],
    ids=["error_result", "api_error"],
)
async def test_backfill_service_error(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
    return_value: dict[str, str] | None,
    side_effect: Exception | None,
) -> None:
    """Test a backfill error result or API error fails the service with the error message."""
    entry = _mock_entry()
    entry.add_to_hass(hass)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    with (
        patch(PATCH_BACKFILL, new_callable=AsyncMock, return_value=return_value, side_effect=side_effect),
        pytest.raises(HomeAssistantError, match="Something went wrong"),
    ):
        await hass.services.async_call(
            DOMAIN,
            "backfill_statistics",
            {},
            blocking=True,
            return_response=True,
        )

    coordinator = entry.runtime_data
    assert coordinator.backfill_progress.state == "failed"
    assert coordinator.backfill_progress.result_summary == "Something went wrong"


async def test_backfill_service_unexpected_exception_sets_summary(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test unexpected backfill exceptions update diagnostics summary."""
    entry = _mock_entry()
    entry.add_to_hass(hass)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)

    with (
        patch(PATCH_BACKFILL, new_callable=AsyncMock, side_effect=RuntimeError("boom")),
        pytest.raises(RuntimeError, match="boom"),
    ):
        await hass.services.async_call(
            DOMAIN,
            "backfill_statistics",
            {},
            blocking=True,
            return_response=True,
        )

    coordinator = entry.runtime_data
    assert coordinator.backfill_progress.state == "failed"
    assert coordinator.backfill_progress.result_summary == "Unexpected error during backfill"


# -- statistic name --

PATCH_ADD_STATS = "custom_components.netz_noe_smartmeter.statistics.async_add_external_statistics"


async def test_entry_title_applied_on_setup_and_rename(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test the statistics take the entry title on setup and again when the entry is renamed."""
    entry = _mock_entry()
    entry.add_to_hass(hass)

    with patch(PATCH_ADD_STATS) as mock_add:
        await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done(wait_background_tasks=True)
        assert [c.args[1]["name"] for c in mock_add.call_args_list] == ["Smart Meter", "Smart Meter Leistung"]
        assert all(c.args[2] == [] for c in mock_add.call_args_list)
        mock_add.reset_mock()

        _ = hass.config_entries.async_update_entry(entry, title="Einspeisung")
        await hass.async_block_till_done(wait_background_tasks=True)

    assert [(c.args[1]["statistic_id"], c.args[1]["name"]) for c in mock_add.call_args_list] == [
        (statistic_id_for(MOCK_METER_ID), "Einspeisung"),
        (f"{statistic_id_for(MOCK_METER_ID)}_demand", "Einspeisung Leistung"),
    ]


# -- config entry migration --


async def _add_legacy_statistics(hass: HomeAssistant) -> None:
    """Write one hourly row to the statistic all meters shared before 0.2.0."""
    metadata = StatisticMetaData(
        source=DOMAIN,
        statistic_id=LEGACY_STATISTIC_ID,
        name="Smart Meter",
        unit_of_measurement="kWh",
        has_mean=False,
        has_sum=True,
        mean_type=StatisticMeanType.NONE,
        unit_class="energy",
    )
    start = datetime(2025, 1, 15, 10, tzinfo=UTC)
    async_add_external_statistics(hass, metadata, [StatisticData(start=start, state=1.5, sum=1.5)])
    await async_wait_recording_done(hass)


async def _setup_1_1_entry(hass: HomeAssistant, entry: MockConfigEntry) -> str:
    """Set up a minor version 1 entry and return the statistic ID it was migrated to."""
    entry.add_to_hass(hass)
    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert entry.state is ConfigEntryState.LOADED
    assert entry.minor_version == 2
    return entry.data[CONF_STATISTIC_ID]


async def test_migrate_entry_keeps_legacy_statistic(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test a meter set up before 0.2.0 keeps the shared statistic and its history."""
    await _add_legacy_statistics(hass)

    assert await _setup_1_1_entry(hass, _mock_entry()) == LEGACY_STATISTIC_ID


async def test_migrate_entry_without_legacy_statistic(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
) -> None:
    """Test a meter without legacy history gets its own statistic."""
    assert await _setup_1_1_entry(hass, _mock_entry()) == statistic_id_for(MOCK_METER_ID)


async def test_migrate_entry_second_meter_gets_own_statistic(
    hass: HomeAssistant,
    _patch_aiohttp: AsyncMock,
    _patch_api: AsyncMock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Test only one meter can keep the shared statistic."""
    caplog.set_level(logging.INFO)
    await _add_legacy_statistics(hass)
    other = "AT0020000000000000001000000000002"

    assert await _setup_1_1_entry(hass, _mock_entry()) == LEGACY_STATISTIC_ID
    assert await _setup_1_1_entry(hass, _mock_entry(other)) == statistic_id_for(other)
    logged = " ".join(r.getMessage() for r in caplog.records if r.name.startswith("custom_components."))
    assert other.lower() not in logged.lower()
