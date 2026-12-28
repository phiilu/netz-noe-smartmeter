"""Tests for statistics parsing and aggregation logic."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from contextlib import AbstractContextManager, nullcontext
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from functools import partial
from itertools import pairwise
from typing import cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from freezegun.api import FrozenDateTimeFactory
from homeassistant.components.recorder.models import StatisticData
from homeassistant.components.recorder.statistics import async_add_external_statistics, get_metadata
from homeassistant.core import HomeAssistant
from homeassistant.helpers.recorder import get_instance
from homeassistant.util import dt as dt_util

from custom_components.netz_noe_smartmeter.api import (
    DayResponse,
    EnergyCommunityValues,
    NetzNoeApiError,
    NetzNoeAuthError,
    NetzNoeLoginError,
    NetzNoeMaintenanceError,
    NetzNoeRateLimitError,
    RawRecord,
)
from custom_components.netz_noe_smartmeter.const import CONF_STATISTIC_ID, DOMAIN, LEGACY_STATISTIC_ID
from custom_components.netz_noe_smartmeter.statistics import (
    RECORDER_TIMEOUT_ERROR,
    BackfillResult,
    EnergyCommunityDay,
    _aggregate_to_hourly,
    _build_metadata,
    _detect_earliest_data,
    _energy_community_metadata,
    _get_last_sum_and_end,
    _parse_raw_to_intervals,
    async_apply_statistic_names,
    async_backfill_demand_statistics,
    async_backfill_energy_community_statistics,
    async_backfill_statistics,
    async_get_statistics_diagnostics,
    async_import_energy_community_statistics,
    async_import_raw_statistics,
    async_imported_until,
    async_statistic_has_data,
    energy_community_day,
    statistic_id_for,
)

from .common import (
    MockConfigEntry,
    async_wait_recording_done,
    run_while_statistics_are_written,
    statistics_during_period,
)
from .conftest import MOCK_METER_ID

STATISTIC_ID = statistic_id_for("meter1")

type Backfill = Callable[..., Awaitable[BackfillResult]]

# ---------------------------------------------------------------------------
# _build_metadata
# ---------------------------------------------------------------------------


def test_build_metadata(hass: HomeAssistant) -> None:
    """Test that metadata is built correctly."""
    meta = _build_metadata(hass, MOCK_METER_ID)
    assert meta["source"] == "netz_noe_smartmeter"
    assert meta["statistic_id"] == "netz_noe_smartmeter:at0020000000000000001000000654321"
    assert meta["name"] == f"Smart Meter {MOCK_METER_ID}"
    assert meta["has_sum"] is True
    assert meta["unit_of_measurement"] == "kWh"


def test_build_metadata_uses_entry_title(hass: HomeAssistant) -> None:
    """Test that the statistic is named after the (renamable) config entry title."""
    MockConfigEntry(domain=DOMAIN, unique_id=MOCK_METER_ID, title="Einspeisung").add_to_hass(hass)
    assert _build_metadata(hass, MOCK_METER_ID)["name"] == "Einspeisung"


def test_build_metadata_uses_stored_statistic_id(hass: HomeAssistant) -> None:
    """Test a meter set up before 0.2.0 keeps the statistic ID stored in its entry."""
    MockConfigEntry(domain=DOMAIN, unique_id=MOCK_METER_ID, data={CONF_STATISTIC_ID: LEGACY_STATISTIC_ID}).add_to_hass(
        hass
    )
    assert _build_metadata(hass, MOCK_METER_ID)["statistic_id"] == LEGACY_STATISTIC_ID


def test_statistic_id_unique_per_meter() -> None:
    """Test that each meter gets its own statistic ID (issue #4)."""
    assert statistic_id_for("AT0020000000000000001000000000001") != statistic_id_for(
        "AT0020000000000000001000000000002"
    )


# ---------------------------------------------------------------------------
# _parse_raw_to_intervals
# ---------------------------------------------------------------------------


def test_parse_raw_to_intervals_basic() -> None:
    """Test parsing raw records into 15-min intervals."""
    records: list[RawRecord] = [
        {"MeasuredValue": 0.5, "Endtime": "2025-01-15T10:15:00+01:00"},
        {"MeasuredValue": 0.3, "Endtime": "2025-01-15T10:30:00+01:00"},
    ]
    intervals = _parse_raw_to_intervals(records)

    assert len(intervals) == 2
    # Values are Decimal
    for val in intervals.values():
        assert isinstance(val, Decimal)


def test_parse_raw_skips_none_values() -> None:
    """Test that records with None values are skipped."""
    records: list[RawRecord] = [
        {"MeasuredValue": None, "Endtime": "2025-01-15T10:15:00+01:00"},
        {"MeasuredValue": 0.5, "Endtime": None},
        {"MeasuredValue": 0.3, "Endtime": "2025-01-15T10:30:00+01:00"},
    ]
    intervals = _parse_raw_to_intervals(records)
    assert len(intervals) == 1


def test_parse_raw_skip_before() -> None:
    """Test that records before skip_before are excluded."""
    records: list[RawRecord] = [
        {"MeasuredValue": 0.5, "Endtime": "2025-01-15T10:15:00+00:00"},
        {"MeasuredValue": 0.3, "Endtime": "2025-01-15T10:30:00+00:00"},
        {"MeasuredValue": 0.7, "Endtime": "2025-01-15T11:00:00+00:00"},
    ]
    skip = datetime(2025, 1, 15, 10, 30, tzinfo=UTC)
    intervals = _parse_raw_to_intervals(records, skip_before=skip)

    # Only the 11:00 record should remain (10:15 and 10:30 are <= skip_before)
    assert len(intervals) == 1


def test_parse_raw_naive_timestamps_get_utc() -> None:
    """Test that naive timestamps get UTC timezone."""
    records: list[RawRecord] = [
        {"MeasuredValue": 0.5, "Endtime": "2025-01-15T10:15:00"},
    ]
    intervals = _parse_raw_to_intervals(records)
    assert len(intervals) == 1
    ts = next(iter(intervals.keys()))
    assert ts.tzinfo is not None


def test_parse_raw_unparseable_datetime() -> None:
    """Test that records with unparseable datetime strings are skipped."""
    records: list[RawRecord] = [
        {"MeasuredValue": 0.5, "Endtime": "not-a-datetime"},
        {"MeasuredValue": 0.3, "Endtime": "2025-01-15T10:30:00+01:00"},
    ]
    intervals = _parse_raw_to_intervals(records)
    assert len(intervals) == 1


# ---------------------------------------------------------------------------
# _aggregate_to_hourly
# ---------------------------------------------------------------------------


def test_aggregate_to_hourly() -> None:
    """Test aggregating 15-min intervals into hourly sums."""
    # Four 15-min intervals in the same hour
    base = datetime(2025, 1, 15, 10, 0, tzinfo=UTC)
    intervals = {
        base: Decimal("0.1"),
        base + timedelta(minutes=15): Decimal("0.2"),
        base + timedelta(minutes=30): Decimal("0.3"),
        base + timedelta(minutes=45): Decimal("0.4"),
    }
    hourly = _aggregate_to_hourly(intervals)

    assert len(hourly) == 1
    assert hourly[base] == Decimal("1.0")


def test_aggregate_to_hourly_multiple_hours() -> None:
    """Test aggregation across multiple hours."""
    intervals = {
        datetime(2025, 1, 15, 10, 0, tzinfo=UTC): Decimal("0.5"),
        datetime(2025, 1, 15, 10, 15, tzinfo=UTC): Decimal("0.5"),
        datetime(2025, 1, 15, 11, 0, tzinfo=UTC): Decimal("1.0"),
    }
    hourly = _aggregate_to_hourly(intervals)

    assert len(hourly) == 2
    assert hourly[datetime(2025, 1, 15, 10, 0, tzinfo=UTC)] == Decimal("1.0")
    assert hourly[datetime(2025, 1, 15, 11, 0, tzinfo=UTC)] == Decimal("1.0")


def test_aggregate_empty() -> None:
    """Test aggregation of empty input."""
    assert _aggregate_to_hourly({}) == {}


# ---------------------------------------------------------------------------
# _get_last_sum_and_end
# ---------------------------------------------------------------------------

PATCH_GET_INSTANCE = "custom_components.netz_noe_smartmeter.statistics.get_instance"


async def test_get_last_sum_and_end_no_stats(hass: HomeAssistant) -> None:
    """Test returns (0, None) when no existing statistics."""
    with patch(PATCH_GET_INSTANCE) as mock_inst:
        mock_inst.return_value.async_add_executor_job = AsyncMock(return_value={})
        running_sum, last_end = await _get_last_sum_and_end(hass, STATISTIC_ID)

    assert running_sum == Decimal(0)
    assert last_end is None


async def test_get_last_sum_and_end_with_float_end(hass: HomeAssistant) -> None:
    """Test extracts sum and converts float timestamp to datetime."""
    last_stats = {
        STATISTIC_ID: [{"sum": 123.456, "end": 1736899200.0}],  # 2025-01-15 00:00 UTC
    }
    with patch(PATCH_GET_INSTANCE) as mock_inst:
        mock_inst.return_value.async_add_executor_job = AsyncMock(return_value=last_stats)
        running_sum, last_end = await _get_last_sum_and_end(hass, STATISTIC_ID)

    assert running_sum == Decimal("123.456")
    assert last_end is not None
    assert isinstance(last_end, datetime)


async def test_get_last_sum_and_end_with_datetime_end(hass: HomeAssistant) -> None:
    """Test handles end value that's already a datetime object."""
    end_dt = datetime(2025, 1, 15, 10, 0, tzinfo=UTC)
    last_stats = {
        STATISTIC_ID: [{"sum": 50.0, "end": end_dt}],
    }
    with patch(PATCH_GET_INSTANCE) as mock_inst:
        mock_inst.return_value.async_add_executor_job = AsyncMock(return_value=last_stats)
        running_sum, last_end = await _get_last_sum_and_end(hass, STATISTIC_ID)

    assert running_sum == Decimal("50.0")
    assert last_end is end_dt


async def test_get_last_sum_and_end_no_sum_value(hass: HomeAssistant) -> None:
    """Test handles entry with no sum (sum is None)."""
    last_stats = {
        STATISTIC_ID: [{"sum": None, "end": 1736899200.0}],
    }
    with patch(PATCH_GET_INSTANCE) as mock_inst:
        mock_inst.return_value.async_add_executor_job = AsyncMock(return_value=last_stats)
        running_sum, last_end = await _get_last_sum_and_end(hass, STATISTIC_ID)

    assert running_sum == Decimal(0)
    assert last_end is not None


# ---------------------------------------------------------------------------
# async_import_raw_statistics
# ---------------------------------------------------------------------------

PATCH_ADD_STATS = "custom_components.netz_noe_smartmeter.statistics.async_add_external_statistics"


def _mock_recorder(mock_get_instance: MagicMock) -> None:
    """Mock a recorder without any hours that confirms at once."""

    recorder = MagicMock()
    recorder.async_add_executor_job = AsyncMock(return_value={})

    def _async_clear_statistics(statistic_ids: list[str], *, on_done: Callable[[], None]) -> None:
        assert statistic_ids == []
        on_done()

    recorder.async_clear_statistics.side_effect = _async_clear_statistics
    mock_get_instance.return_value = recorder


async def test_import_raw_empty_records(hass: HomeAssistant) -> None:
    """Test early return on empty records."""
    with patch(PATCH_GET_INSTANCE) as mock_inst:
        mock_inst.return_value.async_add_executor_job = AsyncMock(return_value={})
        with patch(PATCH_ADD_STATS) as mock_add:
            await async_import_raw_statistics(hass, "meter1", [])

    mock_add.assert_not_called()


async def test_import_raw_success(hass: HomeAssistant) -> None:
    """Test successful import builds hourly stats with running sum."""
    records: list[RawRecord] = [
        {"MeasuredValue": 0.1, "Endtime": "2025-01-15T10:15:00+00:00"},
        {"MeasuredValue": 0.2, "Endtime": "2025-01-15T10:30:00+00:00"},
        {"MeasuredValue": 0.3, "Endtime": "2025-01-15T10:45:00+00:00"},
        {"MeasuredValue": 0.4, "Endtime": "2025-01-15T11:00:00+00:00"},
    ]
    # No existing statistics
    with patch(PATCH_GET_INSTANCE) as mock_inst:
        mock_inst.return_value.async_add_executor_job = AsyncMock(return_value={})
        with patch(PATCH_ADD_STATS) as mock_add:
            await async_import_raw_statistics(hass, "meter1", records)

    mock_add.assert_called_once()
    _hass, _metadata, statistics = mock_add.call_args[0]
    assert len(statistics) == 1  # All 4 intervals in the 10:xx hour
    assert statistics[0]["sum"] == pytest.approx(1.0)


async def test_import_raw_resumes_from_last(hass: HomeAssistant) -> None:
    """Test import skips already-imported data and resumes sum."""
    records: list[RawRecord] = [
        {"MeasuredValue": 0.5, "Endtime": "2025-01-15T10:15:00+00:00"},
        {"MeasuredValue": 0.3, "Endtime": "2025-01-15T10:30:00+00:00"},
        {"MeasuredValue": 0.7, "Endtime": "2025-01-15T11:15:00+00:00"},
    ]
    # Existing stats: sum=100 up to 10:30
    last_stats = {
        STATISTIC_ID: [
            {"sum": 100.0, "end": datetime(2025, 1, 15, 10, 30, tzinfo=UTC)},
        ],
    }
    with patch(PATCH_GET_INSTANCE) as mock_inst:
        mock_inst.return_value.async_add_executor_job = AsyncMock(return_value=last_stats)
        with patch(PATCH_ADD_STATS) as mock_add:
            await async_import_raw_statistics(hass, "meter1", records)

    mock_add.assert_called_once()
    _hass, _metadata, statistics = mock_add.call_args[0]
    assert len(statistics) == 1  # Only the 11:xx hour
    assert statistics[0]["sum"] == pytest.approx(100.7)


async def test_import_raw_no_new_data(hass: HomeAssistant) -> None:
    """Test no import when all data already imported."""
    records: list[RawRecord] = [
        {"MeasuredValue": 0.5, "Endtime": "2025-01-15T10:15:00+00:00"},
    ]
    # Already imported up to 11:00 (well past all records)
    last_stats = {
        STATISTIC_ID: [
            {"sum": 50.0, "end": datetime(2025, 1, 15, 11, 0, tzinfo=UTC)},
        ],
    }
    with patch(PATCH_GET_INSTANCE) as mock_inst:
        mock_inst.return_value.async_add_executor_job = AsyncMock(return_value=last_stats)
        with patch(PATCH_ADD_STATS) as mock_add:
            await async_import_raw_statistics(hass, "meter1", records)

    mock_add.assert_not_called()


# ---------------------------------------------------------------------------
# _detect_earliest_data
# ---------------------------------------------------------------------------


async def test_detect_earliest_data_found(
    freezer: FrozenDateTimeFactory,
) -> None:
    """Test auto-detection finds first year/month with data."""
    api = MagicMock()
    # Year 2023: no data; Year 2024: has data in March
    call_count = 0

    async def _get_year(meter_id: str, year: int, *, record_shape: bool = True) -> dict:
        nonlocal call_count
        call_count += 1
        if year < 2024:
            return {"values": [None] * 12}
        return {"values": [None, None, 5.0, 10.0] + [None] * 8}

    api.get_year = AsyncMock(side_effect=_get_year)

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            new_callable=AsyncMock,
        ),
    ):
        freezer.move_to(datetime(2025, 6, 1, 12, tzinfo=dt_util.get_default_time_zone()))
        result = await _detect_earliest_data(api, "meter1")

    assert result == (2024, 3)
    # Probing old years must not replace the poll's response structure in the diagnostics
    assert all(call.kwargs == {"record_shape": False} for call in api.get_year.call_args_list)


async def test_detect_earliest_data_not_found(
    freezer: FrozenDateTimeFactory,
) -> None:
    """Test auto-detection returns None when no year has data."""
    api = MagicMock()
    api.get_year = AsyncMock(return_value={"values": [None] * 12})

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            new_callable=AsyncMock,
        ),
    ):
        freezer.move_to(datetime(2016, 1, 1, 12, tzinfo=dt_util.get_default_time_zone()))
        result = await _detect_earliest_data(api, "meter1")

    assert result is None


@pytest.mark.parametrize(
    "error", [NetzNoeRateLimitError("429"), NetzNoeApiError("timeout")], ids=["rate_limit", "api_error"]
)
async def test_detect_earliest_data_retries_the_year(freezer: FrozenDateTimeFactory, error: NetzNoeApiError) -> None:
    """Test a year whose request fails once is asked again, not taken for a year without data."""
    freezer.move_to(datetime(2017, 6, 1, 12, tzinfo=dt_util.get_default_time_zone()))
    api = MagicMock()
    api.get_year = AsyncMock(side_effect=[error, {"values": [None, 1.0] + [None] * 10}])

    with patch(PATCH_SLEEP, new_callable=AsyncMock) as mock_sleep:
        result = await _detect_earliest_data(api, "meter1")

    assert result == (2015, 2)
    assert [call.args[1] for call in api.get_year.await_args_list] == [2015, 2015]
    mock_sleep.assert_awaited_once_with(6)


async def test_backfill_auto_detect_year_keeps_failing(freezer: FrozenDateTimeFactory, hass: HomeAssistant) -> None:
    """Test a year that keeps failing fails the backfill instead of leaving out its data."""
    freezer.move_to(datetime(2017, 6, 1, 12, tzinfo=dt_util.get_default_time_zone()))

    async def _get_year(_meter_id: str, year: int, *, record_shape: bool = True) -> dict:
        if year == 2016:
            raise NetzNoeApiError("API error 500")
        return {"values": [None if year < 2016 else 1.0] * 12}

    api = MagicMock()
    api.get_year = AsyncMock(side_effect=_get_year)
    api.get_raw = AsyncMock()

    with (
        patch(PATCH_SLEEP, new_callable=AsyncMock),
        patch(PATCH_ADD_STATS) as mock_add,
        pytest.raises(NetzNoeApiError, match="failed for 2016 after 3 retries; set start_year"),
    ):
        _ = await async_backfill_statistics(hass, api, "meter1")

    assert [call.args[1] for call in api.get_year.await_args_list] == [2015, 2016, 2016, 2016]
    api.get_raw.assert_not_awaited()
    mock_add.assert_not_called()


@pytest.mark.parametrize(
    "error",
    [NetzNoeLoginError("Connection error during login"), NetzNoeMaintenanceError("Portal is under maintenance")],
    ids=["login", "maintenance"],
)
async def test_detect_earliest_data_portal_down_propagates(error: NetzNoeApiError) -> None:
    """Test a failed login or maintenance is not mistaken for a year without data."""
    api = MagicMock()
    api.get_year = AsyncMock(side_effect=error)

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            new_callable=AsyncMock,
        ),
        pytest.raises(type(error)),
    ):
        _ = await _detect_earliest_data(api, "meter1")

    assert api.get_year.await_count == 1


# ---------------------------------------------------------------------------
# async_backfill_statistics
# ---------------------------------------------------------------------------


async def test_backfill_with_start_year(
    freezer: FrozenDateTimeFactory, hass: HomeAssistant, caplog: pytest.LogCaptureFixture
) -> None:
    """Test backfill with explicit start year fetches chunks and imports."""
    caplog.set_level(logging.INFO, logger="custom_components.netz_noe_smartmeter")
    raw_records = [
        {"MeasuredValue": 0.5, "Endtime": "2025-01-01T10:15:00+00:00"},
        {"MeasuredValue": 0.3, "Endtime": "2025-01-01T10:30:00+00:00"},
    ]
    api = MagicMock()
    api.get_raw = AsyncMock(return_value=raw_records)

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            new_callable=AsyncMock,
        ),
        patch(PATCH_ADD_STATS) as mock_add,
        patch(PATCH_GET_INSTANCE) as mock_inst,
    ):
        _mock_recorder(mock_inst)
        freezer.move_to(datetime(2025, 1, 15, 12, tzinfo=dt_util.get_default_time_zone()))
        result = await async_backfill_statistics(hass, api, "meter1", start_year=2025)

    assert "total_entries" in result
    assert result.get("total_kwh") == pytest.approx(0.8)
    mock_add.assert_called_once()
    assert "meter1" not in caplog.text


async def test_backfill_auto_detect(freezer: FrozenDateTimeFactory, hass: HomeAssistant) -> None:
    """Test backfill with auto-detection of start date."""
    raw_records = [
        {"MeasuredValue": 1.0, "Endtime": "2025-01-01T10:15:00+00:00"},
    ]
    api = MagicMock()
    api.get_raw = AsyncMock(return_value=raw_records)
    # Auto-detect finds data starting Jan 2025
    api.get_year = AsyncMock(return_value={"values": [5.0] + [None] * 11})

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            new_callable=AsyncMock,
        ),
        patch(PATCH_ADD_STATS),
        patch(PATCH_GET_INSTANCE) as mock_inst,
    ):
        _mock_recorder(mock_inst)
        freezer.move_to(datetime(2025, 1, 15, 12, tzinfo=dt_util.get_default_time_zone()))
        result = await async_backfill_statistics(hass, api, "meter1")

    assert "total_entries" in result
    assert result.get("total_kwh") == pytest.approx(1.0)


async def test_backfill_auto_detect_no_data(freezer: FrozenDateTimeFactory, hass: HomeAssistant) -> None:
    """Test backfill returns error when auto-detect finds nothing."""
    api = MagicMock()
    api.get_year = AsyncMock(return_value={"values": [None] * 12})

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            new_callable=AsyncMock,
        ),
    ):
        freezer.move_to(datetime(2016, 1, 1, 12, tzinfo=dt_util.get_default_time_zone()))
        result = await async_backfill_statistics(hass, api, "meter1")

    assert "error" in result
    assert "No historical data" in result["error"]


@pytest.mark.parametrize("backfill", [async_backfill_statistics, async_backfill_demand_statistics])
async def test_backfill_no_raw_data(freezer: FrozenDateTimeFactory, hass: HomeAssistant, backfill: Backfill) -> None:
    """Test backfill returns error when API returns no raw records."""
    api = MagicMock()
    api.get_raw = AsyncMock(return_value=[])

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            new_callable=AsyncMock,
        ),
        patch(PATCH_ADD_STATS) as mock_add,
    ):
        freezer.move_to(datetime(2025, 1, 15, 12, tzinfo=dt_util.get_default_time_zone()))
        result = await backfill(hass, api, "meter1", start_year=2025)

    assert "error" in result
    assert "No raw data" in result["error"]
    mock_add.assert_not_called()


@pytest.mark.parametrize("backfill", [async_backfill_statistics, async_backfill_demand_statistics])
async def test_backfill_progress_callback_reports_running_and_writing(
    freezer: FrozenDateTimeFactory, hass: HomeAssistant, backfill: Backfill
) -> None:
    """Test backfill progress callback is emitted while fetching and writing."""
    raw_records = [
        {"MeasuredValue": 0.5, "Endtime": "2025-01-01T10:15:00+00:00"},
    ]
    api = MagicMock()
    api.get_raw = AsyncMock(return_value=raw_records)

    progress_events: list[tuple[str, int, int, int, str]] = []

    def _progress_callback(state: str, chunk: int, total: int, records: int, date_range: str) -> None:
        progress_events.append((state, chunk, total, records, date_range))

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            new_callable=AsyncMock,
        ),
        patch(PATCH_ADD_STATS),
        patch(PATCH_GET_INSTANCE) as mock_inst,
    ):
        _mock_recorder(mock_inst)
        freezer.move_to(datetime(2025, 1, 15, 12, tzinfo=dt_util.get_default_time_zone()))
        result = await backfill(
            hass,
            api,
            "meter1",
            start_year=2025,
            progress_callback=_progress_callback,
        )

    assert "total_entries" in result
    assert any(event[0] == "running" for event in progress_events)
    assert any(event[0] == "writing" for event in progress_events)


async def test_backfill_chunk_error_continues(freezer: FrozenDateTimeFactory, hass: HomeAssistant) -> None:
    """Test backfill continues when individual chunks fail."""
    call_count = 0

    async def _get_raw(meter_id, start, end, *, record_shape=True):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise NetzNoeApiError("timeout")
        return [{"MeasuredValue": 0.5, "Endtime": "2025-02-01T10:15:00+00:00"}]

    api = MagicMock()
    api.get_raw = AsyncMock(side_effect=_get_raw)

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            new_callable=AsyncMock,
        ),
        patch(PATCH_ADD_STATS) as mock_add,
        patch(PATCH_GET_INSTANCE) as mock_inst,
    ):
        _mock_recorder(mock_inst)
        freezer.move_to(datetime(2025, 3, 1, 12, tzinfo=dt_util.get_default_time_zone()))
        result = await async_backfill_statistics(hass, api, "meter1", start_year=2025)

    # First chunk failed, but later chunk(s) succeeded
    assert "total_entries" in result
    mock_add.assert_called_once()


async def test_backfill_rate_limit_retries_same_chunk(freezer: FrozenDateTimeFactory, hass: HomeAssistant) -> None:
    """Test backfill retries the same chunk after a 429 rate limit with exponential backoff."""
    call_count = 0

    async def _get_raw(meter_id, start, end, *, record_shape=True):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise NetzNoeRateLimitError("429 Too Many Requests")
        return [{"MeasuredValue": 0.5, "Endtime": "2025-01-05T10:15:00+00:00"}]

    api = MagicMock()
    api.get_raw = AsyncMock(side_effect=_get_raw)

    sleep_delays: list[float] = []

    async def _capture_sleep(delay: float) -> None:
        sleep_delays.append(delay)

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            side_effect=_capture_sleep,
        ),
        patch(PATCH_ADD_STATS) as mock_add,
        patch(PATCH_GET_INSTANCE) as mock_inst,
    ):
        _mock_recorder(mock_inst)
        freezer.move_to(datetime(2025, 1, 15, 12, tzinfo=dt_util.get_default_time_zone()))
        result = await async_backfill_statistics(hass, api, "meter1", start_year=2025)

    # Should have retried and succeeded
    assert "total_entries" in result
    mock_add.assert_called_once()
    # The rate limit should have doubled the delay (3 -> 6)
    assert 6 in sleep_delays
    # The first call failed, so get_raw was called at least 2 times
    assert call_count >= 2


@pytest.mark.parametrize("backfill", [async_backfill_statistics, async_backfill_demand_statistics])
async def test_backfill_chunk_error_after_retries_returns_error(
    freezer: FrozenDateTimeFactory, hass: HomeAssistant, backfill: Backfill
) -> None:
    """Test backfill returns an error if a chunk keeps failing after retries."""
    api = MagicMock()
    api.get_raw = AsyncMock(side_effect=NetzNoeApiError("timeout"))

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            new_callable=AsyncMock,
        ),
        patch(PATCH_ADD_STATS) as mock_add,
    ):
        freezer.move_to(datetime(2025, 1, 15, 12, tzinfo=dt_util.get_default_time_zone()))
        result = await backfill(hass, api, "meter1", start_year=2025)

    error = result.get("error")
    assert error is not None
    assert "Raw data for 2025-01-01 to 2025-01-15 failed after 3 retries" in error
    assert api.get_raw.await_count == 3
    mock_add.assert_not_called()


async def test_backfill_auth_error_is_not_retried(hass: HomeAssistant) -> None:
    """Test rejected credentials stop the backfill instead of retrying the login."""
    api = MagicMock()
    api.get_raw = AsyncMock(side_effect=NetzNoeAuthError("Invalid username or password"))

    with (
        patch(
            "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep",
            new_callable=AsyncMock,
        ),
        patch(PATCH_ADD_STATS) as mock_add,
        pytest.raises(NetzNoeAuthError),
    ):
        _ = await async_backfill_statistics(hass, api, "meter1", start_year=2025)

    assert api.get_raw.await_count == 1
    mock_add.assert_not_called()


@pytest.mark.parametrize("confirmations", [0, 1], ids=["before", "after"])
@pytest.mark.parametrize("backfill", [async_backfill_statistics, async_backfill_demand_statistics])
async def test_backfill_recorder_timeout_returns_error(
    freezer: FrozenDateTimeFactory, hass: HomeAssistant, backfill: Backfill, confirmations: int
) -> None:
    """Test the backfill fails if the recorder does not catch up, before writing the rows or after."""
    api = MagicMock()
    api.get_raw = AsyncMock(return_value=[{"MeasuredValue": 0.5, "Endtime": "2025-01-01T10:15:00+00:00"}])
    with (
        patch(PATCH_SLEEP, new_callable=AsyncMock),
        patch(PATCH_ADD_STATS) as mock_add,
        patch(PATCH_GET_INSTANCE) as mock_inst,
        patch(
            "custom_components.netz_noe_smartmeter.statistics._async_recorder_caught_up",
            side_effect=[None] * confirmations + [TimeoutError],
        ),
    ):
        _mock_recorder(mock_inst)
        freezer.move_to(datetime(2025, 1, 15, 12, tzinfo=dt_util.get_default_time_zone()))
        result = await backfill(hass, api, "meter1", start_year=2025)

    assert result == {"error": RECORDER_TIMEOUT_ERROR}
    assert mock_add.call_count == confirmations


# ---------------------------------------------------------------------------
# async_statistic_has_data / async_get_statistics_diagnostics (real recorder)
# ---------------------------------------------------------------------------


async def _add_statistics(hass: HomeAssistant) -> None:
    """Write one hourly row to meter1's statistic."""
    start = datetime(2025, 1, 15, 10, tzinfo=UTC)
    async_add_external_statistics(
        hass, _build_metadata(hass, "meter1"), [StatisticData(start=start, state=1.5, sum=1.5)]
    )
    await async_wait_recording_done(hass)


async def test_apply_statistic_names(hass: HomeAssistant) -> None:
    """Test an import without rows writes the entry title into the metadata, without creating EEG statistics."""
    MockConfigEntry(domain=DOMAIN, unique_id=MOCK_METER_ID, title="Einspeisung").add_to_hass(hass)
    statistic_id = statistic_id_for(MOCK_METER_ID)

    await async_apply_statistic_names(hass, MOCK_METER_ID)
    await async_wait_recording_done(hass)

    statistic_ids = {statistic_id, f"{statistic_id}_self_coverage", f"{statistic_id}_grid_leftover"}
    metadata = await hass.async_add_executor_job(partial(get_metadata, hass, statistic_ids=statistic_ids))
    assert set(metadata) == {statistic_id}
    assert metadata[statistic_id][1]["name"] == "Einspeisung"
    assert await async_statistic_has_data(hass, statistic_id) is False


async def test_statistic_has_data(hass: HomeAssistant) -> None:
    """Test a statistic counts as present once it has a row."""
    assert await async_statistic_has_data(hass, STATISTIC_ID) is False
    await _add_statistics(hass)
    assert await async_statistic_has_data(hass, STATISTIC_ID) is True


async def test_imported_until_without_demand_rows_is_where_the_consumption_ends(hass: HomeAssistant) -> None:
    """Test the demand statistic, empty right after an upgrade, doesn't stop the consumption catching up."""
    assert await async_imported_until(hass, "meter1") is None
    await _add_statistics(hass)
    assert await async_imported_until(hass, "meter1") == datetime(2025, 1, 15, 11, tzinfo=UTC)


async def test_statistics_diagnostics(hass: HomeAssistant) -> None:
    """Test diagnostics report the meter's statistic."""
    await _add_statistics(hass)

    assert await async_get_statistics_diagnostics(hass, "meter1") == {
        "statistic_id": STATISTIC_ID,
        "last_sum": 1.5,
        "last_end": "2025-01-15T11:00:00+00:00",
        "demand": {"statistic_id": f"{STATISTIC_ID}_demand", "last_sum": 0.0, "last_end": None},
        "energy_community": {
            key: {"statistic_id": f"{STATISTIC_ID}_{key}", "last_sum": 0.0, "last_end": None}
            for key in ("self_coverage", "grid_leftover")
        },
    }


# ---------------------------------------------------------------------------
# Energy community statistics
# ---------------------------------------------------------------------------

SELF_COVERAGE_ID = f"{STATISTIC_ID}_self_coverage"
GRID_LEFTOVER_ID = f"{STATISTIC_ID}_grid_leftover"
PATCH_SLEEP = "custom_components.netz_noe_smartmeter.statistics.asyncio.sleep"


def _ec_response(slots: int = 96, value: float | None = 0.25) -> DayResponse:
    """Return a Day response with the same split in every slot: value and twice the value."""
    return {
        "meteredValues": [None if value is None else 3 * value] * slots,
        "selfCoverageValues": [value] * slots,
        "gridUsageLeftoverValues": [None if value is None else 2 * value] * slots,
    }


def _ec_day(day: date, slots: int = 96) -> EnergyCommunityDay:
    """Return a day with 0.25 kWh community share and 0.5 kWh remaining grid consumption per slot."""
    result = energy_community_day(day, _ec_response(slots))
    assert result is not None
    return result


def _local_midnight_utc(day: date) -> datetime:
    """Return the start of a local day in UTC."""
    return dt_util.as_utc(dt_util.start_of_local_day(day))


def _imports_by_statistic(mock_add: MagicMock) -> dict[str, tuple[str, list[StatisticData]]]:
    """Return the name and rows of each import, keyed by statistic ID."""
    return {call.args[1]["statistic_id"]: (call.args[1]["name"], call.args[2]) for call in mock_add.call_args_list}


async def _run_import(
    hass: HomeAssistant,
    *,
    imported_until: date | None = None,
    leftover_until: date | None = None,
    fetch_day: AsyncMock | None = None,
    newest: EnergyCommunityDay | None = None,
    pause: AsyncMock | None = None,
    raises: AbstractContextManager[object] | None = None,
) -> tuple[MagicMock, AsyncMock]:
    """Import up to 14 Nov 2026 with both statistics imported until the start of a day; return the mocks.

    The sums so far are 10 kWh community share and 20 kWh remaining grid consumption.
    """
    fetch_day = fetch_day or AsyncMock(side_effect=_ec_day)
    last_stats = {}
    if imported_until is not None:
        end = _local_midnight_utc(imported_until)
        leftover_end = _local_midnight_utc(leftover_until or imported_until)
        last_stats = {
            SELF_COVERAGE_ID: [{"sum": 10.0, "end": end}],
            GRID_LEFTOVER_ID: [{"sum": 20.0, "end": leftover_end}],
        }
    with (
        patch(PATCH_GET_INSTANCE) as mock_inst,
        patch(PATCH_ADD_STATS) as mock_add,
        patch("custom_components.netz_noe_smartmeter.statistics.asyncio.sleep", pause or AsyncMock()),
        raises or nullcontext(),
    ):
        mock_inst.return_value.async_add_executor_job = AsyncMock(return_value=last_stats)
        await async_import_energy_community_statistics(hass, "meter1", newest or _ec_day(date(2026, 11, 14)), fetch_day)
    return mock_add, fetch_day


def _days(first: date, last: date) -> list[date]:
    """Return the days from first to last."""
    return [first + timedelta(days=number) for number in range((last - first).days + 1)]


@pytest.mark.parametrize(
    "response",
    [
        {},
        {"selfCoverageValues": None, "gridUsageLeftoverValues": None},
        {"selfCoverageValues": [None] * 96, "gridUsageLeftoverValues": [None] * 96},
    ],
    ids=["missing", "null", "not_published"],
)
def test_energy_community_day_without_split(response: EnergyCommunityValues) -> None:
    """Test a day without a split, as for meters outside an EEG or before the portal publishes it, gives None."""
    assert energy_community_day(date(2026, 11, 14), response) is None


async def test_import_energy_community_first_import(hass: HomeAssistant) -> None:
    """Test the first import writes both statistics hourly from local midnight, named after the entry."""
    MockConfigEntry(domain=DOMAIN, unique_id="meter1", title="Bezug").add_to_hass(hass)

    mock_add, fetch_day = await _run_import(hass)

    fetch_day.assert_not_awaited()
    imports = _imports_by_statistic(mock_add)
    assert set(imports) == {SELF_COVERAGE_ID, GRID_LEFTOVER_ID}
    name, rows = imports[SELF_COVERAGE_ID]
    assert name == "Bezug Eigendeckung"
    assert len(rows) == 24
    assert rows[0]["start"] == _local_midnight_utc(date(2026, 11, 14))
    assert rows[0]["state"] == pytest.approx(1.0)
    assert rows[-1]["sum"] == pytest.approx(24.0)
    name, rows = imports[GRID_LEFTOVER_ID]
    assert name == "Bezug Restnetzbezug"
    assert rows[-1]["sum"] == pytest.approx(48.0)


async def test_import_energy_community_catches_up_missing_days(hass: HomeAssistant) -> None:
    """Test days between the last import and the newest day are fetched and imported with the running sum."""
    mock_add, fetch_day = await _run_import(hass, imported_until=date(2026, 11, 12))

    assert [call.args[0] for call in fetch_day.await_args_list] == [date(2026, 11, 12), date(2026, 11, 13)]
    imports = _imports_by_statistic(mock_add)
    _, rows = imports[SELF_COVERAGE_ID]
    assert len(rows) == 72
    assert rows[0]["start"] == _local_midnight_utc(date(2026, 11, 12))
    assert rows[-1]["sum"] == pytest.approx(10.0 + 72)
    assert imports[GRID_LEFTOVER_ID][1][-1]["sum"] == pytest.approx(20.0 + 144)


async def test_import_energy_community_waits_for_late_day(
    hass: HomeAssistant, caplog: pytest.LogCaptureFixture
) -> None:
    """Test the import stops at a day without a split yet, so the newest day does not skip it for good."""
    caplog.set_level(logging.DEBUG, logger="custom_components.netz_noe_smartmeter")

    mock_add, fetch_day = await _run_import(
        hass, imported_until=date(2026, 11, 13), fetch_day=AsyncMock(return_value=None)
    )

    fetch_day.assert_awaited_once_with(date(2026, 11, 13))
    mock_add.assert_not_called()
    assert "No energy community data for 2026-11-13 yet" in caplog.text


@pytest.mark.parametrize(
    ("imported_until", "fetched"),
    [
        (date(2026, 11, 10), _days(date(2026, 11, 10), date(2026, 11, 13))),
        (
            date(2026, 11, 2),
            [*_days(date(2026, 11, 10), date(2026, 11, 13)), *_days(date(2026, 11, 2), date(2026, 11, 9))],
        ),
        (
            date(2026, 9, 1),
            [*_days(date(2026, 11, 10), date(2026, 11, 13)), *_days(date(2026, 10, 15), date(2026, 11, 9))],
        ),
        (date(2026, 11, 14), []),
        (date(2026, 11, 15), []),
    ],
    ids=["recent_days", "outage", "31_days_at_most", "newest_day_next", "up_to_date"],
)
async def test_import_energy_community_fetched_days(
    hass: HomeAssistant, imported_until: date, fetched: list[date]
) -> None:
    """Test which days are fetched: the ones that may still be late first, at most 31 days with the newest."""
    mock_add, fetch_day = await _run_import(hass, imported_until=imported_until)

    assert [call.args[0] for call in fetch_day.await_args_list] == fetched
    assert mock_add.called is (imported_until <= date(2026, 11, 14))


async def test_import_energy_community_after_an_outage(hass: HomeAssistant) -> None:
    """Test the days of an outage are imported in order, without the one the portal never got a split for."""

    def fetch(day: date) -> EnergyCommunityDay | None:
        return None if day == date(2026, 11, 5) else _ec_day(day)

    mock_add, _ = await _run_import(hass, imported_until=date(2026, 11, 2), fetch_day=AsyncMock(side_effect=fetch))

    _, rows = _imports_by_statistic(mock_add)[SELF_COVERAGE_ID]
    days = [day for day in _days(date(2026, 11, 2), date(2026, 11, 14)) if day != date(2026, 11, 5)]
    assert [row["start"] for row in rows[::24]] == [_local_midnight_utc(day) for day in days]
    assert rows[-1]["sum"] == pytest.approx(10.0 + 24 * len(days))


async def test_import_energy_community_statistics_end_on_different_days(hass: HomeAssistant) -> None:
    """Test the import resumes where the shorter statistic ends and adds only what each one is missing."""
    mock_add, fetch_day = await _run_import(hass, imported_until=date(2026, 11, 13), leftover_until=date(2026, 11, 12))

    assert [call.args[0] for call in fetch_day.await_args_list] == [date(2026, 11, 12), date(2026, 11, 13)]
    imports = _imports_by_statistic(mock_add)
    assert imports[SELF_COVERAGE_ID][1][0]["start"] == _local_midnight_utc(date(2026, 11, 13))
    assert imports[GRID_LEFTOVER_ID][1][0]["start"] == _local_midnight_utc(date(2026, 11, 12))


@pytest.mark.parametrize(
    ("imported_until", "pauses", "warned"),
    [(date(2026, 11, 10), 0, False), (date(2026, 10, 15), 26, False), (date(2026, 10, 14), 26, True)],
    ids=["recent_days", "31_days", "longer"],
)
async def test_import_energy_community_paces_an_outage(
    hass: HomeAssistant, caplog: pytest.LogCaptureFixture, imported_until: date, pauses: int, warned: bool
) -> None:
    """Test the requests for older days are 3 seconds apart, and a longer outage points to the backfill."""
    pause = AsyncMock()

    _ = await _run_import(hass, imported_until=imported_until, pause=pause)

    assert [call.args[0] for call in pause.await_args_list] == [3] * pauses
    assert ("backfill_statistics adds the rest" in caplog.text) is warned


async def test_import_energy_community_late_day_after_an_outage(hass: HomeAssistant) -> None:
    """Test waiting for a late day does not fetch the days of the outage on every poll."""
    fetch_day = AsyncMock(return_value=None)

    mock_add, _ = await _run_import(hass, imported_until=date(2026, 11, 2), fetch_day=fetch_day)

    fetch_day.assert_awaited_once_with(date(2026, 11, 10))
    mock_add.assert_not_called()


@pytest.mark.parametrize("error", [NetzNoeApiError("API error 500"), NetzNoeRateLimitError("API rate limit exceeded")])
async def test_import_energy_community_failed_request_keeps_progress(
    hass: HomeAssistant, error: NetzNoeApiError
) -> None:
    """Test a failed request is no day without a split: the days before it are imported, the next poll goes on there."""

    def fetch(day: date) -> EnergyCommunityDay:
        if day == date(2026, 11, 5):
            raise error
        return _ec_day(day)

    fetch_day = AsyncMock(side_effect=fetch)
    mock_add, _ = await _run_import(
        hass, imported_until=date(2026, 11, 2), fetch_day=fetch_day, raises=pytest.raises(type(error))
    )

    assert fetch_day.await_args_list[-1].args == (date(2026, 11, 5),)
    _, rows = _imports_by_statistic(mock_add)[SELF_COVERAGE_ID]
    assert rows[0]["start"] == _local_midnight_utc(date(2026, 11, 2))
    assert rows[-1]["start"] == _local_midnight_utc(date(2026, 11, 5)) - timedelta(hours=1)


async def test_import_energy_community_failed_recent_day(hass: HomeAssistant) -> None:
    """Test a failed request for one of the last days imports nothing, so the day is not lost."""
    fetch_day = AsyncMock(side_effect=NetzNoeApiError("API error 500"))

    mock_add, _ = await _run_import(
        hass, imported_until=date(2026, 11, 2), fetch_day=fetch_day, raises=pytest.raises(NetzNoeApiError)
    )

    fetch_day.assert_awaited_once_with(date(2026, 11, 10))
    mock_add.assert_not_called()


async def test_import_energy_community_during_a_backfill(hass: HomeAssistant) -> None:
    """Test the import continues the sum of a backfill that replaced the statistics while it fetched the days."""
    metadata = _energy_community_metadata(hass, "meter1")
    midnight = _local_midnight_utc(date(2026, 11, 13))

    def _replace(sum_: float) -> None:
        for meta in metadata:
            async_add_external_statistics(
                hass, meta, [{"start": midnight - timedelta(hours=1), "state": 1.0, "sum": sum_}]
            )

    async def _fetch(day: date) -> EnergyCommunityDay:
        _replace(500.0)
        await async_wait_recording_done(hass)
        return _ec_day(day)

    _replace(10.0)
    await async_wait_recording_done(hass)
    await async_import_energy_community_statistics(hass, "meter1", _ec_day(date(2026, 11, 14)), _fetch)
    await async_wait_recording_done(hass)

    diagnostics = await async_get_statistics_diagnostics(hass, "meter1")
    community = cast(dict[str, dict[str, object]], diagnostics["energy_community"])
    assert community["self_coverage"]["last_sum"] == pytest.approx(500.0 + 48)


async def test_import_energy_community_day_clocks_change(hass: HomeAssistant) -> None:
    """Test a day with 25 hours (100 slots) fills its hours without a gap or overlap."""
    day = date(2026, 11, 1)  # clocks go back in the test time zone (US/Pacific)

    mock_add, _ = await _run_import(hass, newest=_ec_day(day, slots=100))

    _, rows = _imports_by_statistic(mock_add)[SELF_COVERAGE_ID]
    starts = [row["start"] for row in rows]
    assert len(rows) == 25
    assert starts[0] == _local_midnight_utc(day)
    assert starts[-1] == _local_midnight_utc(day + timedelta(days=1)) - timedelta(hours=1)
    assert all(later - earlier == timedelta(hours=1) for earlier, later in pairwise(starts))


async def test_import_energy_community_real_recorder(hass: HomeAssistant) -> None:
    """Test two polls in a row continue the running sum in the recorder, and a rename reaches both statistics."""
    fetch_day = AsyncMock()
    await async_import_energy_community_statistics(hass, "meter1", _ec_day(date(2026, 11, 13)), fetch_day)
    await async_wait_recording_done(hass)
    await async_import_energy_community_statistics(hass, "meter1", _ec_day(date(2026, 11, 14)), fetch_day)
    await async_wait_recording_done(hass)

    fetch_day.assert_not_awaited()
    end = _local_midnight_utc(date(2026, 11, 15)).isoformat()
    diagnostics = await async_get_statistics_diagnostics(hass, "meter1")
    assert diagnostics["energy_community"] == {
        key: {"statistic_id": f"{STATISTIC_ID}_{key}", "last_sum": pytest.approx(sum_), "last_end": end}
        for key, sum_ in (("self_coverage", 48.0), ("grid_leftover", 96.0))
    }

    MockConfigEntry(domain=DOMAIN, unique_id="meter1", title="Bezug").add_to_hass(hass)
    await async_apply_statistic_names(hass, "meter1")
    await async_wait_recording_done(hass)
    metadata = await hass.async_add_executor_job(
        partial(get_metadata, hass, statistic_ids={SELF_COVERAGE_ID, GRID_LEFTOVER_ID})
    )
    assert {meta["name"] for _, meta in metadata.values()} == {"Bezug Eigendeckung", "Bezug Restnetzbezug"}


def _year_response(*months_with_split: int) -> dict[str, list[float | None]]:
    """Return a Year response with a split in the given months."""
    values: list[float | None] = [1.0 if month in months_with_split else None for month in range(1, 13)]
    return {"values": [1.0] * 12, "selfCoverageValues": values, "gridUsageLeftoverValues": values}


def _ec_backfill_api(years: dict[int, dict]) -> MagicMock:
    """Return an API with the given Year responses and a split for every day."""

    async def _get_year(_meter_id: str, year: int, *, record_shape: bool = True) -> dict:
        return years.get(year, _year_response())

    api = MagicMock()
    api.get_year = AsyncMock(side_effect=_get_year)
    api.get_day = AsyncMock(return_value=_ec_response())
    return api


async def test_backfill_energy_community(hass: HomeAssistant, freezer: FrozenDateTimeFactory) -> None:
    """Test the backfill fetches every day of the months with a split up to yesterday and fills both statistics."""
    freezer.move_to("2026-02-03 12:00:00-08:00")
    api = _ec_backfill_api({2026: _year_response(1, 2), 2025: _year_response(12)})
    progress: list[tuple[str, int, int, int, str]] = []

    def _progress_callback(state: str, chunk: int, total: int, records: int, date_range: str) -> None:
        progress.append((state, chunk, total, records, date_range))

    with (
        patch(PATCH_SLEEP, new_callable=AsyncMock),
        patch(PATCH_ADD_STATS) as mock_add,
        patch(PATCH_GET_INSTANCE) as mock_inst,
    ):
        _mock_recorder(mock_inst)
        result = await async_backfill_energy_community_statistics(
            hass, api, "meter1", progress_callback=_progress_callback
        )

    # 2024 has no split, so the walk back stops there
    assert [call.args[1] for call in api.get_year.await_args_list] == [2026, 2025, 2024]
    days = [call.args[1] for call in api.get_day.await_args_list]
    assert days[0] == date(2025, 12, 1)
    assert days[-1] == date(2026, 2, 2)
    assert len(days) == 31 + 31 + 2
    assert all(call.kwargs == {"record_shape": False} for call in api.get_day.await_args_list)
    assert result == {
        "total_entries": 64 * 24,
        "hours_before_joining": 0,
        "days_fetched": 64,
        "self_coverage_kwh": 64 * 24.0,
        "grid_leftover_kwh": 64 * 48.0,
        "start": str(_local_midnight_utc(date(2025, 12, 1))),
        "end": str(_local_midnight_utc(date(2026, 2, 3)) - timedelta(hours=1)),
    }
    assert set(_imports_by_statistic(mock_add)) == {SELF_COVERAGE_ID, GRID_LEFTOVER_ID}
    assert progress[0] == ("running", 1, 64, 96, "2025-12-01")
    assert progress[-1] == ("writing", 64, 64, 64 * 96, "Writing statistics")


@pytest.mark.parametrize(
    ("now", "years", "start_year", "years_requested", "days_fetched"),
    [
        ("2026-01-03", {2026: (1,), 2025: (12,)}, 2026, [2026], 2),
        ("2016-01-03", {2016: (1,), 2015: (12,), 2014: (12,)}, None, [2016, 2015], 31 + 2),
        ("2026-01-01", {2025: (12,)}, None, [2026, 2025, 2024], 31),
        ("2026-01-03", {2026: (1,)}, 2027, [], None),
    ],
    ids=["start_year", "earliest_year", "new_year", "start_year_after_this_year"],
)
async def test_backfill_energy_community_years(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    now: str,
    years: dict[int, tuple[int, ...]],
    start_year: int | None,
    years_requested: list[int],
    days_fetched: int | None,
) -> None:
    """Test the walk back ends at the start year or 2015, and on 1 January also takes the year before.

    A start year after this one asks for nothing.
    """
    freezer.move_to(f"{now} 12:00:00-08:00")
    api = _ec_backfill_api({year: _year_response(*months) for year, months in years.items()})

    with patch(PATCH_SLEEP, new_callable=AsyncMock), patch(PATCH_ADD_STATS), patch(PATCH_GET_INSTANCE) as mock_inst:
        _mock_recorder(mock_inst)
        result = await async_backfill_energy_community_statistics(hass, api, "meter1", start_year=start_year)

    assert [call.args[1] for call in api.get_year.await_args_list] == years_requested
    assert result.get("days_fetched") == days_fetched


@pytest.mark.parametrize("days_have_split", [False, True], ids=["no_months", "no_days"])
async def test_backfill_energy_community_without_split(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory, days_have_split: bool
) -> None:
    """Test a meter without a split fails the backfill without touching the statistics."""
    freezer.move_to("2026-01-03 12:00:00-08:00")
    api = _ec_backfill_api({2026: _year_response(1)} if days_have_split else {})
    api.get_day = AsyncMock(return_value=_ec_response(value=None))

    with (
        patch(PATCH_SLEEP, new_callable=AsyncMock),
        patch(PATCH_ADD_STATS) as mock_add,
        patch(PATCH_GET_INSTANCE) as mock_inst,
    ):
        _mock_recorder(mock_inst)
        result = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert result == {"error": "No energy community data found"}
    assert api.get_day.await_count == (2 if days_have_split else 0)
    mock_inst.return_value.async_clear_statistics.assert_not_called()
    mock_add.assert_not_called()


@pytest.mark.parametrize(
    ("error", "attempts"),
    [(NetzNoeApiError("API error 500"), 3), (NetzNoeMaintenanceError("maintenance"), 1)],
    ids=["retried", "maintenance"],
)
async def test_backfill_energy_community_year_error(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory, error: NetzNoeApiError, attempts: int
) -> None:
    """Test a failing Year request raises: maintenance at once, like the year detection, other errors after retries."""
    freezer.move_to("2026-01-03 12:00:00-08:00")
    api = _ec_backfill_api({})
    api.get_year = AsyncMock(side_effect=error)

    with patch(PATCH_SLEEP, new_callable=AsyncMock), pytest.raises(NetzNoeApiError):
        _ = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert api.get_year.await_count == attempts


async def test_backfill_energy_community_day_error(hass: HomeAssistant, freezer: FrozenDateTimeFactory) -> None:
    """Test a day that keeps failing fails the backfill without touching the statistics."""
    freezer.move_to("2026-01-03 12:00:00-08:00")
    api = _ec_backfill_api({2026: _year_response(1)})
    api.get_day = AsyncMock(side_effect=NetzNoeRateLimitError("API rate limit exceeded"))

    with patch(PATCH_SLEEP, new_callable=AsyncMock), patch(PATCH_ADD_STATS) as mock_add:
        result = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert result == {"error": "Energy community backfill failed for 2026-01-01 after 3 retries"}
    assert api.get_day.await_count == 3
    mock_add.assert_not_called()


async def test_backfill_energy_community_auth_error(hass: HomeAssistant, freezer: FrozenDateTimeFactory) -> None:
    """Test rejected credentials stop the backfill instead of retrying the login."""
    freezer.move_to("2026-01-03 12:00:00-08:00")
    api = _ec_backfill_api({2026: _year_response(1)})
    api.get_day = AsyncMock(side_effect=NetzNoeAuthError("Invalid username or password"))

    with patch(PATCH_SLEEP, new_callable=AsyncMock), pytest.raises(NetzNoeAuthError):
        _ = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert api.get_day.await_count == 1


async def test_backfill_energy_community_recorder_timeout(hass: HomeAssistant, freezer: FrozenDateTimeFactory) -> None:
    """Test the backfill fails without writing if the recorder does not catch up."""
    freezer.move_to("2026-01-03 12:00:00-08:00")
    api = _ec_backfill_api({2026: _year_response(1)})

    with (
        patch(PATCH_SLEEP, new_callable=AsyncMock),
        patch(PATCH_ADD_STATS) as mock_add,
        patch(PATCH_GET_INSTANCE) as mock_inst,
        patch("custom_components.netz_noe_smartmeter.statistics.BACKFILL_RECORDER_TIMEOUT_SECONDS", 0),
    ):
        mock_inst.return_value.async_add_executor_job = AsyncMock(return_value={})
        result = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert result == {"error": RECORDER_TIMEOUT_ERROR}
    mock_add.assert_not_called()


async def test_backfill_energy_community_keeps_older_hours(hass: HomeAssistant, freezer: FrozenDateTimeFactory) -> None:
    """Test both statistics keep the hours from before the split the portal returns, their sums running on."""
    freezer.move_to("2026-01-03 12:00:00-08:00")
    older = _local_midnight_utc(date(2025, 6, 1))
    metadata = _energy_community_metadata(hass, "meter1")
    for meta, kwh in zip(metadata, (5.0, 7.0), strict=True):
        async_add_external_statistics(hass, meta, [StatisticData(start=older, state=kwh, sum=kwh)])

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        result = await async_backfill_energy_community_statistics(
            hass, _ec_backfill_api({2026: _year_response(1)}), "meter1"
        )

    assert result.get("total_entries") == 48
    rows = await get_instance(hass).async_add_executor_job(
        statistics_during_period, hass, older, None, {SELF_COVERAGE_ID, GRID_LEFTOVER_ID}, "hour", None, {"sum"}
    )
    for statistic_id, start, per_hour in ((SELF_COVERAGE_ID, 5.0, 1.0), (GRID_LEFTOVER_ID, 7.0, 2.0)):
        sums = [row["sum"] for row in rows[statistic_id]]
        assert (len(sums), sums[0], sums[1], sums[-1]) == (49, start, start + per_hour, start + 48 * per_hour)


async def _hourly_changes(hass: HomeAssistant, statistic_id: str) -> list[float]:
    """Return what each hour of a statistic adds to its sum."""
    await async_wait_recording_done(hass)
    rows = await get_instance(hass).async_add_executor_job(
        statistics_during_period, hass, datetime(2023, 1, 1, tzinfo=UTC), None, {statistic_id}, "hour", None, {"change"}
    )
    return [cast(float, row["change"]) for row in rows[statistic_id]]


async def _seed_consumption(hass: HomeAssistant, first: datetime, hours: int, meter_id: str = "meter1") -> None:
    """Store 3 kWh for each of hours hours of the consumption statistic from first on."""
    rows = [
        StatisticData(start=first + timedelta(hours=hour), state=3.0, sum=3.0 * (hour + 1)) for hour in range(hours)
    ]
    async_add_external_statistics(hass, _build_metadata(hass, meter_id), rows)
    await async_wait_recording_done(hass)


async def _hour_starts(hass: HomeAssistant, statistic_id: str) -> list[datetime]:
    """Return the start of each hour of a statistic."""
    await async_wait_recording_done(hass)
    rows = await get_instance(hass).async_add_executor_job(
        statistics_during_period, hass, datetime(2023, 1, 1, tzinfo=UTC), None, {statistic_id}, "hour", None, {"change"}
    )
    return [dt_util.utc_from_timestamp(cast(float, row["start"])) for row in rows[statistic_id]]


def _local_hour(day: date, hour: int = 0) -> datetime:
    """Return an hour of a local day in UTC."""
    return _local_midnight_utc(day) + timedelta(hours=hour)


def _year_with(consumption: list[float | None], split: list[float | None]) -> dict[str, list[float | None]]:
    """Return a Year response with the given monthly consumption and split."""
    return {"values": consumption, "selfCoverageValues": split, "gridUsageLeftoverValues": split}


async def test_backfill_energy_community_copies_consumption_from_before_joining(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> None:
    """Test the hours before the first split go from the consumption to Restnetzbezug, not to Eigendeckung."""
    freezer.move_to("2026-01-07 12:00:00-08:00")
    split_start = _local_midnight_utc(date(2026, 1, 1))
    await _seed_consumption(hass, split_start - timedelta(hours=10), 10 + 30)

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        result = await async_backfill_energy_community_statistics(
            hass, _ec_backfill_api({2026: _year_response(1)}), "meter1"
        )

    assert result.get("hours_before_joining") == 10
    assert result.get("total_entries") == 6 * 24
    assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [3.0] * 10 + [2.0] * 6 * 24
    assert await _hourly_changes(hass, SELF_COVERAGE_ID) == [1.0] * 6 * 24


def _consumption_without_split() -> DayResponse:
    """Return a Day response with consumption but no split."""
    return {"meteredValues": [0.75] * 96, "selfCoverageValues": [None] * 96, "gridUsageLeftoverValues": [None] * 96}


async def test_backfill_energy_community_joined_mid_month(hass: HomeAssistant, freezer: FrozenDateTimeFactory) -> None:
    """Test the months and days without a split are copied, up to the day the split starts."""
    freezer.move_to("2026-01-20 12:00:00-08:00")
    await _seed_consumption(hass, _local_hour(date(2025, 12, 1)), 2)
    await _seed_consumption(hass, _local_hour(date(2026, 1, 9), 21), 3 + 2)
    api = _ec_backfill_api({2026: _year_response(1)})

    async def _get_day(_meter_id: str, day: date, *, record_shape: bool = True) -> DayResponse:
        return _ec_response() if day >= date(2026, 1, 10) else _consumption_without_split()

    api.get_day = AsyncMock(side_effect=_get_day)

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        result = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert result == {
        "total_entries": 10 * 24,
        "hours_before_joining": 5,
        "days_fetched": 19,
        "self_coverage_kwh": 10 * 24.0,
        "grid_leftover_kwh": 10 * 48.0,
        "start": str(_local_hour(date(2026, 1, 10))),
        "end": str(_local_hour(date(2026, 1, 20)) - timedelta(hours=1)),
    }
    assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [3.0] * 5 + [2.0] * 240
    starts = await _hour_starts(hass, GRID_LEFTOVER_ID)
    assert (starts[0], starts[2], starts[4], starts[5]) == (
        _local_hour(date(2025, 12, 1)),
        _local_hour(date(2026, 1, 9), 21),
        _local_hour(date(2026, 1, 10)) - timedelta(hours=1),
        _local_hour(date(2026, 1, 10)),
    )
    assert await _hourly_changes(hass, SELF_COVERAGE_ID) == [1.0] * 240


@pytest.mark.parametrize("missing", [None, 0.0], ids=["null", "zero"])
async def test_backfill_energy_community_copies_nothing_if_the_portal_data_starts_mid_month(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory, missing: float | None
) -> None:
    """Test nothing is copied from months and days the portal has no consumption for, null or zero."""
    freezer.move_to("2026-01-03 12:00:00-08:00")
    await _seed_consumption(hass, _local_hour(date(2025, 11, 1)), 2)
    await _seed_consumption(hass, _local_hour(date(2025, 12, 20)), 2)
    no_split: list[float | None] = [None] * 12
    api = _ec_backfill_api(
        {
            2026: _year_response(1),
            2025: _year_with([missing] * 11 + [1.0], [None] * 11 + [1.0]),
            2024: _year_with([missing] * 12, no_split),
        }
    )

    async def _get_day(_meter_id: str, day: date, *, record_shape: bool = True) -> DayResponse:
        return _ec_response() if day >= date(2025, 12, 28) else _ec_response(value=None)

    api.get_day = AsyncMock(side_effect=_get_day)

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        result = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert result.get("hours_before_joining") == 0
    assert result.get("total_entries") == 6 * 24
    assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [2.0] * 6 * 24


async def test_backfill_energy_community_start_year_after_joining(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> None:
    """Test the months before the join are copied although they are below the start year."""
    freezer.move_to("2026-02-03 12:00:00-08:00")
    for first in (date(2025, 1, 1), date(2025, 4, 30), date(2025, 5, 1), date(2025, 12, 31)):
        await _seed_consumption(hass, _local_hour(first, 22 if first.day == 30 else 0), 2)
    api = _ec_backfill_api({2026: _year_response(1, 2), 2025: _year_response(*range(5, 13))})

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        result = await async_backfill_energy_community_statistics(hass, api, "meter1", start_year=2026)

    assert [call.args[1] for call in api.get_year.await_args_list] == [2026, 2025]
    assert result.get("hours_before_joining") == 4
    assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [3.0] * 4 + [2.0] * 33 * 24
    starts = await _hour_starts(hass, GRID_LEFTOVER_ID)
    assert (starts[0], starts[3], starts[4]) == (
        _local_hour(date(2025, 1, 1)),
        _local_hour(date(2025, 5, 1)) - timedelta(hours=1),
        _local_hour(date(2026, 1, 1)),
    )


async def test_backfill_energy_community_left_and_rejoined(hass: HomeAssistant, freezer: FrozenDateTimeFactory) -> None:
    """Test the months of a membership a year without a split ago are not copied, those before and after it are."""
    freezer.move_to("2026-03-05 12:00:00-08:00")
    for first in (date(2024, 1, 10), date(2024, 3, 10), date(2024, 8, 31), date(2024, 9, 10), date(2025, 6, 10)):
        await _seed_consumption(hass, _local_hour(first, 22 if first.day == 31 else 0), 2)
    api = _ec_backfill_api({2026: _year_response(2, 3), 2025: _year_response(), 2024: _year_response(*range(3, 9))})

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        result = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert [call.args[1] for call in api.get_year.await_args_list] == [2026, 2025, 2024]
    assert result.get("hours_before_joining") == 6
    assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [3.0] * 6 + [2.0] * (28 + 4) * 24
    starts = await _hour_starts(hass, GRID_LEFTOVER_ID)
    assert starts[:6:2] == [
        _local_hour(date(2024, 1, 10)),
        _local_hour(date(2024, 9, 10)),
        _local_hour(date(2025, 6, 10)),
    ]


async def test_backfill_energy_community_year_error_below_the_fetched_years(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> None:
    """Test a failing Year request below the fetched years copies nothing from that year or before."""
    freezer.move_to("2026-02-03 12:00:00-08:00")
    await _seed_consumption(hass, _local_hour(date(2024, 6, 1)), 2)
    await _seed_consumption(hass, _local_hour(date(2025, 6, 1)), 2)
    api = _ec_backfill_api({2026: _year_response(1, 2)})

    async def _get_year(_meter_id: str, year: int, *, record_shape: bool = True) -> dict:
        if year < 2026:
            raise NetzNoeApiError("API error 500")
        return _year_response(1, 2)

    api.get_year = AsyncMock(side_effect=_get_year)

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        result = await async_backfill_energy_community_statistics(hass, api, "meter1", start_year=2026)

    assert [call.args[1] for call in api.get_year.await_args_list] == [2026, 2025, 2025, 2025]
    assert result.get("hours_before_joining") == 0
    assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [2.0] * 33 * 24


async def test_backfill_energy_community_without_split_does_not_look_further_back(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> None:
    """Test a meter without a split costs no Year requests for its older consumption."""
    freezer.move_to("2026-02-03 12:00:00-08:00")
    await _seed_consumption(hass, _local_hour(date(2023, 6, 1)), 2)
    api = _ec_backfill_api({})

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        result = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert result == {"error": "No energy community data found"}
    assert [call.args[1] for call in api.get_year.await_args_list] == [2026, 2025]


async def test_backfill_energy_community_then_poll(hass: HomeAssistant, freezer: FrozenDateTimeFactory) -> None:
    """Test the poll after a backfill that copied hours continues its sum."""
    freezer.move_to("2026-01-07 12:00:00-08:00")
    await _seed_consumption(hass, _local_hour(date(2026, 1, 1)) - timedelta(hours=10), 10)

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        _ = await async_backfill_energy_community_statistics(
            hass, _ec_backfill_api({2026: _year_response(1)}), "meter1"
        )
        await async_import_energy_community_statistics(hass, "meter1", _ec_day(date(2026, 1, 7)), AsyncMock())

    assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [3.0] * 10 + [2.0] * 7 * 24
    assert await _hourly_changes(hass, SELF_COVERAGE_ID) == [1.0] * 7 * 24


async def test_backfill_energy_community_leaves_the_newest_days_to_a_later_run(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> None:
    """Test a day without a split among the newest five is not copied, because its split can still come."""
    freezer.move_to("2026-01-20 12:00:00-08:00")
    await _seed_consumption(hass, _local_hour(date(2026, 1, 14), 22), 4)
    await _seed_consumption(hass, _local_hour(date(2026, 1, 17)), 2)
    api = _ec_backfill_api({2026: _year_response(1)})

    async def _get_day(_meter_id: str, day: date, *, record_shape: bool = True) -> DayResponse:
        return _ec_response() if day >= date(2026, 1, 18) else _consumption_without_split()

    api.get_day = AsyncMock(side_effect=_get_day)

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        result = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert result.get("hours_before_joining") == 2
    assert (await _hour_starts(hass, GRID_LEFTOVER_ID))[:3] == [
        _local_hour(date(2026, 1, 14), 22),
        _local_hour(date(2026, 1, 14), 23),
        _local_hour(date(2026, 1, 18)),
    ]


async def test_backfill_energy_community_copies_from_the_stored_statistic_id(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> None:
    """Test the consumption is read from the statistic ID stored in the entry."""
    freezer.move_to("2026-01-07 12:00:00-08:00")
    MockConfigEntry(domain=DOMAIN, unique_id=MOCK_METER_ID, data={CONF_STATISTIC_ID: LEGACY_STATISTIC_ID}).add_to_hass(
        hass
    )
    await _seed_consumption(hass, _local_hour(date(2026, 1, 1)) - timedelta(hours=4), 4, MOCK_METER_ID)
    grid_leftover_id = _energy_community_metadata(hass, MOCK_METER_ID)[1]["statistic_id"]

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        result = await async_backfill_energy_community_statistics(
            hass, _ec_backfill_api({2026: _year_response(1)}), MOCK_METER_ID
        )

    assert result.get("hours_before_joining") == 4
    assert await _hourly_changes(hass, grid_leftover_id) == [3.0] * 4 + [2.0] * 6 * 24


async def test_backfill_energy_community_keeps_stored_split_hours_older_than_the_portal(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> None:
    """Test no consumption is copied over or after hours that already have a split."""
    freezer.move_to("2026-01-02 12:00:00-08:00")
    older = _local_midnight_utc(date(2025, 6, 1))
    for meta in _energy_community_metadata(hass, "meter1"):
        async_add_external_statistics(hass, meta, [StatisticData(start=older, state=7.0, sum=7.0)])
    await _seed_consumption(hass, older - timedelta(hours=2), 5)

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        result = await async_backfill_energy_community_statistics(
            hass, _ec_backfill_api({2026: _year_response(1)}), "meter1"
        )

    assert result.get("hours_before_joining") == 2
    assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [3.0, 3.0, 7.0] + [2.0] * 24
    assert await _hourly_changes(hass, SELF_COVERAGE_ID) == [7.0] + [1.0] * 24


async def test_backfill_energy_community_twice_copies_the_same_hours(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> None:
    """Test a second run changes nothing, and picks up consumption hours added before the copied ones."""
    freezer.move_to("2026-01-07 12:00:00-08:00")
    split_start = _local_midnight_utc(date(2026, 1, 1))
    await _seed_consumption(hass, split_start - timedelta(hours=4), 4)
    api = _ec_backfill_api({2026: _year_response(1)})

    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        _ = await async_backfill_energy_community_statistics(hass, api, "meter1")
        assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [3.0] * 4 + [2.0] * 6 * 24
        again = await async_backfill_energy_community_statistics(hass, api, "meter1")
        assert again.get("hours_before_joining") == 4
        assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [3.0] * 4 + [2.0] * 6 * 24

        await _seed_consumption(hass, split_start - timedelta(hours=6), 2)
        later = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert later.get("hours_before_joining") == 6
    assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [3.0] * 6 + [2.0] * 6 * 24
    assert await _hourly_changes(hass, SELF_COVERAGE_ID) == [1.0] * 6 * 24


async def test_backfill_energy_community_with_a_gap_in_one_series(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> None:
    """Test a value missing in one statistic keeps its stored hour there and still updates the other one."""
    freezer.move_to("2026-01-02 12:00:00-08:00")
    api = _ec_backfill_api({2026: _year_response(1)})
    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        _ = await async_backfill_energy_community_statistics(hass, api, "meter1")
        later = _ec_response(value=0.5)
        later["selfCoverageValues"] = [None, *[0.5] * 95]
        api.get_day = AsyncMock(return_value=later)
        _ = await async_backfill_energy_community_statistics(hass, api, "meter1")

    assert await _hourly_changes(hass, SELF_COVERAGE_ID) == [1.0] + [2.0] * 23
    assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [4.0] * 24


async def test_energy_community_poll_while_a_backfill_is_written(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> None:
    """Test a poll that imports while the recorder still writes a backfill waits for the new running sums."""
    freezer.move_to("2026-01-02 12:00:00-08:00")
    api = _ec_backfill_api({2026: _year_response(1)})
    with patch(PATCH_SLEEP, new_callable=AsyncMock):
        _ = await async_backfill_energy_community_statistics(hass, api, "meter1")
        api.get_day = AsyncMock(return_value=_ec_response(value=0.5))
        poll = partial(async_import_energy_community_statistics, hass, "meter1", _ec_day(date(2026, 1, 2)), AsyncMock())
        with run_while_statistics_are_written(hass, poll):
            _ = await async_backfill_energy_community_statistics(hass, api, "meter1")
            await hass.async_block_till_done()

    assert await _hourly_changes(hass, SELF_COVERAGE_ID) == [2.0] * 24 + [1.0] * 24
    assert await _hourly_changes(hass, GRID_LEFTOVER_ID) == [4.0] * 24 + [2.0] * 24
