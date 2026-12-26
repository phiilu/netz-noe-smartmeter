"""Tests for sensor entities."""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import cast
from unittest.mock import AsyncMock, MagicMock, PropertyMock, patch

import pytest
from homeassistant.components.sensor import SensorStateClass
from homeassistant.util import dt as dt_util

from custom_components.netz_noe_smartmeter.coordinator import BackfillProgress, EnergyCommunitySplit, NetzNoeData
from custom_components.netz_noe_smartmeter.demand import Peak
from custom_components.netz_noe_smartmeter.sensor import (
    ENERGY_COMMUNITY_SENSORS,
    NetzNoeBackfillStatusSensor,
    NetzNoeDailyConsumptionSensor,
    NetzNoeEnergyCommunitySensor,
    NetzNoeLastUpdatedSensor,
    NetzNoeMonthlyConsumptionSensor,
    NetzNoeMonthlyPeakDemandSensor,
    NetzNoeMonthlyPeakDemandTimeSensor,
    NetzNoeSensorBase,
    NetzNoeWeeklyConsumptionSensor,
    NetzNoeYearlyConsumptionSensor,
    _restored_peak,
)
from custom_components.netz_noe_smartmeter.statistics import BackfillState


def _make_sensor[SensorT: NetzNoeSensorBase](sensor_cls: type[SensorT], data: NetzNoeData | None) -> SensorT:
    """Create a sensor with a fake coordinator, bypassing __init__."""
    coord = MagicMock()
    coord.data = data
    sensor = object.__new__(sensor_cls)
    sensor.coordinator = coord
    return sensor


class TestSensorValues:
    """Tests for sensor native_value properties."""

    def test_daily_sensor_returns_total(self) -> None:
        """Test daily sensor returns daily_total from coordinator data."""
        sensor = _make_sensor(NetzNoeDailyConsumptionSensor, NetzNoeData(daily_total=12.345))
        assert sensor.native_value == 12.345

    def test_daily_sensor_returns_none_when_no_data(self) -> None:
        """Test daily sensor returns None when coordinator has no data."""
        sensor = _make_sensor(NetzNoeDailyConsumptionSensor, None)
        assert sensor.native_value is None

    def test_weekly_sensor_returns_total(self) -> None:
        """Test weekly sensor returns weekly_total."""
        sensor = _make_sensor(NetzNoeWeeklyConsumptionSensor, NetzNoeData(weekly_total=45.678))
        assert sensor.native_value == 45.678

    def test_monthly_sensor_returns_total(self) -> None:
        """Test monthly sensor returns monthly_total."""
        sensor = _make_sensor(NetzNoeMonthlyConsumptionSensor, NetzNoeData(monthly_total=123.456))
        assert sensor.native_value == 123.456

    def test_yearly_sensor_returns_total(self) -> None:
        """Test yearly sensor returns yearly_total."""
        sensor = _make_sensor(NetzNoeYearlyConsumptionSensor, NetzNoeData(yearly_total=1234.567))
        assert sensor.native_value == 1234.567


class TestSensorStateClass:
    """Tests for sensor state classes and last_reset."""

    def test_period_sensors_use_total_state_class(self) -> None:
        """Test period-total sensors use total semantics, as required for device class energy."""
        coordinator = MagicMock()
        assert NetzNoeDailyConsumptionSensor(coordinator, "meter").state_class is SensorStateClass.TOTAL
        assert NetzNoeWeeklyConsumptionSensor(coordinator, "meter").state_class is SensorStateClass.TOTAL
        assert NetzNoeMonthlyConsumptionSensor(coordinator, "meter").state_class is SensorStateClass.TOTAL
        assert NetzNoeYearlyConsumptionSensor(coordinator, "meter").state_class is SensorStateClass.TOTAL

    def test_last_reset_is_period_start(self) -> None:
        """Test last_reset is the local midnight of each sensor's period start."""
        data = NetzNoeData(
            daily_date=date(2025, 1, 14),
            week_start=date(2025, 1, 13),
            month_start=date(2025, 1, 1),
            year_start=date(2025, 1, 1),
        )
        for sensor_cls, start in (
            (NetzNoeDailyConsumptionSensor, date(2025, 1, 14)),
            (NetzNoeWeeklyConsumptionSensor, date(2025, 1, 13)),
            (NetzNoeMonthlyConsumptionSensor, date(2025, 1, 1)),
            (NetzNoeYearlyConsumptionSensor, date(2025, 1, 1)),
        ):
            last_reset = _make_sensor(sensor_cls, data).last_reset
            assert last_reset is not None
            assert last_reset.tzinfo is not None
            assert last_reset == dt_util.start_of_local_day(start)

    def test_last_reset_none_without_period(self) -> None:
        """Test last_reset is None when there is no data or the period is unknown."""
        assert _make_sensor(NetzNoeDailyConsumptionSensor, None).last_reset is None
        assert _make_sensor(NetzNoeDailyConsumptionSensor, NetzNoeData()).last_reset is None


class TestEnergyCommunitySensors:
    """Tests for the energy community share and remaining grid consumption sensors."""

    @staticmethod
    def _sensors(data: NetzNoeData | None) -> dict[str, NetzNoeEnergyCommunitySensor]:
        """Create all energy community sensors on a fake coordinator."""
        coordinator = MagicMock()
        coordinator.data = data
        return {
            description.key: NetzNoeEnergyCommunitySensor(coordinator, "meter", description)
            for description in ENERGY_COMMUNITY_SENSORS
        }

    def test_values_and_period_starts(self) -> None:
        """Test each sensor reports its period's split with last_reset at the start of the split's period.

        The splits are from Sunday while the consumption is on Monday, as while the portal has not
        published the split of the newest day yet, so the weekly one is from the week before.
        """
        splits = {
            "daily": EnergyCommunitySplit(9.673, 23.778, date(2026, 11, 15)),
            "weekly": EnergyCommunitySplit(16.454, 200.374, date(2026, 11, 9)),
            "monthly": EnergyCommunitySplit(32.585, 473.809, date(2026, 11, 1)),
            "yearly": EnergyCommunitySplit(82.585, 1123.809, date(2026, 1, 1)),
        }
        data = NetzNoeData(
            daily_date=date(2026, 11, 16),
            week_start=date(2026, 11, 16),
            daily_split=splits["daily"],
            weekly_split=splits["weekly"],
            monthly_split=splits["monthly"],
            yearly_split=splits["yearly"],
        )
        sensors = self._sensors(data)

        assert len(sensors) == 8
        for period, split in splits.items():
            assert sensors[f"{period}_self_coverage"].native_value == split.self_coverage
            assert sensors[f"{period}_grid_leftover"].native_value == split.grid_leftover
            for kind in ("self_coverage", "grid_leftover"):
                sensor = sensors[f"{period}_{kind}"]
                assert sensor.last_reset == dt_util.start_of_local_day(split.start)
                assert sensor.state_class is SensorStateClass.TOTAL

    def test_unknown_without_split(self) -> None:
        """Test the sensors are unknown without data or without a split for their period."""
        for data in (None, NetzNoeData(daily_date=date(2026, 11, 14))):
            for sensor in self._sensors(data).values():
                assert sensor.native_value is None

    def test_only_community_share_enabled_by_default(self) -> None:
        """Test the remaining grid consumption sensors start disabled."""
        enabled = {key for key, sensor in self._sensors(None).items() if sensor.entity_registry_enabled_default}
        assert enabled == {
            "daily_self_coverage",
            "weekly_self_coverage",
            "monthly_self_coverage",
            "yearly_self_coverage",
        }


class TestYearlyAttributes:
    """Tests for yearly sensor extra_state_attributes."""

    def test_monthly_breakdown(self) -> None:
        """Test monthly breakdown in attributes."""
        monthly = [10.0, 20.0, 30.123, None, None, None, None, None, None, None, None, None]
        sensor = _make_sensor(NetzNoeYearlyConsumptionSensor, NetzNoeData(monthly_values=monthly))

        attrs = sensor.extra_state_attributes
        assert attrs is not None
        assert attrs["jan"] == 10.0
        assert attrs["feb"] == 20.0
        assert attrs["mar"] == 30.123
        assert attrs["apr"] is None

    def test_prev_year_attributes(self) -> None:
        """Test previous year data in attributes."""
        prev = [5.0, 6.0, None, None, None, None, None, None, None, None, None, None]
        data = NetzNoeData(
            monthly_values=[],
            prev_year=2024,
            prev_year_monthly_values=prev,
        )
        sensor = _make_sensor(NetzNoeYearlyConsumptionSensor, data)

        attrs = sensor.extra_state_attributes
        assert attrs is not None
        assert attrs["jan_2024"] == 5.0
        assert attrs["feb_2024"] == 6.0
        assert "mar_2024" not in attrs  # None values excluded

    def test_no_data_returns_none(self) -> None:
        """Test attributes return None when no coordinator data."""
        sensor = _make_sensor(NetzNoeYearlyConsumptionSensor, None)
        assert sensor.extra_state_attributes is None


class TestMonthlyPeakDemandSensors:
    """Tests for the monthly peak demand and its time sensor."""

    def test_values(self) -> None:
        """Test both sensors read the current month's peak from coordinator data."""
        peak_time = datetime(2026, 3, 4, 18, 15, tzinfo=UTC)
        data = NetzNoeData(monthly_peak=Peak(3.2, peak_time))
        assert _make_sensor(NetzNoeMonthlyPeakDemandSensor, data).native_value == 3.2
        assert _make_sensor(NetzNoeMonthlyPeakDemandTimeSensor, data).native_value == peak_time

    def test_none_without_data(self) -> None:
        """Test both sensors are None without coordinator data."""
        assert _make_sensor(NetzNoeMonthlyPeakDemandSensor, None).native_value is None
        assert _make_sensor(NetzNoeMonthlyPeakDemandTimeSensor, None).native_value is None


@pytest.mark.parametrize(
    "stored",
    [
        pytest.param({"native_value": 2.832, "native_unit_of_measurement": "kW"}, id="stored_before_the_peak"),
        pytest.param({"peak": {"demand": "2.832", "start": "2026-11-02T21:45:00+00:00"}}, id="demand_not_a_number"),
        pytest.param({"peak": {"demand": 2.832, "start": "not a time"}}, id="start_not_a_time"),
    ],
)
def test_restored_peak_ignores_what_it_cant_read(stored: dict[str, object]) -> None:
    """Test a peak sensor restores no peak from stored data without a readable one."""
    assert _restored_peak(stored) is None


class TestLastUpdatedSensor:
    """Tests for last_updated timestamp sensor."""

    def test_parses_iso_timestamp(self) -> None:
        """Test parsing ISO timestamp."""
        sensor = _make_sensor(
            NetzNoeLastUpdatedSensor,
            NetzNoeData(last_data_timestamp="2025-01-15T10:30:00+01:00"),
        )

        result = sensor.native_value
        assert result is not None
        assert isinstance(result, datetime)
        assert result.tzinfo is not None

    def test_naive_timestamp_gets_utc(self) -> None:
        """Test naive timestamp gets UTC."""
        sensor = _make_sensor(
            NetzNoeLastUpdatedSensor,
            NetzNoeData(last_data_timestamp="2025-01-15T10:30:00"),
        )

        result = sensor.native_value
        assert result is not None
        assert result.tzinfo == UTC

    def test_invalid_timestamp_returns_none(self) -> None:
        """Test invalid timestamp returns None."""
        sensor = _make_sensor(
            NetzNoeLastUpdatedSensor,
            NetzNoeData(last_data_timestamp="not-a-date"),
        )
        assert sensor.native_value is None

    def test_no_timestamp_returns_none(self) -> None:
        """Test None timestamp returns None."""
        sensor = _make_sensor(
            NetzNoeLastUpdatedSensor,
            NetzNoeData(last_data_timestamp=None),
        )
        assert sensor.native_value is None


class TestNullCoordinatorData:
    """Tests for sensors when coordinator.data is None."""

    def test_weekly_sensor_none_data(self) -> None:
        """Test weekly sensor returns None when coordinator data is None."""
        sensor = _make_sensor(NetzNoeWeeklyConsumptionSensor, None)
        assert sensor.native_value is None

    def test_monthly_sensor_none_data(self) -> None:
        """Test monthly sensor returns None when coordinator data is None."""
        sensor = _make_sensor(NetzNoeMonthlyConsumptionSensor, None)
        assert sensor.native_value is None

    def test_yearly_sensor_none_data(self) -> None:
        """Test yearly sensor returns None when coordinator data is None."""
        sensor = _make_sensor(NetzNoeYearlyConsumptionSensor, None)
        assert sensor.native_value is None

    def test_last_updated_none_data(self) -> None:
        """Test last_updated sensor returns None when coordinator data is None."""
        sensor = _make_sensor(NetzNoeLastUpdatedSensor, None)
        assert sensor.native_value is None


class TestBackfillStatusSensor:
    """Tests for the backfill status sensor."""

    def test_idle_state(self) -> None:
        """Test sensor shows idle by default."""
        coord = MagicMock()
        coord.backfill_progress = BackfillProgress()
        sensor = NetzNoeBackfillStatusSensor(coord, "meter123")

        assert sensor.native_value == "idle"
        assert sensor.extra_state_attributes == {}

    def test_running_state_with_attributes(self) -> None:
        """Test sensor shows progress while running."""
        coord = MagicMock()
        coord.backfill_progress = BackfillProgress(
            state=BackfillState.RUNNING,
            current_chunk=5,
            total_chunks=38,
            records_processed=14400,
            current_date_range="2023-05-05 to 2023-06-04",
        )
        sensor = NetzNoeBackfillStatusSensor(coord, "meter123")

        assert sensor.native_value == "running"
        attrs = sensor.extra_state_attributes
        assert attrs["current_chunk"] == 5
        assert attrs["total_chunks"] == 38
        assert attrs["records_processed"] == 14400
        assert attrs["current_date_range"] == "2023-05-05 to 2023-06-04"

    def test_writing_state_with_attributes(self) -> None:
        """Test sensor shows progress while writing."""
        coord = MagicMock()
        coord.backfill_progress = BackfillProgress(
            state=BackfillState.WRITING,
            current_chunk=38,
            total_chunks=38,
            records_processed=99996,
            current_date_range="Writing statistics",
        )
        sensor = NetzNoeBackfillStatusSensor(coord, "meter123")

        assert sensor.native_value == "writing"
        attrs = sensor.extra_state_attributes
        assert attrs["current_chunk"] == 38
        assert attrs["total_chunks"] == 38
        assert attrs["records_processed"] == 99996
        assert attrs["current_date_range"] == "Writing statistics"

    def test_completed_state_with_summary(self) -> None:
        """Test sensor shows result after completion."""
        coord = MagicMock()
        coord.backfill_progress = BackfillProgress(
            state=BackfillState.COMPLETED,
            result_summary="24223 entries, 8379.623 kWh",
        )
        sensor = NetzNoeBackfillStatusSensor(coord, "meter123")

        assert sensor.native_value == "completed"
        assert sensor.extra_state_attributes["result"] == "24223 entries, 8379.623 kWh"

    def test_failed_state(self) -> None:
        """Test sensor shows failure."""
        coord = MagicMock()
        coord.backfill_progress = BackfillProgress(
            state=BackfillState.FAILED,
            result_summary="No raw data returned",
        )
        sensor = NetzNoeBackfillStatusSensor(coord, "meter123")

        assert sensor.native_value == "failed"
        assert sensor.extra_state_attributes["result"] == "No raw data returned"


class TestCoordinatorUpdateHooks:
    """Tests for async update and coordinator cache invalidation."""

    async def test_async_update_skips_refresh_when_disabled(self) -> None:
        """Test async_update returns early for disabled entities."""
        sensor = _make_sensor(NetzNoeDailyConsumptionSensor, NetzNoeData(daily_total=1.0))
        sensor.coordinator.async_request_refresh = AsyncMock()

        with patch.object(NetzNoeDailyConsumptionSensor, "enabled", new_callable=PropertyMock, return_value=False):
            await sensor.async_update()

        sensor.coordinator.async_request_refresh.assert_not_awaited()

    async def test_async_update_requests_refresh_when_enabled(self) -> None:
        """Test async_update triggers coordinator refresh for enabled entities."""
        sensor = _make_sensor(NetzNoeDailyConsumptionSensor, NetzNoeData(daily_total=1.0))
        sensor.coordinator.async_request_refresh = AsyncMock()

        with patch.object(NetzNoeDailyConsumptionSensor, "enabled", new_callable=PropertyMock, return_value=True):
            await sensor.async_update()

        sensor.coordinator.async_request_refresh.assert_awaited_once()

    def test_handle_coordinator_update_clears_cached_properties(self) -> None:
        """Test coordinator updates invalidate cached state accessors."""
        sensor = _make_sensor(NetzNoeDailyConsumptionSensor, NetzNoeData(daily_total=1.0))
        sensor.coordinator.last_update_success = True

        assert sensor.native_value == 1.0
        assert sensor.available is True

        cache = cast(dict[str, object], cast(object, sensor.__dict__))
        cache["extra_state_attributes"] = {"foo": "bar"}
        cache["last_reset"] = None
        sensor.coordinator.data = NetzNoeData(daily_total=2.0, daily_date=date(2025, 1, 14))

        with patch.object(sensor, "async_write_ha_state"):
            sensor._handle_coordinator_update()

        assert sensor.native_value == 2.0
        assert sensor.last_reset == dt_util.start_of_local_day(date(2025, 1, 14))
        assert "extra_state_attributes" not in sensor.__dict__
