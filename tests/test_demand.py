"""Tests for the 15-min demand functions."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest
from homeassistant.core import HomeAssistant

from custom_components.netz_noe_smartmeter.api import RawRecord
from custom_components.netz_noe_smartmeter.demand import Peak, demand_from_raw, hourly_demand, period_peaks, slot_start


@pytest.mark.parametrize(
    ("endtime", "expected"),
    [
        pytest.param("2026-12-01T14:45:00", datetime(2026, 12, 1, 14, 30, tzinfo=UTC), id="portal_utc"),
        pytest.param("2026-12-01T15:45:00+01:00", datetime(2026, 12, 1, 14, 30, tzinfo=UTC), id="offset"),
        pytest.param(None, None, id="missing"),
        pytest.param("not a time", None, id="invalid"),
    ],
)
def test_slot_start(endtime: str | None, expected: datetime | None) -> None:
    """Test a slot starts 15 minutes before the Endtime the portal writes in UTC."""
    assert slot_start(endtime) == expected


def test_demand_from_raw() -> None:
    """Test the demand is the portal's PeakDemand, or the energy times four where it has none."""
    records: list[RawRecord] = [
        {"MeasuredValue": 0.434, "PeakDemand": 1.736, "Endtime": "2026-12-01T14:45:00"},
        {"MeasuredValue": 0.25, "PeakDemand": None, "Endtime": "2026-12-01T15:00:00"},
        {"MeasuredValue": 0.2, "Endtime": "2026-12-01T15:15:00"},
        {"MeasuredValue": None, "PeakDemand": None, "Endtime": "2026-12-01T15:30:00"},
        {"MeasuredValue": 0.3, "PeakDemand": 1.2, "Endtime": None},
    ]

    assert demand_from_raw(records) == {
        datetime(2026, 12, 1, 14, 30, tzinfo=UTC): 1.736,
        datetime(2026, 12, 1, 14, 45, tzinfo=UTC): 1.0,
        datetime(2026, 12, 1, 15, 0, tzinfo=UTC): 0.8,
    }


SLOTS = {
    datetime(2026, 10, 31, 22, 45, tzinfo=UTC): 2.0,  # 23:45 on 31 October in Vienna
    datetime(2026, 10, 31, 23, 0, tzinfo=UTC): 1.5,  # midnight, the first slot of November
    datetime(2026, 11, 2, 17, 0, tzinfo=UTC): 1.5,
}


async def test_period_peaks_per_local_month(hass: HomeAssistant) -> None:
    """Test a month's peak only counts the slots starting in the local month, and the earliest of equal ones wins."""
    await hass.config.async_set_time_zone("Europe/Vienna")

    assert period_peaks(SLOTS, "month", date(2026, 10, 1), date(2026, 12, 31)) == [
        (date(2026, 10, 1), Peak(2.0, datetime(2026, 10, 31, 22, 45, tzinfo=UTC))),
        (date(2026, 11, 1), Peak(1.5, datetime(2026, 10, 31, 23, 0, tzinfo=UTC))),
    ]


async def test_period_peaks_per_local_day(hass: HomeAssistant) -> None:
    """Test the days start at local midnight and the range starts at the first day."""
    await hass.config.async_set_time_zone("Europe/Vienna")

    assert period_peaks(SLOTS, "day", date(2026, 11, 1), date(2026, 11, 3)) == [
        (date(2026, 11, 1), Peak(1.5, datetime(2026, 10, 31, 23, 0, tzinfo=UTC))),
        (date(2026, 11, 2), Peak(1.5, datetime(2026, 11, 2, 17, 0, tzinfo=UTC))),
    ]


def test_hourly_demand_with_a_missing_slot() -> None:
    """Test an hour's mean only counts the slots it has."""
    demand = {
        datetime(2026, 12, 1, 14, 0, tzinfo=UTC): 0.4,
        datetime(2026, 12, 1, 14, 15, tzinfo=UTC): 1.6,
        datetime(2026, 12, 1, 14, 45, tzinfo=UTC): 1.0,
        datetime(2026, 12, 1, 15, 0, tzinfo=UTC): 0.2,
    }

    assert hourly_demand(demand) == [
        {"start": datetime(2026, 12, 1, 14, tzinfo=UTC), "mean": 1.0, "min": 0.4, "max": 1.6},
        {"start": datetime(2026, 12, 1, 15, tzinfo=UTC), "mean": 0.2, "min": 0.2, "max": 0.2},
    ]


def test_hourly_demand_rounds_like_the_peaks() -> None:
    """Test the hour's lowest and highest demand carry no float noise into the statistic."""
    hour = datetime(2026, 12, 1, 14, tzinfo=UTC)
    rows = hourly_demand({hour: 0.1 + 0.2, hour + timedelta(minutes=15): 0.1 * 3})

    assert [(row["mean"], row["min"], row["max"]) for row in rows] == [(0.3, 0.3, 0.3)]
