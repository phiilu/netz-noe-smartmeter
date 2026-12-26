"""Scenarios over days, weeks and months, run against the fake portal on a simulated clock."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import date, timedelta
from typing import cast
from unittest.mock import patch

import pytest
from homeassistant.components.sensor import ATTR_STATE_CLASS
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.util import dt as dt_util

from custom_components.netz_noe_smartmeter.api import (
    NetzNoeAuthError,
    NetzNoeMaintenanceError,
    NetzNoeRateLimitError,
    RawRecord,
)
from custom_components.netz_noe_smartmeter.const import DOMAIN
from custom_components.netz_noe_smartmeter.statistics import async_import_raw_statistics

from .common import run_while_statistics_are_written
from .fake_portal import FakePortal
from .simulation import Simulation

MINUTE = timedelta(minutes=1)
SERVICES = "custom_components.netz_noe_smartmeter.services"


async def test_month_change_keeps_the_completed_month_until_the_new_one_is_published(
    sim: Simulation, portal: FakePortal
) -> None:
    """Test the peak and the consumption switch to the new month in the same poll.

    The portal publishes 1 December on the morning of 2 December. Until then the
    sensors keep showing November, which is complete by then.
    """
    portal.set_demand("2026-11-28 13:00", 2.912)
    portal.set_demand("2026-12-01 15:30", 1.736)

    await sim.start("2026-11-29 10:00")
    assert sim.state("monthly_peak_demand") == "2.912"
    assert sim.state("monthly_peak_demand_time") == "2026-11-28T12:00:00+00:00"

    await sim.run_until("2026-12-02 05:00")
    assert sim.state("monthly_peak_demand") == "2.912"
    assert sim.state("monthly_consumption") == "288.628"  # 30 days of 96 slots at 0.1 kWh, one of them 0.728

    await sim.run_until("2026-12-02 12:00")
    assert sim.state("monthly_peak_demand") == "1.736"
    assert sim.state("monthly_peak_demand_time") == "2026-12-01T14:30:00+00:00"
    assert sim.state("monthly_consumption") == "9.934"  # 96 slots at 0.1 kWh, one of them 0.434


async def test_one_raw_request_per_poll_covers_the_month(sim: Simulation, portal: FakePortal) -> None:
    """Test a poll fetches the 15-min data once, from the start of the month or where the statistics end, if earlier."""
    await sim.start("2026-11-20 10:00")
    await sim.run_until("2026-12-03 00:00")

    first_of_month, late_in_month, start_of_next = (
        [request for request in portal.requests_to("raw") if request[1] == date.fromisoformat(end)]
        for end in ("2026-11-20", "2026-11-30", "2026-12-02")
    )
    assert first_of_month == [(date(2026, 11, 1), date(2026, 11, 20))] * 3  # setup at 10:00, polls at 16:00, 22:00
    assert late_in_month == [(date(2026, 11, 1), date(2026, 11, 30))] * 4  # polls at 04:00, 10:00, 16:00, 22:00
    # 1 December is published at 06:00 on 2 December, so the poll at 04:00 still has November as newest month
    assert start_of_next[0] == (date(2026, 11, 1), date(2026, 12, 2))
    # From then on the newest day is in December, and the statistics end with November
    assert start_of_next[1:] == [(date(2026, 12, 1), date(2026, 12, 2))] * 3


@pytest.mark.parametrize(
    ("reports_demand", "expected_peak"),
    [
        pytest.param(True, "4.1", id="portal_demand"),
        pytest.param(False, "2.912", id="energy_times_four"),
    ],
)
async def test_peak_is_the_demand_the_portal_reports(
    sim: Simulation, portal: FakePortal, reports_demand: bool, expected_peak: str
) -> None:
    """Test the peak comes from the portal's PeakDemand, and from the energy only if the portal has none."""
    portal.reports_demand = reports_demand
    portal.set_demand("2026-11-28 13:00", 2.912)
    portal.set_metered_demand("2026-11-28 13:00", 4.1)

    await sim.start("2026-11-29 10:00")

    assert sim.state("monthly_peak_demand") == expected_peak
    assert sim.state("monthly_peak_demand_time") == "2026-11-28T12:00:00+00:00"


async def test_failed_raw_request_keeps_the_last_peak(sim: Simulation, portal: FakePortal) -> None:
    """Test the peak stays at its last value while the 15-min data fails, and catches up once it is back."""
    portal.set_demand("2026-11-10 18:00", 2.5)
    portal.set_demand("2026-11-12 19:00", 3.0)

    await sim.start("2026-11-11 10:00")
    assert sim.state("monthly_peak_demand") == "2.5"

    portal.fail("raw")
    await sim.run_until("2026-11-14 10:00")
    assert sim.state("monthly_peak_demand") == "2.5"
    assert sim.state("daily_consumption") == "9.6"  # the rest of the poll goes on, 13 November is published

    portal.recover("raw")
    await sim.run_until("2026-11-14 17:00")
    assert sim.state("monthly_peak_demand") == "3.0"
    assert sim.state("monthly_peak_demand_time") == "2026-11-12T18:00:00+00:00"
    assert "unknown" not in sim.history("monthly_peak_demand")


async def test_failed_raw_request_drops_the_peak_of_the_month_before(sim: Simulation, portal: FakePortal) -> None:
    """Test the peak sensors don't show November's peak once December's first day is published without 15-min data."""
    portal.set_demand("2026-11-28 13:00", 2.912)
    await sim.start("2026-11-30 10:00")
    portal.fail("raw")
    await sim.run_until("2026-12-02 10:00")

    assert sim.state("monthly_consumption") == "9.6"  # December's first day
    assert sim.state("monthly_peak_demand") == "unknown"
    assert sim.state("monthly_peak_demand_time") == "unknown"


async def test_restart_keeps_the_peak_only_within_its_month(sim: Simulation, portal: FakePortal) -> None:
    """Test a peak restored after a restart stays while the 15-min data fails, until the next month is published."""
    portal.set_demand("2026-11-28 13:00", 2.912)
    await sim.start("2026-11-30 10:00")
    portal.fail("raw")

    await sim.run_until("2026-12-02 05:00")
    await sim.restart()
    assert sim.state("monthly_peak_demand") == "2.912"  # 1 December is published at 06:00

    await sim.run_until("2026-12-02 08:00")
    await sim.restart()
    assert sim.state("monthly_peak_demand") == "unknown"
    assert sim.state("monthly_peak_demand_time") == "unknown"


async def test_restart_after_a_month_change_drops_the_peak_of_the_month_before(sim: Simulation) -> None:
    """Test a peak restored after Home Assistant was down across a month change never shows in the new month."""
    sim.portal.set_demand("2026-11-28 13:00", 2.912)
    await sim.start("2026-11-30 10:00")
    assert sim.state("monthly_peak_demand") == "2.912"
    before = len(sim.history("monthly_peak_demand"))

    await sim.restart(at="2026-12-03 10:00")

    assert "2.912" not in sim.history("monthly_peak_demand")[before:]
    assert sim.state("monthly_peak_demand") == "0.4"


DEMAND = "netz_noe_smartmeter:at0020000000000000001000000654321_demand"


def _local_timestamp(value: str) -> float:
    """Return the timestamp of a local time, the way statistic rows carry their start."""
    return dt_util.as_timestamp(f"{value}+01:00")  # Vienna in winter


async def test_demand_statistic_has_each_months_and_days_peak(sim: Simulation, portal: FakePortal) -> None:
    """Test the demand statistic puts every peak in the month and day it was measured in.

    The peak sensor carries November's peak into December until December's first
    day is published, so its own statistics would give December November's peak.
    """
    portal.set_demand("2026-11-28 13:00", 2.912)
    portal.set_demand("2026-12-01 15:30", 1.736)

    await sim.start("2026-11-29 10:00")
    await sim.run_until("2026-12-02 12:00")

    months = await sim.statistics(DEMAND, "month", "2026-11-01 00:00", "2027-01-01 00:00", {"max"})
    assert [(row["start"], row["max"]) for row in months] == [
        (_local_timestamp("2026-11-01 00:00"), 2.912),
        (_local_timestamp("2026-12-01 00:00"), 1.736),
    ]
    days = await sim.statistics(DEMAND, "day", "2026-11-27 00:00", "2026-12-02 00:00", {"max"})
    assert [(row["start"], row["max"]) for row in days] == [
        (_local_timestamp("2026-11-27 00:00"), 0.4),
        (_local_timestamp("2026-11-28 00:00"), 2.912),
        (_local_timestamp("2026-11-29 00:00"), 0.4),
        (_local_timestamp("2026-11-30 00:00"), 0.4),
        (_local_timestamp("2026-12-01 00:00"), 1.736),
    ]


async def test_demand_statistic_hour(sim: Simulation, portal: FakePortal) -> None:
    """Test an hour of the demand statistic has the mean, lowest and highest of its four slots."""
    portal.set_demand("2026-11-28 13:00", 2.912)
    portal.set_demand("2026-11-28 13:30", 0.0)

    await sim.start("2026-11-29 10:00")

    hours = await sim.statistics(DEMAND, "hour", "2026-11-28 13:00", "2026-11-28 14:00", {"mean", "min", "max"})
    assert [(row["mean"], row["min"], row["max"]) for row in hours] == [
        (0.928, 0.0, 2.912)
    ]  # (2.912 + 0.4 + 0 + 0.4) / 4


async def _days_with_demand(sim: Simulation, start: str, end: str) -> list[str]:
    """Return the local days the demand statistic has rows for."""
    rows = await sim.statistics(DEMAND, "day", start, end, {"max"})
    return [f"{dt_util.as_local(dt_util.utc_from_timestamp(cast(float, row['start']))):%m-%d}" for row in rows]


async def test_install_mid_month_has_the_whole_month(sim: Simulation, portal: FakePortal) -> None:
    """Test a new install shows the month's peak and imports the month so far, not only the last days."""
    portal.set_demand("2026-11-03 07:00", 2.2)

    await sim.start("2026-11-20 10:00")

    assert sim.state("monthly_peak_demand") == "2.2"
    assert await _days_with_demand(sim, "2026-10-01 00:00", "2026-12-01 00:00") == [
        f"11-{day:02}" for day in range(1, 20)
    ]


async def test_outage_within_the_month_is_caught_up(sim: Simulation, portal: FakePortal) -> None:
    """Test the demand statistic gets the days a failing portal left out, once it works again."""
    await sim.start("2026-11-04 10:00")
    portal.fail("raw")
    await sim.run_until("2026-11-14 10:00")
    portal.recover("raw")
    await sim.run_until("2026-11-14 17:00")

    assert await _days_with_demand(sim, "2026-11-01 00:00", "2026-12-01 00:00") == [
        f"11-{day:02}" for day in range(1, 14)
    ]


async def test_poll_without_data_is_retried_after_30_minutes(sim: Simulation, portal: FakePortal) -> None:
    """Test a short outage during a poll doesn't cost the sensors the six hours until the next one."""
    await sim.start("2026-11-11 10:00")
    for endpoint in ("day", "week", "year", "raw"):
        portal.fail(endpoint)
    await sim.run_until("2026-11-11 16:15")
    assert sim.state("daily_consumption") == "unavailable"

    for endpoint in ("day", "week", "year", "raw"):
        portal.recover(endpoint)
    await sim.run_until("2026-11-11 17:00")

    assert sim.state("daily_consumption") == "9.6"
    assert "unknown" not in sim.history("daily_consumption")


async def test_long_outage_is_retried_once(sim: Simulation, portal: FakePortal) -> None:
    """Test a portal that stays away gets one extra poll, then the regular ones."""
    await sim.start("2026-11-11 10:00")
    for endpoint in ("day", "week", "year", "raw"):
        portal.fail(endpoint)
    before = len(portal.requests_to("day"))

    await sim.run_until("2026-11-12 09:00")

    assert len(portal.requests_to("day")) - before == 4  # 16:00, the retry, then 6 and 12 hours after it


async def test_rate_limited_portal_is_left_alone(sim: Simulation, portal: FakePortal) -> None:
    """Test a portal that limits requests all day is asked eleven times, not every five minutes."""
    await sim.start("2026-11-20 10:00")
    portal.fail("day", NetzNoeRateLimitError("API rate limit exceeded"))
    requests = len(portal.requests)

    await sim.run_until("2026-11-21 16:00", MINUTE)

    assert sim.state("daily_consumption") == "unavailable"
    # At 16:00, then after 5, 5, 10, 20, 40, 80, 160 and 320 minutes, and twice after 6 hours
    assert len(portal.requests) - requests == 11


async def test_sensors_are_back_two_hours_after_maintenance(sim: Simulation, portal: FakePortal) -> None:
    """Test the pause during maintenance stays short enough for the sensors to come back soon."""
    await sim.start("2026-11-20 10:00")
    portal.fail("day", NetzNoeMaintenanceError("Portal is under maintenance"))
    await sim.run_until("2026-11-21 12:30", MINUTE)
    assert sim.state("daily_consumption") == "unavailable"

    portal.recover("day")  # half an hour after the poll at 12:00
    await sim.run_until("2026-11-21 14:01", MINUTE)

    assert sim.state("daily_consumption") == "9.6"


async def test_refreshing_by_hand_does_not_delay_the_next_poll(sim: Simulation, portal: FakePortal) -> None:
    """Test pressing the refresh button again and again during a rate limit leaves the next poll five minutes away."""
    await sim.start("2026-11-20 10:00")
    portal.fail("day", NetzNoeRateLimitError("API rate limit exceeded"))
    for _ in range(8):
        await sim.entry.runtime_data.async_refresh()
    assert sim.state("daily_consumption") == "unavailable"

    portal.recover("day")
    await sim.run_until("2026-11-20 10:06", MINUTE)

    assert sim.state("daily_consumption") == "9.6"


async def test_outage_across_a_month_change_is_caught_up(sim: Simulation, portal: FakePortal) -> None:
    """Test the statistics get the days a long outage left out, also those of the month before."""
    portal.set_demand("2026-11-22 18:00", 4.2)
    await sim.start("2026-11-19 10:00")
    portal.fail("raw")
    await sim.run_until("2026-12-03 10:00")
    portal.recover("raw")
    await sim.run_until("2026-12-03 17:00")

    assert await _days_with_demand(sim, "2026-11-01 00:00", "2026-12-03 00:00") == [
        *(f"11-{day:02}" for day in range(1, 31)),
        "12-01",
        "12-02",
    ]
    months = await sim.statistics(DEMAND, "month", "2026-11-01 00:00", "2027-01-01 00:00", {"max"})
    assert [row["max"] for row in months] == [4.2, 0.4]
    consumption = await sim.statistics(CONSUMPTION, "month", "2026-11-01 00:00", "2026-12-01 00:00", {"change"})
    assert consumption[0]["change"] == pytest.approx(288.95)  # 2880 slots of 0.1, one of 1.05


async def test_daylight_saving_time_ends(sim: Simulation, portal: FakePortal) -> None:
    """Test the 25-hour day: the repeated hour has its own rows, and its peak the right slot."""
    portal.set_demand("2026-10-25 02:30", 2.9)  # the first 02:30, still summer time

    await sim.start("2026-10-26 10:00")

    assert sim.state("monthly_peak_demand") == "2.9"
    assert sim.state("monthly_peak_demand_time") == "2026-10-25T00:30:00+00:00"
    hours = await sim.statistics(DEMAND, "hour", "2026-10-25 00:00", "2026-10-26 00:00", {"max"})
    assert len(hours) == 25
    assert [row["max"] for row in hours].count(2.9) == 1


async def test_year_change(sim: Simulation, portal: FakePortal) -> None:
    """Test the peak moves to January with the first day of the new year, and both years keep their peaks."""
    portal.set_demand("2026-12-30 18:00", 3.1)
    portal.set_demand("2027-01-01 12:00", 2.4)

    await sim.start("2026-12-31 10:00")
    await sim.run_until("2027-01-02 05:00")
    assert sim.state("monthly_peak_demand") == "3.1"
    # 365 days of 9.6 kWh (the 92 and 100 slot days even out), one slot 0.775 instead of 0.1
    assert sim.state("yearly_consumption") == "3504.675"

    await sim.run_until("2027-01-02 12:00")
    assert sim.state("monthly_peak_demand") == "2.4"
    assert sim.state("yearly_consumption") == "10.1"  # 1 January: 96 slots at 0.1 kWh, one of them 0.6
    months = await sim.statistics(DEMAND, "month", "2026-12-01 00:00", "2027-02-01 00:00", {"max"})
    assert [row["max"] for row in months] == [3.1, 2.4]


CONSUMPTION = "netz_noe_smartmeter:at0020000000000000001000000654321"


async def test_backfill_demand_leaves_the_consumption_alone(sim: Simulation, portal: FakePortal) -> None:
    """Test the demand backfill imports the demand history and leaves the consumption statistic alone."""
    portal.set_demand("2025-03-12 19:00", 4.4)
    await sim.start("2026-11-20 10:00")

    response = await sim.call("backfill_statistics", {"statistic": "demand", "start_year": 2025})

    assert response["total_entries"] == 16512  # 688 days from 1 January 2025 to 19 November 2026, DST evens out
    months = await sim.statistics(DEMAND, "month", "2025-01-01 00:00", "2026-12-01 00:00", {"max"})
    assert len(months) == 23
    assert months[2]["max"] == 4.4
    assert len(await _days_with_demand(sim, "2025-01-01 00:00", "2026-12-01 00:00")) == 688
    consumption = await sim.statistics(CONSUMPTION, "day", "2025-01-01 00:00", "2026-12-01 00:00", {"change"})
    assert len(consumption) == 19  # still only what the polls imported, 1 to 19 November


async def test_backfill_keeps_the_hours_the_portal_no_longer_has(sim: Simulation, portal: FakePortal) -> None:
    """Test a backfill corrects the hours the portal has and leaves the older ones, the sum running through both."""
    portal.set_energy("2026-11-15 00:00", None)
    await sim.start("2026-11-20 10:00")
    before = await sim.statistics(CONSUMPTION, "hour", "2026-11-01 00:00", "2026-11-10 11:00", {"state", "sum"})
    assert len(before) == 9 * 24 + 11

    portal.forget_before("2026-11-10 11:00")
    portal.set_energy("2026-11-15 00:00", 0.5)
    response = await sim.call("backfill_statistics", {"start_year": 2026})

    assert response["total_entries"] == 13 + 9 * 24  # from 11:00 on the 10th to the 19th
    assert response["total_kwh"] == 92.0  # 229 hours at 0.4 kWh, one slot of them 0.5 instead of 0.1
    assert await sim.statistics(CONSUMPTION, "hour", "2026-11-01 00:00", "2026-11-10 11:00", {"state", "sum"}) == before
    days = await sim.statistics(CONSUMPTION, "day", "2026-11-01 00:00", "2026-12-01 00:00", {"change", "sum"})
    assert [row["change"] for row in days] == pytest.approx([9.6] * 14 + [10.0] + [9.6] * 4)
    assert days[-1]["sum"] == pytest.approx(19 * 9.6 + 0.4)

    await sim.run_until("2026-11-21 12:00")
    days = await sim.statistics(CONSUMPTION, "day", "2026-11-20 00:00", "2026-12-01 00:00", {"change", "sum"})
    assert [row["change"] for row in days] == pytest.approx([9.6])
    assert days[-1]["sum"] == pytest.approx(20 * 9.6 + 0.4)


async def test_demand_backfill_keeps_the_hours_the_portal_no_longer_has(sim: Simulation, portal: FakePortal) -> None:
    """Test the peaks from before the portal's data stay in the demand statistic."""
    portal.set_demand("2026-11-03 19:00", 4.4)
    await sim.start("2026-11-20 10:00")

    portal.forget_before("2026-11-10 11:00")
    portal.set_demand("2026-11-12 08:00", 3.0)
    _ = await sim.call("backfill_statistics", {"statistic": "demand", "start_year": 2026})

    days = await sim.statistics(DEMAND, "day", "2026-11-01 00:00", "2026-12-01 00:00", {"max"})
    assert [row["max"] for row in days] == [0.4] * 2 + [4.4] + [0.4] * 8 + [3.0] + [0.4] * 7


async def test_backfill_keeps_the_hour_the_portal_has_only_part_of(sim: Simulation, portal: FakePortal) -> None:
    """Test the hour in which the portal's data begins keeps its complete energy and peak."""
    portal.set_demand("2026-11-10 11:00", 4.0)
    await sim.start("2026-11-20 10:00")
    hour = ("hour", "2026-11-10 11:00", "2026-11-10 12:00")
    energy = await sim.statistics(CONSUMPTION, *hour, {"state", "sum"})
    demand = await sim.statistics(DEMAND, *hour, {"mean", "min", "max"})

    portal.forget_before("2026-11-10 11:30")
    _ = await sim.call("backfill_statistics", {"start_year": 2026})
    _ = await sim.call("backfill_statistics", {"statistic": "demand", "start_year": 2026})

    assert await sim.statistics(CONSUMPTION, *hour, {"state", "sum"}) == energy
    assert await sim.statistics(DEMAND, *hour, {"mean", "min", "max"}) == demand
    days = await sim.statistics(CONSUMPTION, "day", "2026-11-01 00:00", "2026-12-01 00:00", {"change"})
    assert [row["change"] for row in days] == pytest.approx([9.6] * 9 + [10.5] + [9.6] * 9)


async def test_backfill_with_only_part_of_a_stored_hour_changes_nothing(sim: Simulation, portal: FakePortal) -> None:
    """Test a portal that only has the end of the last stored hour leaves the statistic as it is."""
    await sim.start("2026-11-20 10:00")
    month = ("hour", "2026-11-01 00:00", "2026-12-01 00:00", {"state", "sum"})
    before = await sim.statistics(CONSUMPTION, *month)

    portal.forget_before("2026-11-19 23:30")
    _ = await sim.call("backfill_statistics", {"start_year": 2026})

    assert await sim.statistics(CONSUMPTION, *month) == before


async def test_backfill_keeps_stored_hours_missing_in_the_middle(sim: Simulation, portal: FakePortal) -> None:
    """Test an hour the portal has no value for keeps the stored one."""
    await sim.start("2026-11-20 10:00")

    for minute in ("00", "15", "30", "45"):
        portal.set_energy(f"2026-11-15 07:{minute}", None)
    response = await sim.call("backfill_statistics", {"start_year": 2026})

    assert response["total_entries"] == 323 * 24 - 1  # 1 January to 19 November, without the lost hour
    days = await sim.statistics(CONSUMPTION, "day", "2026-11-14 00:00", "2026-11-16 23:00", {"change"})
    assert [row["change"] for row in days] == pytest.approx([9.6] * 3)


async def test_backfill_keeps_a_stored_hour_missing_one_value(sim: Simulation, portal: FakePortal) -> None:
    """Test an hour the portal only has three of four values for keeps its stored energy and peak."""
    portal.set_demand("2026-11-15 07:15", 4.0)
    await sim.start("2026-11-20 10:00")
    month = ("hour", "2026-11-01 00:00", "2026-12-01 00:00")
    energy = await sim.statistics(CONSUMPTION, *month, {"state", "sum"})
    demand = await sim.statistics(DEMAND, *month, {"mean", "min", "max"})

    portal.set_energy("2026-11-15 07:15", None)
    _ = await sim.call("backfill_statistics", {"start_year": 2026})
    _ = await sim.call("backfill_statistics", {"statistic": "demand", "start_year": 2026})

    after = await sim.statistics(CONSUMPTION, *month, {"state", "change"})
    assert [row["state"] for row in after] == [row["state"] for row in energy]
    assert [row["change"] for row in after] == pytest.approx([row["state"] for row in energy])
    assert await sim.statistics(DEMAND, *month, {"mean", "min", "max"}) == demand


async def test_backfill_adds_an_hour_missing_one_value(sim: Simulation, portal: FakePortal) -> None:
    """Test an hour without all four values is written where nothing is stored."""
    portal.set_energy("2026-03-10 07:15", None)
    await sim.start("2026-11-20 10:00")

    _ = await sim.call("backfill_statistics", {"start_year": 2026})

    rows = await sim.statistics(CONSUMPTION, "hour", "2026-03-10 06:00", "2026-03-10 09:00", {"change"})
    assert [row["change"] for row in rows] == pytest.approx([0.4, 0.3, 0.4])


async def test_poll_while_a_backfill_is_written_continues_the_new_sum(sim: Simulation, portal: FakePortal) -> None:
    """Test a poll that imports while the recorder still writes a backfill waits for the new running sum."""
    await sim.start("2026-11-20 10:00")
    portal.forget_before("2026-11-10 00:00")
    portal.set_energy("2026-11-15 00:00", 0.5)

    async def poll() -> None:
        sim.freezer.move_to(sim._local("2026-11-21 12:00"))
        records = await portal.get_raw(sim.meter_id, date(2026, 11, 1), date(2026, 11, 21))
        await async_import_raw_statistics(sim.hass, sim.meter_id, records)

    with run_while_statistics_are_written(sim.hass, poll):
        _ = await sim.call("backfill_statistics", {"start_year": 2026})

    days = await sim.statistics(CONSUMPTION, "day", "2026-11-01 00:00", "2026-12-01 00:00", {"change"})
    assert [row["change"] for row in days] == pytest.approx([9.6] * 14 + [10.0] + [9.6] * 5)


async def test_get_peak_demand_per_month(sim: Simulation, portal: FakePortal) -> None:
    """Test the action returns each month's peak and the exact slot, in local time."""
    portal.set_demand("2026-09-14 19:15", 3.2)
    portal.set_demand("2026-10-25 02:30", 2.9)  # the first 02:30 of the day summer time ends
    portal.set_demand("2026-11-28 13:00", 2.912)
    await sim.start("2026-11-29 10:00")

    response = await sim.call("get_peak_demand", {"start": "2026-09-01", "end": "2026-11-30"})

    assert response == {
        "peaks": [
            {"period": "2026-09-01", "demand": 3.2, "time": "2026-09-14T19:15:00+02:00"},
            {"period": "2026-10-01", "demand": 2.9, "time": "2026-10-25T02:30:00+02:00"},
            {"period": "2026-11-01", "demand": 2.912, "time": "2026-11-28T13:00:00+01:00"},
        ]
    }


async def test_get_peak_demand_per_month_covers_whole_months(sim: Simulation, portal: FakePortal) -> None:
    """Test a month's peak covers the whole month, also when the range starts or ends within it."""
    portal.set_demand("2026-10-03 08:00", 2.6)
    portal.set_demand("2026-11-27 20:00", 3.1)
    await sim.start("2026-11-29 10:00")

    response = await sim.call("get_peak_demand", {"start": "2026-10-15", "end": "2026-11-10"})

    assert response == {
        "peaks": [
            {"period": "2026-10-01", "demand": 2.6, "time": "2026-10-03T08:00:00+02:00"},
            {"period": "2026-11-01", "demand": 3.1, "time": "2026-11-27T20:00:00+01:00"},
        ]
    }


async def test_get_peak_demand_with_rejected_credentials(sim: Simulation, portal: FakePortal) -> None:
    """Test the action fails with a Home Assistant error when the portal rejects the login."""
    await sim.start("2026-11-29 10:00")
    portal.fail("raw", NetzNoeAuthError("Invalid credentials"))

    with pytest.raises(HomeAssistantError, match="Reading the 15-min data failed: Invalid credentials"):
        _ = await sim.call("get_peak_demand", {"start": "2026-11-01"})


async def test_get_peak_demand_per_day(sim: Simulation, portal: FakePortal) -> None:
    """Test the action returns each day's peak, the first slot of a day where all are equal."""
    portal.set_demand("2026-11-28 13:00", 2.912)
    await sim.start("2026-11-29 10:00")

    response = await sim.call("get_peak_demand", {"start": "2026-11-27", "end": "2026-11-28", "period": "day"})

    assert response == {
        "peaks": [
            {"period": "2026-11-27", "demand": 0.4, "time": "2026-11-27T00:00:00+01:00"},
            {"period": "2026-11-28", "demand": 2.912, "time": "2026-11-28T13:00:00+01:00"},
        ]
    }


@pytest.mark.parametrize(
    ("data", "message"),
    [
        pytest.param(
            {"start": "2026-11-20", "end": "2026-11-10"}, "End must not be before start", id="end_before_start"
        ),
        pytest.param({"start": "2025-01-01", "end": "2026-01-02"}, "at most 366 days", id="too_long"),
        pytest.param({"start": "2026-11-29"}, "Start must be before today", id="start_today"),
    ],
)
async def test_get_peak_demand_rejects_invalid_ranges(
    sim: Simulation, portal: FakePortal, data: dict[str, object], message: str
) -> None:
    """Test the action refuses ranges it can't answer, before it asks the portal."""
    await sim.start("2026-11-29 10:00")
    requests = len(portal.requests)

    with pytest.raises(ServiceValidationError, match=message):
        _ = await sim.call("get_peak_demand", data)
    assert len(portal.requests) == requests


async def test_peak_sensor_keeps_no_statistics_of_its_own(sim: Simulation) -> None:
    """Test the peak sensor has no state class: its history would put a month's peak into the next month."""
    await sim.start("2026-11-29 10:00")

    state = sim.hass.states.get(sim.entity_id("monthly_peak_demand"))
    assert state is not None
    assert ATTR_STATE_CLASS not in state.attributes


@pytest.mark.parametrize(
    ("data", "consumption_calls", "energy_community_calls"),
    [
        pytest.param({"statistic": "energy_community"}, 0, 1, id="statistic"),
        pytest.param({"energy_community": True}, 0, 1, id="older_flag"),
        pytest.param({}, 1, 0, id="default"),
    ],
)
async def test_backfill_picks_the_statistic(
    sim: Simulation, data: dict[str, object], consumption_calls: int, energy_community_calls: int
) -> None:
    """Test the backfill fills the statistic it was asked for, also with the older energy_community flag."""
    await sim.start("2026-11-29 10:00")

    with (
        patch(f"{SERVICES}.async_backfill_statistics", return_value={"total_entries": 1}) as consumption,
        patch(
            f"{SERVICES}.async_backfill_energy_community_statistics", return_value={"total_entries": 1}
        ) as energy_community,
    ):
        _ = await sim.call("backfill_statistics", data)

    assert (consumption.await_count, energy_community.await_count) == (consumption_calls, energy_community_calls)


@asynccontextmanager
async def _backfill_waiting_for_the_portal(
    sim: Simulation, portal: FakePortal
) -> AsyncGenerator[tuple[asyncio.Task[object], asyncio.Event]]:
    """Start a consumption backfill whose first Raw request gets its answer once the event is set."""
    requested, answer = asyncio.Event(), asyncio.Event()
    get_raw = portal.get_raw

    async def slow_get_raw(meter_id: str, start: date, end: date, *, record_shape: bool = True) -> list[RawRecord]:
        requested.set()
        _ = await answer.wait()
        return await get_raw(meter_id, start, end, record_shape=record_shape)

    with patch.object(portal, "get_raw", slow_get_raw):
        backfill = sim.hass.async_create_task(
            sim.hass.services.async_call(DOMAIN, "backfill_statistics", {"start_year": 2026}, blocking=True)
        )
        _ = await requested.wait()
        assert sim.state("backfill_status") == "running"
        yield backfill, answer


async def test_cancelled_backfill_is_failed(sim: Simulation, portal: FakePortal) -> None:
    """Test the status doesn't stay on running when the script that called the backfill is stopped."""
    await sim.start("2026-11-20 10:00")

    async with _backfill_waiting_for_the_portal(sim, portal) as (backfill, _):
        _ = backfill.cancel()
        with pytest.raises(asyncio.CancelledError):
            _ = await backfill

    assert sim.state("backfill_status") == "failed"
    status = sim.hass.states.get(sim.entity_id("backfill_status"))
    assert status is not None
    assert status.attributes["result"] == "Stopped before it was done"
    _ = await sim.call("backfill_statistics", {"start_year": 2026})
    assert sim.state("backfill_status") == "completed"


async def test_one_backfill_per_meter_at_a_time(sim: Simulation, portal: FakePortal) -> None:
    """Test a second backfill is refused and leaves the status of the running one alone."""
    await sim.start("2026-11-20 10:00")

    async with _backfill_waiting_for_the_portal(sim, portal) as (backfill, answer):
        with pytest.raises(ServiceValidationError, match="already running"):
            _ = await sim.hass.services.async_call(
                DOMAIN, "backfill_statistics", {"statistic": "demand"}, blocking=True
            )
        assert sim.state("backfill_status") == "running"
        answer.set()
        _ = await backfill

    assert sim.state("backfill_status") == "completed"


async def test_reload_stops_the_backfill(sim: Simulation, portal: FakePortal) -> None:
    """Test a backfill ends with its entry, so that the new status is right about nothing running."""
    await sim.start("2026-11-20 10:00")

    async with _backfill_waiting_for_the_portal(sim, portal) as (backfill, answer):
        assert await sim.hass.config_entries.async_unload(sim.entry.entry_id)
        with pytest.raises(HomeAssistantError, match="stopped"):
            _ = await backfill
        answer.set()

    assert await sim.hass.config_entries.async_setup(sim.entry.entry_id)
    await sim.hass.async_block_till_done(wait_background_tasks=True)
    assert sim.state("backfill_status") == "idle"


async def test_backfill_cancelled_while_writing_keeps_the_sum(sim: Simulation, portal: FakePortal) -> None:
    """Test a poll still waits for the new running sum when the backfill is cancelled while the recorder writes it."""
    await sim.start("2026-11-20 10:00")
    portal.set_energy("2026-11-15 00:00", 0.5)

    async def cancel_and_poll() -> None:
        _ = backfill.cancel()
        sim.freezer.move_to(sim._local("2026-11-21 12:00"))
        records = await portal.get_raw(sim.meter_id, date(2026, 11, 1), date(2026, 11, 21))
        await async_import_raw_statistics(sim.hass, sim.meter_id, records)

    with run_while_statistics_are_written(sim.hass, cancel_and_poll):
        backfill = sim.hass.async_create_task(
            sim.hass.services.async_call(DOMAIN, "backfill_statistics", {"start_year": 2026}, blocking=True)
        )
        with pytest.raises(asyncio.CancelledError):
            _ = await backfill
        await sim.hass.async_block_till_done()

    days = await sim.statistics(CONSUMPTION, "day", "2026-11-01 00:00", "2026-12-01 00:00", {"change"})
    assert [row["change"] for row in days] == pytest.approx([9.6] * 14 + [10.0] + [9.6] * 5)


async def test_status_follows_the_writing_after_the_backfill_is_cancelled(sim: Simulation) -> None:
    """Test a backfill cancelled while it writes shows writing until it is done, then its result."""
    await sim.start("2026-11-20 10:00")

    async def cancel() -> None:
        _ = backfill.cancel()

    with run_while_statistics_are_written(sim.hass, cancel):
        backfill = sim.hass.async_create_task(
            sim.hass.services.async_call(DOMAIN, "backfill_statistics", {"start_year": 2026}, blocking=True)
        )
        with pytest.raises(asyncio.CancelledError):
            _ = await backfill
        assert sim.state("backfill_status") == "writing"
        await sim.hass.async_block_till_done(wait_background_tasks=True)

    assert sim.state("backfill_status") == "completed"
    status = sim.hass.states.get(sim.entity_id("backfill_status"))
    assert status is not None
    assert status.attributes["result"] == "7752 entries, 3100.8 kWh"


async def test_backfill_rejects_two_statistics(sim: Simulation) -> None:
    """Test the older energy_community flag can't be combined with another statistic."""
    await sim.start("2026-11-29 10:00")

    with pytest.raises(ServiceValidationError, match="energy_community can't be combined with statistic demand"):
        _ = await sim.call("backfill_statistics", {"statistic": "demand", "energy_community": True})


async def test_get_peak_demand_while_the_portal_fails(sim: Simulation, portal: FakePortal) -> None:
    """Test the action fails with the portal's error instead of returning no peaks."""
    await sim.start("2026-11-29 10:00")
    portal.fail("raw")

    with pytest.raises(HomeAssistantError, match="Raw data for 2026-11-01 to 2026-11-29 failed after 3 retries"):
        _ = await sim.call("get_peak_demand", {"start": "2026-11-01"})
