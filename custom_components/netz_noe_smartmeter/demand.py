"""15-min demand, the basis of the demand charge.

The portal reports each 15-min slot's demand in kW as PeakDemand on the raw
records. Peaks of any period, and the hourly demand statistic, come from it.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Literal

from homeassistant.components.recorder.models import StatisticData
from homeassistant.util import dt as dt_util

from .api import RawRecord

SLOT = timedelta(minutes=15)

type PeakPeriod = Literal["day", "month"]


@dataclass(frozen=True)
class Peak:
    """The highest 15-min demand of a period and the start of its slot."""

    demand: float
    start: datetime


def slot_start(endtime: str | None) -> datetime | None:
    """Return the start of the slot a raw record's Endtime ends, in UTC.

    The portal writes Endtime in UTC without an offset.
    """
    if endtime is None or (end := dt_util.parse_datetime(endtime)) is None:
        return None
    return (end if end.tzinfo else end.replace(tzinfo=UTC)) - SLOT


def hour_start(slot: datetime) -> datetime:
    """Return the start of the hour a slot is in."""
    return slot.replace(minute=0, second=0, microsecond=0)


def demand_from_raw(records: list[RawRecord]) -> dict[datetime, float]:
    """Return each slot's demand in kW, keyed by the start of the slot.

    The portal's PeakDemand, or the slot's energy times four where it has none.
    """
    demand: dict[datetime, float] = {}
    for record in records:
        if (start := slot_start(record.get("Endtime"))) is None:
            continue
        if (kw := record.get("PeakDemand")) is None and (kwh := record.get("MeasuredValue")) is not None:
            kw = kwh * 4
        if kw is not None:
            demand[start] = kw
    return demand


def period_bounds(period: PeakPeriod, first: date, last: date) -> tuple[date, date]:
    """Return the first day of first's day or month and the day after last's ends."""
    if period == "day":
        return first, last + timedelta(days=1)
    return first.replace(day=1), (last.replace(day=1) + timedelta(days=32)).replace(day=1)


def period_peaks(
    demand: Mapping[datetime, float], period: PeakPeriod, first: date, last: date
) -> list[tuple[date, Peak]]:
    """Return the first day and the peak of each local day or month from first to last that has data.

    Of equal peaks the earliest slot counts.
    """

    def period_of(day: date) -> date:
        return day if period == "day" else day.replace(day=1)

    period_first, after_last = period_bounds(period, first, last)
    start = dt_util.as_utc(dt_util.start_of_local_day(period_first))
    end = dt_util.as_utc(dt_util.start_of_local_day(after_last))
    highest: dict[date, tuple[float, datetime]] = {}
    for slot, kw in demand.items():
        if not start <= slot < end:
            continue
        key = period_of(dt_util.as_local(slot).date())
        if (best := highest.get(key)) is None or kw > best[0] or (kw == best[0] and slot < best[1]):
            highest[key] = (kw, slot)
    return [(key, Peak(round(kw, 3), slot)) for key, (kw, slot) in sorted(highest.items())]


def hourly_demand(demand: Mapping[datetime, float]) -> list[StatisticData]:
    """Return the mean, lowest and highest demand of each hour, oldest first.

    The mean is over the slots the hour has, so a missing slot does not pull it down.
    """
    hours: dict[datetime, list[float]] = {}
    for slot in sorted(demand):
        hours.setdefault(hour_start(slot), []).append(demand[slot])
    return [
        StatisticData(
            start=hour, mean=round(sum(values) / len(values), 3), min=round(min(values), 3), max=round(max(values), 3)
        )
        for hour, values in hours.items()
    ]
