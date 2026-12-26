"""A stand-in for NetzNoeApi that answers like the Netz NÖ portal, for scenario tests.

It holds one meter's 15-min consumption and serves it the way the portal does,
checked against the real portal in December 2026:

- A day is published as a whole, some hours after it ended (`publish_delay`).
  Until then Day returns empty lists, Raw returns no records, Week and Year
  return None for it.
- Day lists a local day's slots from local midnight: 92, 96 or 100 of them.
- Day `peakDemandTimes` and Raw `Endtime` are slot ends in UTC without offset.
- Raw `PeakDemand` is the slot's demand in kW: energy times four on the meter
  that was checked. `set_metered_demand` makes it differ, `reports_demand`
  leaves it out.
- Raw and Week end dates are exclusive.

Every slot uses `base_kwh` unless a test sets it with `set_demand` or
`set_energy`, so the expected values in a test come from what it set.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

from homeassistant.util import dt as dt_util

from custom_components.netz_noe_smartmeter.api import (
    DayResponse,
    NetzNoeApiError,
    RawRecord,
    ResponseShape,
    WeekResponse,
    YearResponse,
)

SLOT = timedelta(minutes=15)


def _portal_time(moment: datetime) -> str:
    """Format a moment like the portal does: UTC without offset."""
    return dt_util.as_utc(moment).replace(tzinfo=None).isoformat()


def local_slot(value: str) -> datetime:
    """Return the start of the slot at a local time like "2026-11-28 13:00", in UTC."""
    parsed = dt_util.parse_datetime(value)
    assert parsed is not None
    return dt_util.as_utc(parsed.replace(tzinfo=dt_util.get_default_time_zone()))


@dataclass
class FakePortal:
    """One meter's data on the portal."""

    base_kwh: float = 0.1
    publish_delay: timedelta = timedelta(hours=6)
    reports_demand: bool = True
    oldest_slot: datetime | None = None
    energy: dict[datetime, float | None] = field(default_factory=dict)
    metered_demand: dict[datetime, float] = field(default_factory=dict)
    failures: dict[str, NetzNoeApiError] = field(default_factory=dict)
    requests: list[tuple[str, date, date]] = field(default_factory=list)
    response_shapes: dict[str, ResponseShape] = field(default_factory=dict)
    _day_totals: dict[date, float | None] = field(default_factory=dict, repr=False)

    def set_energy(self, slot_start: str, kwh: float) -> None:
        """Set the energy of the slot starting at a local time."""
        self.energy[local_slot(slot_start)] = kwh
        self._day_totals.clear()

    def set_demand(self, slot_start: str, kw: float) -> None:
        """Set the demand of the slot starting at a local time."""
        self.set_energy(slot_start, kw / 4)

    def set_metered_demand(self, slot_start: str, kw: float) -> None:
        """Set the PeakDemand the portal reports for a slot, independent of its energy."""
        self.metered_demand[local_slot(slot_start)] = kw

    def forget_before(self, slot_start: str) -> None:
        """Drop everything before a local time, like the portal, which had about three years in December 2026."""
        self.oldest_slot = local_slot(slot_start)
        self._day_totals.clear()

    def lose(self, slot_start: str) -> None:
        """Report no energy for the slot starting at a local time until `set_energy`."""
        self.energy[local_slot(slot_start)] = None
        self._day_totals.clear()

    def fail(self, endpoint: str, error: NetzNoeApiError | None = None) -> None:
        """Make every request to an endpoint (day, week, year, raw) fail until `recover`."""
        self.failures[endpoint] = error or NetzNoeApiError("HTTP 500")

    def recover(self, endpoint: str) -> None:
        """Let requests to an endpoint succeed again."""
        _ = self.failures.pop(endpoint, None)

    def requests_to(self, endpoint: str) -> list[tuple[date, date]]:
        """Return the date ranges requested from an endpoint."""
        return [(start, end) for name, start, end in self.requests if name == endpoint]

    # -- the NetzNoeApi interface --

    async def authenticate(self) -> None:
        """Log in, which always works."""

    async def logout(self) -> None:
        """Log out."""

    async def get_day(self, meter_id: str, day: date, *, record_shape: bool = True) -> DayResponse:
        """Return a day's 15-min values."""
        self._request("day", day, day + timedelta(days=1))
        if not self._published(day):
            return {"meteredValues": [], "peakDemandTimes": []}
        slots = list(self._slots(day))
        return {
            "meteredValues": [self._energy(slot) for slot in slots],
            "peakDemandTimes": [_portal_time(slot + SLOT) for slot in slots],
        }

    async def get_raw(
        self, meter_id: str, start_date: date, end_date: date, *, record_shape: bool = True
    ) -> list[RawRecord]:
        """Return the 15-min records of the published days in a range, end date exclusive."""
        self._request("raw", start_date, end_date)
        records: list[RawRecord] = []
        for day in _days(start_date, end_date):
            if not self._published(day):
                break
            records.extend(
                {
                    "MeasuredValue": self._energy(slot),
                    "PeakDemand": self._demand(slot),
                    "Endtime": _portal_time(slot + SLOT),
                }
                for slot in self._slots(day)
            )
        return records

    async def get_week(
        self, meter_id: str, start_date: date, end_date: date, *, record_shape: bool = True
    ) -> WeekResponse:
        """Return daily totals for a range, end date exclusive."""
        self._request("week", start_date, end_date)
        return {"meteredValues": [self._day_total(day) for day in _days(start_date, end_date)]}

    async def get_year(self, meter_id: str, year: int, *, record_shape: bool = True) -> YearResponse:
        """Return monthly totals."""
        self._request("year", date(year, 1, 1), date(year + 1, 1, 1))
        values: list[float | None] = []
        for month in range(1, 13):
            end = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
            totals = [total for day in _days(date(year, month, 1), end) if (total := self._day_total(day)) is not None]
            values.append(round(sum(totals), 3) if totals else None)
        return {"values": values}

    # -- portal behaviour --

    def _request(self, endpoint: str, start: date, end: date) -> None:
        self.requests.append((endpoint, start, end))
        if (error := self.failures.get(endpoint)) is not None:
            raise error

    def _published(self, day: date) -> bool:
        end_of_day = dt_util.start_of_local_day(day + timedelta(days=1))
        return dt_util.utcnow() >= end_of_day + self.publish_delay

    def _slots(self, day: date) -> Iterator[datetime]:
        slot = dt_util.as_utc(dt_util.start_of_local_day(day))
        end = dt_util.as_utc(dt_util.start_of_local_day(day + timedelta(days=1)))
        while slot < end:
            if self.oldest_slot is None or slot >= self.oldest_slot:
                yield slot
            slot += SLOT

    def _energy(self, slot: datetime) -> float | None:
        return self.energy.get(slot, self.base_kwh)

    def _demand(self, slot: datetime) -> float | None:
        if not self.reports_demand:
            return None
        energy = self._energy(slot)
        return self.metered_demand.get(slot, None if energy is None else round(energy * 4, 3))

    def _day_total(self, day: date) -> float | None:
        if not self._published(day):
            return None
        if day not in self._day_totals:
            values = [energy for slot in self._slots(day) if (energy := self._energy(slot)) is not None]
            self._day_totals[day] = round(sum(values), 3) if values else None
        return self._day_totals[day]


def _days(start: date, end: date) -> Iterator[date]:
    day = start
    while day < end:
        yield day
        day += timedelta(days=1)
