"""The integration against made-up data, for screenshots and for trying it without a meter.

`launch.py` calls `install` before Home Assistant starts: every Netz NÖ client the
integration creates is then a `DemoPortal`, which answers like the portal does
(`tests/fake_portal.py`) with 400 days of a made-up household's consumption. No
request leaves the container. The data is the same on every run.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import override

from fake_portal import FakePortal
from homeassistant.util import dt as dt_util

DAYS = 400


def _kw(slot: datetime) -> float:
    """Return a made-up household's demand in a 15-min slot starting at a UTC time."""
    local = dt_util.as_local(slot)
    day = random.Random(local.date().toordinal())
    noise = random.Random(int(slot.timestamp()))
    minutes = local.hour * 60 + local.minute
    winter = 1.25 if local.month in (11, 12, 1, 2) else 1.0

    kw = 0.18 if local.hour < 6 else 0.55 if 17 <= local.hour < 22 else 0.3
    kw *= winter * (0.8 + 0.4 * noise.random())
    if 18 * 60 + 30 <= minutes < 19 * 60 + 15:  # dinner
        kw += 1.6 + 1.4 * day.random()
    if local.weekday() >= 5 and 12 * 60 <= minutes < 12 * 60 + 45:  # weekend lunch
        kw += 1.4 + 1.2 * day.random()
    laundry = day.random() < 0.3
    if laundry and 10 * 60 <= minutes < 11 * 60 + 30:
        kw += 1.1 + 0.8 * day.random()
    oven = day.random() < 0.06
    oven_at = 16 * 60 + 15 * day.randrange(14)
    if oven and minutes == oven_at:  # oven and kettle at once, the month's peak on some days
        kw += 3.0 + 2.0 * day.random()
    return round(kw, 3)


@dataclass
class DemoPortal(FakePortal):
    """The portal of a made-up meter with data for the last DAYS days."""

    first_day: date = field(default_factory=lambda: date.today() - timedelta(days=DAYS))

    @override
    def _published(self, day: date) -> bool:
        return day >= self.first_day and super()._published(day)

    @override
    def _energy(self, slot: datetime) -> float:
        return round(_kw(slot) / 4, 4)


def install() -> None:
    """Make the integration use one DemoPortal, and the backfill run without pauses."""
    import custom_components.netz_noe_smartmeter as integration
    from custom_components.netz_noe_smartmeter import config_flow, statistics

    portal = DemoPortal()

    def client(*_args: object, **_kwargs: object) -> DemoPortal:
        return portal

    integration.NetzNoeApi = client  # pyright: ignore[reportPrivateLocalImportUsage]
    config_flow.NetzNoeApi = client  # pyright: ignore[reportPrivateLocalImportUsage]
    statistics.BACKFILL_DELAY_SECONDS = 0
