"""DataUpdateCoordinator for Netz NÖ Smart Meter."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from functools import partial
from typing import cast, override

import aiohttp
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import ConfigEntryAuthFailed
from homeassistant.helpers.update_coordinator import (
    DataUpdateCoordinator,
    UpdateFailed,
)
from homeassistant.util import dt as dt_util

from .api import (
    EnergyCommunityValues,
    NetzNoeApi,
    NetzNoeApiError,
    NetzNoeAuthError,
    NetzNoeLoginError,
    NetzNoeMaintenanceError,
    NetzNoeRateLimitError,
    RawRecord,
    YearResponse,
    energy_community_values,
)
from .const import CONF_METER_ID, DEFAULT_SCAN_INTERVAL_HOURS, DOMAIN, NetzNoeConfigData
from .demand import Peak, demand_from_raw, period_peaks
from .statistics import (
    BackfillState,
    EnergyCommunityDay,
    async_import_demand_statistics,
    async_import_energy_community_statistics,
    async_import_raw_statistics,
    async_imported_until,
    energy_community_day,
)

_LOGGER = logging.getLogger(__name__)

# How long the poll after a failed one waits, in seconds. During maintenance and rate limits it grows: maintenance up to
# 2 hours, so that the sensors are back soon after it, rate limits up to the regular interval.
MAINTENANCE_MAX_PAUSE_SECONDS = 7200
MAINTENANCE_PAUSE_SECONDS = 1800
NO_DATA_PAUSE_SECONDS = 1800
RATE_LIMIT_MAX_PAUSE_SECONDS = DEFAULT_SCAN_INTERVAL_HOURS * 3600
RATE_LIMIT_PAUSE_SECONDS = 300

# Days the portal returns in one Raw request at least, and so the furthest a poll catches up
RAW_MAX_DAYS = 92

_POLL_FATAL_ERRORS = (NetzNoeLoginError, NetzNoeMaintenanceError, NetzNoeRateLimitError)


def _total(values: Sequence[float | None]) -> float | None:
    """Return the rounded sum of the non-null values, or None if there are none."""
    non_null = [v for v in values if v is not None]
    return round(sum(non_null), 3) if non_null else None


def _month_value(values: list[float | None], month: int) -> float | None:
    """Return the rounded value for a month (1-12) from a list of monthly values."""
    value = values[month - 1] if len(values) >= month else None
    return round(value, 3) if value is not None else None


def _week_start(day: date) -> date:
    """Return the Monday of the day's week."""
    return day - timedelta(days=day.weekday())


@dataclass(frozen=True)
class EnergyCommunitySplit:
    """Energy community (EEG) split of a period's consumption.

    self_coverage is the part covered by the community, grid_leftover the rest
    from the supplier, start the first day of the period.
    """

    self_coverage: float | None
    grid_leftover: float | None
    start: date


def _split(
    response: EnergyCommunityValues,
    reduce: Callable[[list[float | None]], float | None],
    start: date,
) -> EnergyCommunitySplit | None:
    """Return the period's energy community split, or None for a meter outside an EEG."""
    self_coverage, grid_leftover = energy_community_values(response)
    return _split_of(self_coverage, grid_leftover, reduce, start)


def _split_of(
    self_coverage: list[float | None],
    grid_leftover: list[float | None],
    reduce: Callable[[list[float | None]], float | None],
    start: date,
) -> EnergyCommunitySplit | None:
    """Return the split of the given values, or None if neither has one."""
    split = EnergyCommunitySplit(reduce(self_coverage), reduce(grid_leftover), start)
    return None if split.self_coverage is None and split.grid_leftover is None else split


@dataclass(frozen=True)
class BackfillProgress:
    """What the Backfill status sensor shows. Replaced as a whole, so the details always belong to the state."""

    state: BackfillState = BackfillState.IDLE
    current_chunk: int = 0
    total_chunks: int | None = None
    records_processed: int = 0
    current_date_range: str | None = None
    result_summary: str | None = None

    @property
    def active(self) -> bool:
        """Return whether a backfill is under way."""
        return self.state in (BackfillState.RUNNING, BackfillState.WRITING)


def _month_peak(newest: date, demand: Mapping[datetime, float], last: Peak | None) -> Peak | None:
    """Return the peak of the newest day's month, or the last known one if the poll has none and it is that month's."""
    if peaks := period_peaks(demand, "month", newest, newest):
        return peaks[0][1]
    if last is not None and dt_util.as_local(last.start).date().replace(day=1) == newest.replace(day=1):
        return last
    return None


@dataclass
class NetzNoeData:
    """Data class holding fetched smart meter data."""

    # Yesterday's 15-min consumption values (kWh each)
    daily_values: list[float] = field(default_factory=list)
    # Timestamps for daily values
    daily_timestamps: list[str | None] = field(default_factory=list)
    # Yesterday's total consumption (kWh) and the day it covers
    daily_total: float | None = None
    daily_date: date | None = None
    # Current week's daily totals (Mon-Sun, from Week endpoint)
    weekly_daily_values: list[float | None] = field(default_factory=list)
    # Current week total consumption (kWh) and its Monday
    weekly_total: float | None = None
    week_start: date | None = None
    # Monthly totals from Year endpoint (12 entries, None for future months)
    monthly_values: list[float | None] = field(default_factory=list)
    # Current month consumption (kWh) and its first day
    monthly_total: float | None = None
    month_start: date | None = None
    # Year-to-date consumption (kWh) and January 1st
    yearly_total: float | None = None
    year_start: date | None = None
    # Previous year monthly totals (for invoice comparison)
    prev_year: int | None = None
    prev_year_monthly_values: list[float | None] = field(default_factory=list)
    # Highest 15-min demand of the newest day's month
    monthly_peak: Peak | None = None
    # Timestamp of the newest data point
    last_data_timestamp: str | None = None
    # Energy community (EEG) split per period, None for meters outside an EEG.
    # The portal publishes the split later than the consumption, so the splits
    # can be from the day before daily_date, and then from the week, month or
    # year before.
    daily_split: EnergyCommunitySplit | None = None
    weekly_split: EnergyCommunitySplit | None = None
    monthly_split: EnergyCommunitySplit | None = None
    yearly_split: EnergyCommunitySplit | None = None

    @property
    def has_energy_community(self) -> bool:
        """Return whether the portal returned an energy community split for any period."""
        return any((self.daily_split, self.weekly_split, self.monthly_split, self.yearly_split))


async def _wait_for_all(*fetches: Awaitable[None]) -> None:
    """Run the fetches in parallel and raise their error once none of them is running any more.

    Rejected credentials win over other errors, because they must not be retried.
    """
    results = await asyncio.gather(*fetches, return_exceptions=True)
    errors = [result for result in results if result is not None]
    if errors:
        raise next((err for err in errors if isinstance(err, NetzNoeAuthError)), errors[0])


class NetzNoeCoordinator(DataUpdateCoordinator[NetzNoeData]):
    """Coordinator to fetch data from Netz NÖ Smart Meter portal."""

    config_entry: ConfigEntry
    api: NetzNoeApi
    session: aiohttp.ClientSession
    meter_id: str
    _failing_since: datetime | None
    _first_refresh: bool
    _energy_community_day: EnergyCommunityDay | None
    _month_peak: Peak | None
    backfill_progress: BackfillProgress

    def __init__(
        self,
        hass: HomeAssistant,
        config_entry: ConfigEntry,
        api: NetzNoeApi,
        session: aiohttp.ClientSession,
    ) -> None:
        """Initialize the coordinator."""
        super().__init__(
            hass,
            _LOGGER,
            name=DOMAIN,
            config_entry=config_entry,
            update_interval=timedelta(hours=DEFAULT_SCAN_INTERVAL_HOURS),
            always_update=False,
        )
        self.api = api
        self.session = session
        config_data = cast(NetzNoeConfigData, cast(object, config_entry.data))
        self.meter_id = config_data[CONF_METER_ID]
        self._failing_since = None
        self._first_refresh = True
        self._energy_community_day = None
        self._month_peak = None
        self.backfill_progress = BackfillProgress()

    @callback
    def async_restore_peak(self, peak: Peak) -> None:
        """Take the peak the sensors showed before a restart, until a poll has the 15-min data.

        The first refresh after setup skips that data, and a failed request
        leaves it out; the peak stays as long as the newest day is in its month.
        """
        if self._month_peak is None and (data := cast(NetzNoeData | None, self.data)) is not None:
            newest = data.daily_date or dt_util.now().date() - timedelta(days=1)
            data.monthly_peak = self._month_peak = _month_peak(newest, {}, peak)

    @override
    async def _async_update_data(self) -> NetzNoeData:
        """Fetch data from the API, remembering since when that fails."""
        try:
            data = await self._poll()
        except UpdateFailed:
            self._failing_since = self._failing_since or dt_util.utcnow()
            raise
        self._failing_since = None
        return data

    async def _poll(self) -> NetzNoeData:
        """Fetch data from the API, its errors as Home Assistant expects them."""
        try:
            return await self._fetch_all_data()
        except NetzNoeAuthError as err:
            raise ConfigEntryAuthFailed("Authentication failed. Check credentials.") from err
        except NetzNoeMaintenanceError as err:
            raise UpdateFailed(
                str(err), retry_after=self._growing_pause(MAINTENANCE_PAUSE_SECONDS, MAINTENANCE_MAX_PAUSE_SECONDS)
            ) from err
        except NetzNoeRateLimitError as err:
            raise UpdateFailed(
                "API rate limit exceeded",
                retry_after=self._growing_pause(RATE_LIMIT_PAUSE_SECONDS, RATE_LIMIT_MAX_PAUSE_SECONDS),
            ) from err
        except NetzNoeApiError as err:
            raise UpdateFailed(f"Error communicating with API: {err}") from err

    def _growing_pause(self, first: int, longest: int) -> float:
        """Return the pause after a failed poll: as long as the polls have been failing, from first up to longest.

        Unlike with a count of failed polls, refreshing by hand meanwhile doesn't make it longer.
        """
        if self._failing_since is None:
            return first
        return min(max(first, (dt_util.utcnow() - self._failing_since).total_seconds()), longest)

    async def _fetch_all_data(self) -> NetzNoeData:
        """Fetch all data from the API in parallel.

        The portal publishes a day only after it has ended, and usually a few
        hours later. The week, month and year sensors are anchored on the day
        the day fetch found, so they keep showing the completed period until
        the first day of the new one is published. A failed day fetch falls
        back to yesterday. The energy community sensors do the same with the
        newest day that has a split, which can be the day before.

        Each helper writes to its own fields on the shared NetzNoeData object.
        _POLL_FATAL_ERRORS propagate once the other requests are done.
        NetzNoeApiError is caught per-endpoint so partial data is preserved,
        but a full refresh without day, week and year data fails. It is retried
        once after 30 minutes, then the next poll is the regular one.

        On the first refresh (during setup), raw data + statistics import are
        skipped to keep setup fast. A full refresh is scheduled right after.
        """
        data = NetzNoeData()
        today = dt_util.now().date()
        full_refresh = not self._first_refresh
        self._first_refresh = False

        await self._fetch_day(data, today)
        newest = data.daily_date or today - timedelta(days=1)

        years: dict[int, YearResponse] = {}
        tasks = [
            self._fetch_week(data, newest),
            self._fetch_current_year(data, newest, years),
            self._fetch_prev_year(data, newest, years),
        ]

        if not full_refresh:
            _LOGGER.debug("First refresh — skipping raw data fetch, will schedule full refresh")
            await _wait_for_all(*tasks)
            return data

        raw_records: list[RawRecord] = []
        await _wait_for_all(self._fetch_raw(today, newest, raw_records), *tasks)
        demand = demand_from_raw(raw_records)
        data.monthly_peak = self._month_peak = _month_peak(newest, demand, self._month_peak)
        _LOGGER.debug("Peak demand since %s: %s", newest.replace(day=1), data.monthly_peak)

        if data.daily_split is None and data.daily_date is not None and self._in_energy_community(data):
            await self._fetch_previous_day_split(data, data.daily_date - timedelta(days=1))
            if data.daily_split is not None:
                await self._use_split_periods_of(data, data.daily_split.start, newest, years)

        # Import raw 15-min data as hourly statistics for Energy Dashboard
        if raw_records:
            try:
                await async_import_raw_statistics(self.hass, self.meter_id, raw_records)
            except Exception:
                _LOGGER.exception("Failed to import statistics")

        if demand:
            try:
                await async_import_demand_statistics(self.hass, self.meter_id, demand)
            except Exception:
                _LOGGER.exception("Failed to import demand statistics")

        if data.daily_split is not None and self._energy_community_day is not None:
            try:
                await async_import_energy_community_statistics(
                    self.hass, self.meter_id, self._energy_community_day, self._fetch_energy_community_day
                )
            except NetzNoeAuthError:
                raise
            except NetzNoeApiError as err:  # also a rate limit: the poll has its data, the next one goes on
                _LOGGER.warning("Energy community statistics are incomplete until the next poll: %s", err)
            except Exception:
                _LOGGER.exception("Failed to import energy community statistics")

        if data.daily_date is None and data.week_start is None and not years:
            raise UpdateFailed(
                "No consumption data", retry_after=NO_DATA_PAUSE_SECONDS if self._failing_since is None else None
            )
        return data

    def _in_energy_community(self, data: NetzNoeData) -> bool:
        """Return whether the meter is in an energy community.

        The week or month has a split, or the previous poll's day had one: on a
        Monday that is also the 1st, the week and month have no split yet either.
        """
        previous = cast(NetzNoeData | None, self.data)
        return (
            data.weekly_split is not None
            or data.monthly_split is not None
            or (previous is not None and previous.daily_split is not None)
        )

    def _use_daily_split(self, data: NetzNoeData, ec_day: EnergyCommunityDay) -> None:
        """Report a day's energy community split as the daily split, and keep the day for the next poll."""
        data.daily_split = _split_of(ec_day.self_coverage, ec_day.grid_leftover, _total, ec_day.day)
        self._energy_community_day = ec_day

    async def _fetch_energy_community_day(self, day: date) -> EnergyCommunityDay | None:
        """Fetch a day's energy community split, None if the portal has none for it."""
        return energy_community_day(day, await self.api.get_day(self.meter_id, day, record_shape=False))

    async def _fetch_day(self, data: NetzNoeData, today: date) -> None:
        """Fetch the newest day (yesterday, or 2 days ago while yesterday is not published yet).

        A failed request does not fall back: reporting an older day again would
        move last_reset backwards and count that day twice.
        """
        for days_ago in (1, 2):
            fetch_date = today - timedelta(days=days_ago)
            try:
                day_data = await self.api.get_day(self.meter_id, fetch_date)
                values = day_data.get("meteredValues") or []
                timestamps = day_data.get("peakDemandTimes") or []
                non_null = [v for v in values if v is not None]

                if non_null:
                    data.daily_values = non_null
                    data.daily_timestamps = timestamps
                    data.daily_total = _total(non_null)
                    data.daily_date = fetch_date
                    if (ec_day := energy_community_day(fetch_date, day_data)) is not None:
                        self._use_daily_split(data, ec_day)

                    non_null_ts = [t for t in timestamps if t is not None]
                    if non_null_ts:
                        data.last_data_timestamp = non_null_ts[-1]
                    _LOGGER.debug("Day data for %s: %.3f kWh", fetch_date, data.daily_total)
                    return
                _LOGGER.debug("No day data for %s, trying older date", fetch_date)
            except _POLL_FATAL_ERRORS:
                raise
            except NetzNoeApiError as err:
                _LOGGER.warning("Failed to fetch day data for %s: %s", fetch_date, err)
                return

    async def _fetch_previous_day_split(self, data: NetzNoeData, day: date) -> None:
        """Use the energy community split of the day before the newest one, fetched only if no poll had it yet."""
        ec_day = self._energy_community_day
        if ec_day is None or ec_day.day != day:
            try:
                ec_day = await self._fetch_energy_community_day(day)
            except _POLL_FATAL_ERRORS:
                raise
            except NetzNoeApiError as err:
                _LOGGER.warning("Failed to fetch energy community data for %s: %s", day, err)
                return
        if ec_day is None:
            _LOGGER.debug("No energy community data for %s either", day)
            return
        self._use_daily_split(data, ec_day)
        _LOGGER.debug("Energy community data from %s, the newest day has none yet", day)

    async def _use_split_periods_of(
        self, data: NetzNoeData, day: date, newest: date, years: dict[int, YearResponse]
    ) -> None:
        """Report the splits of the day's week, month and year where the newest day starts a new one.

        The newest day has no split yet, so the new period has none either. Like
        the consumption sensors, the energy community sensors keep showing the
        completed period, which now includes its last day, until it has one.
        """
        if (year := years.get(day.year)) is not None:
            if (day.year, day.month) != (newest.year, newest.month):
                data.monthly_split = _split(year, partial(_month_value, month=day.month), day.replace(day=1))
            if day.year != newest.year:
                data.yearly_split = _split(year, _total, day.replace(month=1, day=1))

        if (week_start := _week_start(day)) == _week_start(newest):
            return
        try:
            week = await self.api.get_week(
                self.meter_id, week_start, week_start + timedelta(days=7), record_shape=False
            )
        except _POLL_FATAL_ERRORS:
            raise
        except NetzNoeApiError as err:
            _LOGGER.warning("Failed to fetch energy community data for the week of %s: %s", week_start, err)
            return
        data.weekly_split = _split(week, _total, week_start)

    async def _fetch_week(self, data: NetzNoeData, newest: date) -> None:
        """Fetch the week (Mon-Sun) containing the newest day."""
        week_start = _week_start(newest)
        next_week_start = week_start + timedelta(days=7)
        try:
            week_data = await self.api.get_week(self.meter_id, week_start, next_week_start)
            weekly_values = week_data.get("meteredValues") or []
            data.weekly_daily_values = weekly_values
            data.weekly_total = _total(weekly_values)
            data.weekly_split = _split(week_data, _total, week_start)
            data.week_start = week_start
            _LOGGER.debug("Week data from %s: %s kWh", week_start, data.weekly_total)
        except _POLL_FATAL_ERRORS:
            raise
        except NetzNoeApiError as err:
            _LOGGER.warning("Failed to fetch week data: %s", err)

    async def _fetch_current_year(self, data: NetzNoeData, newest: date, years: dict[int, YearResponse]) -> None:
        """Fetch the year containing the newest day for monthly/yearly totals, keeping the response in years."""
        try:
            year_data = await self.api.get_year(self.meter_id, newest.year)
            years[newest.year] = year_data
            monthly = year_data.get("values") or []
            data.monthly_values = monthly

            data.monthly_total = _month_value(monthly, newest.month)
            if data.monthly_total is not None:
                data.month_start = newest.replace(day=1)
                data.monthly_split = _split(year_data, partial(_month_value, month=newest.month), data.month_start)
            data.yearly_total = _total(monthly)
            data.year_start = newest.replace(month=1, day=1)
            data.yearly_split = _split(year_data, _total, data.year_start)
        except _POLL_FATAL_ERRORS:
            raise
        except NetzNoeApiError as err:
            _LOGGER.warning("Failed to fetch year data: %s", err)

    async def _fetch_prev_year(self, data: NetzNoeData, newest: date, years: dict[int, YearResponse]) -> None:
        """Fetch the year before the newest day for invoice comparison, keeping the response in years."""
        prev_year = newest.year - 1
        try:
            prev_data = await self.api.get_year(self.meter_id, prev_year, record_shape=False)
            years[prev_year] = prev_data
            prev_monthly = prev_data.get("values") or []
            data.prev_year = prev_year
            data.prev_year_monthly_values = prev_monthly
            _LOGGER.debug("Previous year %d data fetched", prev_year)
        except _POLL_FATAL_ERRORS:
            raise
        except NetzNoeApiError as err:
            _LOGGER.debug("No previous year data for %d: %s", prev_year, err)

    async def _fetch_raw(self, today: date, newest: date, records: list[RawRecord]) -> None:
        """Add the 15-min data to records, from where the statistics end or the newest day's month if earlier.

        It is one request. The month's peak needs the whole month. After an
        outage the statistics catch up at most RAW_MAX_DAYS; the backfill fills
        in anything older.
        """
        raw_start = newest.replace(day=1)
        try:
            imported = await async_imported_until(self.hass, self.meter_id)
        except Exception:
            _LOGGER.exception("Failed to read where the statistics of %s end", self.config_entry.title)
            imported = None
        if imported is not None:
            oldest = today - timedelta(days=RAW_MAX_DAYS)
            if (imported_day := dt_util.as_local(imported).date()) < oldest:
                _LOGGER.warning(
                    "The statistics of %s end on %s; catching up the last %d days, backfill_statistics adds the rest",
                    self.config_entry.title,
                    imported_day,
                    RAW_MAX_DAYS,
                )
            raw_start = min(raw_start, max(imported_day, oldest))
        try:
            records.extend(await self.api.get_raw(self.meter_id, raw_start, today))
        except _POLL_FATAL_ERRORS:
            raise
        except NetzNoeApiError as err:
            _LOGGER.warning("Failed to fetch raw data: %s", err)


type NetzNoeConfigEntry = ConfigEntry[NetzNoeCoordinator]
