"""Statistics import for Netz NÖ Smart Meter."""

from __future__ import annotations

import asyncio
import logging
import math
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from functools import partial
from typing import TypedDict, cast

from homeassistant.components.recorder.models import (
    StatisticData,
    StatisticMeanType,
    StatisticMetaData,
)
from homeassistant.components.recorder.statistics import (
    StatisticsRow,
    async_add_external_statistics,
    get_last_statistics,
    statistics_during_period,
)
from homeassistant.core import HomeAssistant
from homeassistant.helpers.recorder import get_instance
from homeassistant.util import dt as dt_util
from homeassistant.util import slugify
from homeassistant.util.hass_dict import HassKey

from .api import (
    EnergyCommunityValues,
    NetzNoeApi,
    NetzNoeApiError,
    NetzNoeAuthError,
    NetzNoeLoginError,
    NetzNoeMaintenanceError,
    RawRecord,
    YearResponse,
    energy_community_values,
)
from .const import CONF_STATISTIC_ID, DOMAIN, NetzNoeConfigData
from .demand import demand_from_raw, hour_start, hourly_demand, period_bounds, slot_start

_LOGGER = logging.getLogger(__name__)


class BackfillState(StrEnum):
    """What a meter's backfill is doing: idle until the first one, then running, writing and completed or failed."""

    IDLE = "idle"
    RUNNING = "running"
    WRITING = "writing"
    COMPLETED = "completed"
    FAILED = "failed"


# Gets (state, current step, estimated steps, values so far, what is being fetched)
type ProgressCallback = Callable[[BackfillState, int, int, int, str], None]

# Backfill settings
BACKFILL_CHUNK_DAYS = 30
BACKFILL_CHUNK_MAX_RETRIES = 3
BACKFILL_DELAY_SECONDS = 3
BACKFILL_MAX_DELAY_SECONDS = 120
# Writing all hours of a meter takes the recorder a while on slow hardware
BACKFILL_RECORDER_TIMEOUT_SECONDS = 300
# The portal has no data before this year
EARLIEST_DATA_YEAR = 2015

# Days the energy community import covers at most, one request each, for example after an outage
ENERGY_COMMUNITY_CATCH_UP_DAYS = 31
# The newest of them, where a day without a split may still get one
ENERGY_COMMUNITY_LATE_DAYS = 5

RECORDER_TIMEOUT_ERROR = "The recorder did not confirm writing the statistics"
SLOTS_PER_HOUR = 4

_RUNNING_SUM_LOCK: HassKey[asyncio.Lock] = HassKey(f"{DOMAIN}_running_sum")


class EnergyCommunityBackfillResult(TypedDict, total=False):
    """Return type of async_backfill_energy_community_statistics."""

    error: str
    total_entries: int
    hours_before_joining: int
    days_fetched: int
    self_coverage_kwh: float
    grid_leftover_kwh: float
    start: str
    end: str


class BackfillResult(TypedDict, total=False):
    """Return type of async_backfill_statistics and async_backfill_demand_statistics; the demand has no kWh.

    Counts what the portal returned, not the stored hours that stay.
    """

    error: str
    total_entries: int
    total_15min_intervals: int
    total_kwh: float
    start: str
    end: str
    chunks_fetched: int


@dataclass(frozen=True)
class EnergyCommunityDay:
    """The 15-min energy community split of one day, in the portal's order from local midnight."""

    day: date
    self_coverage: list[float | None]
    grid_leftover: list[float | None]


@dataclass(frozen=True)
class _EnergyCommunitySeries:
    """One energy community statistic: its ID suffix, name suffix and the values it takes from a day."""

    key: str
    name: str
    values: Callable[[EnergyCommunityDay], list[float | None]]


ENERGY_COMMUNITY_SERIES: tuple[_EnergyCommunitySeries, ...] = (
    _EnergyCommunitySeries("self_coverage", "Eigendeckung", lambda day: day.self_coverage),
    _EnergyCommunitySeries("grid_leftover", "Restnetzbezug", lambda day: day.grid_leftover),
)


def energy_community_day(day: date, response: EnergyCommunityValues) -> EnergyCommunityDay | None:
    """Return the day's energy community split, or None while the portal has none for it."""
    self_coverage, grid_leftover = energy_community_values(response)
    if all(value is None for value in (*self_coverage, *grid_leftover)):
        return None
    return EnergyCommunityDay(day, self_coverage, grid_leftover)


def statistic_id_for(meter_id: str) -> str:
    """Return the external statistic ID for a meter."""
    return f"{DOMAIN}:{slugify(meter_id)}"


def _metadata(statistic_id: str, name: str) -> StatisticMetaData:
    """Return the metadata of an hourly energy statistic."""
    return StatisticMetaData(
        source=DOMAIN,
        statistic_id=statistic_id,
        name=name,
        unit_of_measurement="kWh",
        has_mean=False,
        has_sum=True,
        mean_type=StatisticMeanType.NONE,
        unit_class="energy",
    )


def _demand_metadata(hass: HomeAssistant, meter_id: str) -> StatisticMetaData:
    """Build the metadata of the hourly demand statistic, named after the entry like the others."""
    return StatisticMetaData(
        source=DOMAIN,
        statistic_id=f"{statistic_id_for(meter_id)}_demand",
        name=f"{_entry_title(hass, meter_id)} Leistung",
        unit_of_measurement="kW",
        has_mean=True,
        has_sum=False,
        mean_type=StatisticMeanType.ARITHMETIC,
        unit_class="power",
    )


def _entry_title(hass: HomeAssistant, meter_id: str) -> str:
    """Return the title of the meter's config entry, the name of its statistics."""
    entry = hass.config_entries.async_entry_for_domain_unique_id(DOMAIN, meter_id)
    return entry.title if entry else f"Smart Meter {meter_id}"


def _build_metadata(hass: HomeAssistant, meter_id: str) -> StatisticMetaData:
    """Build the statistics metadata (shared between incremental and backfill).

    The statistic ID is stored in the config entry, since a meter set up before
    0.2.0 keeps the statistic all meters shared back then. The name is the entry
    title, so renamed entries (e.g. "Bezug") show up in the Energy Dashboard.
    """
    entry = hass.config_entries.async_entry_for_domain_unique_id(DOMAIN, meter_id)
    statistic_id = statistic_id_for(meter_id)
    if entry:
        statistic_id = cast(NetzNoeConfigData, cast(object, entry.data)).get(CONF_STATISTIC_ID, statistic_id)
    return _metadata(statistic_id, _entry_title(hass, meter_id))


def _energy_community_metadata(hass: HomeAssistant, meter_id: str) -> list[StatisticMetaData]:
    """Build the metadata of the energy community statistics, in ENERGY_COMMUNITY_SERIES order.

    The IDs come from the meter id, not the stored statistic ID: a meter that kept
    the statistic all meters shared before 0.2.0 must not share these.
    """
    title = _entry_title(hass, meter_id)
    return [
        _metadata(f"{statistic_id_for(meter_id)}_{series.key}", f"{title} {series.name}")
        for series in ENERGY_COMMUNITY_SERIES
    ]


def _parse_raw_to_intervals(
    raw_records: list[RawRecord],
    skip_before: datetime | None = None,
) -> dict[datetime, Decimal]:
    """Return the raw records' energy keyed by the start of their 15-min slot, from skip_before on."""
    intervals: dict[datetime, Decimal] = {}
    for record in raw_records:
        if (value := record.get("MeasuredValue")) is None or (start := slot_start(record.get("Endtime"))) is None:
            continue
        if skip_before is None or start >= skip_before:
            intervals[start] = Decimal(str(value))
    return intervals


def _energy_community_intervals(
    days: list[EnergyCommunityDay],
    series: _EnergyCommunitySeries,
    skip_before: datetime | None = None,
) -> dict[datetime, Decimal]:
    """Return a series' 15-min values keyed by interval start (UTC).

    The portal lists a day's values from local midnight, so the position gives
    the interval, also on the days the clocks change.
    """
    intervals: dict[datetime, Decimal] = {}
    for day in days:
        day_start = dt_util.as_utc(dt_util.start_of_local_day(day.day))
        for index, value in enumerate(series.values(day)):
            interval_start = day_start + timedelta(minutes=15 * index)
            if value is not None and (skip_before is None or interval_start >= skip_before):
                intervals[interval_start] = Decimal(str(value))
    return intervals


def _aggregate_to_hourly(
    intervals: Mapping[datetime, Decimal],
) -> dict[datetime, Decimal]:
    """Aggregate 15-min intervals into hourly sums.

    HA statistics require timestamps at the top of the hour (minute=0, second=0).
    Each hour bucket sums the up-to-4 fifteen-minute intervals within it.
    E.g. 10:00, 10:15, 10:30, 10:45 all map to the 10:00 hour.
    """
    hourly: dict[datetime, Decimal] = {}
    for ts, value in intervals.items():
        hour = hour_start(ts)
        hourly[hour] = hourly.get(hour, Decimal(0)) + value
    return hourly


def _cumulative_statistics(
    hourly: dict[datetime, Decimal], running_sum: Decimal
) -> tuple[list[StatisticData], Decimal]:
    """Return the hourly rows in order with their running sum, and the final sum."""
    statistics: list[StatisticData] = []
    for ts in sorted(hourly):
        running_sum += hourly[ts]
        statistics.append(StatisticData(start=ts, state=float(hourly[ts]), sum=float(running_sum)))
    return statistics, running_sum


def _running_sum_lock(hass: HomeAssistant) -> asyncio.Lock:
    """Return the lock to hold from reading a running sum until the rows that continue it are queued.

    A backfill holds it until the recorder has written its rows. A poll that
    read the sum in between would continue the old one.
    """
    return hass.data.setdefault(_RUNNING_SUM_LOCK, asyncio.Lock())


async def _get_last_sum_and_end(
    hass: HomeAssistant,
    statistic_id: str,
) -> tuple[Decimal, datetime | None]:
    """Query the last imported statistic to get the running sum and end time."""
    last_stats = await get_instance(hass).async_add_executor_job(
        get_last_statistics, hass, 1, statistic_id, True, {"sum", "state"}
    )

    running_sum = Decimal(0)
    last_end: datetime | None = None

    if last_stats and last_stats.get(statistic_id):
        last = last_stats[statistic_id][0]
        sum_val = last.get("sum")
        if sum_val is not None:
            running_sum = Decimal(str(sum_val))
        end_val = cast(object, last.get("end"))
        if isinstance(end_val, int | float):
            last_end = dt_util.utc_from_timestamp(end_val)
        elif isinstance(end_val, datetime):
            last_end = end_val

    return running_sum, last_end


async def async_import_raw_statistics(
    hass: HomeAssistant,
    meter_id: str,
    raw_records: list[RawRecord],
) -> None:
    """Import raw 15-min data as hourly statistics (incremental, called by coordinator)."""
    if not raw_records:
        return

    metadata = _build_metadata(hass, meter_id)
    async with _running_sum_lock(hass):
        running_sum, last_end = await _get_last_sum_and_end(hass, metadata["statistic_id"])
        if last_end:
            _LOGGER.debug(
                "Resuming statistics import: last_sum=%.3f, last_end=%s",
                running_sum,
                last_end,
            )

        intervals = _parse_raw_to_intervals(raw_records, skip_before=last_end)
        if not intervals:
            _LOGGER.debug("No new data to import")
            return

        hourly = _aggregate_to_hourly(intervals)
        _LOGGER.debug(
            "Aggregated %d 15-min intervals into %d hourly buckets",
            len(intervals),
            len(hourly),
        )

        statistics, running_sum = _cumulative_statistics(hourly, running_sum)

        _LOGGER.info(
            "Importing %d statistics entries (%s to %s, sum=%.3f kWh)",
            len(statistics),
            statistics[0]["start"],
            statistics[-1]["start"],
            float(running_sum),
        )
        async_add_external_statistics(hass, metadata, statistics)


async def async_import_demand_statistics(hass: HomeAssistant, meter_id: str, demand: Mapping[datetime, float]) -> None:
    """Import the 15-min demand as hourly statistics, resuming after the last imported hour."""
    metadata = _demand_metadata(hass, meter_id)
    _, last_end = await _get_last_sum_and_end(hass, metadata["statistic_id"])
    statistics = hourly_demand({slot: kw for slot, kw in demand.items() if last_end is None or slot >= last_end})
    if not statistics:
        return
    _LOGGER.debug(
        "Importing %d demand statistics entries (%s to %s)",
        len(statistics),
        statistics[0]["start"],
        statistics[-1]["start"],
    )
    async_add_external_statistics(hass, metadata, statistics)


async def async_import_energy_community_statistics(
    hass: HomeAssistant,
    meter_id: str,
    newest: EnergyCommunityDay,
    fetch_day: Callable[[date], Awaitable[EnergyCommunityDay | None]],
) -> None:
    """Import the energy community split up to the newest day as hourly statistics (incremental).

    The import resumes after the last imported hour, at most
    ENERGY_COMMUNITY_CATCH_UP_DAYS back, and gets the days missing before the
    newest one from fetch_day. The portal publishes the split later than the
    consumption, so nothing is imported while one of the last
    ENERGY_COMMUNITY_LATE_DAYS has none; the next poll tries again. An older
    day without a split won't get one anymore and is skipped.
    """
    metadata = _energy_community_metadata(hass, meter_id)
    last_stats = await asyncio.gather(*(_get_last_sum_and_end(hass, meta["statistic_id"]) for meta in metadata))

    older: list[EnergyCommunityDay] = []
    recent: list[EnergyCommunityDay] = []
    if all(last_end is not None for _, last_end in last_stats):
        resume = dt_util.as_local(min(cast(datetime, last_end) for _, last_end in last_stats)).date()
        oldest = max(resume, newest.day - timedelta(days=ENERGY_COMMUNITY_CATCH_UP_DAYS - 1))
        oldest_late = max(resume, newest.day - timedelta(days=ENERGY_COMMUNITY_LATE_DAYS - 1))

        # First, so that waiting for a late day doesn't repeat the requests for the older ones on every poll
        for missing in _days_between(oldest_late, newest.day):
            if (day := await fetch_day(missing)) is None:
                _LOGGER.debug("No energy community data for %s yet", missing)
                return
            recent.append(day)

        if resume < oldest:
            _LOGGER.warning(
                "The energy community statistics of the meter ending in %s end on %s;"
                + " catching up the last %d days, backfill_statistics adds the rest",
                meter_id[-4:],
                resume,
                ENERGY_COMMUNITY_CATCH_UP_DAYS,
            )
        try:
            for missing in _days_between(oldest, oldest_late):
                await asyncio.sleep(BACKFILL_DELAY_SECONDS)
                if (day := await fetch_day(missing)) is not None:
                    older.append(day)
        except NetzNoeApiError:
            await _import_energy_community_days(hass, metadata, older)  # the next poll goes on from there
            raise
    await _import_energy_community_days(hass, metadata, [*older, *recent, newest])


def _days_between(start: date, end: date) -> list[date]:
    """Return the days from start up to but not including end."""
    return [start + timedelta(days=number) for number in range((end - start).days)]


async def _import_energy_community_days(
    hass: HomeAssistant, metadata: list[StatisticMetaData], days: list[EnergyCommunityDay]
) -> None:
    """Import the days as hourly statistics, on top of the last sum and after the last hour of each statistic.

    Both are read right before, because a backfill can rewrite the statistics while the days are fetched.
    """
    async with _running_sum_lock(hass):
        last_stats = await asyncio.gather(*(_get_last_sum_and_end(hass, meta["statistic_id"]) for meta in metadata))
        for series, meta, (running_sum, last_end) in zip(ENERGY_COMMUNITY_SERIES, metadata, last_stats, strict=True):
            intervals = _energy_community_intervals(days, series, skip_before=last_end)
            if not intervals:
                continue
            statistics, running_sum = _cumulative_statistics(_aggregate_to_hourly(intervals), running_sum)
            _LOGGER.debug(
                "Importing %d %s statistics entries (%s to %s, sum=%.3f kWh)",
                len(statistics),
                series.key,
                statistics[0]["start"],
                statistics[-1]["start"],
                float(running_sum),
            )
            async_add_external_statistics(hass, meta, statistics)


async def async_apply_statistic_names(hass: HomeAssistant, meter_id: str) -> None:
    """Write the metadata now, so a renamed entry shows its new name right away.

    An import without rows only updates the metadata. Otherwise the name would
    change with the next import that has new data, up to a day later. The
    energy community statistics are only written if they exist, so meters
    outside an energy community don't get empty ones.
    """
    async_add_external_statistics(hass, _build_metadata(hass, meter_id), [])
    async_add_external_statistics(hass, _demand_metadata(hass, meter_id), [])
    for meta in _energy_community_metadata(hass, meter_id):
        if await async_statistic_has_data(hass, meta["statistic_id"]):
            async_add_external_statistics(hass, meta, [])


async def async_imported_until(hass: HomeAssistant, meter_id: str) -> datetime | None:
    """Return the end of the last hour the consumption and the demand statistic both have, None if neither has rows.

    A statistic without rows doesn't count: right after an upgrade the demand
    statistic is empty, and the consumption still catches up.
    """
    ends = await asyncio.gather(
        _get_last_sum_and_end(hass, _build_metadata(hass, meter_id)["statistic_id"]),
        _get_last_sum_and_end(hass, _demand_metadata(hass, meter_id)["statistic_id"]),
    )
    return min((end for _, end in ends if end is not None), default=None)


async def async_statistic_has_data(hass: HomeAssistant, statistic_id: str) -> bool:
    """Return whether the statistic has at least one row."""
    _, last_end = await _get_last_sum_and_end(hass, statistic_id)
    return last_end is not None


async def _async_statistic_diagnostics(hass: HomeAssistant, statistic_id: str) -> dict[str, object]:
    """Return the ID, last sum and end of a statistic."""
    last_sum, last_end = await _get_last_sum_and_end(hass, statistic_id)
    return {
        "statistic_id": statistic_id,
        "last_sum": float(last_sum),
        "last_end": last_end.isoformat() if last_end else None,
    }


async def async_get_statistics_diagnostics(hass: HomeAssistant, meter_id: str) -> dict[str, object]:
    """Return the ID, last sum and end of the meter's statistics."""
    meter, demand, *energy_community = await asyncio.gather(
        _async_statistic_diagnostics(hass, _build_metadata(hass, meter_id)["statistic_id"]),
        _async_statistic_diagnostics(hass, _demand_metadata(hass, meter_id)["statistic_id"]),
        *(
            _async_statistic_diagnostics(hass, meta["statistic_id"])
            for meta in _energy_community_metadata(hass, meter_id)
        ),
    )
    return {
        **meter,
        "demand": demand,
        "energy_community": {
            series.key: diagnostics
            for series, diagnostics in zip(ENERGY_COMMUNITY_SERIES, energy_community, strict=True)
        },
    }


async def _detect_earliest_data(
    api: NetzNoeApi,
    meter_id: str,
) -> tuple[int, int] | None:
    """Auto-detect the earliest year/month with data via the Year endpoint.

    Returns (year, month) or None if no data found. A failed login or
    maintenance aborts; other errors are retried and then raise, because
    skipping the year would leave its data out of the backfill.
    """
    for year in range(EARLIEST_DATA_YEAR, dt_util.now().date().year + 1):
        if (response := await _fetch_year(api, meter_id, year)) is None:
            raise NetzNoeApiError(
                f"Looking for the earliest data failed for {year} after {BACKFILL_CHUNK_MAX_RETRIES} retries;"
                + " set start_year to skip the search"
            )
        for month, value in enumerate(response.get("values") or [], start=1):
            if value is not None and value > 0:
                return year, month
        await asyncio.sleep(BACKFILL_DELAY_SECONDS)
    return None


async def _fetch_with_retries[T](
    fetch: Callable[[], Awaitable[T]],
    label: str,
    fatal: tuple[type[NetzNoeApiError], ...] = (),
) -> T | None:
    """Call fetch, retrying API errors with a growing delay; None once BACKFILL_CHUNK_MAX_RETRIES attempts failed.

    Errors in fatal are raised, and so are rejected credentials: retrying them could lock the account.
    """
    delay = BACKFILL_DELAY_SECONDS
    for attempt in range(1, BACKFILL_CHUNK_MAX_RETRIES + 1):
        try:
            return await fetch()
        except (NetzNoeAuthError, *fatal):
            raise
        except NetzNoeApiError as err:
            delay = min(delay * 2, BACKFILL_MAX_DELAY_SECONDS)
            _LOGGER.warning(
                "Backfill of %s failed (attempt %d/%d), backing off %ds: %s",
                label,
                attempt,
                BACKFILL_CHUNK_MAX_RETRIES,
                delay,
                err,
            )
        if attempt < BACKFILL_CHUNK_MAX_RETRIES:
            await asyncio.sleep(delay)
    return None


async def _fetch_year(api: NetzNoeApi, meter_id: str, year: int) -> YearResponse | None:
    """Return the Year response, or None if the request keeps failing; a failed login or maintenance raises."""
    return await _fetch_with_retries(
        partial(api.get_year, meter_id, year, record_shape=False),
        f"year {year}",
        fatal=(NetzNoeLoginError, NetzNoeMaintenanceError),
    )


async def _async_recorder_caught_up(hass: HomeAssistant) -> None:
    """Wait until the recorder has done everything it was told so far; TimeoutError if it has not in time.

    Clearing no statistics changes nothing, but unlike an import the recorder confirms it.
    """
    done_event = asyncio.Event()

    def _done() -> None:
        _ = hass.loop.call_soon_threadsafe(done_event.set)

    get_instance(hass).async_clear_statistics([], on_done=_done)
    async with asyncio.timeout(BACKFILL_RECORDER_TIMEOUT_SECONDS):
        _ = await done_event.wait()


@dataclass(frozen=True)
class _BackfilledStatistic:
    """The hourly rows a backfill has for a statistic, without a sum, and which of the hours lack a 15-min value."""

    metadata: StatisticMetaData
    rows: list[StatisticData]
    incomplete: set[datetime]


def _backfilled_energy(metadata: StatisticMetaData, slots: Mapping[datetime, Decimal]) -> _BackfilledStatistic:
    """Return the hourly energy of the 15-min slots."""
    rows = [StatisticData(start=hour, state=float(kwh)) for hour, kwh in _aggregate_to_hourly(slots).items()]
    return _BackfilledStatistic(metadata, rows, _incomplete_hours(slots))


def _incomplete_hours(slots: Iterable[datetime]) -> set[datetime]:
    """Return the hours of the 15-min slots that don't have all four."""
    return {hour for hour, count in Counter(map(hour_start, slots)).items() if count < SLOTS_PER_HOUR}


def _continue_stored_sum(stored: dict[datetime, StatisticsRow], rows: list[StatisticData]) -> list[StatisticData]:
    """Return the rows with a sum that continues the stored one.

    Hours before the first row stay as they are. Later hours that only the
    statistic has keep their energy and get a new sum, so they are returned too.
    """
    hourly = {row["start"]: Decimal(str(row.get("state") or 0)) for row in rows}
    first = min(hourly)
    running_sum = Decimal(0)
    later: dict[datetime, Decimal] = {}
    for start, row in stored.items():
        if start < first:
            running_sum = Decimal(str(row.get("sum") or 0))
        else:
            later[start] = Decimal(str(row.get("state") or 0))
    statistics, _ = _cumulative_statistics(later | hourly, running_sum)
    return statistics


async def _async_stored_hours(hass: HomeAssistant, statistic_id: str) -> dict[datetime, StatisticsRow]:
    """Return a statistic's hours by their start, oldest first."""
    rows = await get_instance(hass).async_add_executor_job(
        statistics_during_period,
        hass,
        dt_util.utc_from_timestamp(0),
        None,
        {statistic_id},
        "hour",
        None,
        {"state", "sum"},
    )
    return {dt_util.utc_from_timestamp(cast(float, row.get("start"))): row for row in rows.get(statistic_id, [])}


async def _async_write_over_stored(hass: HomeAssistant, backfilled: _BackfilledStatistic) -> None:
    """Queue a statistic's rows; an hour that lacks a 15-min value does not replace a stored one."""
    stored = await _async_stored_hours(hass, backfilled.metadata["statistic_id"])
    kept = backfilled.incomplete & stored.keys()
    rows = [row for row in backfilled.rows if row["start"] not in kept]
    if not rows:
        return
    _LOGGER.info("Writing %d hours, %d were stored before", len(rows), len(stored))
    if backfilled.metadata["has_sum"]:
        rows = _continue_stored_sum(stored, rows)
    async_add_external_statistics(hass, backfilled.metadata, rows)


async def _async_write_backfill(hass: HomeAssistant, statistics: list[_BackfilledStatistic]) -> str | None:
    """Write what a backfill fetched, to the end even if the backfill is cancelled; an error message if it fails.

    Otherwise the lock on the running sums would be released with the rows still waiting in the recorder.
    """
    return await asyncio.shield(hass.async_create_task(_async_write_all(hass, statistics)))


async def _async_write_all(hass: HomeAssistant, statistics: list[_BackfilledStatistic]) -> str | None:
    """Write the statistics over the stored hours; an error message if the recorder hangs.

    Nothing is cleared: the portal only keeps about three years, and older
    hours exist nowhere else. The recorder has to catch up first, so that the
    hours an import added during the backfill get their new sum too.
    """
    try:
        async with _running_sum_lock(hass):
            await _async_recorder_caught_up(hass)
            for backfilled in statistics:
                await _async_write_over_stored(hass, backfilled)
            await _async_recorder_caught_up(hass)
    except TimeoutError:
        _LOGGER.error(RECORDER_TIMEOUT_ERROR)
        return RECORDER_TIMEOUT_ERROR
    return None


@dataclass(frozen=True)
class RawHistory[V]:
    """Each 15-min slot's value in a date range, keyed by the slot start, and in how many requests it came."""

    values: dict[datetime, V]
    chunks: int


async def async_fetch_raw_history[V](
    api: NetzNoeApi,
    meter_id: str,
    start_date: date,
    end_date: date,
    parse: Callable[[list[RawRecord]], dict[datetime, V]],
    progress_callback: ProgressCallback | None = None,
) -> RawHistory[V] | str:
    """Fetch the raw data from start_date to end_date (exclusive) and parse it; an error message if that fails.

    Fetches in 30-day chunks with 3-second delays between requests to avoid
    rate limits, and parses each chunk as it arrives, so a backfill of years
    holds the values and not the records. progress_callback gets (state,
    chunk, estimated chunks, values so far, date range) after each chunk.
    """
    estimated_chunks = max(1, math.ceil((end_date - start_date).days / BACKFILL_CHUNK_DAYS))
    values: dict[datetime, V] = {}
    chunk_start = start_date
    chunks = 0
    while chunk_start < end_date:
        chunk_end = min(chunk_start + timedelta(days=BACKFILL_CHUNK_DAYS), end_date)
        chunk = await _fetch_with_retries(
            partial(api.get_raw, meter_id, chunk_start, chunk_end, record_shape=False),
            f"chunk {chunk_start} to {chunk_end}",
        )
        if chunk is None:
            error = f"Raw data for {chunk_start} to {chunk_end} failed after {BACKFILL_CHUNK_MAX_RETRIES} retries"
            _LOGGER.error("%s", error)
            return error

        values.update(parse(chunk))
        chunks += 1
        _LOGGER.debug("Raw chunk %d: %s to %s, %d records", chunks, chunk_start, chunk_end, len(chunk))
        if progress_callback:
            progress_callback(
                BackfillState.RUNNING, chunks, estimated_chunks, len(values), f"{chunk_start} to {chunk_end}"
            )

        chunk_start = chunk_end
        if chunk_start < end_date:
            await asyncio.sleep(BACKFILL_DELAY_SECONDS)

    return RawHistory(values, chunks)


async def _async_fetch_backfill_history[V](
    api: NetzNoeApi,
    meter_id: str,
    start_year: int | None,
    parse: Callable[[list[RawRecord]], dict[datetime, V]],
    progress_callback: ProgressCallback | None,
) -> RawHistory[V] | str:
    """Fetch the raw data from start_year, or the earliest data, up to yesterday; an error message if that fails."""
    if start_year is not None:
        start_date = date(start_year, 1, 1)
        _LOGGER.info("Using provided start year: %d", start_year)
    else:
        _LOGGER.info("Auto-detecting earliest available data...")
        result = await _detect_earliest_data(api, meter_id)
        if result is None:
            _LOGGER.warning("No historical data found")
            return "No historical data found"
        start_date = date(result[0], result[1], 1)

    _LOGGER.info("Backfilling from %s to %s", start_date, dt_util.now().date())
    return await async_fetch_raw_history(api, meter_id, start_date, dt_util.now().date(), parse, progress_callback)


async def async_backfill_statistics(
    hass: HomeAssistant,
    api: NetzNoeApi,
    meter_id: str,
    start_year: int | None = None,
    progress_callback: ProgressCallback | None = None,
) -> BackfillResult:
    """Bring the consumption statistic up to date with the raw data since start_year, or the earliest data.

    Hours the portal does not return stay as they are.

    progress_callback gets (state, current_chunk, estimated_total, values_so_far, date_range_str).
    """
    _LOGGER.info("Starting historical backfill for meter ending in %s", meter_id[-4:])
    history = await _async_fetch_backfill_history(api, meter_id, start_year, _parse_raw_to_intervals, progress_callback)
    if isinstance(history, str):
        return BackfillResult(error=history)
    if not history.values:
        _LOGGER.warning("Backfill produced no data")
        return BackfillResult(error="No raw data returned")

    # Aggregate 15-min intervals into hourly sums (HA requires top-of-hour timestamps)
    hourly = _aggregate_to_hourly(history.values)
    _LOGGER.info("Aggregated %d 15-min intervals into %d hourly buckets", len(history.values), len(hourly))
    first, last, total = min(hourly), max(hourly), float(sum(hourly.values()))

    if progress_callback:
        progress_callback(
            BackfillState.WRITING, history.chunks, history.chunks, len(history.values), "Writing statistics"
        )
    if error := await _async_write_backfill(
        hass, [_backfilled_energy(_build_metadata(hass, meter_id), history.values)]
    ):
        return BackfillResult(error=error)
    _LOGGER.info(
        "Backfill complete: the portal had %d hours (%s to %s, total=%.3f kWh)", len(hourly), first, last, total
    )
    return BackfillResult(
        total_entries=len(hourly),
        total_15min_intervals=len(history.values),
        total_kwh=round(total, 3),
        start=str(first),
        end=str(last),
        chunks_fetched=history.chunks,
    )


async def async_backfill_demand_statistics(
    hass: HomeAssistant,
    api: NetzNoeApi,
    meter_id: str,
    start_year: int | None = None,
    progress_callback: ProgressCallback | None = None,
) -> BackfillResult:
    """Bring the demand statistic up to date with the raw data since start_year, or the earliest data.

    Leaves the consumption statistic as it is. progress_callback gets the same
    arguments as for async_backfill_statistics.
    """
    _LOGGER.info("Starting demand backfill for meter ending in %s", meter_id[-4:])
    history = await _async_fetch_backfill_history(api, meter_id, start_year, demand_from_raw, progress_callback)
    if isinstance(history, str):
        return BackfillResult(error=history)
    statistics = hourly_demand(history.values)
    if not statistics:
        _LOGGER.warning("Demand backfill produced no data")
        return BackfillResult(error="No raw data returned")

    if progress_callback:
        progress_callback(
            BackfillState.WRITING, history.chunks, history.chunks, len(history.values), "Writing statistics"
        )
    backfilled = _BackfilledStatistic(_demand_metadata(hass, meter_id), statistics, _incomplete_hours(history.values))
    if error := await _async_write_backfill(hass, [backfilled]):
        return BackfillResult(error=error)
    _LOGGER.info(
        "Demand backfill complete: the portal had %d hours (%s to %s)",
        len(statistics),
        statistics[0]["start"],
        statistics[-1]["start"],
    )
    return BackfillResult(
        total_entries=len(statistics),
        start=str(statistics[0]["start"]),
        end=str(statistics[-1]["start"]),
        chunks_fetched=history.chunks,
    )


def _months_by_split(year: int, response: YearResponse) -> tuple[list[date], set[date]]:
    """Return the first days of the months with a split, and of those with consumption but no split.

    A month with a consumption of zero counts as one the portal has nothing for.
    """
    split = energy_community_values(response)
    consumption = response.get("values") or []
    with_split: list[date] = []
    without_split: set[date] = set()
    for number in range(1, 13):
        month = date(year, number, 1)
        if any(value is not None for series in split for value in series[number - 1 : number]):
            with_split.append(month)
        elif any(consumption[number - 1 : number]):
            without_split.add(month)
    return with_split, without_split


async def _energy_community_backfill_days(
    api: NetzNoeApi, meter_id: str, today: date, start_year: int | None, oldest_year: int
) -> tuple[list[date], set[date]]:
    """Return the days up to yesterday of the months with a split, and the months with consumption but no split.

    Walks back the Year endpoint from the current year until a year has no
    split, or to start_year. The current year has none yet in its first days.
    If there are days to fetch, the months without a split are looked up
    further back, down to oldest_year.
    Like the year detection of the consumption backfill, a failed login or
    maintenance aborts; other errors are retried and then raise.
    """
    days: list[date] = []
    months_without_split: set[date] = set()
    year = today.year
    for year in range(today.year, max(start_year or EARLIEST_DATA_YEAR, EARLIEST_DATA_YEAR) - 1, -1):
        if (response := await _fetch_year(api, meter_id, year)) is None:
            raise NetzNoeApiError("Energy community backfill failed to find the months with data")
        with_split, without_split = _months_by_split(year, response)
        months_without_split |= without_split
        days[:0] = [
            day for month in with_split for day in _days_between(*period_bounds("month", month, month)) if day < today
        ]
        await asyncio.sleep(BACKFILL_DELAY_SECONDS)
        if not with_split and year < today.year:
            break
    if days:
        months_without_split |= await _months_without_split_before(api, meter_id, year, oldest_year)
    return days, months_without_split


async def _months_without_split_before(api: NetzNoeApi, meter_id: str, year: int, oldest_year: int) -> set[date]:
    """Return the months with consumption but no split in the years before year, down to oldest_year.

    A year the portal keeps failing for ends the search, leaving the earlier months out.
    """
    months: set[date] = set()
    for earlier in range(year - 1, max(oldest_year, EARLIEST_DATA_YEAR) - 1, -1):
        if (response := await _fetch_year(api, meter_id, earlier)) is None:
            break
        _, without_split = _months_by_split(earlier, response)
        months |= without_split
        await asyncio.sleep(BACKFILL_DELAY_SECONDS)
    return months


def _hours_before_joining(
    stored: dict[datetime, StatisticsRow],
    boundary: datetime,
    days_without_split: set[date],
    months_without_split: set[date],
) -> list[StatisticData]:
    """Return the stored consumption hours before boundary that the portal shows without a split."""
    rows: list[StatisticData] = []
    for start, row in stored.items():
        local = dt_util.as_local(start).date()
        if start < boundary and (local in days_without_split or local.replace(day=1) in months_without_split):
            rows.append(StatisticData(start=start, state=float(row.get("state") or 0)))
    return rows


async def async_backfill_energy_community_statistics(
    hass: HomeAssistant,
    api: NetzNoeApi,
    meter_id: str,
    start_year: int | None = None,
    progress_callback: ProgressCallback | None = None,
) -> EnergyCommunityBackfillResult:
    """Backfill the energy community split as hourly statistics.

    Only the Day endpoint has the 15-min split, so this makes one request per
    day of the months the Year endpoint shows a split for, up to yesterday.
    Before the meter joined, all of its consumption was remaining grid
    consumption, so the grid leftover statistic also gets the consumption
    statistic's hours from before the first split. Only hours of a month or
    day for which the portal shows consumption without a split are copied;
    what it no longer has, or was not asked about, is not. Neither are the
    newest days, whose split can still come: a later run copies them.
    progress_callback gets (state, day number, number of days, 15-min values
    so far, day).
    """
    _LOGGER.info("Starting energy community backfill for meter ending in %s", meter_id[-4:])
    today = dt_util.now().date()
    stored = await _async_stored_hours(hass, _build_metadata(hass, meter_id)["statistic_id"])
    oldest_year = dt_util.as_local(min(stored)).year if stored else today.year
    days, months_without_split = await _energy_community_backfill_days(api, meter_id, today, start_year, oldest_year)

    fetched: list[EnergyCommunityDay] = []
    days_without_split: set[date] = set()
    values = 0
    for number, day in enumerate(days, start=1):
        response = await _fetch_with_retries(partial(api.get_day, meter_id, day, record_shape=False), str(day))
        if response is None:
            error = f"Energy community backfill failed for {day} after {BACKFILL_CHUNK_MAX_RETRIES} retries"
            _LOGGER.error("%s", error)
            return EnergyCommunityBackfillResult(error=error)
        if (ec_day := energy_community_day(day, response)) is not None:
            fetched.append(ec_day)
            values += sum(value is not None for value in ec_day.self_coverage)
        elif any(response.get("meteredValues") or []):
            days_without_split.add(day)
        if progress_callback:
            progress_callback(BackfillState.RUNNING, number, len(days), values, str(day))
        await asyncio.sleep(BACKFILL_DELAY_SECONDS)

    metadata = _energy_community_metadata(hass, meter_id)
    intervals = {series.key: _energy_community_intervals(fetched, series) for series in ENERGY_COMMUNITY_SERIES}
    hourly = {key: _aggregate_to_hourly(slots) for key, slots in intervals.items()}
    hours = sorted({hour for series_hours in hourly.values() for hour in series_hours})
    if not hours:
        _LOGGER.warning("No energy community data found")
        return EnergyCommunityBackfillResult(error="No energy community data found")

    if progress_callback:
        progress_callback(BackfillState.WRITING, len(days), len(days), values, "Writing statistics")
    self_coverage, grid_leftover = (
        _backfilled_energy(meta, intervals[series.key])
        for series, meta in zip(ENERGY_COMMUNITY_SERIES, metadata, strict=True)
    )
    # The portal keeps about three years, so the first split can be a stored hour it no longer returns. The self
    # coverage statistic has it: unlike the grid leftover, it never gets the hours from before joining.
    stored_split = await _async_stored_hours(hass, self_coverage.metadata["statistic_id"])
    # Like for the poll, a day without a split among the newest ones may still get one
    late = dt_util.as_utc(dt_util.start_of_local_day(today - timedelta(days=ENERGY_COMMUNITY_LATE_DAYS)))
    before_joining = _hours_before_joining(
        stored, min([hours[0], late, *stored_split]), days_without_split, months_without_split
    )
    grid_leftover = replace(grid_leftover, rows=before_joining + grid_leftover.rows)
    if error := await _async_write_backfill(hass, [self_coverage, grid_leftover]):
        return EnergyCommunityBackfillResult(error=error)
    _LOGGER.info(
        "Energy community backfill complete: %d hours (%s to %s), %d hours before joining from the consumption",
        len(hours),
        hours[0],
        hours[-1],
        len(before_joining),
    )
    return EnergyCommunityBackfillResult(
        total_entries=len(hours),
        hours_before_joining=len(before_joining),
        days_fetched=len(days),
        self_coverage_kwh=round(float(sum(hourly["self_coverage"].values())), 3),
        grid_leftover_kwh=round(float(sum(hourly["grid_leftover"].values())), 3),
        start=str(hours[0]),
        end=str(hours[-1]),
    )
