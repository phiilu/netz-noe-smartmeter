"""Actions of the Netz NÖ Smart Meter integration."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import date, timedelta
from enum import StrEnum
from typing import TYPE_CHECKING, Final, Literal, NotRequired, TypedDict, cast

if TYPE_CHECKING:
    import probatio as vol
else:
    try:
        import probatio as vol
    except ImportError:  # pragma: no cover - Home Assistant before 2026.9, run by tests-minimum
        import voluptuous as vol
from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import HomeAssistant, ServiceCall, ServiceResponse, SupportsResponse, callback
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.util import dt as dt_util

from .api import NetzNoeApiError
from .const import DOMAIN
from .coordinator import NetzNoeConfigEntry, NetzNoeCoordinator
from .demand import demand_from_raw, period_peaks
from .sensor import SIGNAL_BACKFILL_PROGRESS
from .statistics import (
    BackfillResult,
    EnergyCommunityBackfillResult,
    async_backfill_demand_statistics,
    async_backfill_energy_community_statistics,
    async_backfill_statistics,
    async_fetch_raw_history,
)

ATTR_CONFIG_ENTRY_ID: Final = "config_entry_id"
ATTR_END: Final = "end"
ATTR_ENERGY_COMMUNITY: Final = "energy_community"
ATTR_PERIOD: Final = "period"
ATTR_START: Final = "start"
ATTR_START_YEAR: Final = "start_year"
ATTR_STATISTIC: Final = "statistic"
MAX_PEAK_DEMAND_DAYS = 366
PEAK_DEMAND_PERIODS = ("day", "month")
SERVICE_BACKFILL = "backfill_statistics"
SERVICE_GET_PEAK_DEMAND = "get_peak_demand"


class BackfillStatistic(StrEnum):
    """The statistics backfill_statistics can rebuild."""

    CONSUMPTION = "consumption"
    DEMAND = "demand"
    ENERGY_COMMUNITY = "energy_community"


class _BackfillCall(TypedDict):
    """A backfill_statistics call's data, as its schema validates it."""

    config_entry_id: NotRequired[str]
    start_year: NotRequired[int]
    statistic: NotRequired[BackfillStatistic]
    energy_community: bool


class _PeakDemandCall(TypedDict):
    """A get_peak_demand call's data, as its schema validates it."""

    config_entry_id: NotRequired[str]
    start: date
    end: NotRequired[date]
    period: Literal["day", "month"]


@callback
def async_setup_services(hass: HomeAssistant) -> None:
    """Register the integration's actions."""

    async def handle_backfill(call: ServiceCall) -> ServiceResponse:
        """Handle the backfill_statistics service call."""
        call_data = cast(_BackfillCall, cast(object, call.data))
        statistic = _backfill_statistic(call_data)
        coord: NetzNoeCoordinator = _get_loaded_entry(hass, call_data.get(ATTR_CONFIG_ENTRY_ID)).runtime_data

        def on_progress(state: str, chunk: int, total: int, records: int, date_range: str) -> None:
            """Update backfill progress on coordinator and notify sensor."""
            coord.backfill_progress.state = state
            coord.backfill_progress.current_chunk = chunk
            coord.backfill_progress.total_chunks = total
            coord.backfill_progress.records_processed = records
            coord.backfill_progress.current_date_range = date_range if date_range else None
            async_dispatcher_send(hass, SIGNAL_BACKFILL_PROGRESS)

        coord.backfill_progress.state = "running"
        coord.backfill_progress.current_chunk = 0
        coord.backfill_progress.total_chunks = None
        coord.backfill_progress.records_processed = 0
        coord.backfill_progress.current_date_range = None
        coord.backfill_progress.result_summary = None
        async_dispatcher_send(hass, SIGNAL_BACKFILL_PROGRESS)

        result: BackfillResult | EnergyCommunityBackfillResult
        try:
            result = await _backfill(statistic)(
                hass,
                coord.api,
                coord.meter_id,
                start_year=call_data.get(ATTR_START_YEAR),
                progress_callback=on_progress,
            )
        except NetzNoeApiError as err:
            result = BackfillResult(error=str(err))
        except Exception:
            coord.backfill_progress.state = "failed"
            coord.backfill_progress.result_summary = "Unexpected error during backfill"
            async_dispatcher_send(hass, SIGNAL_BACKFILL_PROGRESS)
            raise

        if "error" in result:
            coord.backfill_progress.state = "failed"
            coord.backfill_progress.result_summary = result["error"]
            async_dispatcher_send(hass, SIGNAL_BACKFILL_PROGRESS)
            raise HomeAssistantError(result["error"])

        total_entries = result.get("total_entries", 0)
        coord.backfill_progress.state = "completed"
        if "self_coverage_kwh" in result:
            coord.backfill_progress.result_summary = (
                f"{total_entries} entries, {result['self_coverage_kwh']} kWh energy community share"
            )
        elif "total_kwh" in result:
            coord.backfill_progress.result_summary = f"{total_entries} entries, {result['total_kwh']} kWh"
        else:
            coord.backfill_progress.result_summary = f"{total_entries} entries"
        async_dispatcher_send(hass, SIGNAL_BACKFILL_PROGRESS)

        return cast(ServiceResponse, cast(object, result))

    hass.services.async_register(  # pyright: ignore[reportUnknownMemberType]
        DOMAIN,
        SERVICE_BACKFILL,
        handle_backfill,
        schema=vol.Schema(
            {
                vol.Optional(ATTR_CONFIG_ENTRY_ID): cv.string,
                vol.Optional(ATTR_START_YEAR): vol.Coerce(int),
                vol.Optional(ATTR_STATISTIC): vol.Coerce(BackfillStatistic),
                vol.Optional(ATTR_ENERGY_COMMUNITY, default=False): cv.boolean,
            }
        ),
        supports_response=SupportsResponse.OPTIONAL,
    )

    async def handle_get_peak_demand(call: ServiceCall) -> ServiceResponse:
        """Return the peak demand of each day or month in a date range; months are always whole."""
        call_data = cast(_PeakDemandCall, cast(object, call.data))
        today = dt_util.now().date()
        first = call_data[ATTR_START]
        last = call_data.get(ATTR_END) or today - timedelta(days=1)
        if first >= today:
            raise ServiceValidationError("Start must be before today: the portal publishes a day after it ends")
        if last < first:
            raise ServiceValidationError("End must not be before start")
        if (last - first).days + 1 > MAX_PEAK_DEMAND_DAYS:
            raise ServiceValidationError(f"A call covers at most {MAX_PEAK_DEMAND_DAYS} days")
        coord = _get_loaded_entry(hass, call_data.get(ATTR_CONFIG_ENTRY_ID)).runtime_data

        period = call_data[ATTR_PERIOD]
        fetch_first, after_last = first, last + timedelta(days=1)
        if period == "month":
            fetch_first, after_last = first.replace(day=1), (last.replace(day=1) + timedelta(days=32)).replace(day=1)
        try:
            history = await async_fetch_raw_history(
                coord.api, coord.meter_id, fetch_first, min(after_last, today), demand_from_raw
            )
        except NetzNoeApiError as err:
            raise HomeAssistantError(f"Reading the 15-min data failed: {err}") from err
        if isinstance(history, str):
            raise HomeAssistantError(history)
        return {
            "peaks": [
                {"period": start.isoformat(), "demand": peak.demand, "time": dt_util.as_local(peak.start).isoformat()}
                for start, peak in period_peaks(history.values, period, first, last)
            ]
        }

    hass.services.async_register(  # pyright: ignore[reportUnknownMemberType]
        DOMAIN,
        SERVICE_GET_PEAK_DEMAND,
        handle_get_peak_demand,
        schema=vol.Schema(
            {
                vol.Optional(ATTR_CONFIG_ENTRY_ID): cv.string,
                vol.Required(ATTR_START): cv.date,
                vol.Optional(ATTR_END): cv.date,
                vol.Optional(ATTR_PERIOD, default="month"): vol.In(PEAK_DEMAND_PERIODS),
            }
        ),
        supports_response=SupportsResponse.ONLY,
    )


def _backfill_statistic(call_data: _BackfillCall) -> BackfillStatistic:
    """Return which statistic a backfill call rebuilds; energy_community is the older way to ask for that one."""
    statistic = call_data.get(ATTR_STATISTIC)
    if call_data[ATTR_ENERGY_COMMUNITY]:
        if statistic not in (None, BackfillStatistic.ENERGY_COMMUNITY):
            raise ServiceValidationError(f"energy_community can't be combined with statistic {statistic}")
        return BackfillStatistic.ENERGY_COMMUNITY
    return statistic or BackfillStatistic.CONSUMPTION


def _backfill(statistic: BackfillStatistic) -> Callable[..., Awaitable[BackfillResult | EnergyCommunityBackfillResult]]:
    """Return the backfill that rebuilds a statistic."""
    backfills: dict[BackfillStatistic, Callable[..., Awaitable[BackfillResult | EnergyCommunityBackfillResult]]] = {
        BackfillStatistic.CONSUMPTION: async_backfill_statistics,
        BackfillStatistic.DEMAND: async_backfill_demand_statistics,
        BackfillStatistic.ENERGY_COMMUNITY: async_backfill_energy_community_statistics,
    }
    return backfills[statistic]


def _get_loaded_entry(hass: HomeAssistant, config_entry_id: str | None) -> NetzNoeConfigEntry:
    """Return the loaded entry a service call targets."""
    loaded_entries: list[NetzNoeConfigEntry] = [
        cast(NetzNoeConfigEntry, entry)
        for entry in hass.config_entries.async_entries(DOMAIN)
        if entry.state is ConfigEntryState.LOADED
    ]
    if not loaded_entries:
        raise ServiceValidationError("No loaded Netz NÖ Smart Meter integration found")

    if config_entry_id is not None:
        entry = next((e for e in loaded_entries if e.entry_id == config_entry_id), None)
        if entry is None:
            raise ServiceValidationError("Specified config_entry_id is not loaded")
        return entry
    if len(loaded_entries) > 1:
        raise ServiceValidationError("Multiple meters loaded; specify config_entry_id")
    return loaded_entries[0]
