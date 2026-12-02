"""Sensor platform for Netz NÖ Smart Meter."""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from functools import cached_property
from typing import TYPE_CHECKING, ClassVar, cast, override

from homeassistant.components.sensor import (
    RestoreSensor,
    SensorDeviceClass,
    SensorEntity,
    SensorEntityDescription,
    SensorExtraStoredData,
    SensorStateClass,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import EntityCategory, UnitOfEnergy, UnitOfPower
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.device_registry import DeviceEntryType, DeviceInfo
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import BaseCoordinatorEntity
from homeassistant.util import dt as dt_util

from .const import CONF_METER_ID, DOMAIN, NetzNoeConfigData
from .coordinator import EnergyCommunitySplit, NetzNoeCoordinator, NetzNoeData
from .demand import Peak

if TYPE_CHECKING:
    from homeassistant.helpers.device_registry import ChildDeviceInfo  # Home Assistant 2026.9+

SIGNAL_BACKFILL_PROGRESS = f"{DOMAIN}_backfill_progress"

_LOGGER = logging.getLogger(__name__)


async def async_setup_entry(
    _hass: HomeAssistant,
    config_entry: ConfigEntry[NetzNoeCoordinator],
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up Netz NÖ Smart Meter sensors."""
    coordinator = config_entry.runtime_data
    config_data = cast(NetzNoeConfigData, cast(object, config_entry.data))
    meter_id = config_data[CONF_METER_ID]

    entities: list[SensorEntity] = [
        NetzNoeDailyConsumptionSensor(coordinator, meter_id),
        NetzNoeWeeklyConsumptionSensor(coordinator, meter_id),
        NetzNoeMonthlyConsumptionSensor(coordinator, meter_id),
        NetzNoeYearlyConsumptionSensor(coordinator, meter_id),
        NetzNoeMonthlyPeakDemandSensor(coordinator, meter_id),
        NetzNoeMonthlyPeakDemandTimeSensor(coordinator, meter_id),
        NetzNoeLastUpdatedSensor(coordinator, meter_id),
        NetzNoeBackfillStatusSensor(coordinator, meter_id),
    ]

    async_add_entities(entities)

    energy_community_added = False

    @callback
    def _async_add_energy_community_sensors() -> None:
        """Add the energy community sensors once the portal returns a split."""
        nonlocal energy_community_added
        data = cast(NetzNoeData | None, coordinator.data)
        if energy_community_added or data is None or not data.has_energy_community:
            return
        energy_community_added = True
        async_add_entities(
            NetzNoeEnergyCommunitySensor(coordinator, meter_id, description) for description in ENERGY_COMMUNITY_SENSORS
        )

    config_entry.async_on_unload(coordinator.async_add_listener(_async_add_energy_community_sensors))
    _async_add_energy_community_sensors()


PARALLEL_UPDATES = 1


class NetzNoeSensorBase(BaseCoordinatorEntity[NetzNoeCoordinator], SensorEntity):
    """Base class for Netz NÖ sensors."""

    _attr_has_entity_name: bool = True
    _meter_id: str
    _attr_unique_id: str | None
    _attr_translation_key: str | None
    _attr_device_info: DeviceInfo | ChildDeviceInfo | None

    def __init__(
        self,
        coordinator: NetzNoeCoordinator,
        meter_id: str,
        key: str,
    ) -> None:
        """Initialize the sensor."""
        super().__init__(coordinator)
        self._meter_id = meter_id
        self._attr_unique_id = f"{meter_id}_{key}"
        self._attr_translation_key = key

        # Short meter ID for display
        short_id = meter_id[-10:] if len(meter_id) > 10 else meter_id

        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, meter_id)},
            name=f"Smart Meter {short_id}",
            manufacturer="Netz NÖ",
            model="Smart Meter",
            entry_type=DeviceEntryType.SERVICE,
            configuration_url="https://smartmeter.netz-noe.at",
        )

    @cached_property
    @override
    def available(self) -> bool:
        """Return whether data from the coordinator is available."""
        return self.coordinator.last_update_success

    @override
    async def async_update(self) -> None:
        """Update the entity using the coordinator refresh request."""
        if not self.enabled:
            return
        await self.coordinator.async_request_refresh()

    @callback
    @override
    def _handle_coordinator_update(self) -> None:
        """Handle updated data from the coordinator."""
        cache = cast(dict[str, object], cast(object, self.__dict__))
        _ = cache.pop("available", None)
        _ = cache.pop("native_value", None)
        _ = cache.pop("last_reset", None)
        _ = cache.pop("extra_state_attributes", None)
        super()._handle_coordinator_update()


class NetzNoeConsumptionSensor(NetzNoeSensorBase, ABC):
    """Base class for period consumption totals.

    The value is the consumption since the start of its period and drops at
    every rollover, so the state class is total with last_reset at the period
    start. That yields correct sum statistics.
    """

    _attr_device_class: SensorDeviceClass | None = SensorDeviceClass.ENERGY
    _attr_state_class: SensorStateClass | None = SensorStateClass.TOTAL
    _attr_native_unit_of_measurement: str | None = UnitOfEnergy.KILO_WATT_HOUR
    _attr_suggested_display_precision: int | None = 3

    @abstractmethod
    def _period_start(self, data: NetzNoeData) -> date | None:
        """Return the first day of the period the value covers."""

    @cached_property
    @override
    def last_reset(self) -> datetime | None:
        """Return the start of the period as the last reset."""
        data = cast(NetzNoeData | None, self.coordinator.data)
        if data is None or (start := self._period_start(data)) is None:
            return None
        return dt_util.start_of_local_day(start)


class NetzNoeDailyConsumptionSensor(NetzNoeConsumptionSensor):
    """Sensor for yesterday's total consumption."""

    _attr_icon: str | None = "mdi:flash"

    def __init__(self, coordinator: NetzNoeCoordinator, meter_id: str) -> None:
        """Initialize."""
        super().__init__(coordinator, meter_id, "daily_consumption")

    @cached_property
    @override
    def native_value(self) -> float | None:
        """Return yesterday's total consumption."""
        data = cast(NetzNoeData | None, self.coordinator.data)
        if data is None:
            return None
        return data.daily_total

    @override
    def _period_start(self, data: NetzNoeData) -> date | None:
        """Return the first day of the period."""
        return data.daily_date


class NetzNoeWeeklyConsumptionSensor(NetzNoeConsumptionSensor):
    """Sensor for current week's consumption (Mon-Sun)."""

    _attr_icon: str | None = "mdi:calendar-week"

    def __init__(self, coordinator: NetzNoeCoordinator, meter_id: str) -> None:
        """Initialize."""
        super().__init__(coordinator, meter_id, "weekly_consumption")

    @cached_property
    @override
    def native_value(self) -> float | None:
        """Return current week's consumption."""
        data = cast(NetzNoeData | None, self.coordinator.data)
        if data is None:
            return None
        return data.weekly_total

    @override
    def _period_start(self, data: NetzNoeData) -> date | None:
        """Return the first day of the period."""
        return data.week_start


class NetzNoeMonthlyConsumptionSensor(NetzNoeConsumptionSensor):
    """Sensor for current month's consumption."""

    _attr_icon: str | None = "mdi:calendar-month"

    def __init__(self, coordinator: NetzNoeCoordinator, meter_id: str) -> None:
        """Initialize."""
        super().__init__(coordinator, meter_id, "monthly_consumption")

    @cached_property
    @override
    def native_value(self) -> float | None:
        """Return current month's consumption."""
        data = cast(NetzNoeData | None, self.coordinator.data)
        if data is None:
            return None
        return data.monthly_total

    @override
    def _period_start(self, data: NetzNoeData) -> date | None:
        """Return the first day of the period."""
        return data.month_start


class NetzNoeYearlyConsumptionSensor(NetzNoeConsumptionSensor):
    """Sensor for year-to-date consumption with monthly breakdown."""

    _attr_icon: str | None = "mdi:calendar"

    MONTH_NAMES: ClassVar[list[str]] = [
        "jan",
        "feb",
        "mar",
        "apr",
        "mai",
        "jun",
        "jul",
        "aug",
        "sep",
        "okt",
        "nov",
        "dez",
    ]

    def __init__(self, coordinator: NetzNoeCoordinator, meter_id: str) -> None:
        """Initialize."""
        super().__init__(coordinator, meter_id, "yearly_consumption")

    @cached_property
    @override
    def native_value(self) -> float | None:
        """Return year-to-date consumption."""
        data = cast(NetzNoeData | None, self.coordinator.data)
        if data is None:
            return None
        return data.yearly_total

    @override
    def _period_start(self, data: NetzNoeData) -> date | None:
        """Return the first day of the period."""
        return data.year_start

    @cached_property
    @override
    def extra_state_attributes(self) -> dict[str, float | None] | None:
        """Return monthly breakdown as attributes."""
        data = cast(NetzNoeData | None, self.coordinator.data)
        if data is None:
            return None

        attrs: dict[str, float | None] = {}
        monthly = data.monthly_values
        if monthly:
            for i, val in enumerate(monthly[:12]):
                attrs[self.MONTH_NAMES[i]] = round(val, 3) if val is not None else None

        # Previous year data
        prev_monthly = data.prev_year_monthly_values
        if prev_monthly:
            prev_year = data.prev_year
            for i, val in enumerate(prev_monthly[:12]):
                if val is not None:
                    attrs[f"{self.MONTH_NAMES[i]}_{prev_year}"] = round(val, 3)

        return attrs


@dataclass(frozen=True, kw_only=True)
class NetzNoeEnergyCommunitySensorDescription(SensorEntityDescription):
    """Describes an energy community sensor: which split value of which period."""

    split_fn: Callable[[NetzNoeData], EnergyCommunitySplit | None]
    value_fn: Callable[[EnergyCommunitySplit], float | None]


_PERIODS: tuple[tuple[str, Callable[[NetzNoeData], EnergyCommunitySplit | None]], ...] = (
    ("daily", lambda d: d.daily_split),
    ("weekly", lambda d: d.weekly_split),
    ("monthly", lambda d: d.monthly_split),
    ("yearly", lambda d: d.yearly_split),
)

ENERGY_COMMUNITY_SENSORS: tuple[NetzNoeEnergyCommunitySensorDescription, ...] = tuple(
    description
    for period, split_fn in _PERIODS
    for description in (
        NetzNoeEnergyCommunitySensorDescription(
            key=f"{period}_self_coverage",
            icon="mdi:home-group",
            split_fn=split_fn,
            value_fn=lambda split: split.self_coverage,
        ),
        # Only needed to check the supplier's invoice
        NetzNoeEnergyCommunitySensorDescription(
            key=f"{period}_grid_leftover",
            icon="mdi:transmission-tower",
            entity_registry_enabled_default=False,
            split_fn=split_fn,
            value_fn=lambda split: split.grid_leftover,
        ),
    )
)


class NetzNoeEnergyCommunitySensor(NetzNoeConsumptionSensor):
    """Sensor for the energy community (EEG) split of a period's consumption."""

    entity_description: NetzNoeEnergyCommunitySensorDescription

    def __init__(
        self,
        coordinator: NetzNoeCoordinator,
        meter_id: str,
        description: NetzNoeEnergyCommunitySensorDescription,
    ) -> None:
        """Initialize."""
        super().__init__(coordinator, meter_id, description.key)
        self.entity_description = description  # pyright: ignore[reportIncompatibleVariableOverride]

    @cached_property
    @override
    def native_value(self) -> float | None:
        """Return the energy community value for the period."""
        data = cast(NetzNoeData | None, self.coordinator.data)
        if data is None or (split := self.entity_description.split_fn(data)) is None:
            return None
        return self.entity_description.value_fn(split)

    @override
    def _period_start(self, data: NetzNoeData) -> date | None:
        """Return the first day of the period the split covers, which can be the period before the consumption's."""
        split = self.entity_description.split_fn(data)
        return split.start if split else None


@dataclass
class PeakExtraStoredData(SensorExtraStoredData):
    """A monthly peak sensor's stored data, with the whole peak to restore it after a restart."""

    peak: Peak | None

    @override
    def as_dict(self) -> dict[str, object]:
        """Return the stored data as a dict that can be stored as JSON."""
        peak = {"demand": self.peak.demand, "start": self.peak.start.isoformat()} if self.peak else None
        return {**super().as_dict(), "peak": peak}


def _restored_peak(stored: Mapping[str, object]) -> Peak | None:
    """Return the peak stored by PeakExtraStoredData, None if there is none."""
    peak = stored.get("peak")
    if not isinstance(peak, dict):
        return None
    fields = cast(dict[str, object], peak)
    demand, start = fields.get("demand"), fields.get("start")
    if not isinstance(demand, int | float) or not isinstance(start, str):
        return None
    parsed = dt_util.parse_datetime(start)
    return Peak(float(demand), parsed) if parsed else None


class NetzNoeMonthlyPeakSensorBase(NetzNoeSensorBase, RestoreSensor):
    """Base class for the monthly peak sensors.

    The coordinator keeps the peak while a poll has no 15-min data, as long as
    the newest day is in its month. The first refresh after setup skips that
    data, so the sensors give the coordinator the peak they showed before the
    restart; going unknown and back would retrigger numeric state automations.
    """

    _key: str

    def __init__(self, coordinator: NetzNoeCoordinator, meter_id: str) -> None:
        """Initialize."""
        super().__init__(coordinator, meter_id, self._key)

    @override
    async def async_added_to_hass(self) -> None:
        """Give the coordinator the peak from before the restart."""
        await super().async_added_to_hass()
        if (stored := await self.async_get_last_extra_data()) is not None and (
            peak := _restored_peak(stored.as_dict())
        ) is not None:
            self.coordinator.async_restore_peak(peak)

    @property
    @override
    def extra_restore_state_data(self) -> PeakExtraStoredData:
        """Return the stored data with the peak to restore after a restart."""
        return PeakExtraStoredData(self.native_value, self.native_unit_of_measurement, self._peak())

    def _peak(self) -> Peak | None:
        """Return the peak of the newest day's month."""
        data = cast(NetzNoeData | None, self.coordinator.data)
        return data.monthly_peak if data else None


class NetzNoeMonthlyPeakDemandSensor(NetzNoeMonthlyPeakSensorBase):
    """Sensor for the highest 15-min demand of the newest day's month, the basis of the demand charge.

    No state class: the sensor keeps a month's peak until the next month's first
    day is published, so its statistics would put it into the next month. The
    demand statistic has the history.
    """

    _attr_device_class: SensorDeviceClass | None = SensorDeviceClass.POWER
    _attr_native_unit_of_measurement: str | None = UnitOfPower.KILO_WATT
    _key: str = "monthly_peak_demand"
    _attr_suggested_display_precision: int | None = 3
    _attr_icon: str | None = "mdi:flash-alert"

    @cached_property
    @override
    def native_value(self) -> float | None:
        """Return the highest 15-min demand of the newest day's month."""
        peak = self._peak()
        return peak.demand if peak else None


class NetzNoeMonthlyPeakDemandTimeSensor(NetzNoeMonthlyPeakSensorBase):
    """Sensor for the start of the 15-min slot with the peak of the newest day's month."""

    _attr_device_class: SensorDeviceClass | None = SensorDeviceClass.TIMESTAMP
    _attr_icon: str | None = "mdi:clock-alert-outline"
    _key: str = "monthly_peak_demand_time"

    @cached_property
    @override
    def native_value(self) -> datetime | None:
        """Return the start of the 15-min slot with the peak of the newest day's month."""
        peak = self._peak()
        return peak.start if peak else None


class NetzNoeLastUpdatedSensor(NetzNoeSensorBase):
    """Sensor showing the timestamp of the newest data point."""

    _attr_device_class: SensorDeviceClass | None = SensorDeviceClass.TIMESTAMP
    _attr_icon: str | None = "mdi:clock-check-outline"

    def __init__(self, coordinator: NetzNoeCoordinator, meter_id: str) -> None:
        """Initialize."""
        super().__init__(coordinator, meter_id, "last_updated")

    @cached_property
    @override
    def native_value(self) -> datetime | None:
        """Return the timestamp of the newest data point."""
        data = cast(NetzNoeData | None, self.coordinator.data)
        if data is None:
            return None

        last_data_timestamp = data.last_data_timestamp
        if last_data_timestamp is None:
            return None
        try:
            dt = datetime.fromisoformat(last_data_timestamp)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return dt
        except (ValueError, TypeError):
            return None


class NetzNoeBackfillStatusSensor(SensorEntity):
    """Sensor showing the status of the backfill service."""

    _attr_has_entity_name: bool = True
    _attr_translation_key: str | None = "backfill_status"
    _attr_icon: str | None = "mdi:database-import"
    _attr_entity_category: EntityCategory | None = EntityCategory.DIAGNOSTIC
    _coordinator: NetzNoeCoordinator
    _attr_unique_id: str | None
    _attr_device_info: DeviceInfo | ChildDeviceInfo | None

    def __init__(self, coordinator: NetzNoeCoordinator, meter_id: str) -> None:
        """Initialize the backfill status sensor."""
        self._coordinator = coordinator
        self._attr_unique_id = f"{meter_id}_backfill_status"

        short_id = meter_id[-10:] if len(meter_id) > 10 else meter_id
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, meter_id)},
            name=f"Smart Meter {short_id}",
            manufacturer="Netz NÖ",
            model="Smart Meter",
            entry_type=DeviceEntryType.SERVICE,
            configuration_url="https://smartmeter.netz-noe.at",
        )

    @cached_property
    @override
    def native_value(self) -> str:
        """Return the current backfill state."""
        return self._coordinator.backfill_progress.state

    @cached_property
    @override
    def extra_state_attributes(self) -> dict[str, object]:
        """Return progress details as attributes."""
        progress = self._coordinator.backfill_progress
        attrs: dict[str, object] = {}
        if progress.state in {"running", "clearing"}:
            attrs["current_chunk"] = progress.current_chunk
            if progress.total_chunks:
                attrs["total_chunks"] = progress.total_chunks
            attrs["records_processed"] = progress.records_processed
            if progress.current_date_range:
                attrs["current_date_range"] = progress.current_date_range
        if progress.result_summary:
            attrs["result"] = progress.result_summary
        return attrs

    @override
    async def async_added_to_hass(self) -> None:
        """Register dispatcher listener for live progress updates."""
        self.async_on_remove(async_dispatcher_connect(self.hass, SIGNAL_BACKFILL_PROGRESS, self._on_progress))

    @callback
    def _on_progress(self) -> None:
        """Handle backfill progress update."""
        cache = cast(dict[str, object], cast(object, self.__dict__))
        _ = cache.pop("native_value", None)
        _ = cache.pop("extra_state_attributes", None)
        self.async_write_ha_state()
