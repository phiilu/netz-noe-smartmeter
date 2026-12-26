"""Run the integration against a FakePortal on a simulated clock.

Weeks and months pass in seconds: `run_until` moves the frozen clock an hour
at a time and fires the timers that are due, so every 6-hour poll and every
retry of a failed one runs like it would in Home Assistant. Times are local times in Europe/Vienna.

    await sim.start("2026-11-29 10:00")
    await sim.run_until("2026-12-02 12:00")
    assert sim.state("monthly_peak_demand") == "1.736"

Every state change of the sensors shows as a timeline in the report of a
failed test; `pytest -rA` shows it for passing tests too.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import cast, final

from freezegun.api import FrozenDateTimeFactory
from homeassistant.components.recorder import get_instance
from homeassistant.config_entries import ConfigEntryState
from homeassistant.const import Platform
from homeassistant.core import Event, EventStateChangedData, HomeAssistant, callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.event import async_track_state_change_event
from homeassistant.util import dt as dt_util

from custom_components.netz_noe_smartmeter.const import CONF_METER_ID, DOMAIN

from .common import MockConfigEntry, async_fire_time_changed, async_wait_recording_done, statistics_during_period
from .fake_portal import FakePortal

TIME_ZONE = "Europe/Vienna"
STEP = timedelta(hours=1)


@final
class Simulation:
    """Home Assistant with the integration set up against a FakePortal."""

    def __init__(
        self, hass: HomeAssistant, freezer: FrozenDateTimeFactory, portal: FakePortal, entry: MockConfigEntry
    ) -> None:
        """Initialize the simulation, nothing runs until start."""
        self.hass = hass
        self.freezer = freezer
        self.portal = portal
        self.entry = entry
        self.meter_id = cast(str, entry.data[CONF_METER_ID])
        self.changes: list[tuple[datetime, str, str]] = []

    async def start(self, at: str) -> None:
        """Set up the integration at a local time, like a fresh install or a restart."""
        self.freezer.move_to(self._local(at))
        self.entry.add_to_hass(self.hass)
        assert await self.hass.config_entries.async_setup(self.entry.entry_id)
        await self._settle()
        _ = async_track_state_change_event(self.hass, self._entity_ids(), self._record)
        self._record_all()

    async def run_until(self, at: str, step: timedelta = STEP) -> None:
        """Let time pass until a local time, firing every poll on the way, at the next step after it is due."""
        target = self._local(at)
        while (now := dt_util.now()) < target:
            self.freezer.move_to(min(now + step, target))
            async_fire_time_changed(self.hass)
            await self._settle()

    async def restart(self, at: str | None = None) -> None:
        """Unload and set up the entry again, keeping the restored states like a Home Assistant restart.

        With a local time, Home Assistant is down until then: no poll runs in between.
        """
        if at is None:
            assert await self.hass.config_entries.async_reload(self.entry.entry_id)
        else:
            assert await self.hass.config_entries.async_unload(self.entry.entry_id)
            self.freezer.move_to(self._local(at))
            assert await self.hass.config_entries.async_setup(self.entry.entry_id)
        await self._settle()
        assert self.entry.state is ConfigEntryState.LOADED

    async def call(self, service: str, data: dict[str, object] | None = None) -> dict[str, object]:
        """Call one of the integration's actions and return its response."""
        response = await self.hass.services.async_call(DOMAIN, service, data or {}, blocking=True, return_response=True)
        await self._settle()
        return cast(dict[str, object], response)

    def entity_id(self, key: str, platform: Platform = Platform.SENSOR) -> str:
        """Return the entity ID of an entity by its key, like monthly_peak_demand."""
        entity_id = er.async_get(self.hass).async_get_entity_id(platform, DOMAIN, f"{self.meter_id}_{key}")
        assert entity_id is not None, key
        return entity_id

    def state(self, key: str) -> str:
        """Return the state of a sensor by its key."""
        state = self.hass.states.get(self.entity_id(key))
        assert state is not None, key
        return state.state

    def history(self, key: str) -> list[str]:
        """Return every state a sensor had, in order."""
        entity_id = self.entity_id(key)
        return [state for _, changed, state in self.changes if changed == entity_id]

    async def statistics(
        self, statistic_id: str, period: str, start: str, end: str, types: set[str]
    ) -> list[dict[str, object]]:
        """Return a statistic's rows between two local times, like the statistics graph card reads them."""
        await async_wait_recording_done(self.hass)
        rows = await get_instance(self.hass).async_add_executor_job(
            statistics_during_period,
            self.hass,
            self._local(start),
            self._local(end),
            {statistic_id},
            period,
            None,
            types,
        )
        return cast(list[dict[str, object]], rows.get(statistic_id, []))

    def report(self) -> str:
        """Return the state changes as a timeline."""
        return "\n".join(
            f"{dt_util.as_local(at):%a %Y-%m-%d %H:%M}  {entity_id.removeprefix('sensor.'):<45} {state}"
            for at, entity_id, state in self.changes
        )

    async def _settle(self) -> None:
        await self.hass.async_block_till_done(wait_background_tasks=True)
        await async_wait_recording_done(self.hass)

    def _entity_ids(self) -> list[str]:
        return [
            entry.entity_id
            for entry in er.async_entries_for_config_entry(er.async_get(self.hass), self.entry.entry_id)
            if entry.domain == "sensor"
        ]

    def _record_all(self) -> None:
        for entity_id in self._entity_ids():
            if (state := self.hass.states.get(entity_id)) is not None:
                self.changes.append((dt_util.utcnow(), entity_id, state.state))

    @callback
    def _record(self, event: Event[EventStateChangedData]) -> None:
        if (new_state := event.data["new_state"]) is not None:
            self.changes.append((dt_util.utcnow(), new_state.entity_id, new_state.state))

    @staticmethod
    def _local(value: str) -> datetime:
        parsed = dt_util.parse_datetime(value)
        assert parsed is not None, value
        return parsed.replace(tzinfo=dt_util.get_default_time_zone())
