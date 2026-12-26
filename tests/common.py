"""Home Assistant test helpers from the test package of the installed Home Assistant."""

from __future__ import annotations

import time
from collections.abc import Callable, Coroutine, Generator
from contextlib import contextmanager
from typing import TYPE_CHECKING
from unittest.mock import patch

from homeassistant.components.recorder.models import StatisticData, StatisticMetaData
from homeassistant.components.recorder.statistics import async_add_external_statistics
from homeassistant.core import HomeAssistant
from homeassistant.helpers.recorder import get_instance

if TYPE_CHECKING:
    from pytest_homeassistant import common
    from pytest_homeassistant import typing as test_typing
    from pytest_homeassistant.components.recorder import common as recorder_common
else:
    try:
        from pytest_homeassistant import common
        from pytest_homeassistant import typing as test_typing
        from pytest_homeassistant.components.recorder import common as recorder_common
    except ImportError:  # Home Assistant before 2026.11, run by tests-minimum
        from pytest_homeassistant_custom_component import common
        from pytest_homeassistant_custom_component import typing as test_typing
        from pytest_homeassistant_custom_component.components.recorder import common as recorder_common

MockConfigEntry = common.MockConfigEntry
async_fire_time_changed = common.async_fire_time_changed
async_wait_recording_done = recorder_common.async_wait_recording_done
do_adhoc_statistics = recorder_common.do_adhoc_statistics
get_start_time = recorder_common.get_start_time
mock_restore_cache_with_extra_data = common.mock_restore_cache_with_extra_data
statistics_during_period = recorder_common.statistics_during_period
WebSocketGenerator = test_typing.WebSocketGenerator


@contextmanager
def run_while_statistics_are_written(
    hass: HomeAssistant, start: Callable[[], Coroutine[object, object, None]]
) -> Generator[None]:
    """Start something as soon as the integration's next rows are queued, with a recorder too busy to write them yet."""
    started = False

    def _add(hass: HomeAssistant, metadata: StatisticMetaData, rows: list[StatisticData]) -> None:
        nonlocal started
        if started:
            async_add_external_statistics(hass, metadata, rows)
            return
        started = True
        get_instance(hass).async_clear_statistics([], on_done=lambda: time.sleep(0.3))
        async_add_external_statistics(hass, metadata, rows)
        _ = hass.async_create_task(start())

    with patch("custom_components.netz_noe_smartmeter.statistics.async_add_external_statistics", _add):
        yield
    assert started
