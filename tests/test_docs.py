"""The YAML examples in README.md and docs/recipes.md, run against the integration like doctests.

Every ```yaml block is one test. Its shape says what it is: an action call, an
automation, a script or a dashboard card. The test runs it in a simulation, with
the placeholders swapped for the simulated meter's entity and statistic IDs,
and checks what a user would see. A block of another shape fails, so a new
example needs a way to run here.
"""

from __future__ import annotations

import re
from datetime import timedelta
from pathlib import Path
from typing import cast

import pytest
import yaml
from _pytest.mark import ParameterSet
from homeassistant.core import HomeAssistant
from homeassistant.setup import async_setup_component
from homeassistant.util import dt as dt_util

from custom_components.netz_noe_smartmeter.const import CONF_STATISTIC_ID

from .common import WebSocketGenerator
from .fake_portal import FakePortal
from .simulation import Simulation

ROOT = Path(__file__).resolve().parent.parent
DOCS = (ROOT / "README.md", ROOT / "docs" / "recipes.md")
STATISTIC_PLACEHOLDER = "netz_noe_smartmeter:<meter id lowercased>"
ENTITY_PLACEHOLDER = "sensor.smart_meter_"
START = "2026-11-29 10:00"
NOW = "2026-12-02 10:00"


def _blocks() -> list[ParameterSet]:
    """Return every YAML block of the docs, named after its file and heading."""
    blocks: list[ParameterSet] = []
    for path in DOCS:
        heading = ""
        text_before = ""
        for part in re.split(r"(^#+ [^\n]*$|^```yaml\n.*?^```$)", path.read_text(), flags=re.MULTILINE | re.DOTALL):
            text_before += part
            if part.startswith("#"):
                heading = part.lstrip("# ")
            elif part.startswith("```yaml"):
                text = part.removeprefix("```yaml\n").removesuffix("```")
                line = text_before.count("\n") + 1
                blocks.append(pytest.param(text, id=f"{path.name}:{line} {heading}"))
    return blocks


def test_the_docs_have_examples() -> None:
    """Guard against the block pattern silently matching nothing."""
    assert len(_blocks()) >= 7


@pytest.mark.parametrize("text", _blocks())
async def test_example(text: str, sim: Simulation, portal: FakePortal, hass_ws_client: WebSocketGenerator) -> None:
    """Run a YAML example from the docs and check its outcome."""
    portal.set_demand("2026-11-28 13:00", 2.912)
    await sim.start(START)
    await sim.run_until(NOW)
    assert await async_setup_component(sim.hass, "persistent_notification", {})
    statistic_id = cast(str, sim.entry.data[CONF_STATISTIC_ID])
    prefix = sim.entity_id("monthly_peak_demand").removesuffix("monthly_peak_demand")
    example = yaml.safe_load(text.replace(STATISTIC_PLACEHOLDER, statistic_id).replace(ENTITY_PLACEHOLDER, prefix))

    if "action" in example:
        await _check_action(sim.hass, example)
    elif "triggers" in example:
        await _check_new_peak_automation(sim, portal, example, hass_ws_client)
    elif "sequence" in example:
        await _check_peak_table_script(sim, portal, example, hass_ws_client)
    elif example.get("type") == "statistics-graph" or "sections" in example:
        await _check_dashboard(sim, example)
    else:
        pytest.fail(f"No way to run this example: {sorted(example)}")


async def _check_action(hass: HomeAssistant, example: dict[str, object]) -> None:
    """Call the action and check that it answers with data."""
    domain, service = cast(str, example["action"]).split(".")
    response = await hass.services.async_call(
        domain, service, cast(dict[str, object], example["data"]), blocking=True, return_response=True
    )
    assert response
    if service == "get_peak_demand":
        november = {"period": "2026-11-01", "demand": 2.912, "time": "2026-11-28T13:00:00+01:00"}
        assert november in cast(list[dict[str, object]], response["peaks"])
    elif service == "get_statistics":
        rows = next(iter(cast(dict[str, list[dict[str, object]]], response["statistics"]).values()))
        assert rows[-2]["max"] == 2.912  # November, December is the last row
    else:
        assert cast(int, response["total_entries"]) > 0


async def _check_new_peak_automation(
    sim: Simulation, portal: FakePortal, example: dict[str, object], hass_ws_client: WebSocketGenerator
) -> None:
    """Raise the month's peak and check the automation notifies once, with the new peak and its slot."""
    assert await async_setup_component(sim.hass, "automation", {"automation": [example]})
    portal.set_demand("2026-12-02 18:15", 4.2)
    await sim.run_until("2026-12-03 12:00")

    messages = [notification["message"] for notification in await _notifications(sim.hass, hass_ws_client)]
    assert messages == ["4.2 kW at 02.12. 18:15"]
    _ = await sim.hass.services.async_call("automation", "turn_off", {"entity_id": "all"}, blocking=True)


async def _check_peak_table_script(
    sim: Simulation, portal: FakePortal, example: dict[str, object], hass_ws_client: WebSocketGenerator
) -> None:
    """Backfill the demand statistic, run the script and check its table has every month of two years.

    The table reads the statistic, so running it must not ask the portal.
    """
    portal.set_demand("2024-11-30 23:45", 9.9)  # before the table starts
    portal.set_demand("2024-12-31 23:45", 3.3)  # the last slot of its month stays in it
    _ = await sim.call("backfill_statistics", {"statistic": "demand", "start_year": 2024})
    assert await async_setup_component(sim.hass, "script", {"script": {"recipe": example}})
    requests = len(portal.requests)
    _ = await sim.hass.services.async_call("script", "recipe", blocking=True)
    assert len(portal.requests) == requests

    (notification,) = await _notifications(sim.hass, hass_ws_client)
    rows = [line for line in notification["message"].splitlines() if re.match(r"\| \d{4}-\d{2} ", line)]
    months = [f"{year}-{month:02}" for year in (2024, 2025, 2026) for month in range(1, 13)]
    assert [row[2:9] for row in rows] == months[11:]  # December 2024 to December 2026
    assert "| 2024-12 | 3.3 kW |" in rows
    assert "| 2026-11 | 2.912 kW |" in rows


async def _check_dashboard(sim: Simulation, example: dict[str, object]) -> None:
    """Check every card's entity exists and every statistics graph has the values it plots."""
    for card in _cards(example):
        entities = cast(list[str | dict[str, str]], card.get("entities", []))
        if "entity" in card:
            entities = [*entities, cast(str, card["entity"])]
        for entity in entities:
            entity_id = entity["entity"] if isinstance(entity, dict) else entity
            if card["type"] != "statistics-graph":
                state = sim.hass.states.get(entity_id)
                assert state is not None and state.state not in ("unknown", "unavailable"), entity_id
                continue
            types = set(cast(list[str], card["stat_types"]))
            start = dt_util.now() - timedelta(days=cast(int, card["days_to_show"]))
            rows = await sim.statistics(entity_id, cast(str, card["period"]), start.isoformat(), NOW, types)
            assert rows, (card["title"], entity_id)
            assert all(row.get(stat_type) is not None for row in rows for stat_type in types), card["title"]


def _cards(config: dict[str, object]) -> list[dict[str, object]]:
    """Return the cards of a view, a section or a single card."""
    if "sections" in config:
        return [card for section in cast(list[dict[str, object]], config["sections"]) for card in _cards(section)]
    if "cards" in config:
        return cast(list[dict[str, object]], config["cards"])
    return [config]


async def _notifications(hass: HomeAssistant, hass_ws_client: WebSocketGenerator) -> list[dict[str, str]]:
    """Return the persistent notifications, as the frontend gets them.

    The token is made on the simulated clock: one from before it moved would not be valid yet.
    """
    user = await hass.auth.async_create_system_user("docs")
    refresh_token = await hass.auth.async_create_refresh_token(user)
    client = await hass_ws_client(hass, hass.auth.async_create_access_token(refresh_token))
    await client.send_json_auto_id({"type": "persistent_notification/get"})
    response = await client.receive_json()
    await client.close()
    assert response["success"]
    return cast(list[dict[str, str]], response["result"])
