"""Take the README's screenshots from the demo instance (docker compose service `demo`).

    mise exec -- uv run python demo/screenshots.py

Starts the demo on a fresh ha-demo-config/, onboards it, adds a made-up meter,
backfills its statistics, builds a dashboard from the recipes in docs/recipes.md
and captures the pages with agent-browser into docs/images/. Nothing in the
screenshots comes from a real meter.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, final

import aiohttp
import yaml

ROOT = Path(__file__).resolve().parent.parent
CONFIG = ROOT / "ha-demo-config"
IMAGES = ROOT / "docs" / "images"
RECIPES = ROOT / "docs" / "recipes.md"
URL = "http://localhost:8126"
CLIENT_ID = f"{URL}/"
METER_ID = "AT0020000000000000000000000000001"
DOMAIN = "netz_noe_smartmeter"
DASHBOARD = "peak-demand"
VIEWPORT = ("1280", "900", "2")


def run(*argv: str) -> None:
    """Run a command, with its output only in the error if it fails."""
    _ = subprocess.run(argv, check=True, capture_output=True, text=True)


def start_demo() -> None:
    """Start the demo service on an empty configuration."""
    run("docker", "compose", "--profile", "demo", "rm", "--force", "--stop", "demo")
    shutil.rmtree(CONFIG, ignore_errors=True)
    CONFIG.mkdir()
    config = [
        "default_config:",
        "script: !include scripts.yaml",
        "logger:",
        "  default: warning",
        "  logs:",
        "    custom_components.netz_noe_smartmeter: debug",
    ]
    _ = (CONFIG / "configuration.yaml").write_text("\n".join(config) + "\n")
    _ = (CONFIG / "scripts.yaml").write_text("")
    run("docker", "compose", "--profile", "demo", "up", "--detach", "demo")


async def wait_for(session: aiohttp.ClientSession, path: str) -> None:
    """Wait until Home Assistant answers a path."""
    for _ in range(120):
        try:
            async with session.get(f"{URL}{path}") as response:
                if response.status < 500:
                    return
        except aiohttp.ClientError:
            pass
        await asyncio.sleep(2)
    raise TimeoutError(path)


@final
class Demo:
    """The demo instance, signed in as its owner."""

    def __init__(self, session: aiohttp.ClientSession) -> None:
        """Initialize without a token; onboard gets one."""
        self.session = session
        self.tokens: dict[str, Any] = {}

    @property
    def headers(self) -> dict[str, str]:
        """Return the owner's authorization header."""
        return {"Authorization": f"Bearer {self.tokens['access_token']}"}

    async def onboard(self) -> None:
        """Create the owner and finish onboarding."""
        async with self.session.post(
            f"{URL}/api/onboarding/users",
            json={"client_id": CLIENT_ID, "name": "Demo", "username": "demo", "password": "demo", "language": "en"},
        ) as response:
            code = (await response.json())["auth_code"]
        async with self.session.post(
            f"{URL}/auth/token", data={"grant_type": "authorization_code", "code": code, "client_id": CLIENT_ID}
        ) as response:
            self.tokens = await response.json()
        for step in ("core_config", "analytics"):
            async with self.session.post(f"{URL}/api/onboarding/{step}", headers=self.headers, json={}):
                pass
        async with self.session.post(
            f"{URL}/api/onboarding/integration",
            headers=self.headers,
            json={"client_id": CLIENT_ID, "redirect_uri": f"{CLIENT_ID}?auth_callback=1"},
        ):
            pass
        await self.ws(
            "config/core/update",
            time_zone="Europe/Vienna",
            country="AT",
            currency="EUR",
            unit_system="metric",
            location_name="Home",
        )

    async def ws(self, kind: str, **fields: Any) -> Any:
        """Send a WebSocket command over a socket of its own and return its result.

        A socket left open while a backfill runs would miss Home Assistant's pings and be closed.
        """
        async with self.session.ws_connect(f"{URL}/api/websocket") as socket:
            _ = await socket.receive_json()
            await socket.send_json({"type": "auth", "access_token": self.tokens["access_token"]})
            _ = await socket.receive_json()
            await socket.send_json({"id": 1, "type": kind, **fields})
            while True:
                message = await socket.receive_json()
                if message.get("id") == 1 and message.get("type") == "result":
                    if not message["success"]:
                        raise RuntimeError(f"{kind}: {message['error']}")
                    return message["result"]

    async def wait_until_running(self) -> None:
        """Wait until Home Assistant has started: before that the recorder holds back what an action imports."""
        for _ in range(150):
            async with self.session.get(f"{URL}/api/config", headers=self.headers) as response:
                if response.status == 200 and (await response.json()).get("state") == "RUNNING":
                    return
            await asyncio.sleep(2)
        raise TimeoutError("Home Assistant did not finish starting")

    async def add_meter(self) -> str:
        """Add the made-up meter through the config flow and return its entry id."""
        async with self.session.post(
            f"{URL}/api/config/config_entries/flow", headers=self.headers, json={"handler": DOMAIN}
        ) as response:
            flow_id = (await response.json())["flow_id"]
        async with self.session.post(
            f"{URL}/api/config/config_entries/flow/{flow_id}",
            headers=self.headers,
            json={"username": "demo@example.com", "password": "demo", "meter_id": METER_ID},
        ) as response:
            entry_id: str = (await response.json())["result"]["entry_id"]
        await self.ws("config_entries/update", entry_id=entry_id, title="Smart Meter")
        return entry_id

    async def call(self, service: str, data: dict[str, Any]) -> Any:
        """Call one of the integration's actions and return its response."""
        async with self.session.post(
            f"{URL}/api/services/{DOMAIN}/{service}?return_response",
            headers=self.headers,
            json=data,
            timeout=aiohttp.ClientTimeout(total=1800),
        ) as response:
            return await response.json()

    async def run_script(self, script_id: str, config: Any) -> None:
        """Save a script and run it to the end."""
        async with self.session.post(
            f"{URL}/api/config/script/config/{script_id}", headers=self.headers, json=config
        ) as response:
            _ = response.raise_for_status()
        await asyncio.sleep(2)
        async with self.session.post(
            f"{URL}/api/services/script/{script_id}",
            headers=self.headers,
            json={},
            timeout=aiohttp.ClientTimeout(total=600),
        ) as response:
            _ = response.raise_for_status()

    async def entity(self, suffix: str) -> str:
        """Return the entity id of the meter's sensor whose id ends in suffix."""
        for _ in range(60):
            entities = await self.ws("config/entity_registry/list")
            for entity in entities:
                if entity["platform"] == DOMAIN and entity["entity_id"].endswith(suffix):
                    return entity["entity_id"]
            await asyncio.sleep(2)
        raise TimeoutError(suffix)

    async def wait_for_state(self, entity_id: str) -> None:
        """Wait until an entity has a value."""
        for _ in range(90):
            async with self.session.get(f"{URL}/api/states/{entity_id}", headers=self.headers) as response:
                if response.status == 200 and (await response.json())["state"] not in ("unknown", "unavailable"):
                    return
            await asyncio.sleep(2)
        raise TimeoutError(entity_id)

    async def statistic(self, suffix: str) -> str:
        """Return the id of the meter's statistic that ends in suffix, once the recorder has written it."""
        for _ in range(60):
            statistics = await self.ws("recorder/list_statistic_ids")
            for statistic in statistics:
                if statistic["source"] == DOMAIN and statistic["statistic_id"].endswith(suffix):
                    return statistic["statistic_id"]
            await asyncio.sleep(2)
        raise TimeoutError(suffix)


def recipe(heading: str, entity_prefix: str, statistic_id: str) -> Any:
    """Return the YAML of a recipe in docs/recipes.md, with the demo meter's entity and statistic ids."""
    section = RECIPES.read_text().split(f"## {heading}\n", 1)[1]
    text = section.split("```yaml\n", 1)[1].split("```", 1)[0]
    text = text.replace("sensor.smart_meter", entity_prefix).replace(f"{DOMAIN}:<meter id lowercased>", statistic_id)
    return yaml.safe_load(text)


def browser(*argv: str) -> None:
    """Run agent-browser in the demo's own session."""
    run("agent-browser", "--session", "nn-demo", *argv)


@dataclass(frozen=True)
class Page:
    """A page to capture, and the buttons to press on it first."""

    name: str
    path: str
    buttons: tuple[str, ...] = ()


def capture(tokens: dict[str, Any], pages: list[Page]) -> None:
    """Sign the browser in with the owner's tokens and capture each page in light and dark mode."""
    IMAGES.mkdir(parents=True, exist_ok=True)
    stored = {
        **tokens,
        "hassUrl": URL,
        "clientId": CLIENT_ID,
        "expires": int(time.time() * 1000) + int(tokens["expires_in"]) * 1000,
    }
    browser("open", f"{URL}/manifest.json")  # the origin without the frontend, which would sign in with old tokens
    browser("set", "viewport", *VIEWPORT)
    browser("eval", f"localStorage.setItem('hassTokens', JSON.stringify({json.dumps(stored)}))")
    for scheme in ("light", "dark"):
        browser("set", "media", scheme)
        for page in pages:
            browser("open", f"{URL}{page.path}")
            browser("wait", "--load", "networkidle")
            for button in page.buttons:
                browser("find", "role", "button", "click", "--name", button)
                browser("wait", "1500")
            browser("wait", "4000")
            browser("screenshot", str(IMAGES / f"{page.name}-{scheme}.png"))
    browser("close")


async def main() -> None:
    """Build the demo and take the screenshots."""
    start_demo()
    async with aiohttp.ClientSession() as session:
        await wait_for(session, "/api/onboarding")
        demo = Demo(session)
        await demo.onboard()
        await demo.wait_until_running()
        entry_id = await demo.add_meter()
        peak = await demo.entity("_monthly_peak_demand")
        await demo.wait_for_state(peak)
        for statistic in ("consumption", "demand"):
            print(statistic, await demo.call("backfill_statistics", {"statistic": statistic}))
        consumption = (await demo.statistic("_demand")).removesuffix("_demand")
        prefix = peak.removesuffix("_monthly_peak_demand")
        await demo.ws(
            "lovelace/dashboards/create",
            url_path=DASHBOARD,
            title="Peak demand",
            icon="mdi:flash",
            mode="storage",
            show_in_sidebar=True,
            require_admin=False,
        )
        await demo.ws(
            "lovelace/config/save",
            url_path=DASHBOARD,
            config={"title": "Peak demand", "views": [recipe("Peak demand dashboard", prefix, consumption)]},
        )
        await demo.run_script("monthly_peaks", recipe("Table of the last year's monthly peaks", prefix, consumption))
        await demo.ws("energy/save_prefs", energy_sources=[{"type": "grid", "stat_energy_from": consumption}])
        devices = await demo.ws("config/device_registry/list")
        device_id = next(d["id"] for d in devices if entry_id in d["config_entries"])
        await demo.ws("config/device_registry/update", device_id=device_id, name_by_user="Smart Meter")
        tokens = demo.tokens
    capture(
        tokens,
        [
            Page("dashboard", f"/{DASHBOARD}/peak"),
            Page("energy", "/energy", ("Select time period", "This month", "Previous")),
            Page("device", f"/config/devices/device/{device_id}"),
            Page("peak-table", f"/{DASHBOARD}/peak", ("Notifications",)),
        ],
    )
    print("Screenshots in", IMAGES)


if __name__ == "__main__":
    asyncio.run(main())
