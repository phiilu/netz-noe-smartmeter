"""Start Home Assistant with the integration on made-up data (see demo_portal.py)."""

import sys

sys.path[:0] = ["/config", "/demo", "/demo-portal"]

from demo_portal import install  # noqa: E402

install()

from homeassistant.__main__ import main  # noqa: E402

sys.argv = ["hass", "--config", "/config"]
sys.exit(main())
