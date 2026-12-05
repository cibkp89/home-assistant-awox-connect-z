"""Active-scan cadence for the long Connect.Z status advertisement."""

from __future__ import annotations

from collections.abc import Callable
import inspect
from typing import Any

# The long status payload (power, brightness, colour) is only sent as scan
# response data, so it reaches Home Assistant during active-scan windows.
# Home Assistant's default cadence is one 10 s window every 5 minutes; a lamp
# switched at the wall would show its new state only that late. One short
# window per minute (Home Assistant's minimum interval) keeps the display
# current while the proxies stay passive about 90 % of the time.
ACTIVE_SCAN_INTERVAL_SECONDS = 60.0
ACTIVE_SCAN_DURATION_SECONDS = 5.0


def active_scan_cadence_kwargs(register_callback: Callable[..., Any]) -> dict[str, float]:
    """Return cadence kwargs if this Home Assistant version accepts them."""
    try:
        parameters = inspect.signature(register_callback).parameters
    except (TypeError, ValueError):
        return {}
    if "scan_interval" not in parameters or "scan_duration" not in parameters:
        return {}
    return {
        "scan_interval": ACTIVE_SCAN_INTERVAL_SECONDS,
        "scan_duration": ACTIVE_SCAN_DURATION_SECONDS,
    }
