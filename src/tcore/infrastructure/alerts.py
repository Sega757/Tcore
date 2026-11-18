"""AlertPort adapter: structured log line per alert (journald/syslog on the VDS) + bounded in-memory history."""

from __future__ import annotations

import logging
from collections import deque

from tcore.application.ports import AlertSeverity

_LEVELS = {AlertSeverity.INFO: logging.INFO, AlertSeverity.WARNING: logging.WARNING, AlertSeverity.CRITICAL: logging.CRITICAL}


class LoggingAlertSink:
    def __init__(self, logger: logging.Logger | None = None, history: int = 200) -> None:
        self._log = logger or logging.getLogger("tcore.alert")
        self.history: deque[tuple[AlertSeverity, str, str]] = deque(maxlen=history)

    async def alert(self, severity: AlertSeverity, code: str, message: str) -> None:
        self.history.append((severity, code, message))
        self._log.log(_LEVELS[severity], "ALERT %s %s: %s", severity.value, code, message)

    def codes(self) -> list[str]:
        return [code for _, code, _ in self.history]
