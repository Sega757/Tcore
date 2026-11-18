"""Typed domain errors. Pure: no I/O, no logging."""

from __future__ import annotations


class DomainError(Exception):
    """Base class for all domain errors."""

    code: str = "DOMAIN_ERROR"

    def __init__(self, message: str) -> None:
        super().__init__(f"{self.code}: {message}")
        self.message = message


class InvalidIdentifierError(DomainError):
    """An identifier component does not match the allowed format."""

    code = "INVALID_IDENTIFIER"


class InvariantViolationError(DomainError):
    """A domain invariant is violated (bad quantity, price, state shape)."""

    code = "INVARIANT_VIOLATION"


class StateIntegrityError(DomainError):
    """Stored state_hash does not match the domain fields (fail-closed)."""

    code = "STATE_CORRUPTION"


StateCorruptionError = StateIntegrityError
"""Alias used by storage-layer contracts; same class, code STATE_CORRUPTION."""


class InvalidTransitionError(DomainError):
    """An event is not allowed in the current FSM state."""

    code = "INVALID_TRANSITION"

    def __init__(self, state: str, event: str) -> None:
        super().__init__(f"event {event} is not allowed in state {state}")
        self.state = state
        self.event = event
