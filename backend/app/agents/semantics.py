"""Strongly-typed truthfulness, running-mode, execution-status, and verification semantics."""

from __future__ import annotations

from enum import StrEnum


class RunningMode(StrEnum):
    """Execution environment mode of a diagnostic probe or remediation tool."""

    MOCK = "MOCK"
    LIVE = "LIVE"


class ExecutionStatus(StrEnum):
    """Outcome of attempting to execute a probe or remediation action."""

    EXECUTED = "EXECUTED"
    SIMULATED = "SIMULATED"
    NO_MATCHING_TARGET = "NO_MATCHING_TARGET"
    FAILED = "FAILED"
    EVIDENCE_UNAVAILABLE = "EVIDENCE_UNAVAILABLE"


class VerificationResult(StrEnum):
    """Independent post-check verification state (separate from execution status)."""

    VERIFIED = "VERIFIED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"
    NOT_APPLICABLE = "NOT_APPLICABLE"


class EvidenceSource(StrEnum):
    """Backward-compatible alias distinguishing real production telemetry from mock fixtures."""

    MOCK = "MOCK"
    LIVE = "LIVE"


class ExecutionOutcome(StrEnum):
    """Backward-compatible aggregate outcome used by legacy callers and metrics."""

    SIMULATED = "SIMULATED"
    VERIFIED = "VERIFIED"
    UNKNOWN = "UNKNOWN"
    FAILED = "FAILED"
