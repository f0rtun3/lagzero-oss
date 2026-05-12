from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
import time
from typing import Any, Callable

from lagzero.lab.events import IncidentPayload, load_incidents

HEALTHY_ANOMALIES = {"normal", "bounded_lag"}
PRESSURE_ANOMALIES = {"lag_spike", "system_under_pressure"}
SEVERE_ANOMALIES = {"consumer_stalled"}
DELAY_ANOMALIES = {"idle_but_delayed"}
REBALANCE_ANOMALIES = {"rebalance_in_progress"}
SKEW_ANOMALIES = {"partition_skew"}


@dataclass(frozen=True, slots=True)
class ContractSection:
    passed: bool
    reason: str
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class ScenarioValidation:
    snapshot_contract: ContractSection
    overall_passed: bool
    final_incident: IncidentPayload | None = None

    @property
    def passed(self) -> bool:
        return self.overall_passed

    @property
    def reason(self) -> str:
        return self.snapshot_contract.reason

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot_contract": self.snapshot_contract.to_dict(),
            "overall_passed": self.overall_passed,
            "final_incident": self.final_incident,
            "reason": self.reason,
        }


def wait_for_snapshot_contract(
    path: str | Path,
    *,
    scenario_name: str,
    consumer_group: str,
    timeout_sec: float,
    poll_interval_sec: float = 1.0,
) -> ContractSection:
    deadline = time.time() + timeout_sec
    latest = ContractSection(False, "No incidents observed yet.")
    while time.time() < deadline:
        incidents = load_incidents(path)
        latest = validate_snapshot_contract(scenario_name=scenario_name, incidents=incidents, consumer_group=consumer_group)
        if latest.passed:
            return latest
        time.sleep(poll_interval_sec)
    return ContractSection(False, f"Scenario `{scenario_name}` did not satisfy its snapshot contract within {timeout_sec} seconds. {latest.reason}", latest.evidence)


def validate_scenario_contract(*, scenario_name: str, incidents: list[IncidentPayload], consumer_group: str) -> ScenarioValidation:
    snapshot_contract = validate_snapshot_contract(
        scenario_name=scenario_name,
        incidents=incidents,
        consumer_group=consumer_group,
    )
    final_incident = snapshot_contract.evidence.get("final_incident")
    return ScenarioValidation(
        snapshot_contract=snapshot_contract,
        overall_passed=snapshot_contract.passed,
        final_incident=final_incident if isinstance(final_incident, dict) else None,
    )


def validate_snapshot_contract(
    *,
    scenario_name: str,
    incidents: list[IncidentPayload],
    consumer_group: str,
) -> ContractSection:
    group_incidents = [
        incident
        for incident in incidents
        if incident.get("scope") == "consumer_group" and incident.get("consumer_group") == consumer_group
    ]
    if not group_incidents:
        return ContractSection(False, "No consumer-group incidents emitted yet.", {})

    final_incident = _latest_stable_group_incident(group_incidents) or group_incidents[-1]
    validator = _SNAPSHOT_VALIDATORS.get(scenario_name)
    if validator is None:
        return ContractSection(False, f"No snapshot contract registered for scenario `{scenario_name}`.", {"final_incident": final_incident})
    result = validator(group_incidents, final_incident, incidents)
    evidence = dict(result.evidence)
    evidence["final_incident"] = final_incident
    return ContractSection(result.passed, result.reason, evidence)


def _latest_stable_group_incident(incidents: list[IncidentPayload]) -> IncidentPayload | None:
    for incident in reversed(incidents):
        diagnostics = incident.get("diagnostics") or {}
        if not diagnostics.get("transition_pending", False):
            return incident
    return incidents[-1] if incidents else None


def _section(passed: bool, reason: str, final_incident: IncidentPayload | None) -> ContractSection:
    return ContractSection(passed, reason, {"final_incident": final_incident})


def _validate_baseline(group_incidents: list[IncidentPayload], final_incident: IncidentPayload, _: list[IncidentPayload]) -> ContractSection:
    del group_incidents
    if final_incident.get("anomaly") in HEALTHY_ANOMALIES and final_incident.get("service_health") == "healthy":
        return _section(True, "Healthy baseline stayed healthy.", final_incident)
    return _section(False, "Healthy baseline did not end in a healthy anomaly/health state.", final_incident)


def _validate_burst_spike(group_incidents: list[IncidentPayload], final_incident: IncidentPayload, _: list[IncidentPayload]) -> ContractSection:
    anomalies = {incident.get("anomaly") for incident in group_incidents}
    if anomalies & PRESSURE_ANOMALIES and final_incident.get("anomaly") in PRESSURE_ANOMALIES | HEALTHY_ANOMALIES:
        return _section(True, "Burst spike surfaced pressure without collapsing into a semantic failure.", final_incident)
    return _section(False, "Burst spike did not show the expected pressure semantics.", final_incident)


def _validate_sustained_pressure(group_incidents: list[IncidentPayload], final_incident: IncidentPayload, _: list[IncidentPayload]) -> ContractSection:
    if any(incident.get("anomaly") in SEVERE_ANOMALIES for incident in group_incidents) and final_incident.get("anomaly") in SEVERE_ANOMALIES | PRESSURE_ANOMALIES:
        return _section(True, "Sustained pressure escalated into a serious pressure/stall signal.", final_incident)
    return _section(False, "Sustained pressure did not escalate to a strong incident state.", final_incident)


def _validate_rebalance_noise(group_incidents: list[IncidentPayload], final_incident: IncidentPayload, _: list[IncidentPayload]) -> ContractSection:
    if final_incident.get("anomaly") in REBALANCE_ANOMALIES | HEALTHY_ANOMALIES | PRESSURE_ANOMALIES:
        return _section(True, "Rebalance noise stayed within acceptable non-severe semantics.", final_incident)
    return _section(False, "Rebalance noise was classified too harshly.", final_incident)


def _validate_partition_skew(group_incidents: list[IncidentPayload], final_incident: IncidentPayload, incidents: list[IncidentPayload]) -> ContractSection:
    if final_incident.get("anomaly") in SKEW_ANOMALIES:
        return _section(True, "Partition skew surfaced at the group level.", final_incident)
    if any(incident.get("scope") == "partition" and incident.get("anomaly") in SKEW_ANOMALIES for incident in incidents):
        return _section(True, "Partition hotspot remained visible in OSS partition-level evidence.", final_incident)
    return _section(False, "Partition skew was not visible in the final signal set.", final_incident)


def _validate_deploy_correlation(group_incidents: list[IncidentPayload], final_incident: IncidentPayload, _: list[IncidentPayload]) -> ContractSection:
    if any(incident.get("primary_cause") == "deploy_within_window" for incident in group_incidents):
        return _section(True, "Deploy correlation surfaced in the signal output.", final_incident)
    return _section(False, "Deploy correlation did not appear in the final signal output.", final_incident)


def _validate_error_correlation(group_incidents: list[IncidentPayload], final_incident: IncidentPayload, _: list[IncidentPayload]) -> ContractSection:
    if any(incident.get("primary_cause") == "error_nearby" for incident in group_incidents):
        return _section(True, "Error correlation surfaced in the signal output.", final_incident)
    return _section(False, "Error correlation did not appear in the final signal output.", final_incident)


_SNAPSHOT_VALIDATORS: dict[str, Callable[[list[IncidentPayload], IncidentPayload, list[IncidentPayload]], ContractSection]] = {
    "baseline_healthy_lag": _validate_baseline,
    "burst_spike": _validate_burst_spike,
    "sustained_pressure": _validate_sustained_pressure,
    "rebalance_noise": _validate_rebalance_noise,
    "partition_skew": _validate_partition_skew,
    "deploy_correlation": _validate_deploy_correlation,
    "error_correlation": _validate_error_correlation,
}
