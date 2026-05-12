from lagzero.lab.contracts import ContractSection, ScenarioValidation, validate_scenario_contract


def _group_event(
    *,
    anomaly: str,
    service_health: str,
    consumer_group: str = "payments",
    producer_rate: float | None = None,
    processing_rate: float | None = None,
    offset_lag: int = 100,
    primary_cause: str | None = None,
    primary_cause_confidence: float | None = None,
    correlations: list[dict[str, object]] | None = None,
    diagnostics: dict[str, object] | None = None,
) -> dict[str, object]:
    return {
        "scope": "consumer_group",
        "consumer_group": consumer_group,
        "anomaly": anomaly,
        "service_health": service_health,
        "producer_rate": producer_rate,
        "processing_rate": processing_rate,
        "offset_lag": offset_lag,
        "primary_cause": primary_cause,
        "primary_cause_confidence": primary_cause_confidence,
        "correlations": correlations or [],
        "diagnostics": diagnostics or {"transition_pending": False},
    }


def test_snapshot_validation_reports_final_incident() -> None:
    validation = validate_scenario_contract(
        scenario_name="sustained_pressure",
        incidents=[
            _group_event(anomaly="system_under_pressure", service_health="degraded"),
            _group_event(anomaly="consumer_stalled", service_health="failing"),
        ],
        consumer_group="payments",
    )

    assert isinstance(validation.snapshot_contract, ContractSection)
    assert validation.snapshot_contract.passed is True
    assert validation.overall_passed is True
    assert validation.final_incident["anomaly"] == "consumer_stalled"


def test_scenario_validation_serializes_sections() -> None:
    validation = ScenarioValidation(
        snapshot_contract=ContractSection(True, "snapshot ok"),
        overall_passed=True,
        final_incident={"scope": "consumer_group", "anomaly": "normal"},
    )

    payload = validation.to_dict()
    assert payload["overall_passed"] is True
    assert payload["snapshot_contract"]["passed"] is True
    assert payload["final_incident"]["anomaly"] == "normal"
