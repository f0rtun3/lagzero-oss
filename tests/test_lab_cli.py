from lagzero.lab.cli import _normalize_contract_phase


def test_normalize_contract_phase_accepts_core_and_full_aliases() -> None:
    assert _normalize_contract_phase("core") == 0
    assert _normalize_contract_phase("full") == 0
    assert _normalize_contract_phase("2") == 0
