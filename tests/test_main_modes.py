import builtins
import importlib
import sys

from lagzero.config.settings import Settings
from lagzero.main import build_monitor_parser


def test_settings_defaults_to_core_and_rejects_full_mode(monkeypatch) -> None:
    monkeypatch.delenv("LAGZERO_MODE", raising=False)
    monkeypatch.setenv("LAGZERO_BOOTSTRAP_SERVERS", "localhost:9092")
    monkeypatch.setenv("LAGZERO_CONSUMER_GROUP", "payments")
    monkeypatch.setenv("LAGZERO_TOPICS", "orders")

    settings = Settings.from_env()

    assert settings.mode == "core"
    assert settings.is_core_mode is True


def test_settings_core_mode_ignores_private_flags(monkeypatch) -> None:
    monkeypatch.setenv("LAGZERO_MODE", "core")
    monkeypatch.setenv("LAGZERO_BOOTSTRAP_SERVERS", "localhost:9092")
    monkeypatch.setenv("LAGZERO_CONSUMER_GROUP", "payments")
    monkeypatch.setenv("LAGZERO_TOPICS", "orders")
    monkeypatch.setenv("LAGZERO_WEBHOOK_ENABLED", "true")

    settings = Settings.from_env()

    assert settings.is_core_mode is True
    assert settings.ingest_enabled is False
    assert not hasattr(settings, "incidents_enabled")
    assert not hasattr(settings, "operator_api_enabled")


def test_settings_reject_non_core_mode(monkeypatch) -> None:
    monkeypatch.setenv("LAGZERO_MODE", "full")
    monkeypatch.setenv("LAGZERO_BOOTSTRAP_SERVERS", "localhost:9092")
    monkeypatch.setenv("LAGZERO_CONSUMER_GROUP", "payments")
    monkeypatch.setenv("LAGZERO_TOPICS", "orders")

    try:
        Settings.from_env()
    except ValueError as exc:
        assert "LagZero OSS only supports LAGZERO_MODE=core" in str(exc)
    else:
        raise AssertionError("expected ValueError for non-core mode")


def test_core_mode_help_surface_stays_public_and_small() -> None:
    help_text = build_monitor_parser().format_help()

    assert "--once" in help_text
    assert "incident" not in help_text.lower()
    assert "operator-api" not in help_text.lower()
    assert "redeliver" not in help_text.lower()
    assert "ingest" not in help_text.lower()


def test_public_main_module_has_no_private_entrypoints() -> None:
    module = importlib.import_module("lagzero.main")

    assert not hasattr(module, "run_incidents")
    assert not hasattr(module, "run_operator_api")
    assert not hasattr(module, "build_private_runtime")


def test_core_import_path_does_not_pull_private_modules(monkeypatch) -> None:
    forbidden_prefixes = (
        "lagzero.incidents",
        "lagzero.persistence",
        "lagzero.ai",
        "lagzero.sinks.webhook",
    )
    original_import = builtins.__import__

    def guarded_import(name, globals=None, locals=None, fromlist=(), level=0):
        if any(name == prefix or name.startswith(f"{prefix}.") for prefix in forbidden_prefixes):
            raise AssertionError(f"core path should not import private module {name}")
        return original_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", guarded_import)
    monkeypatch.setenv("LAGZERO_MODE", "core")

    sys.modules.pop("lagzero.main", None)
    module = importlib.import_module("lagzero.main")

    assert module is not None


def test_importing_private_modules_fails_in_oss_distribution() -> None:
    for module_name in ("lagzero.incidents", "lagzero.persistence", "lagzero.ai"):
        try:
            importlib.import_module(module_name)
        except ModuleNotFoundError:
            continue
        raise AssertionError(f"{module_name} should not exist in the OSS distribution")
