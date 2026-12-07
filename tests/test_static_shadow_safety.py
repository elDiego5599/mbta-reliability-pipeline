import pytest
from dagster import Failure

from mbta_reliability.orchestration.shadow_paths import PRODUCTION_DATA_DIR
from mbta_reliability.orchestration.static_assets import (
    DEFAULT_STATIC_SHADOW_DATA_DIR,
    _static_data_dir,
)


def test_static_shadow_defaults_outside_production(monkeypatch):
    monkeypatch.delenv("MBTA_DATA_DIR", raising=False)

    data_dir = _static_data_dir()

    assert data_dir == DEFAULT_STATIC_SHADOW_DATA_DIR
    assert not data_dir.resolve().is_relative_to(PRODUCTION_DATA_DIR.resolve())


def test_static_shadow_rejects_production_data_dir(monkeypatch):
    monkeypatch.setenv("MBTA_DATA_DIR", str(PRODUCTION_DATA_DIR))

    with pytest.raises(Failure, match="production data directory"):
        _static_data_dir()
