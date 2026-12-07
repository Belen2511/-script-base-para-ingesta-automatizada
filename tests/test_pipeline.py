"""Tests del flow de Prefect: limpieza, reintentos y persistencia (sin red)."""

import csv
import re

import pytest
from prefect.testing.utilities import prefect_test_harness

import pipeline
from ingestion import DataCollector, PermanentError, Settings, TransientError

SOURCES_YAML = """
hourly_variables: [temperature_2m]
locations:
  - {name: ciudad_a, latitude: -34.6, longitude: -58.4}
  - {name: ciudad_b, latitude: -31.4, longitude: -64.2}
"""
PAYLOAD = {
    "hourly": {
        "time": ["2026-01-01T00:00", "2026-01-01T01:00"],
        "temperature_2m": [20.5, None],
    }
}


@pytest.fixture(scope="module", autouse=True)
def prefect_db():
    """Base de datos temporal: los tests no ensucian el historial del dashboard."""
    with prefect_test_harness():
        yield


@pytest.fixture
def run_flow(tmp_path, monkeypatch):
    """Ejecuta el flow con una descarga simulada y sin esperas entre reintentos."""
    sources = tmp_path / "sources.yaml"
    sources.write_text(SOURCES_YAML, encoding="utf-8")
    settings = Settings(data_dir=tmp_path / "data")
    monkeypatch.setattr(pipeline.Settings, "from_env", classmethod(lambda cls: settings))
    monkeypatch.setattr(pipeline.ingestar_ubicacion, "retry_delay_seconds", [0, 0])

    def _run(fetch):
        async def fake_fetch(self, location, sources):
            return fetch(location)

        monkeypatch.setattr(DataCollector, "fetch_forecast", fake_fetch)
        return pipeline.pipeline_clima(sources, return_state=True)

    return _run


def test_clean_drops_nulls_and_duplicates():
    row = {"location": "a", "time": "2026-01-01T01:00", "t": 1.0}
    earlier = {"location": "a", "time": "2026-01-01T00:00", "t": 0.0}
    missing = {"location": "a", "time": "2026-01-01T02:00", "t": None}

    state = pipeline.limpiar_datos([row, earlier, dict(row), missing], ("t",), return_state=True)
    assert state.result() == [earlier, row]


def test_flow_writes_dated_csv(run_flow):
    state = run_flow(lambda location: PAYLOAD)
    assert state.is_completed()

    path = state.result()
    assert re.fullmatch(r"clima_horario_\d{4}-\d{2}-\d{2}_\d{6}\.csv", path.name)
    with path.open(encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert [r["location"] for r in rows] == ["ciudad_a", "ciudad_b"]  # la fila nula se descarta


def test_transient_error_is_retried_twice(run_flow):
    calls = []

    def fetch(location):
        if location.name == "ciudad_a":
            calls.append(location)
            if len(calls) < 3:
                raise TransientError("503", source=location.name)
        return PAYLOAD

    assert run_flow(fetch).is_completed()
    assert len(calls) == 3  # 1 intento + 2 reintentos de Prefect


def test_permanent_error_is_not_retried_and_partial_data_is_saved(run_flow, tmp_path):
    calls = []

    def fetch(location):
        if location.name == "ciudad_a":
            calls.append(location)
            raise PermanentError("401", source=location.name)
        return PAYLOAD

    state = run_flow(fetch)
    assert state.is_failed()
    assert len(calls) == 1
    assert len(list((tmp_path / "data" / "processed").glob("clima_horario_*.csv"))) == 1
