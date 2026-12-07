"""Tests del flow trazable: linaje Prefect -> MLflow, parámetros, artefactos y registry.

No usan red ni un servidor de MLflow: la API se simula y MLflow escribe en una base
SQLite temporal (el Model Registry necesita una base de datos).
"""

import mlflow
import pytest
from prefect.testing.utilities import prefect_test_harness

import pipeline
import pipeline_trazable
from ingestion import DataCollector, PermanentError, Settings

SOURCES_YAML = """
hourly_variables: [temperature_2m, relative_humidity_2m, precipitation, wind_speed_10m]
locations:
  - {name: ciudad_a, latitude: -34.6, longitude: -58.4}
  - {name: ciudad_b, latitude: -31.4, longitude: -64.2}
"""


def payload_para(location):
    """24 horas de datos sintéticos con una relación simple entre las variables."""
    horas = range(24)
    return {
        "latitude": location.latitude,
        "longitude": location.longitude,
        "hourly": {
            "time": [f"2026-01-01T{h:02d}:00" for h in horas],
            "temperature_2m": [15 + h * 0.5 + location.latitude * 0.1 for h in horas],
            "relative_humidity_2m": [80 - h for h in horas],
            "precipitation": [0.0 if h % 5 else 0.4 for h in horas],
            "wind_speed_10m": [10 + h % 7 for h in horas],
        },
    }


@pytest.fixture(scope="module", autouse=True)
def prefect_db():
    with prefect_test_harness():
        yield


@pytest.fixture
def run_flow(tmp_path, monkeypatch):
    sources = tmp_path / "sources.yaml"
    sources.write_text(SOURCES_YAML, encoding="utf-8")
    settings = Settings(data_dir=tmp_path / "data")
    monkeypatch.setattr(pipeline.Settings, "from_env", classmethod(lambda cls: settings))
    monkeypatch.setattr(pipeline.ingestar_ubicacion, "retry_delay_seconds", [0, 0])
    # MLflow en una base temporal; los artefactos quedan en tmp_path (cwd).
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MLFLOW_TRACKING_URI", f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}")

    def _run(fetch):
        async def fake_fetch(self, location, sources):
            return fetch(location)

        monkeypatch.setattr(DataCollector, "fetch_forecast", fake_fetch)
        return pipeline_trazable.pipeline_trazable(sources, n_estimators=10, return_state=True)

    yield _run
    mlflow.set_tracking_uri(None)


def test_flow_logs_lineage_params_artifacts_and_registers_model(run_flow):
    state = run_flow(payload_para)
    assert state.is_completed()

    client = mlflow.MlflowClient()
    run = client.get_run(state.result())

    # Linaje: el tag apunta al flow run de Prefect que generó este run.
    assert run.data.tags["prefect_flow_run_id"] == str(state.state_details.flow_run_id)
    assert run.data.tags["ingesta_estado"] == "completa"
    assert run.info.status == "FINISHED"

    experiment = client.get_experiment(run.info.experiment_id)
    assert experiment.name == "AI_Automation_Pipeline"

    assert run.data.params["n_estimators"] == "10"
    assert run.data.params["ubicaciones"] == "ciudad_a,ciudad_b"
    assert {"mae", "rmse", "r2", "registros_limpios", "ciudades_ok"} <= run.data.metrics.keys()
    assert run.data.metrics["registros_limpios"] == 48

    artefactos = {a.path for a in client.list_artifacts(run.info.run_id, "reportes")}
    assert artefactos == {"reportes/resumen_por_ciudad.csv", "reportes/evaluacion_modelo.png"}
    assert client.list_artifacts(run.info.run_id, "datos")

    versiones = client.search_model_versions("name='modelo_temperatura_clima'")
    assert [v.run_id for v in versiones] == [run.info.run_id]


def test_partial_ingestion_fails_run_and_skips_registry(run_flow):
    def fetch(location):
        if location.name == "ciudad_a":
            raise PermanentError("401", source=location.name)
        return payload_para(location)

    state = run_flow(fetch)
    assert state.is_failed()

    client = mlflow.MlflowClient()
    (run,) = client.search_runs(
        [client.get_experiment_by_name("AI_Automation_Pipeline").experiment_id]
    )
    assert run.info.status == "FAILED"
    assert run.data.tags["ingesta_estado"] == "parcial"
    assert run.data.tags["ciudades_fallidas"] == "ciudad_a"
    assert run.data.tags["prefect_flow_run_id"] == str(state.state_details.flow_run_id)
    # El modelo queda guardado en el run, pero no como versión del registry.
    assert client.search_model_versions("name='modelo_temperatura_clima'") == []
