"""Pipeline de clima orquestado con Prefect y trazado con MLflow.

Cada ejecución del flow queda persistida en MLflow (experimento ``AI_Automation_Pipeline``):

    Prefect flow run  ──(tag prefect_flow_run_id)──▶  MLflow run
         ▲                                              │
         └──── artefacto "mlflow-run" con el link ◀─────┘

Etapas:
    1. ingestar_ubicacion  (una task por ciudad, en paralelo; reutiliza src/pipeline.py)
    2. limpiar_datos       (duplicados y faltantes; reutiliza src/pipeline.py)
    3. guardar_resultado   (CSV procesado; reutiliza src/pipeline.py)
    4. preparar_dataset    (features para el modelo)
    5. entrenar_modelo     (RandomForest que estima la temperatura)
    6. evaluar_modelo      (MAE, RMSE, R²)
    7. generar_reportes    (CSV de resumen por ciudad + gráfico PNG)

Qué se registra en MLflow:
    - Parámetros: todos los parámetros del flow + la configuración de la ingesta.
    - Tags:       prefect_flow_run_id (linaje), nombre del flow y de la ejecución.
    - Métricas:   de negocio (registros, ciudades, temperatura media...) y del modelo.
    - Artefactos: CSV limpio, resumen por ciudad (.csv) y gráfico (.png).
    - Modelo:     en el Model Registry como ``modelo_temperatura_clima``.

Uso (desde la raíz del proyecto, tres terminales):
    mlflow server --backend-store-uri sqlite:///mlflow.db --port 5000
    prefect server start
    PREFECT_API_URL=http://127.0.0.1:4200/api python src/pipeline_trazable.py
"""

from __future__ import annotations

import math
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx
import mlflow
import mlflow.sklearn
import pandas as pd
from matplotlib.figure import Figure  # API sin pyplot: segura en hilos y sin ventanas
from mlflow.models import infer_signature
from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact
from prefect.futures import wait
from prefect.runtime import flow_run
from prefect.task_runners import ThreadPoolTaskRunner
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.model_selection import train_test_split

from ingestion import Settings, load_sources
from pipeline import (  # tasks del checkpoint de orquestación, sin cambios
    DEFAULT_SOURCES,
    MAX_PARALLEL_TASKS,
    TIMEZONE,
    guardar_resultado,
    ingestar_ubicacion,
    limpiar_datos,
)

EXPERIMENT_NAME = "AI_Automation_Pipeline"
REGISTERED_MODEL_NAME = "modelo_temperatura_clima"
DEFAULT_TRACKING_URI = "http://127.0.0.1:5000"

TARGET = "temperature_2m"
FEATURES = ["hora", "relative_humidity_2m", "precipitation", "wind_speed_10m", "latitude", "longitude"]
MIN_FILAS_ENTRENAMIENTO = 20


# ─────────────────────────────────────────────────────────────── configuración de MLflow
def configurar_mlflow() -> str:
    """[MLflow] Apunta al servidor de tracking y selecciona el experimento.

    La URI sale de ``MLFLOW_TRACKING_URI`` (.env). Antes de empezar se comprueba que el
    servidor responda: si no, el flow falla en segundos con un mensaje claro en lugar de
    quedar reintentando contra un servidor apagado.
    """
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI") or DEFAULT_TRACKING_URI
    if tracking_uri.startswith("http"):
        try:
            httpx.get(f"{tracking_uri.rstrip('/')}/health", timeout=5).raise_for_status()
        except httpx.HTTPError as exc:
            raise RuntimeError(
                f"No responde el servidor de MLflow en {tracking_uri}. Inicialo con: "
                "mlflow server --backend-store-uri sqlite:///mlflow.db --port 5000"
            ) from exc

    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(EXPERIMENT_NAME)  # lo crea si no existe
    return tracking_uri


# ─────────────────────────────────────────────────────────────── tasks de ML
@task(name="preparar_dataset")
def preparar_dataset(records: list[dict[str, Any]]) -> pd.DataFrame:
    """Convierte los registros limpios en una tabla con las features del modelo."""
    df = pd.DataFrame(records)
    df["hora"] = pd.to_datetime(df["time"]).dt.hour
    df = df.dropna(subset=FEATURES + [TARGET])
    if len(df) < MIN_FILAS_ENTRENAMIENTO:
        raise ValueError(f"Solo hay {len(df)} filas válidas; se necesitan {MIN_FILAS_ENTRENAMIENTO}")
    get_run_logger().info("Dataset listo: %d filas, %d features", len(df), len(FEATURES))
    return df


@task(name="entrenar_modelo")
def entrenar_modelo(
    df: pd.DataFrame, test_size: float, n_estimators: int, max_depth: int | None, random_state: int
) -> dict[str, Any]:
    """Entrena un RandomForest que estima la temperatura a partir del resto de variables."""
    x_train, x_test, y_train, y_test = train_test_split(
        df[FEATURES], df[TARGET], test_size=test_size, random_state=random_state
    )
    modelo = RandomForestRegressor(
        n_estimators=n_estimators, max_depth=max_depth, random_state=random_state, n_jobs=-1
    )
    modelo.fit(x_train, y_train)
    get_run_logger().info("Modelo entrenado con %d filas (test: %d)", len(x_train), len(x_test))
    return {"modelo": modelo, "x_train": x_train, "x_test": x_test, "y_test": y_test}


@task(name="evaluar_modelo")
def evaluar_modelo(entrenamiento: dict[str, Any]) -> tuple[dict[str, float], pd.Series]:
    """Calcula las métricas del modelo sobre el conjunto de test."""
    y_test = entrenamiento["y_test"]
    y_pred = pd.Series(entrenamiento["modelo"].predict(entrenamiento["x_test"]), index=y_test.index)
    metricas = {
        "mae": mean_absolute_error(y_test, y_pred),
        "rmse": math.sqrt(mean_squared_error(y_test, y_pred)),
        "r2": r2_score(y_test, y_pred),
    }
    get_run_logger().info(
        "Evaluación: MAE=%.2f °C | RMSE=%.2f °C | R²=%.3f", metricas["mae"], metricas["rmse"], metricas["r2"]
    )
    return metricas, y_pred


@task(name="generar_reportes")
def generar_reportes(
    df: pd.DataFrame, entrenamiento: dict[str, Any], y_pred: pd.Series, carpeta: Path
) -> tuple[Path, Path]:
    """Escribe el resumen por ciudad (.csv) y el gráfico de evaluación (.png)."""
    carpeta.mkdir(parents=True, exist_ok=True)

    resumen = (
        df.groupby("location")
        .agg(
            registros=(TARGET, "size"),
            temp_media_c=(TARGET, "mean"),
            temp_min_c=(TARGET, "min"),
            temp_max_c=(TARGET, "max"),
            humedad_media_pct=("relative_humidity_2m", "mean"),
            precipitacion_total_mm=("precipitation", "sum"),
            viento_max_kmh=("wind_speed_10m", "max"),
        )
        .round(2)
        .reset_index()
    )
    resumen_csv = carpeta / "resumen_por_ciudad.csv"
    resumen.to_csv(resumen_csv, index=False)

    y_test = entrenamiento["y_test"]
    importancias = pd.Series(entrenamiento["modelo"].feature_importances_, index=FEATURES).sort_values()

    fig = Figure(figsize=(12, 5))
    ax1, ax2 = fig.subplots(1, 2)
    ax1.scatter(y_test, y_pred, alpha=0.6)
    limites = [min(y_test.min(), y_pred.min()), max(y_test.max(), y_pred.max())]
    ax1.plot(limites, limites, "--", color="gray", label="predicción perfecta")
    ax1.set(xlabel="Temperatura real (°C)", ylabel="Temperatura predicha (°C)", title="Real vs. predicho (test)")
    ax1.legend()
    importancias.plot.barh(ax=ax2, title="Importancia de variables")
    fig.tight_layout()
    grafico_png = carpeta / "evaluacion_modelo.png"
    fig.savefig(grafico_png, dpi=120)

    return resumen_csv, grafico_png


# ─────────────────────────────────────────────────────────────── flow principal
@flow(
    name="pipeline-clima-trazable",
    task_runner=ThreadPoolTaskRunner(max_workers=MAX_PARALLEL_TASKS),
)
def pipeline_trazable(
    sources_path: Path = DEFAULT_SOURCES,
    test_size: float = 0.25,
    n_estimators: int = 200,
    max_depth: int | None = 8,
    random_state: int = 42,
    registered_model_name: str = REGISTERED_MODEL_NAME,
) -> str:
    """Ingesta -> limpieza -> entrenamiento -> evaluación, con todo registrado en MLflow.

    Devuelve el ``run_id`` de MLflow.
    """
    logger = get_run_logger()
    settings = Settings.from_env()  # carga .env (incluye MLFLOW_TRACKING_URI)
    tracking_uri = configurar_mlflow()
    sources = load_sources(sources_path)
    run_id_datos = datetime.now(TIMEZONE).strftime("%Y-%m-%d_%H%M%S")

    # IDs de Prefect de esta ejecución: son el puente entre ambas herramientas.
    prefect_run_id = str(flow_run.get_id())
    prefect_run_name = flow_run.get_name()

    # ═══ [MLflow] Inicio del run: todo lo que se loguee dentro del bloque queda en este run.
    # Si el flow lanza una excepción, el run se cierra con estado FAILED automáticamente.
    with mlflow.start_run(run_name=prefect_run_name) as mlflow_run:
        mlflow_run_id = mlflow_run.info.run_id
        logger.info("MLflow run %s (experimento %s)", mlflow_run_id, EXPERIMENT_NAME)

        # ═══ [MLflow] Tags de linaje: el tag clave es prefect_flow_run_id.
        mlflow.set_tags(
            {
                "prefect_flow_run_id": prefect_run_id,
                "prefect_flow_run_name": prefect_run_name,
                "prefect_flow_name": flow_run.get_flow_name(),
                "data_run_id": run_id_datos,  # sufijo de los archivos en data/raw y data/processed
                "fuente_datos": "Open-Meteo /v1/forecast",
                "mlflow.note.content": (
                    f"Ejecución del flow de Prefect `{prefect_run_name}` (id `{prefect_run_id}`)."
                ),
            }
        )

        # ═══ [MLflow] Parámetros: los del flow + la configuración de la ingesta (sin la API key).
        mlflow.log_params(
            {
                "sources_path": Path(sources_path).name,
                "test_size": test_size,
                "n_estimators": n_estimators,
                "max_depth": max_depth,
                "random_state": random_state,
                "registered_model_name": registered_model_name,
                "modelo": "RandomForestRegressor",
                "target": TARGET,
                "features": ",".join(FEATURES),
                "ubicaciones": ",".join(loc.name for loc in sources.locations),
                "hourly_variables": ",".join(sources.hourly_variables),
                "past_days": sources.past_days,
                "forecast_days": sources.forecast_days,
                "http_timeout_seconds": settings.timeout_seconds,
                "http_max_retries": settings.max_retries,
                "max_concurrency": settings.max_concurrency,
            }
        )

        # 1. Ingesta en paralelo (una task por ciudad). El fallo de una no frena a las demás.
        inicio = time.perf_counter()
        futures = [ingestar_ubicacion.submit(loc, sources, run_id_datos) for loc in sources.locations]
        wait(futures)
        records: list[dict[str, Any]] = []
        fallidas: list[str] = []
        for location, future in zip(sources.locations, futures):
            if future.state.is_completed():
                records.extend(future.result())
            else:
                fallidas.append(location.name)
                logger.error("[%s] La ingesta falló: se continúa sin esta fuente", location.name)
        duracion_ingesta = time.perf_counter() - inicio

        # 2. Limpieza y 3. Guardado (tasks del checkpoint anterior).
        limpios = limpiar_datos(records, sources.hourly_variables)
        csv_limpio = guardar_resultado(limpios, run_id_datos)

        # ═══ [MLflow] Métricas de negocio / calidad de datos.
        mlflow.set_tag("ingesta_estado", "parcial" if fallidas else "completa")
        if fallidas:
            mlflow.set_tag("ciudades_fallidas", ",".join(fallidas))
        mlflow.log_metrics(
            {
                "ciudades_ok": len(sources.locations) - len(fallidas),
                "ciudades_fallidas": len(fallidas),
                "registros_crudos": len(records),
                "registros_limpios": len(limpios),
                "registros_descartados": len(records) - len(limpios),
                "duracion_ingesta_s": round(duracion_ingesta, 2),
            }
        )
        # ═══ [MLflow] Artefacto: el dataset limpio con el que se entrena.
        mlflow.log_artifact(str(csv_limpio), artifact_path="datos")

        # 4-6. Preparación, entrenamiento y evaluación.
        df = preparar_dataset(limpios)
        entrenamiento = entrenar_modelo(df, test_size, n_estimators, max_depth, random_state)
        metricas, y_pred = evaluar_modelo(entrenamiento)

        # ═══ [MLflow] Métricas del modelo y del dataset de entrenamiento.
        mlflow.log_metrics(
            {
                **metricas,
                "filas_train": len(entrenamiento["x_train"]),
                "filas_test": len(entrenamiento["x_test"]),
                "temperatura_media_c": float(df[TARGET].mean()),
                "precipitacion_total_mm": float(df["precipitation"].sum()),
            }
        )

        # 7. Reportes. ═══ [MLflow] Se suben como artefactos del run.
        carpeta_reportes = settings.data_dir / "reportes" / run_id_datos
        resumen_csv, grafico_png = generar_reportes(df, entrenamiento, y_pred, carpeta_reportes)
        mlflow.log_artifact(str(resumen_csv), artifact_path="reportes")
        mlflow.log_artifact(str(grafico_png), artifact_path="reportes")

        # ═══ [MLflow] Modelo: se guarda con su firma (esquema de entrada/salida) y un ejemplo.
        # Solo se registra en el Model Registry si la ingesta fue completa: un modelo entrenado
        # con datos parciales queda guardado en el run, pero no como nueva versión oficial.
        x_ejemplo = entrenamiento["x_test"].head(5)
        model_info = mlflow.sklearn.log_model(
            sk_model=entrenamiento["modelo"],
            name="modelo",
            signature=infer_signature(x_ejemplo, entrenamiento["modelo"].predict(x_ejemplo)),
            input_example=x_ejemplo,
            registered_model_name=None if fallidas else registered_model_name,
            # MLflow serializa con skops (formato seguro) y exige declarar los tipos internos
            # que no son de la lista estándar; el Tree del RandomForest lo generamos nosotros.
            skops_trusted_types=["sklearn.tree._tree.Tree"],
        )
        if model_info.registered_model_version:
            logger.info(
                "Modelo registrado: %s versión %s", registered_model_name, model_info.registered_model_version
            )

    # ═══ Linaje inverso: el flow run de Prefect guarda un artefacto con el link al run de MLflow.
    experimento = mlflow.get_experiment_by_name(EXPERIMENT_NAME)
    url_mlflow = f"{tracking_uri.rstrip('/')}/#/experiments/{experimento.experiment_id}/runs/{mlflow_run_id}"
    create_markdown_artifact(
        key="mlflow-run",
        markdown=(
            f"### Trazabilidad en MLflow\n\n"
            f"- Experimento: `{EXPERIMENT_NAME}`\n"
            f"- Run: [{mlflow_run_id}]({url_mlflow})\n"
            f"- Modelo: `{registered_model_name}` "
            f"versión {model_info.registered_model_version or '— (no registrado: ingesta parcial)'}\n"
            f"- MAE {metricas['mae']:.2f} °C · RMSE {metricas['rmse']:.2f} °C · R² {metricas['r2']:.3f}\n"
        ),
        description="Link al run de MLflow de esta ejecución",
    )
    logger.info("Run de MLflow: %s", url_mlflow)

    # Una corrida parcial no debe figurar en verde: queda Failed en Prefect y FAILED en MLflow.
    if fallidas:
        mlflow.MlflowClient().set_terminated(mlflow_run_id, status="FAILED")
        raise RuntimeError(f"Ingesta incompleta, fallaron: {', '.join(fallidas)}")

    return mlflow_run_id


if __name__ == "__main__":
    try:
        pipeline_trazable()
    except Exception:  # noqa: BLE001 - Prefect y MLflow ya registraron el detalle del error
        sys.exit(1)
