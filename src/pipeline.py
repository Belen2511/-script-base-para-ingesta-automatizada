"""Pipeline de clima orquestado con Prefect.

Reutiliza el motor de ingesta del Módulo 2 (``src/ingestion/``) y lo coordina con un
``@flow`` y tres ``@task``:

    ingestar_ubicacion (una por ciudad, en paralelo) -> limpiar_datos -> guardar_resultado

Uso (desde la raíz del proyecto):
    prefect server start                                        # terminal 1
    PREFECT_API_URL=http://127.0.0.1:4200/api python src/pipeline.py   # terminal 2
"""

from __future__ import annotations

import asyncio
import sys
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from prefect import flow, get_run_logger, task
from prefect.futures import wait
from prefect.task_runners import ThreadPoolTaskRunner

from ingestion import (
    DataCollector,
    LocalStorage,
    Location,
    Settings,
    SourcesConfig,
    TransientError,
    WeatherParser,
    load_sources,
)
from ingestion.config import PROJECT_ROOT

Records = list[dict[str, Any]]

DEFAULT_SOURCES = PROJECT_ROOT / "config" / "sources.yaml"
# El contenedor corre en UTC: se fija la zona para que la fecha del archivo sea la local.
TIMEZONE = ZoneInfo("America/Argentina/Buenos_Aires")
MAX_PARALLEL_TASKS = 5


def es_error_transitorio(task, task_run, state) -> bool:
    """Decide si Prefect reintenta: solo ante fallos temporales (red, timeout, 429, 5xx)."""
    try:
        state.result()
    except TransientError:
        return True
    except Exception:  # noqa: BLE001 - cualquier otro error es definitivo
        return False
    return False


@task(
    name="ingestar_ubicacion",
    task_run_name="ingestar-{location.name}",
    retries=2,
    retry_delay_seconds=[5, 15],
    retry_condition_fn=es_error_transitorio,
)
def ingestar_ubicacion(location: Location, sources: SourcesConfig, run_id: str) -> Records:
    """Descarga una ciudad desde la API, guarda el JSON crudo y lo convierte en filas."""
    logger = get_run_logger()
    logger.info("[%s] Inicio de ingesta", location.name)

    # Settings se lee acá (y no se recibe como parámetro) para no exponer la API key en Prefect.
    settings = Settings.from_env()

    async def descargar() -> dict[str, Any]:
        async with DataCollector(settings) as collector:
            return await collector.fetch_forecast(location, sources)

    payload = asyncio.run(descargar())
    LocalStorage(settings.data_dir, run_id).save_raw(location.name, payload)
    records = WeatherParser().parse(location, payload)

    logger.info("[%s] Fin de ingesta: %d registros", location.name, len(records))
    return records


@task(name="limpiar_datos")
def limpiar_datos(records: Records, variables: tuple[str, ...]) -> Records:
    """Descarta duplicados (ciudad + hora) y filas con mediciones faltantes, y ordena."""
    logger = get_run_logger()
    logger.info("Inicio de limpieza: %d registros", len(records))

    unicos: dict[tuple[str, str], dict[str, Any]] = {}
    incompletos = 0
    for row in records:
        if any(row.get(variable) is None for variable in variables):
            incompletos += 1
            continue
        unicos[(row["location"], row["time"])] = row

    limpios = [unicos[key] for key in sorted(unicos)]
    duplicados = len(records) - incompletos - len(limpios)
    logger.info(
        "Fin de limpieza: %d registros válidos (%d incompletos y %d duplicados descartados)",
        len(limpios),
        incompletos,
        duplicados,
    )
    return limpios


@task(name="guardar_resultado")
def guardar_resultado(records: Records, run_id: str) -> Path:
    """Escribe el CSV final. ``run_id`` aporta la fecha y hora de ejecución al nombre."""
    logger = get_run_logger()
    logger.info("Inicio de guardado: %d registros", len(records))

    path = LocalStorage(Settings.from_env().data_dir, run_id).save_records(records, "clima_horario")
    if path is None:
        raise ValueError("No quedaron registros válidos para guardar")

    logger.info("Fin de guardado: %s (%d bytes)", path.name, path.stat().st_size)
    return path


@flow(
    name="pipeline-clima",
    log_prints=True,
    task_runner=ThreadPoolTaskRunner(max_workers=MAX_PARALLEL_TASKS),
)
def pipeline_clima(sources_path: Path = DEFAULT_SOURCES) -> Path:
    """Coordina ingesta (en paralelo), limpieza y guardado del clima horario."""
    logger = get_run_logger()
    sources = load_sources(sources_path)
    run_id = datetime.now(TIMEZONE).strftime("%Y-%m-%d_%H%M%S")
    logger.info("Inicio del pipeline run_id=%s | %d fuentes", run_id, len(sources.locations))

    # 1. Ingesta: una task por ciudad. El fallo de una no cancela a las demás.
    futures = [
        ingestar_ubicacion.submit(location, sources, run_id) for location in sources.locations
    ]
    wait(futures)

    records: Records = []
    fallidas: list[str] = []
    for location, future in zip(sources.locations, futures):
        if future.state.is_completed():
            records.extend(future.result())
        else:
            fallidas.append(location.name)
            logger.error("[%s] La ingesta falló: se continúa sin esta fuente", location.name)

    # 2. Limpieza y 3. Guardado: se conserva lo que sí se pudo descargar.
    limpios = limpiar_datos(records, sources.hourly_variables)
    output = guardar_resultado(limpios, run_id)

    # Una corrida parcial no debe figurar en verde en el dashboard.
    if fallidas:
        raise RuntimeError(f"Ingesta incompleta, fallaron: {', '.join(fallidas)}")

    logger.info("Fin del pipeline: %s", output.name)
    return output


if __name__ == "__main__":
    try:
        pipeline_clima()
    except Exception:  # noqa: BLE001 - Prefect ya registró el detalle del error
        sys.exit(1)
