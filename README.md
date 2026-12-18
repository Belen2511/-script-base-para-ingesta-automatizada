#  Motor de ingesta asíncrona

Primer componente de la arquitectura de automatización: un paquete de Python
(`src/ingestion/`) que descarga datos de varias fuentes **en paralelo** con `asyncio`,
de forma **resiliente** (timeouts, reintentos, logging estructurado) y con las capas de
conexión, parseo y almacenamiento **desacopladas** en clases.

## Qué datos descarga

Datos meteorológicos horarios de la API pública [Open-Meteo](https://open-meteo.com/en/docs)
(`GET /v1/forecast`) para 9 ciudades argentinas definidas en
[`config/sources.yaml`](config/sources.yaml): Buenos Aires, Córdoba, Rosario, Mendoza,
Salta, Bariloche, Mar del Plata, Ushuaia y Posadas (Misiones).

| Variable | Unidad |
|---|---|
| `temperature_2m` | °C |
| `relative_humidity_2m` | % |
| `precipitation` | mm |
| `wind_speed_10m` | km/h |

Se piden las horas observadas del día anterior (`past_days: 1`) y el pronóstico del día
(`forecast_days: 1`): 48 filas por ciudad. Para agregar ciudades o variables solo hay que
editar el YAML; no se toca código.

Open-Meteo es gratuito y no exige clave. `OPEN_METEO_API_KEY` es opcional (planes
comerciales); si se define, el cliente la envía como parámetro `apikey`.

### Salidas

| Ruta | Contenido |
|---|---|
| `data/raw/<run_id>/<ciudad>.json` | Respuesta original de la API, sin tocar |
| `data/processed/weather_hourly_<run_id>.csv` | Todas las ciudades en formato largo (una fila por ciudad y hora) |
| `logs/ingestion.log` | Log de ejecución (rota a 1 MB, conserva 3 archivos) |

`data/` y `logs/` no se versionan.

## Estructura

```
.
├── config/
│   └── sources.yaml          # Ubicaciones y variables a descargar
├── src/
│   ├── main.py               # Script principal: orquesta con asyncio.gather()
│   ├── pipeline.py           # Flow de Prefect: ingesta -> limpieza -> guardado
│   ├── pipeline_trazable.py  # Flow de Prefect + MLflow: entrena, registra y traza
│   ├── motor_inferencia.py   # RAG con LangChain: Chroma + Ollama + salida JSON
│   ├── check_env.py          # Verificación del entorno (Checkpoint 1)
│   └── ingestion/            # Paquete de ingesta
│       ├── client.py         # DataCollector: sesión httpx async, timeout, reintentos
│       ├── parser.py         # WeatherParser: JSON crudo -> registros tabulares
│       ├── storage.py        # LocalStorage: guarda JSON crudo y CSV procesado
│       ├── config.py         # Settings (.env) y SourcesConfig (YAML)
│       ├── logger.py         # Logging con timestamp/nivel/módulo, texto o JSON
│       └── exceptions.py     # TransientError / PermanentError / ParsingError / ConfigError
├── tests/                    # Tests con transporte HTTP simulado (sin red)
├── .devcontainer/  Dockerfile  .env.example  pyproject.toml
├── requirements.txt          # Dependencias de ejecución
└── requirements-dev.txt      # + pytest
```

## Instalación

Requiere Python 3.10–3.12 (con 3.13 o superior algunas dependencias fijadas no tienen wheels y la instalación falla). Desde la raíz del proyecto (o dentro del Dev Container):

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    |    Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
```

Opcionalmente, como paquete instalable (para importarlo desde notebooks u otros módulos):

```bash
pip install -e ".[dev]"
```

### Configuración

```bash
cp .env.example .env      # Windows: copy .env.example .env
```

`.env` está en `.gitignore`: **nunca se sube al repositorio**. Todas las variables de la
ingesta tienen valores por defecto, así que el script funciona aunque no estén definidas.

| Variable | Default | Para qué sirve |
|---|---|---|
| `OPEN_METEO_BASE_URL` | `https://api.open-meteo.com` | URL base de la API |
| `OPEN_METEO_API_KEY` | vacío | Clave opcional (plan comercial) |
| `HTTP_TIMEOUT_SECONDS` | `10` | Timeout de cada solicitud |
| `HTTP_MAX_RETRIES` | `3` | Reintentos ante errores transitorios |
| `HTTP_BACKOFF_SECONDS` | `1` | Espera base del backoff exponencial (1 s, 2 s, 4 s…) |
| `MAX_CONCURRENCY` | `5` | Solicitudes simultáneas como máximo |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `LOG_FORMAT` | `text` | `text` o `json` (una línea JSON por evento) |

## Ejecución

```bash
python src/main.py                # ingesta concurrente
python src/main.py --benchmark    # secuencial vs concurrente, con tiempos
python src/main.py --sources otra_config.yaml
```

Ejemplo de salida:

```
2026-11-24 10:15:02 | INFO     | ingestion.main | Inicio de ingesta run_id=20261124T131502Z | 9 fuentes | timeout=10.0s | reintentos=3 | concurrencia=5
2026-11-24 10:15:03 | INFO     | ingestion.main | [cordoba] OK: 48 registros
...
2026-11-24 10:15:03 | INFO     | ingestion.main | Concurrente (asyncio.gather): 0.41 s
2026-11-24 10:15:03 | INFO     | ingestion.main | BENCHMARK -> secuencial 1.92 s vs concurrente 0.41 s | 4.7x más rápido
2026-11-24 10:15:03 | INFO     | ingestion.storage | 432 registros guardados en data/processed/weather_hourly_20261124T131502Z.csv
2026-11-24 10:15:03 | INFO     | ingestion.main | Ingesta finalizada correctamente: 9/9 fuentes
```

Códigos de salida: `0` todo OK · `1` alguna fuente falló (las demás se guardan igual) ·
`2` configuración inválida · `130` interrumpido con Ctrl+C.

### Pipeline orquestado con Prefect

`src/pipeline.py` coordina el mismo motor de ingesta con un `@flow` y tres `@task`:
`ingestar_ubicacion` (una por ciudad, en paralelo), `limpiar_datos` y `guardar_resultado`.

Terminal 1:

```bash
prefect server start
```

Terminal 2 (Linux / Dev Container):

```bash
PREFECT_API_URL=http://127.0.0.1:4200/api python src/pipeline.py
```

El historial se ve en http://127.0.0.1:4200/runs. Si el puerto 4200 está ocupado, usar
`prefect server start --port 4201` y cambiar el puerto en `PREFECT_API_URL`.

- **Salida:** `data/processed/clima_horario_AAAA-MM-DD_HHMMSS.csv` (hora de Argentina).
- **Reintentos:** además de los del cliente HTTP, Prefect reintenta la ingesta 2 veces
  (a los 5 y 15 s), solo ante errores transitorios.
- **Fallos parciales:** se guarda lo descargado y el flow termina en `Failed`.

El PDF de esta entrega se genera con`
`python tools/build_pdf_orquestacion.py --apellido TuApellido --nombre TuNombre.

### Pipeline trazable con MLflow

`src/pipeline_trazable.py` extiende el flow anterior: reutiliza sus tareas de ingesta,
limpieza y guardado, entrena un modelo (`RandomForestRegressor` que estima la temperatura
a partir de hora, humedad, lluvia, viento y ubicación) y deja **cada ejecución persistida
en MLflow**, en el experimento `AI_Automation_Pipeline`.

| Qué | Cómo se registra |
|---|---|
| Linaje | Tag `prefect_flow_run_id` con el ID del flow run de Prefect (más nombre del flow y del run). El run de MLflow se llama igual que el de Prefect |
| Parámetros | `mlflow.log_params()`: todos los parámetros del flow (`test_size`, `n_estimators`, `max_depth`, `random_state`...) y la configuración de la ingesta |
| Métricas de negocio | Ciudades OK/fallidas, registros crudos/limpios/descartados, duración de la ingesta, temperatura media, precipitación total |
| Métricas del modelo | MAE, RMSE, R² sobre el conjunto de test |
| Artefactos | `datos/clima_horario_*.csv` (dataset de entrenamiento), `reportes/resumen_por_ciudad.csv`, `reportes/evaluacion_modelo.png` |
| Modelo | `mlflow.sklearn.log_model()` con firma y ejemplo de entrada, registrado en el Model Registry como **`modelo_temperatura_clima`** |
| Linaje inverso | En Prefect, el flow run tiene un artefacto `mlflow-run` con el link al run de MLflow |

Tres terminales, desde la raíz del proyecto:

```bash
# 1. MLflow (la base SQLite es necesaria para el Model Registry)
mlflow server --backend-store-uri sqlite:///mlflow.db --host 127.0.0.1 --port 5000 --workers 1

# 2. Prefect
prefect server start

# 3. El flow
PREFECT_API_URL=http://127.0.0.1:4200/api python src/pipeline_trazable.py
```

En PowerShell, el paso 3 es:
`$env:PREFECT_API_URL="http://127.0.0.1:4200/api"; python src/pipeline_trazable.py`.

- **MLflow UI:** http://127.0.0.1:5000 → experimento `AI_Automation_Pipeline`
  (y la pestaña *Models* para el registry). La URL sale de `MLFLOW_TRACKING_URI` en `.env`.
- **`--workers 1`:** en Windows, con varios workers el servidor de MLflow deja algunas
  solicitudes colgadas 120 s. Con uno solo responde al instante.
- **Fallos parciales:** si alguna ciudad falla, el modelo se guarda en el run pero **no**
  se registra como nueva versión; el run queda `FAILED` en MLflow y `Failed` en Prefect,
  con los tags `ingesta_estado=parcial` y `ciudades_fallidas`.
- Si el servidor de MLflow no responde, el flow se detiene enseguida con un mensaje que
  indica cómo iniciarlo.
- `mlflow.db` y `mlartifacts/` (datos del servidor local) no se versionan.

### Motor de inferencia con LangChain (RAG)

`src/motor_inferencia.py` responde preguntas técnicas sobre este mismo proyecto usando como
base de conocimiento su README, su código, `config/sources.yaml` y `logs/ingestion.log`.

| Pieza | Configuración |
|---|---|
| Chunking | `RecursiveCharacterTextSplitter`, 1000 caracteres con 150 de solapamiento; Markdown por títulos, Python por funciones, logs por líneas |
| Vector Store | ChromaDB con `persist_directory` en `vectorstore/chroma` (no se versiona): solo se calculan embeddings de lo que cambió |
| Retriever | `k=4` y umbral de similitud coseno `0.5` (calibrado con bge-m3); sin fragmentos relevantes responde "No lo sé" sin llamar al LLM |
| ChatModel | `qwen2.5:3b` local con Ollama, `temperature=0`, respuesta en modo JSON |
| Embeddings | `bge-m3` (multilingüe) con Ollama |
| Salida | `PydanticOutputParser` con el esquema `RespuestaMotor` (respuesta, encontrado_en_contexto, fuentes, evidencia, confianza) |
| Orquestación | `@flow` de Prefect `motor-inferencia-rag` |
| Trazabilidad | Experimento MLflow `AI_Inference_Engine`: `chunk_size`, `model_name`, `retrieval_k` y demás parámetros, tag `prefect_flow_run_id`, métricas (tokens, latencia, fuentes inventadas) y artefactos (resultados, esquema, prompt) |

Corre 100% local, sin API keys. Requiere [Ollama](https://ollama.com) con los modelos descargados
y los servidores de MLflow y Prefect levantados:

```bash
ollama pull qwen2.5:3b
ollama pull bge-m3
PREFECT_API_URL=http://127.0.0.1:4200/api python src/motor_inferencia.py
python src/motor_inferencia.py --pregunta "¿Qué hace el cliente ante un error 429?"
```

Cada corrida deja en `data/inferencia/` los resultados (`resultados_*.json`) y el log de Prefect
(`ejecucion_*.log`). El informe de la entrega se genera con
`python tools/build_pdf_langchain.py --nombre TuNombre --apellido TuApellido` y usa dos capturas:
`docs/capturas/prefect_langchain_run.png` (la corrida en Prefect) y
`docs/capturas/mlflow_langchain_params.png` (los parámetros del run en MLflow).

### Tests

```bash
pip install -r requirements-dev.txt
pytest
```

Los tests simulan la API con `httpx.MockTransport`, así que no necesitan red: verifican
reintentos ante 503 y timeouts, que 400/401/403/404 no se reintenten, el envío de la clave,
la ejecución concurrente, el parser y el almacenamiento.

## Cómo funciona

### Asincronía y concurrencia

`main.py` crea una corrutina por ciudad y las lanza juntas con
`asyncio.gather(*tareas, return_exceptions=True)`. Mientras una solicitud espera la red, el
event loop atiende las demás, así que el tiempo total se acerca al de la solicitud más
lenta en lugar de a la suma de todas. `--benchmark` lo mide en cada corrida.

`return_exceptions=True` hace que un fallo en una ciudad no cancele a las otras. Un
`asyncio.Semaphore` limita las solicitudes simultáneas (`MAX_CONCURRENCY`) y la escritura a
disco se delega a un hilo (`asyncio.to_thread`) para no bloquear el loop.

### Resiliencia: errores transitorios vs. permanentes

| Tipo | Casos | Qué hace el cliente |
|---|---|---|
| `TransientError` | Timeout, error de conexión/DNS, HTTP 408, 425, 429, 500, 502, 503, 504 | `logging.error` del intento, reintenta con backoff exponencial; si se agotan los intentos, abandona esa fuente |
| `PermanentError` | HTTP 401/403 (credenciales inválidas), 400/404 (parámetros o recurso inválidos), respuesta no-JSON | `logging.error` y abandona esa fuente sin reintentar |
| `ParsingError` | La respuesta no tiene la estructura esperada | Se registra y la fuente se marca como fallida |
| `ConfigError` | `.env` o YAML inválidos | El programa termina con código 2 antes de hacer solicitudes |

Siempre se cierra la sesión HTTP (`async with`) y se guarda lo que sí se descargó.

Para ver la resiliencia en acción sin cortar la red:

```bash
# Timeouts forzados: cada ciudad reintenta y termina con error de forma ordenada
HTTP_TIMEOUT_SECONDS=0.001 HTTP_MAX_RETRIES=1 python src/main.py
```

En PowerShell: `$env:HTTP_TIMEOUT_SECONDS="0.001"; $env:HTTP_MAX_RETRIES="1"; python src/main.py`
(después, `Remove-Item Env:HTTP_TIMEOUT_SECONDS, Env:HTTP_MAX_RETRIES`).

### Desacoplamiento

| Clase | Responsabilidad | No hace |
|---|---|---|
| `DataCollector` | Conexión, timeout, reintentos, clasificación de errores | No transforma ni guarda datos |
| `WeatherParser` | Convertir el JSON en filas planas y validar su forma | No sabe de HTTP |
| `LocalStorage` | Persistir JSON crudo y CSV | No sabe de la API |

Gracias a esta separación, cambiar de fuente (otra API, archivos) o de destino (base de
datos, S3) toca una sola clase, y un agente de IA puede invocar cada pieza por separado.

## Entorno de desarrollo (Checkpoint 1)

1. Copiar `.env.example` a `.env`.
2. Abrir la carpeta en VS Code con Docker Desktop corriendo →
   `Ctrl+Shift+P` → **Dev Containers: Reopen in Container**.
3. Verificar el entorno: `python src/check_env.py`.

El PDF del Checkpoint 1 se genera con
`python tools/build_pdf.py --apellido TuApellido --nombre TuNombre` (ver capturas en
`docs/capturas/`).
