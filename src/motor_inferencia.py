"""Motor de inferencia RAG sobre la documentación y los logs del proyecto.

Responde preguntas técnicas sobre el propio pipeline (ingesta, Prefect, MLflow) usando
solo lo que está escrito en sus documentos, y devuelve siempre un JSON validado.

    documentos ─▶ chunking ─▶ embeddings ─▶ ChromaDB (persistente)
                                                │  Retriever (k + umbral de similitud)
    pregunta ──────────────────────────────────▶┤
                                                ▼
                     prompt (solo-contexto) ─▶ qwen2.5:3b vía Ollama (temp. 0) ─▶ PydanticOutputParser

Todo corre dentro de un ``@flow`` de Prefect y cada ejecución queda registrada en MLflow
(experimento ``AI_Inference_Engine``): parámetros (chunk_size, model_name, retrieval_k...),
tag ``prefect_flow_run_id``, métricas de uso y los resultados como artefacto.

Uso (desde la raíz del proyecto; todo corre local con Ollama, sin API keys):
    ollama pull qwen2.5:3b && ollama pull bge-m3
    mlflow server --backend-store-uri sqlite:///mlflow.db --host 127.0.0.1 --port 5000 --workers 1
    prefect server start
    PREFECT_API_URL=http://127.0.0.1:4200/api python src/motor_inferencia.py
    python src/motor_inferencia.py --pregunta "¿Qué hace el cliente ante un error 429?"
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import shutil
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import httpx
import mlflow
from dotenv import load_dotenv
from langchain_chroma import Chroma
from langchain_core.callbacks import get_usage_metadata_callback
from langchain_core.documents import Document
from langchain_core.embeddings import Embeddings
from langchain_core.exceptions import OutputParserException
from langchain_core.language_models import BaseChatModel
from langchain_core.output_parsers import PydanticOutputParser
from langchain_core.prompts import ChatPromptTemplate
from langchain_core.runnables import Runnable, RunnableLambda, RunnableParallel, RunnablePassthrough
from langchain_text_splitters import Language, RecursiveCharacterTextSplitter
from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE
from prefect.runtime import flow_run
from pydantic import BaseModel, Field

from ingestion.config import PROJECT_ROOT

EXPERIMENT_NAME = "AI_Inference_Engine"
DEFAULT_TRACKING_URI = "http://127.0.0.1:5000"
PERSIST_DIR = PROJECT_ROOT / "vectorstore" / "chroma"
RESULTADOS_DIR = PROJECT_ROOT / "data" / "inferencia"
RESPUESTA_NO_SE = "No lo sé"
OLLAMA_URL = os.getenv("OLLAMA_HOST", "http://127.0.0.1:11434").rstrip("/")

# Corpus: documentación técnica, código fuente, configuración y logs del propio proyecto.
CORPUS = {
    "documentacion": ["README.md"],
    "codigo": ["src/main.py", "src/pipeline.py", "src/pipeline_trazable.py", "src/ingestion/*.py"],
    "configuracion": ["config/sources.yaml"],
    "log": ["logs/ingestion.log"],
}
MAX_LINEAS_LOG = 400  # solo las últimas líneas: el log crece en cada corrida

PREGUNTAS_EJEMPLO = [
    "¿Qué hace el cliente HTTP cuando la API devuelve un error 429 o un timeout?",
    "¿Qué tag conecta cada run de MLflow con su ejecución de Prefect?",
    "¿Qué ciudades se descargan y de qué API vienen los datos?",
    "¿Cuál fue el precio del dólar ayer en Argentina?",  # fuera de los documentos: debe decir "No lo sé"
]


# ─────────────────────────────────────────────────────────────── esquema de salida
class RespuestaMotor(BaseModel):
    """Esquema que el LLM debe respetar. El PydanticOutputParser lo valida."""

    respuesta: str = Field(description=f"Respuesta en español. Si el contexto no alcanza: '{RESPUESTA_NO_SE}'.")
    encontrado_en_contexto: bool = Field(description="true solo si la respuesta sale del CONTEXTO.")
    fuentes: list[str] = Field(description="Archivos del CONTEXTO usados (tal como aparecen en [fuente: ...]).")
    evidencia: str = Field(description="Cita textual breve del CONTEXTO que respalda la respuesta; '' si no hay.")
    confianza: Literal["alta", "media", "baja"] = Field(description="Qué tan directamente responde el CONTEXTO.")


SYSTEM_PROMPT = """Sos el asistente técnico de un proyecto de automatización de datos con Python \
(ingesta asíncrona, Prefect y MLflow). Respondés preguntas usando ÚNICAMENTE el CONTEXTO.

Reglas:
1. No uses conocimiento propio ni supongas nada que no esté escrito en el CONTEXTO.
2. Si el CONTEXTO no contiene la respuesta, respondé exactamente "{no_se}", con \
encontrado_en_contexto=false, fuentes=[], evidencia="" y confianza="baja".
3. En "fuentes" poné solo la ruta del archivo que aparece después de "fuente:" en el CONTEXTO, por ejemplo ["README.md", "src/ingestion/client.py"].
4. "evidencia" debe ser UNA oración o línea copiada carácter por carácter del CONTEXTO (no la reescribas ni la resumas).
5. Respondé solo con el objeto JSON, sin texto adicional.

{format_instructions}"""

HUMAN_PROMPT = "CONTEXTO:\n{context}\n\nPREGUNTA: {question}"


# ─────────────────────────────────────────────────────────────── fábricas (reemplazables en tests)
def crear_embeddings(model: str) -> Embeddings:
    from langchain_ollama import OllamaEmbeddings

    return OllamaEmbeddings(model=model, base_url=OLLAMA_URL)


def crear_llm(model_name: str, temperature: float) -> BaseChatModel:
    from langchain_ollama import ChatOllama

    # temperature=0 y semilla fija: misma pregunta + mismo contexto -> misma respuesta.
    # format="json" obliga a Ollama a devolver JSON sintácticamente válido.
    # num_ctx=8192: entran los k fragmentos + instrucciones sin que Ollama trunque el prompt.
    return ChatOllama(
        model=model_name,
        base_url=OLLAMA_URL,
        temperature=temperature,
        seed=0,
        num_ctx=8192,
        format="json",
    )


# ─────────────────────────────────────────────────────────────── tasks
@task(name="cargar_documentos")
def cargar_documentos(raiz: Path = PROJECT_ROOT) -> list[Document]:
    """Lee los archivos del corpus como ``Document`` con su ruta y tipo en la metadata."""
    logger = get_run_logger()
    documentos: list[Document] = []
    for tipo, patrones in CORPUS.items():
        for patron in patrones:
            for path in sorted(raiz.glob(patron)):
                texto = path.read_text(encoding="utf-8", errors="replace")
                if tipo == "log":
                    texto = "\n".join(texto.splitlines()[-MAX_LINEAS_LOG:])
                if texto.strip():
                    rel = path.relative_to(raiz).as_posix()
                    documentos.append(Document(page_content=texto, metadata={"source": rel, "tipo": tipo}))
    if not documentos:
        raise FileNotFoundError("No se encontró ningún documento del corpus")
    logger.info("Documentos cargados: %d", len(documentos))
    return documentos


@task(name="fragmentar")
def fragmentar(documentos: list[Document], chunk_size: int, chunk_overlap: int) -> list[Document]:
    """Chunking según el tipo de archivo, para cortar por límites naturales del texto.

    - Markdown: primero por títulos (##), después por párrafos.
    - Python: primero por clases y funciones, así un fragmento no mezcla dos funciones.
    - Logs y YAML: por líneas, nunca a mitad de una línea de log.
    """
    splitters = {
        "documentacion": RecursiveCharacterTextSplitter.from_language(
            Language.MARKDOWN, chunk_size=chunk_size, chunk_overlap=chunk_overlap
        ),
        "codigo": RecursiveCharacterTextSplitter.from_language(
            Language.PYTHON, chunk_size=chunk_size, chunk_overlap=chunk_overlap
        ),
    }
    por_lineas = RecursiveCharacterTextSplitter(
        chunk_size=chunk_size, chunk_overlap=chunk_overlap, separators=["\n", " ", ""]
    )
    chunks: list[Document] = []
    for doc in documentos:
        partes = splitters.get(doc.metadata["tipo"], por_lineas).split_documents([doc])
        for i, parte in enumerate(partes):
            parte.metadata["chunk"] = i
        chunks.extend(partes)
    get_run_logger().info("Fragmentos generados: %d (chunk_size=%d)", len(chunks), chunk_size)
    return chunks


def _id_chunk(chunk: Document) -> str:
    base = f"{chunk.metadata['source']}|{chunk.metadata['chunk']}|{chunk.page_content}"
    return hashlib.sha256(base.encode("utf-8")).hexdigest()[:32]


# NO_CACHE: recibe/devuelve objetos (embeddings, Chroma) que Prefect no puede hashear.
@task(name="indexar", cache_policy=NO_CACHE)
def indexar(
    chunks: list[Document], embeddings: Embeddings, embedding_model: str, chunk_size: int, chunk_overlap: int,
    persist_dir: Path | None = None,
) -> tuple[Chroma, int]:
    """Indexa en ChromaDB persistente. Solo se calculan embeddings de los fragmentos nuevos.

    Cada fragmento tiene un id derivado de su contenido: si el documento no cambió, el id
    ya existe en disco y no se vuelve a pagar su embedding. Devuelve (vector store, nuevos).
    """
    logger = get_run_logger()
    nombre = f"proyecto_cs{chunk_size}_ov{chunk_overlap}_{embedding_model}".replace(".", "-")[:60]
    # ═══ persist_directory: el índice sobrevive entre ejecuciones (no se re-embebe todo).
    vector_store = Chroma(
        collection_name=nombre,
        embedding_function=embeddings,
        persist_directory=str(persist_dir or PERSIST_DIR),
        collection_metadata={"hnsw:space": "cosine"},  # relevancia = similitud coseno
    )
    ids = [_id_chunk(c) for c in chunks]
    existentes = set(vector_store.get(include=[])["ids"])
    nuevos = [(i, c) for i, c in zip(ids, chunks) if i not in existentes]
    obsoletos = list(existentes - set(ids))  # fragmentos de versiones viejas de los documentos
    if obsoletos:
        vector_store.delete(ids=obsoletos)
    if nuevos:
        vector_store.add_documents([c for _, c in nuevos], ids=[i for i, _ in nuevos])
    logger.info(
        "Índice '%s': %d fragmentos (%d nuevos embebidos, %d reutilizados, %d eliminados)",
        nombre, len(ids), len(nuevos), len(ids) - len(nuevos), len(obsoletos),
    )
    return vector_store, len(nuevos)


def _formatear_contexto(docs: list[Document]) -> str:
    return "\n\n".join(
        f"[fuente: {d.metadata['source']} | fragmento {d.metadata['chunk']}]\n{d.page_content}" for d in docs
    )


def construir_cadena(vector_store: Chroma, llm: BaseChatModel, retrieval_k: int, score_threshold: float) -> Runnable:
    """Cadena LCEL: Retriever -> prompt -> ChatModel -> PydanticOutputParser.

    Si ningún fragmento supera el umbral de similitud, se responde "No lo sé" SIN llamar
    al LLM: sin contexto no hay nada sobre lo que el modelo pueda responder con fidelidad.
    Devuelve {"question", "docs", "resultado": RespuestaMotor}.
    """
    retriever = vector_store.as_retriever(
        search_type="similarity_score_threshold",
        search_kwargs={"k": retrieval_k, "score_threshold": score_threshold},
    )
    parser = PydanticOutputParser(pydantic_object=RespuestaMotor)
    prompt = ChatPromptTemplate.from_messages([("system", SYSTEM_PROMPT), ("human", HUMAN_PROMPT)]).partial(
        no_se=RESPUESTA_NO_SE, format_instructions=parser.get_format_instructions()
    )
    generar = prompt | llm | parser

    def responder(entrada: dict[str, Any]) -> RespuestaMotor:
        if not entrada["docs"]:
            return RespuestaMotor(
                respuesta=RESPUESTA_NO_SE, encontrado_en_contexto=False, fuentes=[], evidencia="", confianza="baja"
            )
        resultado = generar.invoke({"context": _formatear_contexto(entrada["docs"]), "question": entrada["question"]})
        return _normalizar(resultado, entrada["docs"])

    return RunnableParallel(docs=retriever, question=RunnablePassthrough()) | RunnablePassthrough.assign(
        resultado=RunnableLambda(responder)
    )


def _normalizar(resultado: RespuestaMotor, docs: list[Document]) -> RespuestaMotor:
    """Ajustes deterministas sobre la salida del LLM (no agregan información, solo la ordenan).

    - "No lo sé" implica que no hay fuentes ni evidencia, aunque el modelo haya puesto alguna.
    - La evidencia se compacta en una sola línea (sin saltos ni sangrías del código citado).
    - Si el modelo copió la etiqueta completa ("fuente: README.md | fragmento 3"), se deja
      solo la ruta del archivo recuperado que contiene. Lo que no coincide con ningún archivo
      recuperado se mantiene tal cual para que la validación lo cuente como fuente inventada.
    """
    if resultado.respuesta.strip().rstrip(".") == RESPUESTA_NO_SE:
        return resultado.model_copy(update={"respuesta": RESPUESTA_NO_SE, "encontrado_en_contexto": False,
                                            "fuentes": [], "evidencia": "", "confianza": "baja"})
    recuperadas = sorted({d.metadata["source"] for d in docs}, key=len, reverse=True)
    fuentes: list[str] = []
    for f in resultado.fuentes:
        ruta = f if f in recuperadas else next((r for r in recuperadas if r in f), f)
        if ruta not in fuentes:
            fuentes.append(ruta)
    # La cita se guarda en una sola línea (la validación también compara sin saltos de línea).
    return resultado.model_copy(update={"fuentes": fuentes, "evidencia": " ".join(resultado.evidencia.split())})


def validar_fidelidad(resultado: RespuestaMotor, docs: list[Document]) -> dict[str, Any]:
    """Controles posteriores: las fuentes y la evidencia citadas tienen que existir en el contexto."""
    recuperadas = {d.metadata["source"] for d in docs}
    contexto = " ".join(" ".join(d.page_content.split()) for d in docs)
    evidencia = " ".join(resultado.evidencia.split())
    return {
        "fuentes_inventadas": [f for f in resultado.fuentes if f not in recuperadas],
        "evidencia_textual": (evidencia in contexto) if evidencia else None,
    }


@task(name="responder_preguntas", cache_policy=NO_CACHE)
def responder_preguntas(cadena: Runnable, vector_store: Chroma, preguntas: list[str]) -> list[dict[str, Any]]:
    logger = get_run_logger()
    resultados = []
    for pregunta in preguntas:
        inicio = time.perf_counter()
        registro: dict[str, Any] = {"pregunta_ejemplo": pregunta}
        try:
            salida = cadena.invoke(pregunta)
            resultado: RespuestaMotor = salida["resultado"]
            registro["JSON_resultado"] = resultado.model_dump()
            registro["validacion"] = validar_fidelidad(resultado, salida["docs"])
        except OutputParserException as exc:
            # El LLM devolvió algo que no cumple el esquema: se registra y se sigue con la próxima.
            logger.error("Salida inválida para '%s': %s", pregunta, exc)
            registro["error"] = f"OutputParserException: {exc}"
        # Solo para el informe: qué fragmentos había y con qué similitud (k=4, sin umbral).
        registro["fragmentos_recuperados"] = [
            {"fuente": d.metadata["source"], "fragmento": d.metadata["chunk"], "similitud": round(s, 3)}
            for d, s in vector_store.similarity_search_with_relevance_scores(pregunta, k=4)
        ]
        registro["latencia_s"] = round(time.perf_counter() - inicio, 2)
        logger.info(
            "[%.1fs] %s -> %s", registro["latencia_s"], pregunta,
            registro.get("JSON_resultado", {}).get("respuesta", "ERROR")[:100],
        )
        resultados.append(registro)
    return resultados


# ─────────────────────────────────────────────────────────────── configuración y flow
def _verificar_entorno(*modelos: str) -> str:
    """Falla rápido si Ollama no responde, faltan los modelos o no responde MLflow."""
    load_dotenv(PROJECT_ROOT / ".env")
    try:
        tags = httpx.get(f"{OLLAMA_URL}/api/tags", timeout=5).raise_for_status().json()
    except httpx.HTTPError as exc:
        raise RuntimeError(f"No responde Ollama en {OLLAMA_URL}: abrí la app de Ollama") from exc
    instalados = {m["name"] for m in tags.get("models", [])}
    faltan = [m for m in modelos if m not in instalados and f"{m}:latest" not in instalados]
    if faltan:
        raise RuntimeError("Faltan modelos en Ollama: " + " ".join(f"ollama pull {m};" for m in faltan))
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI") or DEFAULT_TRACKING_URI
    if tracking_uri.startswith("http"):
        try:
            httpx.get(f"{tracking_uri.rstrip('/')}/health", timeout=5).raise_for_status()
        except httpx.HTTPError as exc:
            raise RuntimeError(
                f"No responde MLflow en {tracking_uri}. Inicialo con: "
                "mlflow server --backend-store-uri sqlite:///mlflow.db --port 5000 --workers 1"
            ) from exc
    return tracking_uri


@flow(name="motor-inferencia-rag")
def motor_inferencia(
    preguntas: list[str] | None = None,
    chunk_size: int = 1000,
    chunk_overlap: int = 150,
    model_name: str = "qwen2.5:3b",
    embedding_model: str = "bge-m3",
    retrieval_k: int = 4,
    score_threshold: float = 0.5,
    temperature: float = 0.0,
) -> Path:
    """Indexa los documentos del proyecto y responde las preguntas con salida JSON validada."""
    logger = get_run_logger()
    preguntas = preguntas or PREGUNTAS_EJEMPLO
    tracking_uri = _verificar_entorno(model_name, embedding_model)
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(EXPERIMENT_NAME)

    # ═══ [MLflow] Un run por ejecución del flow, con el linaje a Prefect.
    with mlflow.start_run(run_name=flow_run.get_name()) as run:
        mlflow.set_tags({
            "prefect_flow_run_id": str(flow_run.get_id()),
            "prefect_flow_run_name": flow_run.get_name(),
            "prefect_flow_name": flow_run.get_flow_name(),
            "tipo": "rag-langchain",
        })
        # ═══ [MLflow] Parámetros pedidos por la consigna (chunk_size, model_name, retrieval_k) y el resto.
        mlflow.log_params({
            "chunk_size": chunk_size,
            "chunk_overlap": chunk_overlap,
            "model_name": model_name,
            "embedding_model": embedding_model,
            "retrieval_k": retrieval_k,
            "score_threshold": score_threshold,
            "temperature": temperature,
            "vector_store": "Chroma (persistente)",
            "output_parser": "PydanticOutputParser(RespuestaMotor)",
            "n_preguntas": len(preguntas),
        })

        documentos = cargar_documentos()
        chunks = fragmentar(documentos, chunk_size, chunk_overlap)
        with get_usage_metadata_callback() as uso:
            vector_store, nuevos = indexar(chunks, crear_embeddings(embedding_model), embedding_model,
                                           chunk_size, chunk_overlap)
            cadena = construir_cadena(vector_store, crear_llm(model_name, temperature), retrieval_k, score_threshold)
            resultados = responder_preguntas(cadena, vector_store, preguntas)

        tokens = {k: sum(u.get(k, 0) for u in uso.usage_metadata.values())
                  for k in ("input_tokens", "output_tokens", "total_tokens")}
        respondidas = [r for r in resultados if "JSON_resultado" in r]
        metricas = {
            "documentos": len(documentos),
            "chunks": len(chunks),
            "chunks_embebidos_nuevos": nuevos,
            "indice_reutilizado_pct": round(100 * (len(chunks) - nuevos) / len(chunks), 1),
            "respuestas_validas": len(respondidas),
            "respuestas_no_se": sum(r["JSON_resultado"]["respuesta"] == RESPUESTA_NO_SE for r in respondidas),
            "errores_parseo": len(resultados) - len(respondidas),
            "fuentes_inventadas": sum(len(r["validacion"]["fuentes_inventadas"]) for r in respondidas),
            "latencia_media_s": round(sum(r["latencia_s"] for r in resultados) / len(resultados), 2),
            "tokens_llm_entrada": tokens["input_tokens"],
            "tokens_llm_salida": tokens["output_tokens"],
        }
        mlflow.log_metrics(metricas)

        # ═══ [MLflow] Artefactos: resultados, esquema JSON y prompt usados en esta ejecución.
        RESULTADOS_DIR.mkdir(parents=True, exist_ok=True)
        salida = RESULTADOS_DIR / f"resultados_{datetime.now():%Y-%m-%d_%H%M%S}.json"
        salida.write_text(json.dumps({
            "mlflow_run_id": run.info.run_id,
            "mlflow_run_name": run.info.run_name,
            "prefect_flow_run_id": str(flow_run.get_id()),
            "parametros": {"chunk_size": chunk_size, "chunk_overlap": chunk_overlap, "model_name": model_name,
                           "embedding_model": embedding_model, "retrieval_k": retrieval_k,
                           "score_threshold": score_threshold, "temperature": temperature},
            "metricas": metricas,
            "documentos": [d.metadata["source"] for d in documentos],
            "resultados": resultados,
        }, ensure_ascii=False, indent=2), encoding="utf-8")
        mlflow.log_artifact(str(salida), artifact_path="resultados")
        mlflow.log_dict(RespuestaMotor.model_json_schema(), "esquema/respuesta_motor.schema.json")
        mlflow.log_text(f"[system]\n{SYSTEM_PROMPT}\n\n[human]\n{HUMAN_PROMPT}", "prompt/prompt.txt")

        logger.info("Resultados: %s | MLflow run %s", salida.name, run.info.run_id)
    return salida


class _FormatoLog(logging.Formatter):
    """Formato del log de la corrida: hora, nombre del flow run o task run y mensaje."""

    def format(self, record: logging.LogRecord) -> str:
        quien = getattr(record, "task_run_name", None) or getattr(record, "flow_run_name", None) or record.name
        return f"{self.formatTime(record, '%H:%M:%S')}  [{quien}] {record.getMessage()}"


def _guardar_log_de_corrida() -> logging.Handler:
    """Copia los logs de Prefect de esta corrida a data/inferencia/ejecucion_<fecha>.log."""
    RESULTADOS_DIR.mkdir(parents=True, exist_ok=True)
    handler = logging.FileHandler(RESULTADOS_DIR / f"ejecucion_{datetime.now():%Y-%m-%d_%H%M%S}.log", encoding="utf-8")
    handler.setLevel(logging.INFO)
    handler.setFormatter(_FormatoLog())
    for nombre in ("prefect.flow_runs", "prefect.task_runs"):
        logging.getLogger(nombre).addHandler(handler)
    return handler


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Motor de inferencia RAG (LangChain + Chroma + Ollama)")
    ap.add_argument("--pregunta", action="append", help="pregunta a responder (se puede repetir)")
    ap.add_argument("--reindexar", action="store_true", help="borra el índice de Chroma y lo vuelve a crear")
    args = ap.parse_args(argv)
    if args.reindexar and PERSIST_DIR.exists():
        shutil.rmtree(PERSIST_DIR)
    handler = _guardar_log_de_corrida()
    try:
        salida = motor_inferencia(preguntas=args.pregunta)
    except Exception as exc:  # noqa: BLE001
        print(f"\nERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        for nombre in ("prefect.flow_runs", "prefect.task_runs"):
            logging.getLogger(nombre).removeHandler(handler)
        handler.close()
    for r in json.loads(salida.read_text(encoding="utf-8"))["resultados"]:
        print(f"\nPregunta: {r['pregunta_ejemplo']}")
        print(json.dumps(r.get("JSON_resultado", r.get("error")), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
