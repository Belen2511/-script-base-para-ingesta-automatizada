"""Tests del motor RAG sin red ni créditos: embeddings y LLM falsos, MLflow en SQLite temporal."""

import hashlib
import json
import math
import re

import mlflow
import pytest
from langchain_core.embeddings import Embeddings
from langchain_core.language_models.fake_chat_models import FakeListChatModel
from prefect.testing.utilities import prefect_test_harness

import motor_inferencia as motor

RESPUESTA_OK = json.dumps({
    "respuesta": "Lo trata como error transitorio y reintenta con backoff exponencial.",
    "encontrado_en_contexto": True,
    "fuentes": ["README.md", "inventado.py"],
    "evidencia": "reintenta",
    "confianza": "alta",
})


class BolsaDePalabras(Embeddings):
    """Embedding determinístico: textos con palabras en común quedan cerca."""

    dim = 4096

    def _vector(self, texto: str) -> list[float]:
        v = [0.0] * self.dim
        for palabra in re.findall(r"\w+", texto.lower()):
            v[int(hashlib.md5(palabra.encode()).hexdigest(), 16) % self.dim] += 1.0
        norma = math.sqrt(sum(x * x for x in v)) or 1.0
        return [x / norma for x in v]

    def embed_documents(self, texts):
        self.llamadas = getattr(self, "llamadas", 0) + len(texts)
        return [self._vector(t) for t in texts]

    def embed_query(self, text):
        return self._vector(text)


@pytest.fixture(scope="module", autouse=True)
def prefect_db():
    with prefect_test_harness():
        yield


@pytest.fixture
def entorno(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(motor, "PERSIST_DIR", tmp_path / "chroma")
    monkeypatch.setattr(motor, "RESULTADOS_DIR", tmp_path / "inferencia")
    monkeypatch.setattr(motor, "_verificar_entorno", lambda *modelos: f"sqlite:///{(tmp_path / 'm.db').as_posix()}")
    embeddings = BolsaDePalabras()
    llm = FakeListChatModel(responses=[RESPUESTA_OK])
    monkeypatch.setattr(motor, "crear_embeddings", lambda model: embeddings)
    monkeypatch.setattr(motor, "crear_llm", lambda model_name, temperature: llm)
    yield {"embeddings": embeddings, "llm": llm}
    mlflow.set_tracking_uri(None)


def correr(preguntas):
    state = motor.motor_inferencia(preguntas=preguntas, score_threshold=0.05, return_state=True)
    assert state.is_completed(), state.message
    return state, json.loads(state.result().read_text(encoding="utf-8"))


def ultimo_run():
    client = mlflow.MlflowClient()
    exp = client.get_experiment_by_name("AI_Inference_Engine")
    return client.search_runs([exp.experiment_id], order_by=["start_time DESC"])[0]


def test_respuesta_estructurada_y_trazabilidad(entorno):
    state, salida = correr(["¿Qué hace el cliente ante un error 429 o un timeout?"])
    r = salida["resultados"][0]

    # PydanticOutputParser: el JSON cumple el esquema.
    assert motor.RespuestaMotor.model_validate(r["JSON_resultado"]).confianza == "alta"
    # La fuente que no estaba en el contexto se detecta.
    assert r["validacion"]["fuentes_inventadas"] == ["inventado.py"]

    run = ultimo_run()
    assert {"chunk_size", "model_name", "retrieval_k"} <= run.data.params.keys()
    assert run.data.params["model_name"] == "qwen2.5:3b"
    assert run.data.tags["prefect_flow_run_id"] == str(state.state_details.flow_run_id)
    assert run.data.metrics["fuentes_inventadas"] == 1


def test_sin_contexto_responde_no_se_sin_llamar_al_llm(entorno):
    _, salida = correr(["zzqx wvkj plorf"])
    r = salida["resultados"][0]["JSON_resultado"]
    assert r["respuesta"] == "No lo sé" and r["encontrado_en_contexto"] is False and r["fuentes"] == []
    assert entorno["llm"].i == 0  # el LLM no se invocó


def test_indice_persistente_no_reembebe(entorno):
    correr(["error 429"])
    primera = entorno["embeddings"].llamadas
    correr(["error 429"])
    assert entorno["embeddings"].llamadas == primera  # segunda corrida: 0 embeddings nuevos
    assert ultimo_run().data.metrics["chunks_embebidos_nuevos"] == 0


def test_salida_invalida_se_registra_como_error(entorno, monkeypatch):
    monkeypatch.setattr(motor, "crear_llm", lambda m, t: FakeListChatModel(responses=["esto no es JSON"]))
    _, salida = correr(["error 429"])
    assert "OutputParserException" in salida["resultados"][0]["error"]
    assert ultimo_run().data.metrics["errores_parseo"] == 1


def test_main_guarda_el_log_de_la_corrida(entorno, capsys):
    assert motor.main(["--pregunta", "¿Qué tag conecta MLflow con Prefect?"]) == 0
    log = next(motor.RESULTADOS_DIR.glob("ejecucion_*.log")).read_text(encoding="utf-8")
    assert "Beginning flow run" in log
    assert "[indexar-" in log and "Finished in state Completed()" in log
    assert "Pregunta: ¿Qué tag conecta MLflow con Prefect?" in capsys.readouterr().out
