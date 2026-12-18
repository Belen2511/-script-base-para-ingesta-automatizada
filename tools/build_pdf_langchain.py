"""Genera el informe del checkpoint "Primer motor de inferencia con LangChain".

Uso (desde la raíz del proyecto, después de correr src/motor_inferencia.py):
    python tools/build_pdf_langchain.py --nombre Romina --apellido Vögeli

Lee la última corrida del motor en data/inferencia/:
  - resultados_*.json  -> configuración, métricas y respuestas
  - ejecucion_*.log    -> extracto del log de Prefect
y las capturas de docs/capturas/:
  - prefect_langchain_run.png    -> corrida del flow en el servidor de Prefect
  - mlflow_langchain_params.png  -> parámetros del run en MLflow
Salida: docs/checkpoint_langchain_motor_<NOMBRE>_<APELLIDO>.pdf
"""

import argparse
import json
import os
import sys
from datetime import date
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import cm
from reportlab.platypus import KeepTogether, Paragraph, Preformatted, SimpleDocTemplate, Spacer, Table, TableStyle

from build_pdf import find_capture, BODY, CODE, CONTENT_W, H1, H2, MARGIN, OUTPUT_DIR, PAGE_W, PROJECT_ROOT, capture_block

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
sys.path.insert(0, str(PROJECT_ROOT / "src"))
from motor_inferencia import SYSTEM_PROMPT  # noqa: E402

RESULTADOS = PROJECT_ROOT / "data" / "inferencia"
DOC_TITLE = "Checkpoint LangChain · Motor de inferencia RAG"

H1 = ParagraphStyle("H1s", parent=H1, spaceBefore=16)
H2 = ParagraphStyle("H2s", parent=H2, spaceBefore=8)
TITULO = ParagraphStyle("Titulo", parent=H1, fontSize=22, leading=27, spaceAfter=6)
SUB = ParagraphStyle("Sub", parent=BODY, textColor=colors.HexColor("#555555"))
NOTA = ParagraphStyle("Nota", parent=BODY, fontSize=9, leading=12.5, textColor=colors.HexColor("#555555"))
CODE_S = ParagraphStyle("CodeS", parent=CODE, fontSize=7.8, leading=10)
CELL = ParagraphStyle("Cell", parent=BODY, fontSize=9.3, leading=12.5)
HEAD = ParagraphStyle("Head", parent=CELL, fontName="Helvetica-Bold")


def b(texto) -> str:
    return f"<b>{escape(str(texto))}</b>"


def table(rows: list[list[str]], widths: list[float]) -> Table:
    data = [[Paragraph(str(c), HEAD if i == 0 else CELL) for c in row] for i, row in enumerate(rows)]
    t = Table(data, colWidths=widths, repeatRows=1)
    t.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#E8EDF3")),
        ("GRID", (0, 0), (-1, -1), 0.5, colors.HexColor("#C9D1DA")),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
    ]))
    return t


def codigo(texto: str, estilo: ParagraphStyle = CODE_S) -> Preformatted:
    return Preformatted(texto, estilo, maxLineLength=100, newLineChars="    ")


JSON_S = ParagraphStyle("JsonS", parent=CODE, fontSize=6.8, leading=9)
JSON_MAX_COLS = 112  # columnas que entran en el ancho de la página con JSON_S


def bloque_json(obj: dict) -> tuple[Preformatted, bool]:
    """JSON indentado que se puede copiar y parsear tal cual desde el PDF.

    No se corta ninguna línea (un salto dentro de un string invalida el JSON): si un valor
    es demasiado largo para el ancho de la página, se recorta con "[…]" dentro del propio
    string. Devuelve el bloque y si hubo recorte; verifica con json.loads antes de dibujar.
    """
    obj = dict(obj)
    recortado = False
    for clave, valor in obj.items():
        if not isinstance(valor, str):
            continue
        prefijo = len(f'  "{clave}": ') + 1  # + la coma final
        entra = lambda t: prefijo + len(json.dumps(t, ensure_ascii=False)) <= JSON_MAX_COLS  # noqa: E731
        if entra(valor):
            continue
        palabras = valor.split(" ")
        while palabras and not entra(" ".join(palabras) + " […]"):
            palabras.pop()
        obj[clave] = " ".join(palabras).rstrip(" ,;") + " […]"
        recortado = True
    salida = json.dumps(obj, ensure_ascii=False, indent=2)
    assert json.loads(salida) == obj, "el bloque JSON del informe no es válido"
    assert max(len(linea) for linea in salida.splitlines()) <= JSON_MAX_COLS
    return Preformatted(salida, JSON_S), recortado


def resumir(texto: str, largo: int = 170) -> str:
    texto = " ".join(texto.split())
    return texto if len(texto) <= largo else texto[:largo].rsplit(" ", 1)[0].rstrip(" ,;:") + " …"


def ultimo(patron: str) -> Path | None:
    archivos = sorted(RESULTADOS.glob(patron))
    return archivos[-1] if archivos else None


def mejor_similitud(r: dict) -> float:
    return max((f["similitud"] for f in r["fragmentos_recuperados"]), default=0.0)


def extracto_log(path: Path | None, max_lineas: int = 26) -> str:
    if path is None:
        return "(no se encontró data/inferencia/ejecucion_*.log: ejecutá src/motor_inferencia.py)"
    lineas = [l.rstrip() for l in path.read_text(encoding="utf-8").splitlines() if l.strip()]
    return "\n".join(l if len(l) <= 125 else l[:122] + "..." for l in lineas[:max_lineas])


def build(nombre: str, apellido: str, n_ejemplo: int) -> Path:
    res_path = ultimo("resultados_*.json")
    if res_path is None:
        raise SystemExit("No hay resultados en data/inferencia/: ejecutá antes src/motor_inferencia.py")
    datos = json.loads(res_path.read_text(encoding="utf-8"))
    p, m, res = datos["parametros"], datos["metricas"], datos["resultados"]
    run = datos.get("mlflow_run_name") or datos["mlflow_run_id"]
    alumno = f"{nombre} {apellido}"
    W = CONTENT_W

    ej = res[n_ejemplo - 1]
    json_ej, json_ej_recortado = bloque_json(ej.get("JSON_resultado") or {"error": ej.get("error")})
    sin_ctx = next((r for r in res if r.get("JSON_resultado", {}).get("respuesta") == "No lo sé"), None)
    con_ctx = [r for r in res if r.get("JSON_resultado", {}).get("encontrado_en_contexto")]
    evid_ok = sum(bool(r["validacion"]["evidencia_textual"]) for r in con_ctx)
    tipos = {}
    for d in datos["documentos"]:
        ext = Path(d).suffix or Path(d).name
        tipos[ext] = tipos.get(ext, 0) + 1

    out = OUTPUT_DIR / f"checkpoint_langchain_motor_{nombre}_{apellido}.pdf"
    doc = SimpleDocTemplate(str(out), pagesize=A4, leftMargin=MARGIN, rightMargin=MARGIN, topMargin=MARGIN,
                            bottomMargin=MARGIN, title=DOC_TITLE, author=alumno)

    def encabezado_pie(canvas, d):
        canvas.saveState()
        canvas.setFont("Helvetica", 8)
        canvas.setFillColor(colors.grey)
        canvas.drawString(MARGIN, A4[1] - 1.2 * cm, f"{DOC_TITLE} · {alumno}")
        canvas.drawRightString(PAGE_W - MARGIN, 1.2 * cm, f"Página {d.page}")
        canvas.restoreState()

    story = [
        Paragraph("Checkpoint LangChain: motor de inferencia RAG", TITULO),
        Paragraph("Pre-entrega · AI Automation para Data Scientists", SUB),
        Paragraph(f"Alumno: {escape(alumno)} · Fecha: {date.today():%d/%m/%Y}", SUB),
        Spacer(1, 10),
        Paragraph(
            "El motor responde preguntas técnicas sobre el propio proyecto de automatización de datos "
            "(ingesta asíncrona de Open-Meteo, orquestación con Prefect y trazabilidad con MLflow) usando "
            "como base de conocimiento su README, su código, su configuración y su log de ejecución. "
            "Devuelve un JSON validado con un esquema Pydantic, corre como un <b>@flow</b> de Prefect y "
            "registra cada corrida en MLflow. Si la respuesta no está en los documentos, contesta "
            "\"No lo sé\".", BODY),
        Spacer(1, 4),
        Paragraph(
            f"Las pruebas de este informe se hicieron con un <b>modelo real</b>: {b(p['model_name'])} "
            f"corriendo localmente con Ollama (sin API keys ni costo por uso), y embeddings "
            f"{b(p['embedding_model'])}, también con Ollama.", NOTA),
        Spacer(1, 10),
        table([
            ["Sección", "Criterio de la rúbrica", "Peso"],
            ["1. Configuración del motor", "Configuración y estrategia de chunking", "27 %"],
            ["2. Prueba de inferencia", "Salida estructurada con esquema Pydantic", "23 %"],
            ["3. Orquestación con Prefect", "Orquestación y trazabilidad del flujo", "18 %"],
            ["4. Evidencia de trazabilidad", "Parámetros en MLflow", "18 %"],
            ["5. Validación de fidelidad", "Control de alucinaciones", "14 %"],
        ], [5.2 * cm, W - 7.2 * cm, 2 * cm]),

        # ───────────────────────────── 1
        Paragraph("1. Configuración del motor", H1),
        table([
            ["Pieza", "Elección", "Detalle"],
            ["Documentos", f"{m['documentos']} archivos del proyecto",
             "README.md, código de src/ (ingesta, Prefect, MLflow), config/sources.yaml y las últimas 400 "
             "líneas de logs/ingestion.log"],
            ["Chunking", "RecursiveCharacterTextSplitter por tipo de archivo",
             f"chunk_size = {p['chunk_size']} caracteres, chunk_overlap = {p['chunk_overlap']}. "
             f"Resultado: {m['documentos']} documentos, {m['chunks']} chunks"],
            ["Embeddings", f"{p['embedding_model']} (Ollama, local)",
             "Multilingüe: recupera bien preguntas en español sobre texto en español, inglés y código"],
            ["Vector store", "Chroma local",
             "persist_directory = vectorstore/chroma, distancia coseno. Una colección por configuración de "
             "chunking y embeddings; ids por hash del contenido (solo se embebe lo que cambió)"],
            ["Recuperación", "Búsqueda por similitud con umbral",
             f"retrieval_k = {p['retrieval_k']} fragmentos; se descartan los que no llegan a "
             f"{p['score_threshold']} de similitud"],
            ["Modelo (LLM)", f"{p['model_name']} (Ollama, local)",
             f"temperature = {p['temperature']}, semilla fija, modo JSON, contexto de 8192 tokens"],
            ["Salida", "PydanticOutputParser", "Esquema RespuestaMotor (sección 2)"],
        ], [2.6 * cm, 4.8 * cm, W - 7.4 * cm]),
        Spacer(1, 8),
        Paragraph("Por qué este chunking", H2),
        Paragraph(
            "Los documentos son de tipos distintos, así que el splitter corta por los límites naturales de "
            "cada uno: el Markdown por títulos, el Python por clases y funciones (un chunk no mezcla dos "
            "funciones) y el log y el YAML por líneas (nunca se parte una línea de log). "
            f"Con {p['chunk_size']} caracteres entra una sección del README o una función completa con su "
            f"docstring; el solapamiento de {p['chunk_overlap']} conserva el contexto entre chunks vecinos. "
            "Chunks más chicos separarían una función de su explicación; más grandes mezclarían temas y "
            "llenarían el contexto del modelo. Como cada configuración tiene su propia colección en Chroma, "
            "se pueden comparar configuraciones sin que una pise a la otra.", BODY),
        Paragraph("Por qué este modelo", H2),
        Paragraph(
            f"Se eligió <b>{escape(p['model_name'])} con Ollama</b> porque corre en la máquina local: no hay "
            "costo por consulta, no hace falta API key y los documentos del proyecto (código, configuración y "
            "logs) no se envían a un proveedor externo. Para extraer una respuesta de un contexto dado alcanza "
            "un modelo chico; Qwen2.5 sigue bien instrucciones, responde en español y respeta el modo JSON. "
            "La versión de 3B corre en CPU (sin GPU) en unos "
            f"{m['latencia_media_s']:.0f} segundos por pregunta. <b>temperature = 0</b> hace que la respuesta "
            "sea estable y no agregue contenido. La persistencia de Chroma evita recalcular los embeddings: "
            f"en esta corrida se reutilizó el {m['indice_reutilizado_pct']} % del índice.", BODY),

        # ───────────────────────────── 2
        Paragraph("2. Prueba de inferencia", H1),
        Paragraph("Esquema Pydantic que valida la salida", H2),
        codigo(
            "class RespuestaMotor(BaseModel):\n"
            "    respuesta: str            # \"No lo sé\" si el contexto no alcanza\n"
            "    encontrado_en_contexto: bool\n"
            "    fuentes: list[str]        # archivos del contexto usados\n"
            "    evidencia: str            # cita textual del contexto que respalda la respuesta\n"
            "    confianza: Literal[\"alta\", \"media\", \"baja\"]"),
        KeepTogether([
            Paragraph("pregunta_ejemplo", H2),
            codigo(ej["pregunta_ejemplo"]),
            Paragraph("JSON_resultado", H2),
            json_ej,
        ]),
        Spacer(1, 6),
        Paragraph(
            ("Es JSON válido: se puede copiar del PDF y parsear con <font face='Courier'>json.loads</font> "
             "(el informe lo verifica al generarse). La evidencia original es un bloque largo de código; para que "
             "entre en el ancho de la página sin partir el string, se recortó con «[…]». El texto completo está "
             f"en <font face='Courier'>data/inferencia/{escape(res_path.name)}</font>.")
            if json_ej_recortado else
            "Es JSON válido: se puede copiar del PDF y parsear con <font face='Courier'>json.loads</font> "
            "(el informe lo verifica al generarse).", NOTA),
        Spacer(1, 4),
        Paragraph(
            f"La respuesta sale de {', '.join(ej['JSON_resultado']['fuentes']) or '—'}, y la evidencia es una "
            f"cita textual de ese archivo (verificado automáticamente). Mejor puntaje de similitud: "
            f"{mejor_similitud(ej):.2f} (supera el umbral de {p['score_threshold']}). "
            f"Run de MLflow: {escape(run)}.", BODY),
    ]
    if sin_ctx:
        story += [
            KeepTogether([
                Paragraph("Segunda prueba: una pregunta que no está en los documentos", H2),
                codigo(sin_ctx["pregunta_ejemplo"]),
                Spacer(1, 4),
                bloque_json(sin_ctx["JSON_resultado"])[0],
            ]),
            Spacer(1, 6),
            Paragraph(
                f"Ningún fragmento superó el umbral (mejor puntaje: {mejor_similitud(sin_ctx):.2f}), así que el "
                "motor respondió \"No lo sé\" <b>sin llamar al modelo</b>. Los dos JSON respetan el mismo "
                "esquema, incluido el caso sin respuesta.", BODY),
        ]
    story += [
        Paragraph("Todas las preguntas de la corrida", H2),
        table([["Pregunta", "Respuesta", "Similitud"]] + [
            [escape(r["pregunta_ejemplo"]), escape(resumir(r.get("JSON_resultado", {}).get("respuesta", "ERROR"))),
             f"{mejor_similitud(r):.2f}"] for r in res
        ], [5.3 * cm, W - 7.3 * cm, 2 * cm]),

        # ───────────────────────────── 3
        Paragraph("3. Orquestación con Prefect", H1),
        Paragraph(
            "Todo el proceso está envuelto en el <b>@flow motor-inferencia-rag</b>, que encadena cuatro tasks: "
            "<b>cargar_documentos</b> (lee los archivos del proyecto), <b>fragmentar</b> (los corta según su "
            "tipo), <b>indexar</b> (crea o actualiza la colección de Chroma) y <b>responder_preguntas</b> "
            "(recupera, filtra por umbral y corre la cadena prompt → modelo → parser). La captura muestra la "
            f"corrida {escape(run)} con sus 4 task runs en orden: la carga, el chunking y la indexación tardan "
            "segundos y casi todo el tiempo lo ocupa responder_preguntas, donde trabaja el modelo. El log de la "
            "sección 4 muestra que la corrida terminó en estado Completed.", BODY),
        Spacer(1, 6),
        *capture_block("prefect_langchain_run",
                       "Captura del servidor de Prefect (http://127.0.0.1:4200), corrida del flow.", 9 * cm),
        Paragraph("Por qué es reproducible y monitoreable", H2),
        Paragraph(
            "Los parámetros del flow (preguntas, chunk_size, chunk_overlap, model_name, retrieval_k, umbral y "
            "temperature) fijan cada corrida, y con temperature 0 y semilla fija repetirla da el mismo "
            "resultado. Prefect guarda el estado de cada task, su duración y sus logs: si una falla, la corrida "
            "queda en Failed y se ve en qué paso se cortó. El id del flow run se guarda como tag en MLflow "
            "(prefect_flow_run_id), así cada run de MLflow se puede rastrear hasta su corrida en Prefect.", BODY),

        # ───────────────────────────── 4
        Paragraph("4. Evidencia de trazabilidad en MLflow", H1),
        Paragraph(
            f"Run <b>{escape(run)}</b> del experimento AI_Inference_Engine. Se leen los tres parámetros "
            f"requeridos: <b>chunk_size = {p['chunk_size']}</b>, <b>model_name = {escape(p['model_name'])}</b> y "
            f"<b>retrieval_k = {p['retrieval_k']}</b>, además de chunk_overlap, embedding_model, "
            "score_threshold y temperature, y métricas como respuestas_validas, fuentes_inventadas, latencia y "
            "tokens. Los resultados, el esquema JSON y el prompt se guardan como artefactos.", BODY),
        Spacer(1, 6),
        *capture_block("mlflow_langchain_params",
                       "Captura del servidor de MLflow (http://127.0.0.1:5000), pestaña Overview del run: "
                       "métricas, tags de linaje con Prefect y parámetros.", 11 * cm),
        # Segunda captura opcional con el resto de la tabla de parámetros (model_name, retrieval_k...).
        *(capture_block("mlflow_langchain_params_2",
                        "Continuación: tabla completa de parámetros del run.", 9 * cm)
          if find_capture("mlflow_langchain_params_2") else []),
        Paragraph("Salida en la terminal", H2),
        *capture_block("terminal_motor_inferencia",
                       "Ejecución de src/motor_inferencia.py desde la terminal de VS Code.", 8 * cm),
        Spacer(1, 6),
        *capture_block("terminal_motor_inferencia_2",
                       "Final de la corrida: el retriever no encuentra fragmentos sobre el umbral para la pregunta "
                       "del dólar, se registra el run en MLflow y se imprime el JSON de cada respuesta.", 8 * cm),
        Paragraph("Extracto del log de la corrida", H2),
        codigo(extracto_log(ultimo("ejecucion_*.log"))),
        Spacer(1, 4),
        Paragraph(
            "El índice persistido se reutiliza entre corridas: "
            + (f"los {m['chunks']} chunks ya estaban en Chroma, así que no se recalculó ningún embedding."
               if m["chunks_embebidos_nuevos"] == 0 else
               f"solo se calcularon embeddings para {m['chunks_embebidos_nuevos']} de {m['chunks']} chunks."), BODY),

        # ───────────────────────────── 5
        Paragraph("5. Validación de fidelidad", H1),
        Paragraph("El motor usa seis controles para no inventar información:", BODY),
        Spacer(1, 4),
        table([
            ["Control", "Cómo funciona", "Evidencia"],
            [f"Umbral de similitud ({p['score_threshold']})",
             "Si ningún fragmento lo supera, se devuelve \"No lo sé\" sin llamar al modelo",
             (f"Pregunta del dólar: mejor puntaje {mejor_similitud(sin_ctx):.2f}, encontrado = false"
              if sin_ctx else "—")],
            ["Instrucción en el system prompt",
             "Responder solo con el contexto; si no alcanza, \"No lo sé\" con encontrado_en_contexto = false",
             "Texto del prompt, abajo"],
            ["temperature = 0", "Respuestas estables y sin agregados", f"Parámetro temperature = {p['temperature']}"],
            ["Esquema Pydantic + modo JSON", "Una salida fuera del esquema hace fallar el parser: no pasa texto "
             "sin validar", f"{m['respuestas_validas']} de {len(res)} válidas, {m['errores_parseo']} errores"],
            ["Fuentes verificadas", "Cada archivo citado se compara con los fragmentos recuperados",
             f"fuentes_inventadas = {m['fuentes_inventadas']}"],
            ["Evidencia textual", "La cita de evidencia tiene que existir literalmente en el contexto",
             f"{evid_ok} de {len(con_ctx)} respuestas con cita verificada"],
        ], [3.8 * cm, W - 8.6 * cm, 4.8 * cm]),
        Paragraph("Instrucción del system prompt", H2),
        codigo(SYSTEM_PROMPT.split("{format_instructions}")[0].replace("{no_se}", "No lo sé").strip()),
        Spacer(1, 6),
        Paragraph(
            "Además, cada respuesta incluye sus <b>fuentes</b> y una <b>cita de evidencia</b>, así que se puede "
            "verificar contra el documento original. Limitación observada: con un modelo de 3B la cita es "
            "textual pero a veces no es la oración que mejor respalda la respuesta; un modelo más grande "
            "(por ejemplo qwen2.5:7b) mejoraría ese punto a cambio de más latencia.", BODY),
    ]
    doc.build(story, onFirstPage=encabezado_pie, onLaterPages=encabezado_pie)
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description="Genera el PDF del checkpoint de LangChain")
    ap.add_argument("--nombre", required=True)
    ap.add_argument("--apellido", required=True)
    ap.add_argument("--ejemplo", type=int, default=2, help="n.º de pregunta (1..n) que se muestra como ejemplo")
    a = ap.parse_args()
    out = build(a.nombre.strip(), a.apellido.strip(), a.ejemplo)
    print(f"PDF generado: {out.relative_to(PROJECT_ROOT)}")


if __name__ == "__main__":
    main()
