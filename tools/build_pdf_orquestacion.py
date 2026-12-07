"""Genera el PDF de entrega del Checkpoint de Orquestación (Prefect).

Uso (desde la raíz del proyecto, dentro del contenedor):
    python tools/build_pdf_orquestacion.py --apellido Perez --nombre Ana

Capturas esperadas en docs/capturas/:
    prefect_flow_runs.png  -> página "Runs" del dashboard con las ejecuciones en verde
    prefect_detalle.png    -> detalle de una ejecución (línea de tiempo y logs)

El código se extrae de src/pipeline.py y el listado se lee de data/processed/.
"""

import argparse
import ast
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import cm
from reportlab.platypus import (
    KeepTogether,
    PageBreak,
    Paragraph,
    Preformatted,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)

from build_pdf import (
    BODY,
    CODE,
    CONTENT_W,
    H1,
    H2,
    MARGIN,
    OUTPUT_DIR,
    PAGE_W,
    PROJECT_ROOT,
    SUBTITLE,
    TITLE,
    capture_block,
)

DOC_TITLE = "Checkpoint de Orquestación - Pipeline con Prefect"
PIPELINE = PROJECT_ROOT / "src" / "pipeline.py"
PROCESSED = PROJECT_ROOT / "data" / "processed"
TIMEZONE = ZoneInfo("America/Argentina/Buenos_Aires")

CODE_SMALL = ParagraphStyle("CodeSmall", parent=CODE, fontSize=7.4, leading=9.6)
CELL = ParagraphStyle("Cell", parent=BODY, fontSize=9.5, leading=13)
HEAD = ParagraphStyle("Head", parent=CELL, textColor=colors.white, fontName="Helvetica-Bold")


def mono(text: str) -> str:
    return f"<font face='Courier'>{text}</font>"


def function_source(name: str) -> str:
    """Devuelve el código de una función de pipeline.py, con sus decoradores."""
    source = PIPELINE.read_text(encoding="utf-8")
    for node in ast.parse(source).body:
        if isinstance(node, ast.FunctionDef) and node.name == name:
            first = min([node.lineno, *(d.lineno for d in node.decorator_list)])
            return "\n".join(source.splitlines()[first - 1 : node.end_lineno])
    raise SystemExit(f"No se encontró la función {name} en {PIPELINE.name}")


def code(text: str) -> list:
    return [Spacer(1, 8), Preformatted(text, CODE_SMALL), Spacer(1, 14)]


def table(rows: list[list[str]], widths: list[float]) -> Table:
    data = [[Paragraph(c, HEAD if i == 0 else CELL) for c in row] for i, row in enumerate(rows)]
    result = Table(data, colWidths=widths, repeatRows=1)
    result.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1F3A5F")),
        ("GRID", (0, 0), (-1, -1), 0.5, colors.HexColor("#D0D7DE")),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F4F6F8")]),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("TOPPADDING", (0, 0), (-1, -1), 5),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
    ]))
    return result


def footer(canvas, doc):
    canvas.saveState()
    canvas.setFont("Helvetica", 8)
    canvas.setFillColor(colors.grey)
    canvas.drawString(MARGIN, 1.2 * cm, DOC_TITLE)
    canvas.drawRightString(PAGE_W - MARGIN, 1.2 * cm, f"Página {doc.page}")
    canvas.restoreState()


def build(apellido: str, nombre: str, modulo: str) -> Path:
    outputs = sorted(PROCESSED.glob("clima_horario_*.csv"))
    if not outputs:
        raise SystemExit("No hay archivos clima_horario_*.csv: ejecutá antes src/pipeline.py")
    latest = outputs[-1]
    lines = latest.read_text(encoding="utf-8").splitlines()

    listing = [["Archivo", "Tamaño", "Generado"]]
    for path in outputs:
        info = path.stat()
        modified = datetime.fromtimestamp(info.st_mtime, TIMEZONE)
        listing.append(
            [mono(path.name), f"{info.st_size} bytes", modified.strftime("%d/%m/%Y %H:%M:%S")]
        )

    out = OUTPUT_DIR / f"{apellido}_{nombre}_Checkpoint_Orquestacion.pdf"
    doc = SimpleDocTemplate(
        str(out), pagesize=(PAGE_W, 29.7 * cm), leftMargin=MARGIN, rightMargin=MARGIN,
        topMargin=MARGIN, bottomMargin=MARGIN, title=DOC_TITLE, author=f"{nombre} {apellido}",
    )

    story = [
        # 1. Portada
        Spacer(1, 6 * cm),
        Paragraph("Checkpoint de Orquestación", TITLE),
        Paragraph("Pipeline de datos con Prefect", TITLE),
        Spacer(1, 1 * cm),
        Paragraph(modulo, SUBTITLE),
        Spacer(1, 3 * cm),
        Paragraph(f"<b>{nombre} {apellido}</b>", SUBTITLE),
        Paragraph(date.today().strftime("%d/%m/%Y"), SUBTITLE),
        PageBreak(),

        # 2. Arquitectura
        Paragraph("1. Arquitectura del pipeline", H1),
        Paragraph(
            f"El flow {mono('pipeline-clima')} orquesta el motor de ingesta del Módulo 2: obtiene "
            "el clima horario de 8 ciudades argentinas desde la API pública Open-Meteo, limpia los "
            f"datos y guarda un CSV. Las clases {mono('DataCollector')}, {mono('WeatherParser')} y "
            f"{mono('LocalStorage')} se reutilizan sin cambios; Prefect coordina los pasos, los "
            "reintentos, los estados y los logs.", BODY),
        Spacer(1, 10),
        Preformatted(
            "ingestar_ubicacion (x8, en paralelo)  -->  limpiar_datos  -->  guardar_resultado",
            CODE),
        Spacer(1, 16),
        table([
            ["@task", "Qué hace"],
            [mono("ingestar_ubicacion"),
             "Consulta la API para una ciudad, guarda el JSON crudo y lo convierte en filas. Se "
             "ejecuta una vez por ciudad, con hasta 5 en paralelo. Es la única que interactúa con "
             "el origen de datos, por eso tiene reintentos."],
            [mono("limpiar_datos"),
             "Descarta las filas con mediciones faltantes y los duplicados (misma ciudad y hora), "
             "y ordena el resultado."],
            [mono("guardar_resultado"),
             f"Escribe el CSV final en {mono('data/processed/')}, con la fecha y hora de "
             "ejecución en el nombre."],
        ], [4.6 * cm, CONTENT_W - 4.6 * cm]),
        Spacer(1, 14),
        Paragraph("Resiliencia", H2),
        Paragraph(
            "<b>Nivel 1, cliente HTTP:</b> cada solicitud reintenta los errores transitorios "
            "(timeout, conexión, HTTP 429 y 5xx) con espera exponencial. Por defecto son 3 "
            "reintentos, tras 1, 2 y 4 segundos.", BODY),
        Paragraph(
            "<b>Nivel 2, Prefect:</b> si el cliente agota sus intentos, Prefect vuelve a ejecutar "
            "la task hasta 2 veces, tras 5 y 15 segundos. Los errores permanentes (por ejemplo, "
            "credenciales inválidas) no se reintentan.", BODY),
        Paragraph(
            "<b>Fallos parciales:</b> si una ciudad falla, las demás continúan y sus datos se "
            "guardan, pero el flow termina en estado <i>Failed</i> para que el problema sea "
            "visible en el dashboard.", BODY),
        Paragraph("Logging", H2),
        Paragraph(
            f"Cada task registra su inicio y su fin con {mono('logger.info')}, usando "
            f"{mono('get_run_logger()')}. Así los mensajes quedan en la consola y en el "
            "dashboard, asociados a su ejecución.", BODY),
        PageBreak(),

        # 3. Dashboard
        Paragraph("2. Ejecución en el dashboard de Prefect", H1),
        Paragraph(
            f"Servidor local iniciado con {mono('prefect server start')} (puerto 4201). La vista "
            "<i>Flow runs</i> muestra las ejecuciones en verde, en estado <i>Completed</i>.", BODY),
        Spacer(1, 8),
        *capture_block("prefect_flow_runs", "Figura 1. Historial de ejecuciones exitosas del flow",
                       10.2 * cm),
        Spacer(1, 10),
        *capture_block("prefect_detalle",
                       "Figura 2. Detalle de una ejecución: tasks, dependencias y logs", 10.2 * cm),
        PageBreak(),

        # 4. Código
        Paragraph("3. Código fuente", H1),
        Paragraph("3.1 Bloque principal del @flow", H2),
        *code(function_source("pipeline_clima")),
        PageBreak(),
        Paragraph("3.2 Lógica de reintentos", H2),
        Paragraph(
            f"{mono('retries=2')} y {mono('retry_delay_seconds=[5, 15]')} definen los dos "
            f"reintentos de Prefect y su espera. {mono('retry_condition_fn')} los limita a los "
            "errores transitorios.", BODY),
        *code(function_source("es_error_transitorio") + "\n\n\n"
              + function_source("ingestar_ubicacion")),
        Paragraph("3.3 Persistencia", H2),
        *code(function_source("guardar_resultado")),
        PageBreak(),

        # 5. Persistencia
        Paragraph("4. Confirmación de persistencia", H1),
        Paragraph(
            f"Archivos generados por el pipeline en {mono('data/processed/')}. El nombre sigue el "
            f"formato {mono('clima_horario_AAAA-MM-DD_HHMMSS.csv')}, por lo que cada ejecución "
            "conserva su propio archivo.", BODY),
        Spacer(1, 10),
        table(listing, [CONTENT_W - 7.4 * cm, 3 * cm, 4.4 * cm]),
        Spacer(1, 18),
        KeepTogether([
            Paragraph("Contenido del último archivo", H2),
            Paragraph(
                f"{mono(latest.name)} contiene {len(lines) - 1} registros. Primeras filas:", BODY),
            Spacer(1, 8),
            Preformatted("\n".join(lines[:6]), ParagraphStyle(
                "Csv", parent=CODE_SMALL, fontSize=6.6, leading=9.4)),
        ]),
    ]

    doc.build(story, onLaterPages=footer)
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Genera el PDF del Checkpoint de Orquestación")
    parser.add_argument("--apellido", required=True)
    parser.add_argument("--nombre", required=True)
    parser.add_argument("--modulo", default="Módulo 3: Orquestación de datos")
    args = parser.parse_args()
    out = build(args.apellido.strip(), args.nombre.strip(), args.modulo.strip())
    print(f"PDF generado: {out.relative_to(PROJECT_ROOT)}")


if __name__ == "__main__":
    main()
