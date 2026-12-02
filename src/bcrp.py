"""Cliente y parser de la API de series estadísticas del BCRP (BCRPData).

Documentación de la API: https://estadisticas.bcrp.gob.pe/estadisticas/series/ayuda/api

Formato de respuesta (JSON):
    {"config": {"title": "...", "series": [{"name": "...", "dec": "3"}]},
     "periods": [{"name": "26.Oct.26", "values": ["3.446"]}, ...]}

Particularidades que este módulo resuelve:
- Fechas en español abreviadas y con dos formatos: diario "26.Oct.26" y mensual "Oct.2026".
- Septiembre se abrevia "Set" (no "Sep"), aunque se aceptan ambos.
- Valores faltantes como "n.d." (no disponible).
- Si se piden varias series en una llamada, el orden de "values" NO sigue el orden pedido.
  Por eso se consulta una serie por llamada.
"""
from __future__ import annotations

import json
import urllib.request
from datetime import date

URL_BASE = "https://estadisticas.bcrp.gob.pe/estadisticas/series/api"

MESES = {"ene": 1, "feb": 2, "mar": 3, "abr": 4, "may": 5, "jun": 6, "jul": 7,
         "ago": 8, "set": 9, "sep": 9, "oct": 10, "nov": 11, "dic": 12}

# Catálogo de series del proyecto (código BCRP -> metadatos)
SERIES = {
    "PD04639PD": {"nombre": "Tipo de cambio SBS - compra", "unidad": "S/ por US$", "frecuencia": "D", "min": 2.5, "max": 5.0},
    "PD04640PD": {"nombre": "Tipo de cambio SBS - venta", "unidad": "S/ por US$", "frecuencia": "D", "min": 2.5, "max": 5.0},
    "PD12301MD": {"nombre": "Tasa de referencia de política monetaria", "unidad": "%", "frecuencia": "D", "min": 0.0, "max": 15.0},
    "PN01207PM": {"nombre": "Tipo de cambio interbancario - promedio mensual", "unidad": "S/ por US$", "frecuencia": "M", "min": 2.5, "max": 5.0},
    "PN01271PM": {"nombre": "IPC Lima Metropolitana - variación % mensual", "unidad": "%", "frecuencia": "M", "min": -5.0, "max": 10.0},
    "PN00026MM": {"nombre": "Reservas internacionales netas", "unidad": "millones de S/", "frecuencia": "M", "min": 1e5, "max": 1e6},
}


def parse_periodo(texto: str) -> tuple[date, str]:
    """Convierte el periodo del BCRP a (fecha, frecuencia).

    >>> parse_periodo("26.Oct.26")
    (datetime.date(2026, 10, 26), 'D')
    >>> parse_periodo("Set.2026")
    (datetime.date(2026, 9, 1), 'M')
    """
    partes = texto.strip().split(".")
    mes_txt = partes[-2] if len(partes) >= 2 else ""
    if mes_txt[:3].lower() not in MESES:
        raise ValueError(f"Formato de periodo no reconocido: {texto!r}")
    if len(partes) == 3:                                   # diario: dd.Mmm.yy
        dia, mes, anio = partes
        anio = int(anio)
        anio += 2000 if anio < 100 else 0
        return date(anio, MESES[mes[:3].lower()], int(dia)), "D"
    if len(partes) == 2:                                   # mensual: Mmm.yyyy
        mes, anio = partes
        return date(int(anio), MESES[mes[:3].lower()], 1), "M"
    raise ValueError(f"Formato de periodo no reconocido: {texto!r}")


def parse_valor(texto: str) -> float | None:
    """'3.446' -> 3.446 ; 'n.d.' o vacío -> None."""
    t = (texto or "").strip().lower()
    if t in ("", "n.d.", "nd", "-"):
        return None
    return float(t)


def url_serie(codigo: str, inicio: str, fin: str) -> str:
    """inicio/fin: 'yyyy-mm-dd' para series diarias, 'yyyy-mm' para mensuales."""
    return f"{URL_BASE}/{codigo}/json/{inicio}/{fin}"


def descargar(codigo: str, inicio: str, fin: str, timeout: int = 60) -> dict:
    with urllib.request.urlopen(url_serie(codigo, inicio, fin), timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def registros(respuesta: dict, codigo: str) -> list[dict]:
    """Aplana la respuesta de UNA serie en filas (codigo, fecha, frecuencia, valor, periodo_original)."""
    filas = []
    for p in respuesta.get("periods", []):
        fecha, freq = parse_periodo(p["name"])
        filas.append({"codigo_serie": codigo, "fecha": fecha, "frecuencia": freq,
                      "valor": parse_valor(p["values"][0]), "periodo_original": p["name"]})
    return filas
