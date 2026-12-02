import json
import pathlib
import sys
from datetime import date

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))
import bcrp  # noqa: E402

FX = pathlib.Path(__file__).parent / "fixtures"


def cargar(nombre):
    return json.loads((FX / nombre).read_text(encoding="utf-8"))


@pytest.mark.parametrize("texto,esperado", [
    ("26.Oct.26", (date(2026, 10, 26), "D")),
    ("01.Set.26", (date(2026, 9, 1), "D")),      # septiembre = "Set" en el BCRP
    ("01.Dic.26", (date(2026, 12, 1), "D")),
    ("Ene.2026", (date(2026, 1, 1), "M")),
    ("Sep.2026", (date(2026, 9, 1), "M")),
    ("Dic.2025", (date(2025, 12, 1), "M")),
])
def test_parse_periodo(texto, esperado):
    assert bcrp.parse_periodo(texto) == esperado


def test_parse_periodo_invalido():
    with pytest.raises(ValueError):
        bcrp.parse_periodo("T1.2026")


@pytest.mark.parametrize("texto,esperado", [("3.446", 3.446), ("n.d.", None), ("", None), ("-0.16", -0.16)])
def test_parse_valor(texto, esperado):
    assert bcrp.parse_valor(texto) == esperado


def test_registros_diario_con_faltantes():
    filas = bcrp.registros(cargar("tc_diario.json"), "PD04640PD")
    assert len(filas) == 10
    assert filas[0] == {"codigo_serie": "PD04640PD", "fecha": date(2026, 10, 26), "frecuencia": "D",
                        "valor": 3.446, "periodo_original": "26.Oct.26"}
    assert filas[-1]["valor"] is None            # 01.Dic.26 = n.d.


def test_registros_mensual():
    filas = bcrp.registros(cargar("ipc_mensual.json"), "PN01271PM")
    assert [f["fecha"] for f in filas[:3]] == [date(2025, 11, 1), date(2025, 12, 1), date(2026, 1, 1)]
    assert all(f["frecuencia"] == "M" for f in filas)
    assert min(f["valor"] for f in filas) < 0     # deflación de mayo 2026


def test_cambio_de_tasa_de_referencia():
    filas = [f for f in bcrp.registros(cargar("tasa_referencia.json"), "PD12301MD") if f["valor"] is not None]
    cambios = [(a["fecha"], b["valor"]) for a, b in zip(filas, filas[1:]) if a["valor"] != b["valor"]]
    assert cambios == [(date(2026, 11, 12), 4.5)]


def test_catalogo_rangos_consistentes():
    for codigo, meta in bcrp.SERIES.items():
        assert meta["min"] < meta["max"], codigo
        assert meta["frecuencia"] in ("D", "M"), codigo


def test_url():
    assert bcrp.url_serie("PD04640PD", "2026-11-01", "2026-11-30") == \
        "https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PD04640PD/json/2026-11-01/2026-11-30"
