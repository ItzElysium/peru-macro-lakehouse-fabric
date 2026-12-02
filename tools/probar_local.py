"""Prueba de integración: ejecuta los 3 notebooks DOS veces en local (PySpark + Delta)
con respuestas grabadas de la API del BCRP y verifica que la carga es idempotente.

    pip install -r requirements-dev.txt
    python tools/probar_local.py
"""
import json, pathlib, shutil, sys

RAIZ = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "tools"))
import fabric_local as fl  # noqa: E402

FX = RAIZ / "tests" / "fixtures"
RESPUESTAS = {"PD04639PD": "tc_diario.json", "PD04640PD": "tc_diario.json", "PD12301MD": "tasa_referencia.json",
              "PN01271PM": "ipc_mensual.json", "PN00026MM": "ipc_mensual.json", "PN01207PM": "ipc_mensual.json"}


def api_grabada(codigo, inicio, fin, timeout=60):
    d = json.loads((FX / RESPUESTAS[codigo]).read_text(encoding="utf-8"))
    for p in d["periods"]:                       # valores plausibles para las series sin fixture propio
        v = p["values"][0]
        if codigo == "PD04639PD" and v != "n.d.":
            p["values"] = [str(round(float(v) - 0.008, 3))]
        elif codigo == "PN00026MM":
            p["values"] = ["320000.5"]
        elif codigo == "PN01207PM":
            p["values"] = ["3.45"]
    return d


def main():
    shutil.rmtree(fl.RAIZ_LH, ignore_errors=True)
    nb = RAIZ / "notebooks"
    conteos = []
    for corrida in (1, 2):
        print(f"===== corrida {corrida}")
        fl.ejecutar(nb / "01_ingesta_bronze.ipynb", despues_de_celda={2: lambda ns: ns.update(descargar=api_grabada)})
        fl.ejecutar(nb / "02_bronze_to_silver.ipynb")
        fl.ejecutar(nb / "03_silver_to_gold.ipynb")
        s = fl.spark_session()
        conteos.append(s.read.format("delta").load(f"{fl.RAIZ_LH}/lh_macro/Tables/silver/indicadores").count())
    assert conteos[0] == conteos[1] > 0, f"La segunda carga duplicó datos: {conteos}"
    ipc12 = (s.read.format("delta").load(f"{fl.RAIZ_LH}/lh_macro/Tables/gold/macro_mensual")
             .filter("ipc_12m_pct IS NOT NULL").first())
    assert ipc12 is not None and 4 < ipc12["ipc_12m_pct"] < 7, ipc12
    print(f"OK · silver={conteos[1]} filas en ambas corridas · IPC 12m {ipc12['fecha']}: {ipc12['ipc_12m_pct']}%")


if __name__ == "__main__":
    main()
