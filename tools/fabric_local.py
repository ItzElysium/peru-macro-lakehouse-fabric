"""Ejecuta notebooks de Fabric (.ipynb) en local con PySpark + Delta para probarlos.

Simula lo mínimo de Fabric: `notebookutils` (lakehouse, fs, notebook.exit, credentials)
y `display`. Las rutas OneLake del Lakehouse se reemplazan por una carpeta local.
"""
import json, os, sys, shutil, types

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

RAIZ_LH = os.environ.get("RAIZ_LH", "/tmp/onelake")

_spark = None


def spark_session():
    global _spark
    if _spark is None:
        b = (SparkSession.builder.master("local[4]")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.warehouse.dir", f"{RAIZ_LH}/_warehouse")
             .config("spark.driver.memory", "6g"))
        _spark = configure_spark_with_delta_pip(b).getOrCreate()
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark


class Salida(Exception):
    def __init__(self, valor):
        self.valor = valor


def _local(p):
    return p.replace("file://", "")


def notebookutils_fake():
    nu = types.SimpleNamespace()
    nu.lakehouse = types.SimpleNamespace(
        getWithProperties=lambda name: {"properties": {"abfsPath": f"{RAIZ_LH}/{name}"}})

    def put(path, contenido, overwrite=False):
        path = _local(path)
        if not path.startswith("/"):
            path = f"{RAIZ_LH}/_default/{path}"
        os.makedirs(os.path.dirname(path), exist_ok=True)
        open(path, "w", encoding="utf-8").write(contenido)

    def ls(path):
        path = _local(path)
        if not path.startswith("/"):
            path = f"{RAIZ_LH}/_default/{path}"
        return [types.SimpleNamespace(name=n, isDir=os.path.isdir(os.path.join(path, n)),
                                      size=os.path.getsize(os.path.join(path, n))) for n in sorted(os.listdir(path))]
    nu.fs = types.SimpleNamespace(put=put, ls=ls)

    def salir(v):
        raise Salida(v)
    nu.notebook = types.SimpleNamespace(exit=salir)
    nu.credentials = types.SimpleNamespace(getSecret=lambda url, nombre: "secreto-de-prueba")
    return nu


def ejecutar(ruta_nb, parametros=None, despues_de_celda=None):
    """despues_de_celda: dict {indice_celda_codigo: callable(ns)} para inyectar dobles de prueba."""
    nb = json.load(open(ruta_nb, encoding="utf-8"))
    ns = {"spark": spark_session(), "notebookutils": notebookutils_fake(),
          "display": lambda df, *a, **k: df.show(20, truncate=60), "__name__": "__main__"}
    i = -1
    for c in nb["cells"]:
        if c["cell_type"] != "code":
            continue
        i += 1
        src = "".join(c["source"])
        if src.lstrip().startswith(("%", "!")):
            continue
        try:
            exec(compile(src, f"{os.path.basename(ruta_nb)}[{i}]", "exec"), ns)
        except Salida as s:
            print(f"   -> exit({s.valor})")
            return ns
        if "parameters" in c.get("metadata", {}).get("tags", []) and parametros:
            ns.update(parametros)
        if despues_de_celda and i in despues_de_celda:
            despues_de_celda[i](ns)
    return ns
