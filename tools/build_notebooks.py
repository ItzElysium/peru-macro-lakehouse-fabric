"""Genera los notebooks de Fabric (.ipynb) a partir de las celdas definidas aquí.

El módulo src/bcrp.py (probado con pytest en GitHub Actions) se embebe tal cual en el
notebook de ingesta y en el de silver: así la lógica probada y la ejecutada son la misma.
Ejecutar:  python tools/build_notebooks.py
"""
import json, pathlib, re

RAIZ = pathlib.Path(__file__).resolve().parents[1]
BCRP = (RAIZ / "src" / "bcrp.py").read_text(encoding="utf-8")
BCRP = re.sub(r'^"""[\s\S]*?"""\n', "", BCRP, count=1).replace("from __future__ import annotations\n", "")

META = {"kernel_info": {"name": "synapse_pyspark"},
        "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark", "language": "Python"},
        "language_info": {"name": "python"},
        "microsoft": {"language": "python", "language_group": "synapse_pyspark"}}


def md(s):
    return {"cell_type": "markdown", "metadata": {}, "source": s.strip("\n").splitlines(True)}


def code(s, params=False):
    return {"cell_type": "code", "metadata": {"tags": ["parameters"]} if params else {},
            "execution_count": None, "outputs": [], "source": s.strip("\n").splitlines(True)}


COMUN = '''
from datetime import datetime, date, timedelta
import json, uuid
from pyspark.sql import functions as F, Window

BASE = notebookutils.lakehouse.getWithProperties(LAKEHOUSE)["properties"]["abfsPath"]
BRONZE_FILES = f"{BASE}/Files/bronze/bcrp"
def ruta(t):                       # 'silver.indicadores' -> ruta OneLake de la tabla
    e, n = t.split(".")
    return f"{BASE}/Tables/{e}/{n}"
def existe(t):
    try:
        spark.read.format("delta").load(ruta(t)).limit(1).count()
        return True
    except Exception:
        return False
for k in ("spark.microsoft.delta.optimizeWrite.enabled", "spark.sql.parquet.vorder.default"):
    try:
        spark.conf.set(k, "true")
    except Exception:
        pass
for esquema in ("bronze", "silver", "gold", "gov"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {esquema}")
'''

NB = {}

# ------------------------------------------------------------------ 01 ingesta
NB["01_ingesta_bronze"] = [
    md("""# 01 · Ingesta incremental desde la API del BCRP → Bronze

Descarga **una serie por llamada** (la API no respeta el orden de las series cuando se piden varias juntas), guarda la respuesta **cruda e inmutable** en `Files/bronze/bcrp/` y registra cada fila en la tabla `bronze.bcrp_raw` con metadatos de carga.

**Incremental:** si `silver.indicadores` ya existe, cada serie se descarga desde su última fecha cargada menos `DIAS_REPROCESO` (el BCRP corrige datos recientes). La primera vez descarga desde `FECHA_INICIO`."""),
    code('''LAKEHOUSE = "lh_macro"
FECHA_INICIO = "2023-01-01"
DIAS_REPROCESO = 10''', params=True),
    code(COMUN),
    md("## Cliente BCRP (mismo código que `src/bcrp.py`, probado con pytest)"),
    code(BCRP),
    code('''BATCH_ID = f"I{datetime.now().strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:6]}"
hoy = date.today()

ultimas = {}
if existe("silver.indicadores"):
    ultimas = {r["codigo_serie"]: r["max_fecha"] for r in
               spark.read.format("delta").load(ruta("silver.indicadores"))
               .groupBy("codigo_serie").agg(F.max("fecha").alias("max_fecha")).collect()}

filas, log = [], []
for codigo, meta in SERIES.items():
    desde = ultimas.get(codigo)
    desde = (desde - timedelta(days=DIAS_REPROCESO)) if desde else date.fromisoformat(FECHA_INICIO)
    if meta["frecuencia"] == "D":
        ini, fin = desde.isoformat(), hoy.isoformat()
    else:
        ini, fin = desde.strftime("%Y-%m"), hoy.strftime("%Y-%m")
    try:
        resp = descargar(codigo, ini, fin)
        # respuesta cruda, inmutable, particionada por serie y lote
        notebookutils.fs.put(f"{BRONZE_FILES}/codigo={codigo}/{BATCH_ID}.json",
                             json.dumps(resp, ensure_ascii=False), True)
        regs = registros(resp, codigo)
        for r in regs:
            filas.append((BATCH_ID, codigo, r["periodo_original"], r["valor"], r["fecha"], r["frecuencia"]))
        log.append((codigo, ini, fin, len(regs), "OK", ""))
    except Exception as e:
        log.append((codigo, ini, fin, 0, "ERROR", str(e)[:500]))

print(f"lote {BATCH_ID}: {len(filas):,} filas")
for l in log:
    print(f"  {l[0]:10s} {l[1]} → {l[2]}  filas={l[3]:5d}  {l[4]} {l[5]}")'''),
    code('''esquema = "batch_id string, codigo_serie string, periodo_original string, valor double, fecha date, frecuencia string"
raw = (spark.createDataFrame(filas, esquema)
       .withColumn("_fecha_carga", F.current_timestamp())
       .withColumn("_fuente", F.lit("API_BCRP")))
raw.write.format("delta").mode("append").save(ruta("bronze.bcrp_raw"))

log_df = (spark.createDataFrame(log, "codigo_serie string, desde string, hasta string, filas int, estado string, error string")
          .withColumn("batch_id", F.lit(BATCH_ID)).withColumn("_fecha", F.current_timestamp()))
log_df.write.format("delta").mode("append").save(ruta("gov.log_ingesta"))

errores = [l for l in log if l[4] == "ERROR"]
if len(errores) == len(SERIES):
    raise Exception("Todas las series fallaron: la API del BCRP no respondió. Se detiene el pipeline.")'''),
    code('notebookutils.notebook.exit(BATCH_ID)'),
]

# ------------------------------------------------------------------ 02 silver
NB["02_bronze_to_silver"] = [
    md("""# 02 · Bronze → Silver: calidad de datos y MERGE idempotente

- Toma el último lote de `bronze.bcrp_raw` (o el indicado en `BATCH_ID`).
- Aplica reglas de calidad: **completitud** (`n.d.`), **validez** (rango por serie), **unicidad** (serie + fecha) y **oportunidad** (días desde el último dato).
- Los valores fuera de rango van a **cuarentena** (`gov.cuarentena`) y no entran a Silver.
- `MERGE` por (serie, fecha): reejecutar el pipeline no duplica datos y las correcciones del BCRP se actualizan."""),
    code('''LAKEHOUSE = "lh_macro"
BATCH_ID = ""          # vacío = último lote cargado''', params=True),
    code(COMUN),
    md("## Catálogo de series (mismo código que `src/bcrp.py`)"),
    code(BCRP),
    code('''from delta.tables import DeltaTable

raw = spark.read.format("delta").load(ruta("bronze.bcrp_raw"))
lote = BATCH_ID or raw.agg(F.max("batch_id")).first()[0]
cat = spark.createDataFrame([(c, m["nombre"], m["unidad"], m["frecuencia"], float(m["min"]), float(m["max"]))
                             for c, m in SERIES.items()],
                            "codigo_serie string, nombre string, unidad string, frecuencia_esperada string, min double, max double")'''),
    code('''w = Window.partitionBy("codigo_serie", "fecha").orderBy(F.col("_fecha_carga").desc())
datos = (raw.filter(F.col("batch_id") == lote)
         .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")       # unicidad
         .join(F.broadcast(cat), "codigo_serie", "left")
         .withColumn("r_completo", F.col("valor").isNotNull())
         .withColumn("r_rango", F.col("valor").isNull() | F.col("valor").between(F.col("min"), F.col("max")))
         .withColumn("r_catalogo", F.col("nombre").isNotNull()))

cuarentena = (datos.filter(~F.col("r_rango") | ~F.col("r_catalogo"))
              .select(F.lit(lote).alias("batch_id"), "codigo_serie", "fecha", "valor",
                      F.when(~F.col("r_catalogo"), "SERIE_NO_CATALOGADA").otherwise("FUERA_DE_RANGO").alias("motivo"),
                      F.current_timestamp().alias("_fecha")))
cuarentena.write.format("delta").mode("append").save(ruta("gov.cuarentena"))

validos = (datos.filter("r_completo AND r_rango AND r_catalogo")
           .select("codigo_serie", "fecha", "frecuencia", "valor",
                   F.lit(lote).alias("_batch_id"), F.current_timestamp().alias("_actualizado")))

if not existe("silver.indicadores"):
    validos.write.format("delta").partitionBy("codigo_serie").save(ruta("silver.indicadores"))
else:
    (DeltaTable.forPath(spark, ruta("silver.indicadores")).alias("s")
     .merge(validos.alias("n"), "s.codigo_serie = n.codigo_serie AND s.fecha = n.fecha")
     .whenMatchedUpdate(condition="s.valor <> n.valor",
                        set={"valor": "n.valor", "_batch_id": "n._batch_id", "_actualizado": "n._actualizado"})
     .whenNotMatchedInsertAll()
     .execute())
print(f"lote {lote}: válidos={validos.count():,}  cuarentena={cuarentena.count():,}")'''),
    code('''# Resultados de calidad por serie y regla
total = datos.groupBy("codigo_serie").agg(
    F.count("*").alias("filas"),
    F.round(100 * F.avg(F.col("r_completo").cast("int")), 2).alias("pct_completitud"),
    F.round(100 * F.avg(F.col("r_rango").cast("int")), 2).alias("pct_validez"))
silver = spark.read.format("delta").load(ruta("silver.indicadores"))
frescura = (silver.groupBy("codigo_serie").agg(F.max("fecha").alias("ultimo_dato"))
            .withColumn("dias_sin_dato", F.datediff(F.current_date(), "ultimo_dato")))
dq = (total.join(frescura, "codigo_serie", "left").join(cat.select("codigo_serie", "frecuencia_esperada"), "codigo_serie")
      .withColumn("umbral_dias", F.when(F.col("frecuencia_esperada") == "D", 7).otherwise(70))
      .withColumn("resultado", F.when((F.col("pct_validez") < 100) | (F.col("dias_sin_dato") > F.col("umbral_dias")), "ALERTA")
                               .otherwise("OK"))
      .withColumn("batch_id", F.lit(lote)).withColumn("_fecha", F.current_timestamp()))
dq.write.format("delta").mode("append").save(ruta("gov.resultados_calidad"))
display(dq.select("codigo_serie", "filas", "pct_completitud", "pct_validez", "ultimo_dato", "dias_sin_dato", "resultado"))'''),
    code('notebookutils.notebook.exit(lote)'),
]

# ------------------------------------------------------------------ 03 gold
NB["03_silver_to_gold"] = [
    md("""# 03 · Silver → Gold: indicadores listos para negocio

| Tabla | Grano | Contenido |
|---|---|---|
| `gold.dim_serie` | serie | Catálogo con nombre, unidad y frecuencia |
| `gold.dim_fecha` | día | Calendario con año, mes, trimestre, día hábil |
| `gold.fact_indicador` | serie × fecha | Modelo largo, para cualquier serie nueva sin cambiar el modelo |
| `gold.tc_diario` | día | Compra, venta, *spread*, variación %, media móvil 20 días y volatilidad anualizada |
| `gold.macro_mensual` | mes | IPC mensual e IPC acumulado 12 meses, RIN, TC promedio y tasa de referencia a fin de mes |"""),
    code('LAKEHOUSE = "lh_macro"', params=True),
    code(COMUN),
    code('''ind = spark.read.format("delta").load(ruta("silver.indicadores"))

# dim_fecha: calendario continuo que cubre todas las series
lim = ind.agg(F.min("fecha").alias("a"), F.max("fecha").alias("b")).first()
dim_fecha = (spark.sql(f"SELECT explode(sequence(to_date('{lim.a.replace(day=1)}'), to_date('{lim.b}'), interval 1 day)) AS fecha")
             .withColumn("sk_fecha", F.date_format("fecha", "yyyyMMdd").cast("int"))
             .withColumn("anio", F.year("fecha")).withColumn("mes", F.month("fecha"))
             .withColumn("trimestre", F.quarter("fecha"))
             .withColumn("nombre_mes", F.date_format("fecha", "MMM yyyy"))
             .withColumn("es_dia_habil", F.dayofweek("fecha").between(2, 6)))
dim_fecha.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(ruta("gold.dim_fecha"))

fact = (ind.withColumn("sk_fecha", F.date_format("fecha", "yyyyMMdd").cast("int"))
        .select("sk_fecha", "fecha", "codigo_serie", "frecuencia", "valor"))
fact.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(ruta("gold.fact_indicador"))'''),
    code(BCRP),
    code('''# dim_serie desde el catálogo SERIES (fuente única, versionada en Git)
dim_serie = spark.createDataFrame([(c, m["nombre"], m["unidad"], m["frecuencia"]) for c, m in SERIES.items()],
                                  "codigo_serie string, nombre_serie string, unidad string, frecuencia string")
dim_serie.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(ruta("gold.dim_serie"))'''),
    code('''# Tipo de cambio diario: tabla ancha con métricas de mercado
p = (ind.filter(F.col("codigo_serie").isin("PD04639PD", "PD04640PD", "PD12301MD"))
     .groupBy("fecha").pivot("codigo_serie", ["PD04639PD", "PD04640PD", "PD12301MD"]).agg(F.first("valor"))
     .withColumnRenamed("PD04639PD", "tc_compra").withColumnRenamed("PD04640PD", "tc_venta")
     .withColumnRenamed("PD12301MD", "tasa_referencia"))
w = Window.orderBy("fecha")
w20 = w.rowsBetween(-19, 0)
tc = (p.filter(F.col("tc_venta").isNotNull())
      .withColumn("spread", F.round(F.col("tc_venta") - F.col("tc_compra"), 4))
      .withColumn("var_pct_diaria", F.round(100 * (F.col("tc_venta") / F.lag("tc_venta").over(w) - 1), 4))
      .withColumn("media_movil_20d", F.round(F.avg("tc_venta").over(w20), 4))
      .withColumn("_ret", F.log(F.col("tc_venta") / F.lag("tc_venta").over(w)))
      .withColumn("volatilidad_20d_anual_pct", F.round(100 * F.stddev("_ret").over(w20) * F.sqrt(F.lit(252)), 3))
      .drop("_ret")
      .withColumn("sk_fecha", F.date_format("fecha", "yyyyMMdd").cast("int")))
tc.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(ruta("gold.tc_diario"))
display(tc.orderBy(F.desc("fecha")).limit(10))'''),
    code('''# Macro mensual: IPC acumulado 12 meses = producto de (1 + var%/100) en ventana de 12 meses
m = (ind.filter(F.col("frecuencia") == "M")
     .groupBy("fecha").pivot("codigo_serie", ["PN01271PM", "PN00026MM", "PN01207PM"]).agg(F.first("valor"))
     .withColumnRenamed("PN01271PM", "ipc_var_mensual_pct").withColumnRenamed("PN00026MM", "rin_millones_pen")
     .withColumnRenamed("PN01207PM", "tc_promedio_mes"))
w12 = Window.orderBy("fecha").rowsBetween(-11, 0)
m = (m.withColumn("_log", F.log1p(F.col("ipc_var_mensual_pct") / 100))
      .withColumn("_n", F.count("ipc_var_mensual_pct").over(w12))
      .withColumn("ipc_12m_pct", F.when(F.col("_n") == 12, F.round(100 * (F.exp(F.sum("_log").over(w12)) - 1), 3)))
      .drop("_log", "_n"))
# tasa de referencia vigente al cierre de cada mes
tr = (ind.filter(F.col("codigo_serie") == "PD12301MD")
      .withColumn("mes", F.trunc("fecha", "month"))
      .withColumn("_rn", F.row_number().over(Window.partitionBy("mes").orderBy(F.desc("fecha"))))
      .filter("_rn = 1").select(F.col("mes").alias("fecha"), F.col("valor").alias("tasa_referencia_fin_mes")))
macro = (m.join(tr, "fecha", "left")
          .withColumn("sk_fecha", F.date_format("fecha", "yyyyMMdd").cast("int")))
macro.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(ruta("gold.macro_mensual"))
display(macro.orderBy(F.desc("fecha")).limit(12))'''),
    code('notebookutils.notebook.exit("OK")'),
]

out = RAIZ / "notebooks"
out.mkdir(exist_ok=True)
for nombre, celdas in NB.items():
    (out / f"{nombre}.ipynb").write_text(
        json.dumps({"cells": celdas, "metadata": META, "nbformat": 4, "nbformat_minor": 5}, ensure_ascii=False, indent=1),
        encoding="utf-8")
    print("ok", nombre)
