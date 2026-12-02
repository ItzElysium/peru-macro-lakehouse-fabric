# Perú Macro Lakehouse — Microsoft Fabric con CI/CD

**Pipeline diario que ingesta indicadores macroeconómicos del BCRP (Banco Central de Reserva del Perú) en un Lakehouse medallion de Microsoft Fabric, los publica en un Warehouse T-SQL y en Power BI, con pruebas automáticas en GitHub Actions y despliegue Dev → Test → Prod.**

![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Lakehouse%20·%20Warehouse%20·%20Data%20Factory-117865?logo=microsoftfabric&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Delta%20Lake-E25A1C?logo=apachespark&logoColor=white)
![T-SQL](https://img.shields.io/badge/T--SQL-Warehouse-CC2927?logo=microsoftsqlserver&logoColor=white)
![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-Direct%20Lake-F2C811?logo=powerbi&logoColor=black)

---

## 1. Qué resuelve

Las áreas de Riesgos, Tesorería y Finanzas consultan a diario el **tipo de cambio**, la **tasa de referencia**, la **inflación** y las **reservas internacionales**. Normalmente alguien los descarga a mano en Excel. Este proyecto lo automatiza de punta a punta, con calidad de datos y trazabilidad:

| Serie BCRP | Indicador | Frecuencia |
|---|---|---|
| `PD04639PD` / `PD04640PD` | Tipo de cambio SBS compra / venta | Diaria |
| `PD12301MD` | Tasa de referencia de política monetaria | Diaria |
| `PN01207PM` | Tipo de cambio interbancario promedio | Mensual |
| `PN01271PM` | IPC Lima Metropolitana, variación % mensual | Mensual |
| `PN00026MM` | Reservas internacionales netas | Mensual |

Agregar una serie nueva es agregar **una línea** al catálogo `SERIES` de [`src/bcrp.py`](src/bcrp.py).

---

## 2. Arquitectura

```
 API BCRPData ──▶ Pipeline Data Factory: pl_macro_diario (todos los días 08:30, hora de Lima)
                   │
                   ├─ 01_ingesta_bronze   una serie por llamada · incremental con reproceso de 10 días
                   │      Files/bronze/bcrp/codigo=<serie>/<lote>.json   (crudo, inmutable)
                   │      bronze.bcrp_raw · gov.log_ingesta
                   ├─ 02_bronze_to_silver calidad (completitud, validez, unicidad, frescura) · cuarentena
                   │      MERGE idempotente → silver.indicadores
                   ├─ 03_silver_to_gold   dim_fecha · dim_serie · fact_indicador
                   │      tc_diario (spread, var %, media móvil 20d, volatilidad anualizada)
                   │      macro_mensual (IPC 12m compuesto, tasa de referencia a fin de mes)
                   ├─ Stored procedure    wh_macro: rpt.sp_actualizar_kpis → rpt.sp_validar_frescura
                   └─ (si falla) aviso por correo / Teams
                                   │
              Lakehouse lh_macro ──┴──▶ Warehouse wh_macro (T-SQL) ──▶ Power BI
```

### Decisiones técnicas

- **Una serie por llamada.** Al pedir varias series juntas, la API del BCRP devuelve los valores en un orden distinto al pedido. Mezclarlas en silencio sería el peor error posible: tipo de cambio cargado como inflación. Se detectó con datos reales y quedó cubierto con una prueba.
- **Fechas en español y con dos formatos** (`26.Oct.26` diario, `Oct.2026` mensual; septiembre es `Set`). El parser está probado con respuestas reales grabadas de la API.
- **Bronze inmutable + MERGE en Silver.** Cada respuesta cruda se guarda tal cual, para auditar y reprocesar. En Silver, el `MERGE` por (serie, fecha) hace que reejecutar no duplique nada y que las correcciones del BCRP se actualicen solas.
- **Carga incremental con ventana de reproceso.** Cada serie se descarga desde su última fecha menos 10 días, porque el BCRP revisa datos recientes.
- **Cuarentena en lugar de descarte.** Un valor fuera del rango esperado (p. ej., tipo de cambio fuera de 2.5–5.0) no entra a Silver: queda en `gov.cuarentena` con su motivo.
- **IPC acumulado 12 meses compuesto**, no sumado: `∏(1 + var/100) − 1`, y solo cuando hay 12 meses completos.
- **La misma lógica se prueba y se ejecuta.** Los notebooks se generan desde `src/bcrp.py` con [`tools/build_notebooks.py`](tools/build_notebooks.py). La CI falla si alguien edita uno sin regenerar el otro.

---

## 3. CI/CD

| Etapa | Herramienta | Qué hace |
|---|---|---|
| Integración continua | **GitHub Actions** ([`ci.yml`](.github/workflows/ci.yml)) | 16 pruebas unitarias del parser + verificación de que los notebooks están sincronizados con `src/` |
| Prueba de integración | [`tools/probar_local.py`](tools/probar_local.py) | Ejecuta los 3 notebooks **dos veces** en local (PySpark + Delta) con respuestas grabadas de la API y comprueba la idempotencia |
| Versionado de Fabric | **Git integration** del workspace Dev | Notebooks, pipeline, Lakehouse, Warehouse y modelo semántico versionados en este repositorio |
| Despliegue | **Deployment pipelines** de Fabric | Dev → Test → Prod, con reglas de despliegue para apuntar cada etapa a su propio Lakehouse |

---

## 4. Implementación paso a paso en Fabric

1. **Workspaces:** crear `ws-macro-dev`, `ws-macro-test` y `ws-macro-prod` con la capacidad Trial (o F2 o superior).
2. **Lakehouse:** en Dev, *New item → Lakehouse* → `lh_macro` con **Lakehouse schemas** activado.
3. **Notebooks:** *Import → Notebook* → los 3 archivos de [`notebooks/`](notebooks). En cada uno, agregar `lh_macro` como Lakehouse predeterminado.
4. **Primera carga:** ejecutar `01` → `02` → `03`. La primera vez descarga desde `FECHA_INICIO` (2023-01-01).
5. **Warehouse:** *New item → Warehouse* → `wh_macro` → ejecutar [`warehouse/wh_macro.sql`](warehouse/wh_macro.sql).
6. **Pipeline** `pl_macro_diario`:
   - Notebook `01` → (al completar correctamente) Notebook `02` → Notebook `03` → **Stored procedure** `rpt.sp_actualizar_kpis` → **Stored procedure** `rpt.sp_validar_frescura`.
   - En la ruta de error de cualquier actividad: actividad **Office 365 Outlook** o **Teams** con el nombre del pipeline y el error.
   - **Schedule:** diario 08:30 (America/Lima).
7. **Power BI:** desde el Warehouse, *New semantic model* con `rpt.kpi_cambiario`, `rpt.kpi_macro_mensual` y `rpt.v_ultimos_indicadores`. Informe sugerido: tarjetas de último TC, inflación 12m y tasa de referencia; línea del TC con su media móvil de 20 días; barras del IPC mensual con la banda de la meta de inflación (1 %–3 %).
8. **Git integration:** *Workspace settings → Git integration → GitHub* → este repositorio, rama `main`, carpeta `fabric/`.
9. **Deployment pipeline:** *New deployment pipeline* → asignar Dev, Test y Prod → regla de despliegue para que los notebooks de Test y Prod usen el Lakehouse de su propia etapa → **Deploy**.

---

## 5. Pruebas en local

```bash
pip install -r requirements-dev.txt
pytest -q tests                     # 16 pruebas unitarias
python tools/probar_local.py        # integración: 3 notebooks x 2 corridas con PySpark + Delta
```

Resultado de la última ejecución: `silver=59 filas en ambas corridas` (idempotente) y el IPC 12 meses se calcula correctamente con datos reales del BCRP.

---

## 6. Estructura

```
├── src/bcrp.py                 cliente y parser de la API BCRPData (fuente única de la lógica)
├── tests/                      pytest + respuestas reales grabadas de la API
├── notebooks/                  notebooks de Fabric generados (ingesta, silver, gold)
├── warehouse/wh_macro.sql      esquema rpt, procedimientos de carga y control, vista para Power BI
├── tools/
│   ├── build_notebooks.py      genera los notebooks desde src/
│   ├── fabric_local.py         simula notebookutils para correr los notebooks en local
│   └── probar_local.py         prueba de integración e idempotencia
└── .github/workflows/ci.yml    CI en GitHub Actions
```

---

**Autor:** Roy Tomas Coronado — Data Engineer · [LinkedIn](https://www.linkedin.com/in/roy-tomas-coronado-526892327/) · Datos: [BCRPData](https://estadisticas.bcrp.gob.pe/estadisticas/series/), Banco Central de Reserva del Perú.
