-- =====================================================================
-- Warehouse wh_macro · capa de presentación en T-SQL
-- Lee las tablas gold del Lakehouse lh_macro (mismo workspace) con
-- consultas entre bases de datos: lh_macro.gold.<tabla>
-- Ejecutar una vez en el editor SQL del Warehouse; luego el pipeline
-- llama a rpt.sp_actualizar_kpis con una actividad "Stored procedure".
-- =====================================================================

CREATE SCHEMA rpt;
GO

-- Tablero diario de mercado cambiario
CREATE TABLE rpt.kpi_cambiario
(
    fecha                     DATE          NOT NULL,
    tc_venta                  DECIMAL(9,4)  NULL,
    tc_compra                 DECIMAL(9,4)  NULL,
    spread                    DECIMAL(9,4)  NULL,
    var_pct_diaria            DECIMAL(9,4)  NULL,
    media_movil_20d           DECIMAL(9,4)  NULL,
    volatilidad_20d_anual_pct DECIMAL(9,3)  NULL,
    senal                     VARCHAR(20)   NULL,   -- SOBRE_MEDIA / BAJO_MEDIA
    alerta_volatilidad        BIT           NULL,
    _actualizado              DATETIME2(3)  NOT NULL
);
GO

-- Resumen macro mensual
CREATE TABLE rpt.kpi_macro_mensual
(
    mes                       DATE          NOT NULL,
    ipc_var_mensual_pct       DECIMAL(9,4)  NULL,
    ipc_12m_pct               DECIMAL(9,3)  NULL,
    en_rango_meta_bcrp        BIT           NULL,   -- meta de inflación 1% - 3%
    rin_millones_pen          DECIMAL(18,2) NULL,
    tc_promedio_mes           DECIMAL(9,4)  NULL,
    tasa_referencia_fin_mes   DECIMAL(9,4)  NULL,
    tasa_real_aprox_pct       DECIMAL(9,3)  NULL,   -- tasa de referencia - inflación 12m
    _actualizado              DATETIME2(3)  NOT NULL
);
GO

-- Carga completa e idempotente (el volumen es pequeño: miles de filas)
CREATE PROCEDURE rpt.sp_actualizar_kpis
AS
BEGIN
    SET NOCOUNT ON;

    DELETE FROM rpt.kpi_cambiario;
    INSERT INTO rpt.kpi_cambiario
    SELECT  t.fecha,
            t.tc_venta, t.tc_compra, t.spread, t.var_pct_diaria, t.media_movil_20d,
            t.volatilidad_20d_anual_pct,
            CASE WHEN t.tc_venta >= t.media_movil_20d THEN 'SOBRE_MEDIA' ELSE 'BAJO_MEDIA' END,
            CASE WHEN t.volatilidad_20d_anual_pct > 8 THEN 1 ELSE 0 END,
            SYSUTCDATETIME()
    FROM    lh_macro.gold.tc_diario AS t;

    DELETE FROM rpt.kpi_macro_mensual;
    INSERT INTO rpt.kpi_macro_mensual
    SELECT  m.fecha,
            m.ipc_var_mensual_pct,
            m.ipc_12m_pct,
            CASE WHEN m.ipc_12m_pct BETWEEN 1 AND 3 THEN 1 ELSE 0 END,
            m.rin_millones_pen,
            m.tc_promedio_mes,
            m.tasa_referencia_fin_mes,
            m.tasa_referencia_fin_mes - m.ipc_12m_pct,
            SYSUTCDATETIME()
    FROM    lh_macro.gold.macro_mensual AS m;
END;
GO

-- Control de calidad en el Warehouse: falla el pipeline si gold quedó vacío o desactualizado
CREATE PROCEDURE rpt.sp_validar_frescura
AS
BEGIN
    DECLARE @ultimo DATE = (SELECT MAX(fecha) FROM rpt.kpi_cambiario);
    IF @ultimo IS NULL
        THROW 50001, 'rpt.kpi_cambiario está vacío', 1;
    IF DATEDIFF(DAY, @ultimo, CAST(SYSUTCDATETIME() AS DATE)) > 7
        THROW 50002, 'El tipo de cambio tiene más de 7 días sin actualizarse', 1;
END;
GO

-- Vista para Power BI: último valor de cada indicador
CREATE VIEW rpt.v_ultimos_indicadores
AS
SELECT 'Tipo de cambio venta' AS indicador, CAST(c.tc_venta AS DECIMAL(18,4)) AS valor, c.fecha
FROM rpt.kpi_cambiario AS c
WHERE c.fecha = (SELECT MAX(fecha) FROM rpt.kpi_cambiario)
UNION ALL
SELECT 'Inflación 12 meses (%)', CAST(m.ipc_12m_pct AS DECIMAL(18,4)), m.mes
FROM rpt.kpi_macro_mensual AS m
WHERE m.mes = (SELECT MAX(mes) FROM rpt.kpi_macro_mensual WHERE ipc_12m_pct IS NOT NULL)
UNION ALL
SELECT 'Tasa de referencia (%)', CAST(m.tasa_referencia_fin_mes AS DECIMAL(18,4)), m.mes
FROM rpt.kpi_macro_mensual AS m
WHERE m.mes = (SELECT MAX(mes) FROM rpt.kpi_macro_mensual WHERE tasa_referencia_fin_mes IS NOT NULL);
GO
