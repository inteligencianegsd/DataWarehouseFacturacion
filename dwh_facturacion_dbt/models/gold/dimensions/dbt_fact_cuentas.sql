{{config(
    materialized='table',
    alias='fact_cuentas',
)}}

-- Traduccion 1:1 de la logica de Estado de Resultados que antes vivia en Power Query
-- (ODBC directo a Fenix64). Los codasi/exclusiones especiales por cierre de ano fiscal
-- ya no estan hardcodeados aqui: viven en los seeds contable_cuentas_especiales y
-- contable_exclusiones_codasi, editables sin tocar este modelo cada cierre de ano.

WITH rencon_enccon AS (
    SELECT
        r.codigo_cuenta,
        r.importe,
        r.codigo_asiento,
        e.fecha_asiento AS fecha
    FROM {{ref('dbt_fenix_rencon')}} r
    JOIN {{ref('dbt_fenix_enccon')}} e ON r.codigo_asiento = e.codigo_asiento
    WHERE e.fecha_asiento >= '2024-01-01'
),

cuentas_especiales AS (
    SELECT anio, seccion, codasi
    FROM {{ref('contable_cuentas_especiales')}}
),

exclusiones_codasi AS (
    SELECT anio, seccion, codasi_patron, tipo_match
    FROM {{ref('contable_exclusiones_codasi')}}
),

-- 1. PROVISIONES: asiento de cierre del ano (enero), se invierte el signo
provisiones_asiento AS (
    SELECT
        EXTRACT(YEAR FROM r.fecha)::integer AS anio,
        r.fecha,
        -SUM(r.importe) AS valor
    FROM rencon_enccon r
    WHERE LEFT(r.codigo_cuenta, 1) = '4'
      AND EXISTS (
          SELECT 1 FROM cuentas_especiales ce
          WHERE ce.seccion = 'PROVISIONES'
            AND ce.anio = EXTRACT(YEAR FROM r.fecha)::integer
            AND ce.codasi = r.codigo_asiento
      )
    GROUP BY r.fecha
),

-- Facturas de enero provisionadas al ano anterior (seed reasignacion_periodo_fiscal, las
-- mismas que fact_facturacion desplaza -1 mes). Un asiento de enero del ano N corresponde
-- a las facturas emitidas en Fenix en el ano N.
provisiones_facturas AS (
    SELECT
        EXTRACT(YEAR FROM ff.fecha_emision_fenix)::integer AS anio,
        ff.id_factura,
        ff.fecha_emision_fenix,
        ff.fecha_emision,
        SUM(ff.subtotal_articulo) AS subtotal
    FROM {{ref('dbt_fact_facturacion')}} ff
    JOIN {{ref('dbt_dim_facturas')}} df ON ff.id_factura = df.id_factura
    WHERE df.provision <> 'NO'
    GROUP BY 1, 2, 3, 4
),

-- El asiento se reparte entre sus facturas en proporcion al subtotal, para que la
-- provision salga en la fecha real de cada factura (enero) y entre en su fecha desplazada
-- (diciembre). Asi INGRESOS - PROVISIONES cuadra con Fenix tambien en cortes a mitad de
-- mes, no solo a cierre. Redondeo a centavos con el residuo en la factura de mayor monto,
-- para que la suma del ano sea exactamente la del asiento contable.
provisiones_reparto AS (
    SELECT
        pf.anio,
        pf.fecha_emision_fenix,
        pf.fecha_emision,
        pa.valor AS valor_asiento,
        ROUND(pa.valor * pf.subtotal / SUM(pf.subtotal) OVER (PARTITION BY pf.anio), 2) AS valor_redondeado,
        ROW_NUMBER() OVER (PARTITION BY pf.anio ORDER BY ABS(pf.subtotal) DESC, pf.id_factura) AS rn
    FROM provisiones_facturas pf
    JOIN (SELECT anio, SUM(valor) AS valor FROM provisiones_asiento GROUP BY anio) pa
        ON pa.anio = pf.anio
    WHERE pf.anio IN (
        SELECT anio FROM provisiones_facturas GROUP BY anio HAVING SUM(subtotal) <> 0
    )
),

provisiones_por_factura AS (
    SELECT
        anio,
        fecha_emision_fenix,
        fecha_emision,
        valor_redondeado
            + CASE WHEN rn = 1 THEN valor_asiento - SUM(valor_redondeado) OVER (PARTITION BY anio) ELSE 0 END
            AS valor
    FROM provisiones_reparto
),

-- Salida de la provision en enero: por factura cuando el ano tiene facturas en el seed;
-- si no, el asiento completo en su fecha (comportamiento original)
provisiones AS (
    SELECT fecha_emision_fenix AS fecha, SUM(valor) AS valor, 'PROVISIONES' AS cuenta
    FROM provisiones_por_factura
    GROUP BY fecha_emision_fenix

    UNION ALL

    SELECT pa.fecha, pa.valor, 'PROVISIONES' AS cuenta
    FROM provisiones_asiento pa
    WHERE NOT EXISTS (SELECT 1 FROM provisiones_por_factura pf WHERE pf.anio = pa.anio)
),

-- Reversion en el mes anterior, signo invertido: en la fecha desplazada de cada factura
-- o, sin facturas en el seed, en la fecha del asiento -1 mes
provisiones_reversion AS (
    SELECT fecha_emision AS fecha, -SUM(valor) AS valor, 'PROVISIONES' AS cuenta
    FROM provisiones_por_factura
    GROUP BY fecha_emision

    UNION ALL

    SELECT (pa.fecha - INTERVAL '1 month')::date AS fecha, -pa.valor AS valor, 'PROVISIONES' AS cuenta
    FROM provisiones_asiento pa
    WHERE NOT EXISTS (SELECT 1 FROM provisiones_por_factura pf WHERE pf.anio = pa.anio)
),

-- 2. REGULACIONES: asiento(s) de regulacion del ano, se invierte el signo
regulaciones AS (
    SELECT
        r.fecha,
        -SUM(r.importe) AS valor,
        'REGULACIONES' AS cuenta
    FROM rencon_enccon r
    WHERE LEFT(r.codigo_cuenta, 1) = '4'
      AND EXISTS (
          SELECT 1 FROM cuentas_especiales ce
          WHERE ce.seccion = 'REGULACIONES'
            AND ce.anio = EXTRACT(YEAR FROM r.fecha)::integer
            AND ce.codasi = r.codigo_asiento
      )
    GROUP BY r.fecha
),

-- 3. VENTA ACTIVOS: cuentas fijas del plan de cuentas (no varian por ano)
venta_activos AS (
    SELECT
        r.fecha,
        CASE
            WHEN EXTRACT(MONTH FROM r.fecha) = 12 AND ce.codasi IS NOT NULL
                THEN SUM(CASE WHEN r.codigo_asiento = ce.codasi THEN r.importe ELSE 0 END) - SUM(r.importe)
            ELSE SUM(r.importe)
        END AS valor,
        'VENTA ACTIVOS' AS cuenta
    FROM rencon_enccon r
    LEFT JOIN cuentas_especiales ce
        ON ce.seccion = 'CIERRE_DICIEMBRE' AND ce.anio = EXTRACT(YEAR FROM r.fecha)::integer
    WHERE r.codigo_cuenta IN ('7.1.1.01.02.002', '7.1.1.01.02.006')
    GROUP BY r.fecha, ce.codasi
),

-- 4. COSTOS: cuentas clase 5
costos AS (
    SELECT
        r.fecha,
        CASE
            WHEN EXTRACT(MONTH FROM r.fecha) = 12 AND ce.codasi IS NOT NULL
                THEN SUM(CASE WHEN r.codigo_asiento = ce.codasi THEN r.importe ELSE 0 END) - SUM(r.importe)
            ELSE -SUM(r.importe)
        END AS valor,
        'COSTOS' AS cuenta
    FROM rencon_enccon r
    LEFT JOIN cuentas_especiales ce
        ON ce.seccion = 'CIERRE_DICIEMBRE' AND ce.anio = EXTRACT(YEAR FROM r.fecha)::integer
    WHERE LEFT(r.codigo_cuenta, 1) = '5'
    GROUP BY r.fecha, ce.codasi
),

-- 5. GASTOS: cuentas clase 6, excluyendo 2 cuentas fijas y los codasi puntuales del seed
gastos AS (
    SELECT
        r.fecha,
        CASE
            WHEN EXTRACT(MONTH FROM r.fecha) = 12 AND ce.codasi IS NOT NULL
                THEN SUM(CASE WHEN r.codigo_asiento = ce.codasi THEN r.importe ELSE 0 END) - SUM(r.importe)
            ELSE -SUM(r.importe)
        END AS valor,
        'GASTOS' AS cuenta
    FROM rencon_enccon r
    LEFT JOIN cuentas_especiales ce
        ON ce.seccion = 'CIERRE_DICIEMBRE' AND ce.anio = EXTRACT(YEAR FROM r.fecha)::integer
    WHERE LEFT(r.codigo_cuenta, 1) = '6'
      AND r.codigo_cuenta NOT IN ('6.1.2.02.01.006', '6.1.2.02.01.007')
      AND NOT EXISTS (
          SELECT 1 FROM exclusiones_codasi ex
          WHERE ex.seccion = 'GASTOS'
            AND ex.anio = EXTRACT(YEAR FROM r.fecha)::integer
            AND (
                (ex.tipo_match = 'EXACTO' AND r.codigo_asiento = ex.codasi_patron)
                OR (ex.tipo_match = 'PREFIJO' AND r.codigo_asiento LIKE ex.codasi_patron || '%')
            )
      )
    GROUP BY r.fecha, ce.codasi
),

-- 6. OTROS INGRESOS Y GASTOS: cuentas clase 7
otros_ingresos_gastos AS (
    SELECT
        r.fecha,
        CASE
            WHEN EXTRACT(MONTH FROM r.fecha) = 12 AND ce.codasi IS NOT NULL
                THEN SUM(CASE WHEN r.codigo_asiento = ce.codasi THEN r.importe ELSE 0 END) - SUM(r.importe)
            ELSE -SUM(r.importe)
        END AS valor,
        'OTROS INGRESOS Y GASTOS' AS cuenta
    FROM rencon_enccon r
    LEFT JOIN cuentas_especiales ce
        ON ce.seccion = 'CIERRE_DICIEMBRE' AND ce.anio = EXTRACT(YEAR FROM r.fecha)::integer
    WHERE LEFT(r.codigo_cuenta, 1) = '7'
    GROUP BY r.fecha, ce.codasi
),

-- 7. DEPRECIACIONES / AMORTIZACIONES: cuentas fijas del plan de cuentas
depre_amor AS (
    SELECT
        r.fecha,
        CASE
            WHEN EXTRACT(MONTH FROM r.fecha) = 12 AND ce.codasi IS NOT NULL
                THEN SUM(CASE WHEN r.codigo_asiento = ce.codasi THEN r.importe ELSE 0 END) - SUM(r.importe)
            ELSE -SUM(r.importe)
        END AS valor,
        'DEPRE/AMOR' AS cuenta
    FROM rencon_enccon r
    LEFT JOIN cuentas_especiales ce
        ON ce.seccion = 'CIERRE_DICIEMBRE' AND ce.anio = EXTRACT(YEAR FROM r.fecha)::integer
    WHERE r.codigo_cuenta IN ('6.1.2.02.01.020', '6.1.2.02.01.021', '5.8.1.03.02.007', '5.8.1.03.03.021')
      AND NOT EXISTS (
          SELECT 1 FROM exclusiones_codasi ex
          WHERE ex.seccion = 'DEPRE_AMOR'
            AND ex.anio = EXTRACT(YEAR FROM r.fecha)::integer
            AND (
                (ex.tipo_match = 'EXACTO' AND r.codigo_asiento = ex.codasi_patron)
                OR (ex.tipo_match = 'PREFIJO' AND r.codigo_asiento LIKE ex.codasi_patron || '%')
            )
      )
    GROUP BY r.fecha, ce.codasi
),

-- 8. INGRESOS: no viene de contabilidad, viene del datawarehouse de facturacion
ingresos AS (
    SELECT
        fecha_emision AS fecha,
        SUM(subtotal_articulo) AS valor,
        'INGRESOS' AS cuenta
    FROM {{ref('dbt_fact_facturacion')}}
    GROUP BY fecha_emision
)

SELECT fecha, valor, cuenta FROM provisiones
UNION ALL
SELECT fecha, valor, cuenta FROM provisiones_reversion
UNION ALL
SELECT fecha, valor, cuenta FROM regulaciones
UNION ALL
SELECT fecha, valor, cuenta FROM venta_activos
UNION ALL
SELECT fecha, valor, cuenta FROM costos
UNION ALL
SELECT fecha, valor, cuenta FROM gastos
UNION ALL
SELECT fecha, valor, cuenta FROM otros_ingresos_gastos
UNION ALL
SELECT fecha, valor, cuenta FROM depre_amor
UNION ALL
SELECT fecha, valor, cuenta FROM ingresos
