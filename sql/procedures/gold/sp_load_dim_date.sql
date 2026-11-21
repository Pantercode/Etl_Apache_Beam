-- procedure : gold.sp_load_dim_date
-- objetivo  : garantir o calendário completo de todos os anos presentes no lote
-- entrada   : src_events
-- saída     : gold.dim_date (insert-only, idempotente)

INSERT OR IGNORE INTO gold.dim_date
WITH years AS (
    SELECT DISTINCT year(created_at) AS y FROM src_events
),
days AS (
    SELECT unnest(generate_series(make_date(y, 1, 1)::TIMESTAMP,
                                  make_date(y, 12, 31)::TIMESTAMP,
                                  INTERVAL 1 DAY))::DATE AS d
    FROM years
)
SELECT
    gold.fn_date_key(d),
    d,
    year(d),
    quarter(d),
    month(d),
    ['janeiro','fevereiro','março','abril','maio','junho','julho',
     'agosto','setembro','outubro','novembro','dezembro'][month(d)],
    day(d),
    weekofyear(d),
    isodow(d),
    ['segunda','terça','quarta','quinta','sexta','sábado','domingo'][isodow(d)],
    isodow(d) IN (6, 7)
FROM days;

SELECT count(*) AS dim_date_rows FROM gold.dim_date;
