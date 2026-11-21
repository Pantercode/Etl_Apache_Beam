-- severity: warn
-- description: Todo evento do arquivo horário tem created_at dentro da hora do lote.
SELECT event_id, created_at
FROM src_events
WHERE created_at <  getvariable('batch_hour_start')
   OR created_at >= getvariable('batch_hour_start') + INTERVAL 1 HOUR;
