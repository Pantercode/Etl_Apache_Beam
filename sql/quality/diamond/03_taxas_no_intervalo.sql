-- severity: error
-- description: Taxas e participações do diamond ficam entre 0 e 1.
SELECT 'platform_hourly_kpi' AS tabela, date_key, hour_of_day, bot_event_share AS valor
FROM diamond.platform_hourly_kpi
WHERE bot_event_share NOT BETWEEN 0 AND 1 OR pr_merge_rate NOT BETWEEN 0 AND 1
UNION ALL
SELECT 'language_hourly_trend', date_key, hour_of_day, share_of_pr_events
FROM diamond.language_hourly_trend
WHERE share_of_pr_events NOT BETWEEN 0 AND 1;
