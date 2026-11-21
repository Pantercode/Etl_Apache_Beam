-- severity: error
-- description: O ranking diário de repositórios vai de 1 a N sem lacunas nem empates de posição.
SELECT date_key, count(*) AS repos, max(rank_in_day) AS maior_rank, count(DISTINCT rank_in_day) AS ranks_distintos
FROM diamond.repo_daily_scorecard
GROUP BY date_key
HAVING max(rank_in_day) <> count(*) OR count(DISTINCT rank_in_day) <> count(*);
