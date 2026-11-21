-- Schemas do warehouse.
--   etl      controle operacional: lotes, execuções de procedures, qualidade
--   bronze   view de leitura sobre o Parquet bruto produzido pelo Beam
--   silver   views de leitura sobre o Parquet produzido pelo Spark
--   gold     modelo dimensional (estrela) com dimensões SCD tipo 2
--   diamond  produtos de dados prontos para consumo (KPIs, rankings, perfis)
--
-- O índice do assistente RAG fica em um arquivo DuckDB separado
-- (data/assistant/index.duckdb) para não disputar o lock de escrita com o ETL.

CREATE SCHEMA IF NOT EXISTS etl;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS diamond;
