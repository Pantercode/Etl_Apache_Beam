"""Tabelas que a silver publica. Sem dependência de Spark para poder ser
importado pelo runner do DuckDB e pelo assistente."""

SILVER_TABLES = ("events", "push_commits", "pull_requests", "issues", "repo_metadata")
