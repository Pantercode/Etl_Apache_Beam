"""Catálogo das procedures do warehouse, na ordem de execução de cada camada.

Fica separado do runner e sem dependências para que a DAG do Airflow possa
importar este módulo e montar uma task por procedure sem carregar o DuckDB.
"""

LAYERS: dict[str, list[str]] = {
    "gold": [
        "sp_load_dim_date",
        "sp_scd2_dim_actor",
        "sp_scd2_dim_repo",
        "sp_load_fact_event",
        "sp_load_fact_push",
        "sp_load_fact_pull_request",
    ],
    "diamond": [
        "sp_build_platform_hourly_kpi",
        "sp_build_repo_daily_scorecard",
        "sp_build_language_hourly_trend",
        "sp_build_contributor_profile",
    ],
}

QUALITY_LAYERS = ("silver", "gold", "diamond")


def qualified(name: str) -> tuple[str, str]:
    """Aceita 'gold.sp_x' ou só 'sp_x' e devolve (camada, procedure)."""
    if "." in name:
        layer, proc = name.split(".", 1)
        if proc not in LAYERS.get(layer, []):
            raise KeyError(f"procedure desconhecida: {name}")
        return layer, proc
    for layer, procs in LAYERS.items():
        if name in procs:
            return layer, name
    raise KeyError(f"procedure desconhecida: {name}")
