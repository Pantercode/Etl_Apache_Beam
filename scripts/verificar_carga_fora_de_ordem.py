"""Prova de que preencher uma lacuna depois dá o mesmo resultado que carregar em ordem.

Monta dois warehouses temporários a partir da silver já gerada:

    A: horas em ordem cronológica            15 -> 16 -> 17
    B: a hora do meio entra por último       15 -> 17 -> 16   (lacuna preenchida)

e compara gold e diamond linha a linha. Chaves substitutas podem diferir (são
sequências), então a comparação usa chaves naturais + vigência.

    python scripts/verificar_carga_fora_de_ordem.py 2024-01-15-15 2024-01-15-16 2024-01-15-17
"""

from __future__ import annotations

import sys
import tempfile
from dataclasses import replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from gharchive import warehouse  # noqa: E402
from gharchive.config import Batch, load_settings  # noqa: E402
from gharchive.procedures import LAYERS  # noqa: E402

COMPARISONS = {
    "dim_actor": """SELECT actor_id, login, display_login, avatar_url, actor_kind, valid_from, valid_to,
                           is_current, inserted_batch_id FROM gold.dim_actor""",
    "dim_repo": """SELECT repo_id, repo_name, owner_login, language, description, default_branch, is_fork,
                          license_key, has_metadata, valid_from, valid_to, is_current, inserted_batch_id
                   FROM gold.dim_repo""",
    "fact_event": """SELECT f.event_id, f.event_type_key, a.actor_id, a.valid_from AS actor_version,
                            r.repo_id, r.valid_from AS repo_version, f.batch_id
                     FROM gold.fact_event f
                     JOIN gold.dim_actor a USING (actor_sk) JOIN gold.dim_repo r USING (repo_sk)""",
    "fact_push": """SELECT p.event_id, a.valid_from, r.valid_from, p.commit_count, p.is_default_branch
                    FROM gold.fact_push p JOIN gold.dim_actor a USING (actor_sk) JOIN gold.dim_repo r USING (repo_sk)""",
    "platform_hourly_kpi": "SELECT * FROM diamond.platform_hourly_kpi",
    "repo_daily_scorecard": "SELECT * FROM diamond.repo_daily_scorecard",
    "language_hourly_trend": "SELECT * FROM diamond.language_hourly_trend",
    "contributor_profile": "SELECT * EXCLUDE (refreshed_at) FROM diamond.contributor_profile",
}


def load(settings, hours: list[str]) -> None:
    con = warehouse.connect(settings)
    try:
        warehouse.migrate(con, settings)
        for label in hours:
            batch = Batch.from_label(label)
            warehouse.bind_batch(con, batch, settings)
            warehouse.register_batch(con, batch, settings)
            for layer in LAYERS:
                warehouse.run_layer(con, layer, batch, settings)
                warehouse.run_quality(con, layer, batch, settings)
            warehouse.close_batch(con, batch, "success")
            print(f"  {label} carregada")
    finally:
        con.close()


def main(hours: list[str]) -> int:
    if len(hours) < 3:
        print("informe ao menos 3 horas consecutivas")
        return 2
    base = load_settings()
    tmp = Path(tempfile.mkdtemp(prefix="ordem_"))
    in_order = replace(base, warehouse_path=tmp / "em_ordem.duckdb")
    late = replace(base, warehouse_path=tmp / "fora_de_ordem.duckdb")
    middle = hours[len(hours) // 2]
    late_sequence = [h for h in hours if h != middle] + [middle]

    print(f"A (em ordem): {' -> '.join(hours)}")
    load(in_order, hours)

    print(f"B (lacuna {middle} preenchida por último): {' -> '.join(late_sequence[:-1])}")
    load(late, late_sequence[:-1])
    con = warehouse.connect(late)
    gaps = warehouse.find_gaps(con)
    con.close()
    print(f"  lacunas detectadas antes do backfill: {gaps}")
    assert gaps == [middle], f"esperava lacuna {middle}, veio {gaps}"
    load(late, [middle])

    con = warehouse.connect(in_order)
    con.execute(f"ATTACH '{late.warehouse_path.as_posix()}' AS b (READ_ONLY)")
    failures = 0
    for name, sql in COMPARISONS.items():
        sql_b = sql.replace("gold.", "b.gold.").replace("diamond.", "b.diamond.")
        only_a = con.execute(f"SELECT count(*) FROM ({sql} EXCEPT ALL {sql_b})").fetchone()[0]
        only_b = con.execute(f"SELECT count(*) FROM ({sql_b} EXCEPT ALL {sql})").fetchone()[0]
        total = con.execute(f"SELECT count(*) FROM ({sql})").fetchone()[0]
        ok = only_a == 0 and only_b == 0
        failures += not ok
        print(f"  {'OK ' if ok else 'ERRO'} {name:<24} linhas={total:>8}  só_em_A={only_a}  só_em_B={only_b}")
    repointed = con.execute(
        "SELECT coalesce(sum((metrics->>'$[0].facts_repointed')::INT), 0) FROM b.etl.procedure_run "
        "WHERE procedure LIKE 'gold.sp_scd2%' AND batch_id = ?",
        [Batch.from_label(middle).batch_id],
    ).fetchone()[0]
    con.close()
    print(f"  fatos de outras horas re-apontados ao preencher a lacuna: {repointed}")
    print("RESULTADO:", "idêntico" if failures == 0 else f"{failures} tabela(s) divergente(s)")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
