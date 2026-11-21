"""Linha de comando do pipeline. É o que o Airflow chama em cada task.

    python -m gharchive extract   --hour 2024-01-15-15
    python -m gharchive bronze    --hour 2024-01-15-15
    python -m gharchive silver    --hour 2024-01-15-15
    python -m gharchive migrate
    python -m gharchive procedure gold.sp_scd2_dim_actor --hour 2024-01-15-15
    python -m gharchive layer     gold --hour 2024-01-15-15
    python -m gharchive quality   gold --hour 2024-01-15-15
    python -m gharchive close     --hour 2024-01-15-15 --status success
    python -m gharchive run       --hour 2024-01-15-15      (tudo, para rodar sem Airflow)
    python -m gharchive gaps      [--from H --to H]         (horas que faltam)
    python -m gharchive backfill  [--from H --to H]         (processa só as que faltam)

Imports pesados (Beam, Spark) ficam dentro de cada comando: subir o Spark
só para rodar uma procedure no DuckDB seria desperdício.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

from gharchive.config import Batch, Settings, load_settings


def _setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        stream=sys.stdout,
    )
    for noisy in ("py4j", "apache_beam.runners", "apache_beam.io.filebasedsink"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def cmd_extract(args, settings: Settings) -> dict:
    from gharchive.extract import download

    return download(Batch.from_label(args.hour), settings, force=args.force)


def cmd_bronze(args, settings: Settings) -> dict:
    from gharchive.bronze.beam_pipeline import run

    return run(
        Batch.from_label(args.hour), settings, args.beam_args or None, allow_shrink=getattr(args, "allow_shrink", False)
    )


def cmd_silver(args, settings: Settings) -> dict:
    from gharchive.silver.spark_job import run

    return run(Batch.from_label(args.hour), settings, allow_shrink=getattr(args, "allow_shrink", False))


def _with_warehouse(settings: Settings, fn):
    from gharchive import warehouse

    con = warehouse.connect(settings)
    try:
        warehouse.migrate(con, settings)
        return fn(warehouse, con)
    finally:
        con.close()


def cmd_migrate(args, settings: Settings):
    return _with_warehouse(settings, lambda wh, con: {"applied": wh.migrate(con, settings)})


def cmd_procedure(args, settings: Settings):
    batch = Batch.from_label(args.hour)

    def go(wh, con):
        wh.bind_batch(con, batch, settings)
        return wh.run_procedure(con, args.name, batch, settings)

    return _with_warehouse(settings, go)


def cmd_layer(args, settings: Settings):
    batch = Batch.from_label(args.hour)

    def go(wh, con):
        wh.bind_batch(con, batch, settings)
        if args.layer == "gold":
            wh.register_batch(con, batch, settings)
        wh.run_layer(con, args.layer, batch, settings)
        return {"layer": args.layer, "batch_id": batch.batch_id}

    return _with_warehouse(settings, go)


def cmd_quality(args, settings: Settings):
    batch = Batch.from_label(args.hour)

    def go(wh, con):
        wh.bind_batch(con, batch, settings)
        return wh.run_quality(con, args.layer, batch, settings)

    return _with_warehouse(settings, go)


def cmd_register(args, settings: Settings):
    batch = Batch.from_label(args.hour)

    def go(wh, con):
        wh.register_batch(con, batch, settings)
        wh.refresh_silver_views(con, settings)
        return {"batch_id": batch.batch_id}

    return _with_warehouse(settings, go)


def cmd_close(args, settings: Settings):
    batch = Batch.from_label(args.hour)
    return _with_warehouse(settings, lambda wh, con: wh.close_batch(con, batch, args.status))


def cmd_run(args, settings: Settings):
    """Execução ponta a ponta de uma hora, na mesma ordem da DAG."""
    from gharchive.procedures import LAYERS

    batch = Batch.from_label(args.hour)
    cmd_extract(args, settings)
    cmd_bronze(args, settings)
    cmd_silver(args, settings)

    def go(wh, con):
        wh.bind_batch(con, batch, settings)
        wh.register_batch(con, batch, settings)
        wh.refresh_silver_views(con, settings)
        try:
            wh.run_quality(con, "silver", batch, settings)
            for layer in LAYERS:
                wh.run_layer(con, layer, batch, settings)
                wh.run_quality(con, layer, batch, settings)
        except Exception:
            wh.close_batch(con, batch, "failed")
            raise
        wh.close_batch(con, batch, "success")
        return {"batch_id": batch.batch_id, "status": "success"}

    return _with_warehouse(settings, go)


def _optional_batch(label: str | None) -> Batch | None:
    return Batch.from_label(label) if label else None


def cmd_gaps(args, settings: Settings):
    start, end = _optional_batch(args.start), _optional_batch(args.end)
    gaps = _with_warehouse(settings, lambda wh, con: wh.find_gaps(con, start, end))
    if args.json:
        # Última linha do stdout = XCom do BashOperator na DAG de backfill.
        print(json.dumps(gaps))
        return None
    return {"gaps": gaps, "total": len(gaps)}


def cmd_backfill(args, settings: Settings):
    """Processa só as horas que faltam, em ordem cronológica. Horas já
    concluídas não são tocadas; graças ao SCD2 por observação, uma hora
    antiga pode entrar depois de horas mais novas sem reprocessá-las."""
    log = logging.getLogger("gharchive.backfill")
    start, end = _optional_batch(args.start), _optional_batch(args.end)
    gaps = _with_warehouse(settings, lambda wh, con: wh.find_gaps(con, start, end))
    if args.dry_run:
        return {"would_process": gaps}
    done, failed = [], {}
    for hour in gaps:
        log.info("backfill: processando %s", hour)
        try:
            cmd_run(argparse.Namespace(hour=hour, force=False, beam_args=None, allow_shrink=False), settings)
            done.append(hour)
        except Exception as exc:  # uma hora ruim não impede as outras
            failed[hour] = str(exc).splitlines()[0][:300]
            log.error("backfill: %s falhou: %s", hour, failed[hour])
    result = {"processed": done, "failed": failed}
    if failed:
        print(json.dumps(result, indent=2))
        raise SystemExit(1)
    return result


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="gharchive", description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="command", required=True)

    def with_hour(sp):
        sp.add_argument("--hour", required=True, help="hora do GH Archive, ex.: 2024-01-15-15")
        return sp

    e = with_hour(sub.add_parser("extract", help="baixa o arquivo horário para a landing"))
    e.add_argument("--force", action="store_true")
    e.set_defaults(func=cmd_extract)

    b = with_hour(sub.add_parser("bronze", help="landing -> bronze (Apache Beam)"))
    b.add_argument(
        "--allow-shrink", action="store_true", help="aceita republicar a partição com menos linhas que a atual"
    )
    b.add_argument("beam_args", nargs=argparse.REMAINDER, help="opções extras do Beam após --")
    b.set_defaults(func=cmd_bronze)

    sv = with_hour(sub.add_parser("silver", help="bronze -> silver (PySpark)"))
    sv.add_argument("--allow-shrink", action="store_true")
    sv.set_defaults(func=cmd_silver)
    sub.add_parser("migrate", help="aplica DDLs e macros no DuckDB").set_defaults(func=cmd_migrate)

    pr = with_hour(sub.add_parser("procedure", help="executa uma procedure"))
    pr.add_argument("name", help="ex.: gold.sp_scd2_dim_actor")
    pr.set_defaults(func=cmd_procedure)

    ly = with_hour(sub.add_parser("layer", help="executa todas as procedures de uma camada"))
    ly.add_argument("layer", choices=["gold", "diamond"])
    ly.set_defaults(func=cmd_layer)

    q = with_hour(sub.add_parser("quality", help="checks de qualidade de uma camada"))
    q.add_argument("layer", choices=["silver", "gold", "diamond"])
    q.set_defaults(func=cmd_quality)

    with_hour(sub.add_parser("register", help="registra o lote em etl.batch")).set_defaults(func=cmd_register)

    c = with_hour(sub.add_parser("close", help="fecha o lote com status final"))
    c.add_argument("--status", choices=["success", "failed"], required=True)
    c.set_defaults(func=cmd_close)

    r = with_hour(sub.add_parser("run", help="pipeline completo de uma hora, sem Airflow"))
    r.add_argument("--force", action="store_true")
    r.set_defaults(func=cmd_run, beam_args=None)

    def with_range(sp):
        sp.add_argument("--from", dest="start", help="primeira hora (padrão: primeiro lote conhecido)")
        sp.add_argument("--to", dest="end", help="última hora (padrão: último lote conhecido)")
        return sp

    g = with_range(sub.add_parser("gaps", help="lista horas sem carga concluída"))
    g.add_argument("--json", action="store_true")
    g.set_defaults(func=cmd_gaps)

    bf = with_range(sub.add_parser("backfill", help="processa somente as horas faltantes"))
    bf.add_argument("--dry-run", action="store_true")
    bf.set_defaults(func=cmd_backfill)
    return p


def main(argv: list[str] | None = None) -> int:
    _setup_logging()
    args = build_parser().parse_args(argv)
    if getattr(args, "beam_args", None) and args.beam_args[0] == "--":
        args.beam_args = args.beam_args[1:]
    result = args.func(args, load_settings())
    if result is not None:
        print(json.dumps(result, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
