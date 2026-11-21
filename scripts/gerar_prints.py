"""Gera o "print" de cada tabela do catálogo: descrição, schema, contagem e amostra real.

Dois passos, porque o warehouse vive no container e o navegador no host:

    # 1. dentro do container: HTML de cada tabela + docs/tabelas.md
    python scripts/gerar_prints.py html

    # 2. onde houver Playwright (pip install playwright && playwright install chromium)
    python scripts/gerar_prints.py png

Saída: docs/img/tabelas/<schema>.<tabela>.png
"""

from __future__ import annotations

import html
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

HTML_DIR = ROOT / "data" / "prints"
PNG_DIR = ROOT / "docs" / "img" / "tabelas"

LAYER_COLORS = {
    "bronze": "#a86b3c",
    "silver": "#7d8b99",
    "gold": "#b8901f",
    "diamond": "#2f8fb3",
    "etl": "#5c6470",
}

# Amostras escolhidas para mostrar o que cada tabela tem de interessante.
SAMPLES = {
    "gold.dim_actor": """
        SELECT actor_sk, actor_id, login, actor_kind, valid_from, valid_to, is_current, inserted_batch_id
        FROM gold.dim_actor
        WHERE actor_id IN (SELECT actor_id FROM gold.dim_actor GROUP BY 1 HAVING count(*) > 1 ORDER BY 1 LIMIT 4)
        ORDER BY actor_id, valid_from""",
    "gold.dim_repo": """
        SELECT repo_sk, repo_id, repo_name, language, license_key, has_metadata, valid_from, valid_to, is_current
        FROM gold.dim_repo
        WHERE repo_id IN (SELECT repo_id FROM gold.dim_repo WHERE repo_sk <> -1
                          GROUP BY 1 HAVING count(DISTINCT language) > 1 OR count(DISTINCT repo_name) > 1
                          ORDER BY 1 LIMIT 4)
        ORDER BY repo_id, valid_from""",
    "gold.dim_date": "SELECT * FROM gold.dim_date WHERE date_key BETWEEN 20240113 AND 20240119",
    "gold.dim_event_type": "SELECT * FROM gold.dim_event_type WHERE event_type_key > 0 ORDER BY 1",
    "gold.fact_event": "SELECT * FROM gold.fact_event ORDER BY created_at, event_id LIMIT 8",
    "gold.fact_push": "SELECT * FROM gold.fact_push ORDER BY commit_count DESC LIMIT 8",
    "gold.fact_pull_request": "SELECT * FROM gold.fact_pull_request WHERE action = 'closed' AND is_merged ORDER BY additions DESC LIMIT 8",
    "diamond.platform_hourly_kpi": "SELECT * FROM diamond.platform_hourly_kpi ORDER BY 1, 2",
    "diamond.repo_daily_scorecard": "SELECT * FROM diamond.repo_daily_scorecard ORDER BY date_key, rank_in_day LIMIT 10",
    "diamond.language_hourly_trend": """
        SELECT * FROM diamond.language_hourly_trend
        WHERE language NOT IN ('sem_metadado', 'nao_detectada')
        ORDER BY prs_opened DESC LIMIT 10""",
    "diamond.contributor_profile": """
        SELECT * EXCLUDE (refreshed_at) FROM diamond.contributor_profile
        WHERE actor_kind = 'humano' ORDER BY total_events DESC LIMIT 8""",
    "etl.batch": "SELECT * FROM etl.batch ORDER BY batch_id",
    "etl.procedure_run": """
        SELECT procedure, batch_id, status, duration_ms, metrics FROM etl.procedure_run
        WHERE status = 'success' ORDER BY run_id DESC LIMIT 10""",
    "etl.dq_result": """
        SELECT batch_id, layer, check_name, severity, passed, failed_rows FROM etl.dq_result
        QUALIFY row_number() OVER (PARTITION BY batch_id, layer, check_name ORDER BY result_id DESC) = 1
        ORDER BY batch_id DESC, layer, check_name LIMIT 13""",
    "bronze.gharchive_events": "SELECT * FROM bronze.gharchive_events LIMIT 6",
}

CSS = """
* { box-sizing: border-box; }
body { margin: 0; padding: 28px; background: #f4f5f7; font: 14px/1.45 "Segoe UI", system-ui, sans-serif; color: #1d2330; }
.card { width: max-content; min-width: 1360px; background: #fff; border-radius: 10px; box-shadow: 0 1px 3px rgba(0,0,0,.08); overflow: hidden; }
.head { padding: 20px 26px 16px; border-left: 8px solid var(--c); }
.badge { display: inline-block; padding: 2px 10px; border-radius: 999px; background: var(--c); color: #fff;
         font-size: 12px; font-weight: 600; letter-spacing: .04em; text-transform: uppercase; }
.engine { margin-left: 8px; color: #5c6470; font-size: 12px; }
h1 { margin: 8px 0 4px; font: 600 24px/1.2 "Cascadia Code", Consolas, monospace; }
.desc { color: #3b4352; max-width: 1100px; }
.meta { display: flex; gap: 28px; padding: 12px 26px; background: #fafbfc; border-top: 1px solid #eceef1;
        border-bottom: 1px solid #eceef1; color: #5c6470; }
.meta b { color: #1d2330; font-size: 18px; display: block; }
.body { display: grid; grid-template-columns: 390px auto; }
.schema { padding: 16px 20px; border-right: 1px solid #eceef1; }
.sample { padding: 16px 20px; overflow: hidden; }
h2 { margin: 0 0 10px; font-size: 12px; text-transform: uppercase; letter-spacing: .06em; color: #5c6470; }
table { border-collapse: collapse; width: 100%; }
th, td { text-align: left; padding: 5px 8px; border-bottom: 1px solid #eef0f2; vertical-align: top; }
th { font-weight: 600; color: #3b4352; background: #f7f8fa; white-space: nowrap; }
.schema td:first-child { font-family: "Cascadia Code", Consolas, monospace; white-space: nowrap; }
.schema td.type { color: #7b5ea7; font-family: Consolas, monospace; font-size: 12px; white-space: nowrap; }
.schema td.cdesc { color: #5c6470; font-size: 12px; }
.sample td { font-family: "Cascadia Code", Consolas, monospace; font-size: 12px; white-space: nowrap; max-width: 260px;
             overflow: hidden; text-overflow: ellipsis; }
.sample th { font-family: "Cascadia Code", Consolas, monospace; font-size: 12px; }
.null { color: #b0b5bd; font-style: italic; }
.true { color: #1f7a4d; } .false { color: #a33; }
"""


def _fmt(value) -> str:
    if value is None:
        return '<span class="null">null</span>'
    if isinstance(value, bool):
        return f'<span class="{str(value).lower()}">{str(value).lower()}</span>'
    if isinstance(value, float):
        # formato brasileiro: 2.170,193
        text = f"{value:,.4f}".rstrip("0").rstrip(".")
        return text.replace(",", "_").replace(".", ",").replace("_", ".")

    text = str(value)
    return html.escape(text if len(text) <= 60 else text[:57] + "...")


def build_html() -> None:
    from gharchive.catalog import CATALOG, LAYER_ORDER
    from gharchive.config import load_settings
    from gharchive.warehouse import connect

    settings = load_settings()
    con = connect(settings, read_only=True)
    HTML_DIR.mkdir(parents=True, exist_ok=True)
    md = [
        "# Tabelas",
        "",
        "Print de cada tabela com descrição, schema, volume e uma amostra real, gerado por",
        "`scripts/gerar_prints.py` a partir do warehouse carregado com as horas 15h, 16h e 17h UTC de 15/01/2024.",
        "",
    ]
    for layer in LAYER_ORDER:
        tables = [t for t in CATALOG if t.layer == layer]
        md += [f"## {layer.capitalize()}", ""]
        for t in tables:
            cols = con.execute(
                "SELECT column_name, data_type FROM duckdb_columns() "
                "WHERE schema_name || '.' || table_name = ? ORDER BY column_index",
                [t.name],
            ).fetchall()
            if not cols:
                print(f"pulando {t.name}: não existe no warehouse")
                continue
            rows = con.execute(f"SELECT count(*) FROM {t.name}").fetchone()[0]
            sample_sql = SAMPLES.get(t.name, f"SELECT * FROM {t.name} LIMIT 8")
            res = con.execute(sample_sql)
            names = [d[0] for d in res.description]
            data = res.fetchall()

            schema_rows = "".join(
                f"<tr><td>{html.escape(c)}</td><td class='type'>{html.escape(dt)}</td>"
                f"<td class='cdesc'>{html.escape(t.columns.get(c, ''))}</td></tr>"
                for c, dt in cols
            )
            head = "".join(f"<th>{html.escape(n)}</th>" for n in names)
            body = "".join("<tr>" + "".join(f"<td>{_fmt(v)}</td>" for v in r) + "</tr>" for r in data)
            rows_fmt = f"{rows:,}".replace(",", ".")
            page = (
                f'<!DOCTYPE html><html><head><meta charset="utf-8"><style>{CSS}</style></head>'
                f'<body><div class="card" style="--c:{LAYER_COLORS[layer]}">'
                f'<div class="head"><span class="badge">{layer}</span>'
                f'<span class="engine">{html.escape(t.engine)}</span>'
                f"<h1>{html.escape(t.name)}</h1><div class='desc'>{html.escape(t.description)}</div></div>"
                f"<div class='meta'><div><b>{rows_fmt}</b>linhas</div><div><b>{len(cols)}</b>colunas</div>"
                f"<div><b>{html.escape(t.grain)}</b>grão</div></div>"
                f"<div class='body'><div class='schema'><h2>Schema</h2><table>{schema_rows}</table></div>"
                f"<div class='sample'><h2>Amostra</h2><table><tr>{head}</tr>{body}</table></div></div>"
                f"</div></body></html>"
            )
            (HTML_DIR / f"{t.name}.html").write_text(page, encoding="utf-8")
            md += [
                f"### `{t.name}`",
                "",
                f"{t.description}",
                "",
                f"Engine: {t.engine}. Grão: {t.grain}. Linhas: {rows_fmt}.",
                "",
                f"![{t.name}](img/tabelas/{t.name}.png)",
                "",
            ]
            print(f"html {t.name}: {rows} linhas")
    con.close()
    (ROOT / "docs" / "tabelas.md").write_text("\n".join(md), encoding="utf-8")


def build_png() -> None:
    from playwright.sync_api import sync_playwright

    PNG_DIR.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 3400, "height": 1200}, device_scale_factor=1.25)
        for f in sorted(HTML_DIR.glob("*.html")):
            page.goto(f.as_uri())
            page.locator(".card").screenshot(path=str(PNG_DIR / f"{f.stem}.png"))
            print(f"png {f.stem}")
        browser.close()


if __name__ == "__main__":
    {"html": build_html, "png": build_png}[sys.argv[1] if len(sys.argv) > 1 else "html"]()
