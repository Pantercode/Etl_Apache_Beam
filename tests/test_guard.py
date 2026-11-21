import json

import pytest

from gharchive import guard


def test_aceita_primeira_carga_e_carga_igual_ou_maior():
    guard.check_not_shrinking("bronze", "p", 10, None)
    guard.check_not_shrinking("bronze", "p", 10, 10)
    guard.check_not_shrinking("bronze", "p", 11, 10)


def test_recusa_carga_menor_e_preserva_publicada(tmp_path):
    final = tmp_path / "lake" / "hour=15"
    final.mkdir(parents=True)
    (final / "part.parquet").write_text("publicado")
    (final / "_manifest.json").write_text(json.dumps({"accepted": 1000}))

    old = guard.previous_count(final / "_manifest.json", ("accepted",))
    with pytest.raises(guard.IncompleteBatchError):
        guard.check_not_shrinking("bronze", "hour=15", 400, old)
    assert (final / "part.parquet").read_text() == "publicado"


def test_allow_shrink_libera_reducao_intencional():
    guard.check_not_shrinking("bronze", "p", 1, 1000, allow_shrink=True)


def test_promote_troca_particao_sem_deixar_lixo_na_arvore_do_lake(tmp_path):
    final = tmp_path / "lake" / "hour=15"
    final.mkdir(parents=True)
    (final / "old.parquet").write_text("v1")
    staging = guard.staging_dir(tmp_path, "bronze", "hour=15")
    (staging / "new.parquet").write_text("v2")

    guard.promote(staging, final)

    assert [p.name for p in final.iterdir()] == ["new.parquet"]
    assert [p.name for p in (tmp_path / "lake").iterdir()] == ["hour=15"]
