import json

import pytest

from gharchive.bronze.parsing import Rejected, parse_line
from gharchive.config import Batch

VALID = {
    "id": "123",
    "type": "PushEvent",
    "created_at": "2024-01-15T15:00:00Z",
    "actor": {"id": 1, "login": "a"},
    "repo": {"id": 2, "name": "a/b"},
    "payload": {"size": 1},
}


def test_linha_valida_preserva_blocos_como_json():
    row = parse_line(json.dumps(VALID), "2024011515", "f.json.gz", "now")
    assert row["event_id"] == "123"
    assert json.loads(row["actor_json"]) == {"id": 1, "login": "a"}
    assert row["org_json"] is None
    assert len(row["_record_hash"]) == 64


@pytest.mark.parametrize(
    "line, reason",
    [
        ("", "linha_vazia"),
        ("{quebrado", "json_invalido"),
        ("[1, 2]", "raiz_nao_e_objeto"),
        (json.dumps({**VALID, "actor": None}), "campos_obrigatorios_ausentes"),
        (json.dumps({**VALID, "id": "abc"}), "id_nao_numerico"),
    ],
)
def test_linhas_invalidas_vao_para_dead_letter_com_motivo(line, reason):
    with pytest.raises(Rejected) as exc:
        parse_line(line, "b", "f", "now")
    assert exc.value.reason.startswith(reason)


def test_batch_usa_hora_sem_zero_a_esquerda_como_o_gharchive():
    b = Batch.from_label("2024-01-15-05")
    assert b.label == "2024-01-15-5"
    assert b.batch_id == "2024011505"
    assert b.partition == "dt=2024-01-15/hour=05"


def test_batch_rejeita_rotulo_invalido():
    with pytest.raises(ValueError):
        Batch.from_label("2024-01-15")
