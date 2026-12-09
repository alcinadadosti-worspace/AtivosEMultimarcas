"""
Card do Slack do Berçário Franquia: só Clientes Ativos e RPA, total primeiro e
depois cada unidade (Palmeira 13706 / Penedo 13707) contra a própria meta.

Nenhum teste toca a API do Slack — só monta blocos em memória.
"""
import sys
from datetime import date
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).parent.parent))

from app.api.routes import _metricas_por_unidade
from app.services.calendario_ciclos import posicao_ciclo
from app.services.slack_service import build_blocks, build_blocks_diario

UNIDADES = [
    {"nome": "Palmeira", "gerencia": "13706", "clientes_ativos": 5, "receita": 2800.0,
     "rpa": 560.0, "meta_ativo": 28, "meta_rpa": 350.0},
    {"nome": "Penedo", "gerencia": "13707", "clientes_ativos": 45, "receita": 27045.0,
     "rpa": 601.0, "meta_ativo": 110, "meta_rpa": 250.0},
]

DADOS = {
    "receita": 29845.0, "meta_receita": 37300.0,
    "clientes_ativos": 50, "meta_ativo": 138,
    "rpa": 596.9, "meta_rpa": 270.29,
    "multimarca": 40.0, "meta_multimarca": None,
    "cabelos": 10.0, "meta_cabelos": 36.0,
    "make": 12.0, "meta_make": 36.0,
    "unidades": UNIDADES,
}


def _texto(blocks: list) -> str:
    partes = []
    for b in blocks:
        if "text" in b and isinstance(b["text"], dict):
            partes.append(b["text"]["text"])
        for f in b.get("fields", []):
            partes.append(f["text"])
        for e in b.get("elements", []):
            partes.append(e.get("text", ""))
    return "\n".join(partes)


def test_card_ciclo_bercario_so_ativos_e_rpa_com_unidades():
    txt = _texto(build_blocks("GESSYCA", "BERÇÁRIO FRANQUIA", DADOS))
    assert "Clientes Ativos" in txt and "RPA" in txt
    for fora in ("Receita", "Multimarca", "IAF Cabelo", "IAF Make"):
        assert fora not in txt, fora
    assert "Total (Palmeira + Penedo)" in txt
    assert "*Palmeira (13706)*" in txt and "*Penedo (13707)*" in txt
    assert "meta 28" in txt and "meta 110" in txt
    # atingimento por unidade e peso de cada uma no total
    assert "*18%*" in txt and "*41%*" in txt
    assert "tem 5 dos 50 ativos do total (*10%*)" in txt
    assert "responde por 80% (110 de 138)" in txt
    assert "28 + 110 = 138" in txt


def test_status_do_bercario_ignora_metas_fora_do_card():
    # ativos e RPA batidos; receita/cabelo/make abaixo não podem puxar o status
    dados = {**DADOS, "clientes_ativos": 140, "rpa": 300.0, "receita": 1.0, "cabelos": 0.0, "make": 0.0}
    txt = _texto(build_blocks("GESSYCA", "BERÇÁRIO FRANQUIA", dados))
    assert "meta batida" in txt


def test_prefixo_de_teste_tambem_restringe():
    txt = _texto(build_blocks("GESSYCA", "[TESTE] BERÇÁRIO FRANQUIA", DADOS))
    assert "Receita" not in txt and "Por unidade" in txt


def test_outros_setores_nao_mudam():
    dados = {k: v for k, v in DADOS.items() if k != "unidades"}
    txt = _texto(build_blocks("EDNA", "PRATA 1/ Palmeira /", dados))
    assert "Receita" in txt and "IAF Make" in txt and "Por unidade" not in txt


def test_card_diario_bercario_sem_receita_com_rpa_e_unidades():
    pos = posicao_ciclo("17/2026", date(2026, 12, 9))
    dados = {**DADOS, "planilha": {"tem_data": True, "data_min": "2026-11-30", "data_max": "2026-12-09"},
             "hoje": {"data": "2026-12-09", "receita": 500.0, "clientes_ativos": 2}}
    txt = _texto(build_blocks_diario("GESSYCA", "BERÇÁRIO FRANQUIA", dados, pos))
    assert "Receita" not in txt
    assert "*RPA:*" in txt and "Por unidade" in txt and "Total (Palmeira + Penedo)" in txt


def test_metricas_por_unidade_separa_pela_gerencia():
    df = pl.DataFrame({
        "Setor": ["BERÇÁRIO FRANQUIA"] * 3 + ["OURO Palmeira"],
        "Gerencia": ["13706 - ACQUA X", "13707 - ACQUA Y", "13707 - ACQUA Y", "13706 - ACQUA X"],
        "ClienteID": ["a", "b", "c", "d"],
        "ValorTotal": [300.0, 200.0, 400.0, 999.0],
        "IsMultimarcas": [False, True, False, False],
    })
    metas = [
        {"setor": "BERÇÁRIO PALMEIRA 13706", "ativo": 28, "rpa": 350.0},
        {"setor": "BERÇÁRIO PENEDO 13707", "ativo": 110, "rpa": 250.0},
    ]
    un = _metricas_por_unidade(df, "BERÇÁRIO FRANQUIA", metas)
    assert [(u["nome"], u["clientes_ativos"], u["rpa"], u["meta_ativo"]) for u in un] == [
        ("Palmeira", 1, 300.0, 28),
        ("Penedo", 2, 300.0, 110),
    ]
    assert _metricas_por_unidade(df, "OURO Palmeira", metas) is None
