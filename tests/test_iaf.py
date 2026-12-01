"""
Tests for the IAF heuristics (combos de cabelo / maquiagem).
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from app.services.iaf import is_hair_combo, is_makeup_product


class TestComboCabeloMatch:
    """Combos/sachês da linha Match contam como IAF Cabelos mesmo sem SH/COND no nome."""

    @pytest.mark.parametrize("nome", [
        "CJ SCH MATCH SCIENCE RECONS 3x7ml VDA",
        "COMBO MATCH SCIENCE CRESCIMENTO",
        "CJ SCH MATCH NUTR REGENERADORA 3x7ml",
        "CJ SCH MATCH HID ANTIF SH/COND VDA 2x7ml",
    ])
    def test_combo_match_e_cabelo(self, nome):
        assert is_hair_combo(nome)
        assert not is_makeup_product(nome)

    def test_match_avulso_nao_e_combo(self):
        # Item avulso só conta pela lista oficial — a regra vale apenas para combos
        assert not is_hair_combo("MATCH SERUM POS QUIMICA 50ml")

    def test_batom_perfect_match_continua_make(self):
        # Maquiagem é testada antes da regra de cabelo em cruzar_vendas_com_iaf
        nome = "COMBO NIINA SECRETS BATOM LIQUIDO SKINNY MATTE + BATOM DUO PERFECT MATCH AVELA"
        assert is_makeup_product(nome)


class TestMakeSemAcento:
    """Reconhecimento de make ignora acento (ciclo 16/2026: máscara de cílios e
    base em pó sem cadastro escapavam do IAF Make)."""

    @pytest.mark.parametrize("nome", [
        "MAKE B. MÁSCARA DE CÍLIOS SCANDAL FULL, 10 g",
        "MAKE B. MÁSCARA DE CÍLIOS SCANDAL LASHES ED. LTDA, 10 g",
        "SOUL MÁSCARA DE CÍLIOS TURBO 10g",
        "INTENSE MÁSCARA PARA CÍLIOS 4 POWER, 11 g",
        "BASE EM PÓ 2 EM 1 POW!DER 245, 10 g",
        "BASE EM PÓ COR 04Q",
        "COMBO EUDORA MAKE 04",
        "EUDORA MAKE LÁPIS PARA SOBRANCELHAS TURBO ESCURO 1,1g",
        "MAKE B. LÁPIS RETRÁTIL À PROVA DÁGUA PRETO, 0,35 g",
        "MASCARA CILIOS SEM ACENTO",
    ])
    def test_e_make(self, nome):
        assert is_makeup_product(nome)

    @pytest.mark.parametrize("nome", [
        # Acessórios não contam (antes "PINCEÍS"/"CÍLIOS" driblavam a regra)
        "NIINA SECRETS KIT DE MINI PINCEÍS POCKET SECRET",
        "QDB CURVADOR CILIOS ACO CARBONO/SILICONE",
        "EUDORA CURVADOR DE CÍLIOS TURBO",
        "Boti Apontador",
        # Cabelo / perfumaria continuam fora
        "SIÀGE MÁSCARA CAPILAR GLOW EXPERT 250g",
        "ÓLEO NUTRITIVO SIÀGE ULTRA BOND RESET LIGHT OIL 60ml",
        "MAKE B. DESODORANTE COLÔNIA 100ml",
    ])
    def test_nao_e_make(self, nome):
        assert not is_makeup_product(nome)


class TestListaOficialCabelos:
    def test_oleo_siage_ultra_bond_reset_na_lista(self):
        import polars as pl
        lista = pl.read_excel(
            Path(__file__).parent.parent / "data" / "cabelos_iaf.xlsx", infer_schema_length=0
        )
        linha = lista.filter(pl.col("Codigo") == "96617")
        assert linha.height == 1
        assert linha["Marca"][0] == "Eudora"
