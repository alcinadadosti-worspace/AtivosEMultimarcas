"""
Leitura da planilha de vendas (ConsultaRankingVendas) — CSV e Excel.

Regressão do ciclo 16/2026: o exportador trouxe uma quebra de linha DENTRO do
NomeProduto ("SIÀGE CONDICIONADOR GLOW EXPERT 200ml\\n|Venda|..."). O CSV era
lido linha a linha, cada registro desses virava duas linhas sem Tipo e 332
vendas sumiam das contas. Também cobre o Bronze 5 renomeado no meio do ciclo.
"""
import io
import sqlite3
import sys
from pathlib import Path

import polars as pl
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from app.services.metas import encontrar_meta_setor, ler_planilha_metas
from app.services.venda import (
    _contar_campos,
    processar_planilha_vendas,
    reparar_quebras_de_linha_csv,
)

HEADER = (
    "Gerencia|Setor|CodigoRevendedora|NomeRevendedora|QuantidadePontos|CicloCaptacao|"
    "CicloFaturamento|CodigoProduto|NomeProduto|Tipo|DataCaptacao|QuantidadeItens|"
    "Faturamento|ValorPraticado|ValorVenda|Meio Captacao|Tipo Entrega"
)
GER = "13707 - ACQUA DISTRIBUIDORA DE PERFUMES & COSMETICOS LTDA"


def _linha(cod_rev, sku, nome, tipo="Venda", valor="31,12", setor="BRONZE 2 / PENEDO /", qtd="1"):
    return (
        f"{GER}|{setor}|{cod_rev}|REV {cod_rev}|3112|16/2026|16/2026|{sku}|{nome}|{tipo}|"
        f"18/11/2026 00:00:00|{qtd}|{valor}|{valor}|{valor}|VD+|Retirar na central de serviços"
    )


@pytest.fixture
def conn():
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE produtos (sku TEXT, sku_normalizado TEXT, nome TEXT, marca TEXT)")
    c.execute("CREATE TABLE iaf_cabelos (sku TEXT, sku_normalizado TEXT, descricao TEXT, marca TEXT)")
    c.execute("CREATE TABLE iaf_make (sku TEXT, sku_normalizado TEXT, descricao TEXT, marca TEXT)")
    c.executemany(
        "INSERT INTO produtos VALUES (?, ?, ?, ?)",
        [("47176", "47176", "SIAGE COND GLOW", "Eudora"),
         ("50732", "50732", "UOMINI", "oBoticário"),
         ("52583", "52583", "NIINA BALM", "Eudora")],
    )
    return c


def _vendas(conn, conteudo: bytes, nome="ConsultaRankingVendas.csv"):
    return processar_planilha_vendas(conteudo, nome, conn)


# ---------------------------------------------------------------------------
# Reparo das linhas partidas (função pura)
# ---------------------------------------------------------------------------

class TestRepararQuebras:
    def test_arquivo_bem_formado_sai_igual(self):
        texto = "\r\n".join([HEADER, _linha(1, "50732", "UOMINI"), _linha(2, "52583", "NIINA")])
        reparado, reparos = reparar_quebras_de_linha_csv(texto, "|")
        assert reparos == 0
        assert reparado.split("\n") == texto.split("\r\n")

    def test_lf_solto_em_arquivo_crlf(self):
        quebrada = _linha(1, "47176", "SIÀGE CONDICIONADOR GLOW EXPERT 200ml\n")
        texto = "\r\n".join([HEADER, quebrada, _linha(2, "50732", "UOMINI")]) + "\r\n"
        reparado, reparos = reparar_quebras_de_linha_csv(texto, "|")
        registros = [r for r in reparado.split("\n")[1:] if r]
        assert reparos == 1
        assert len(registros) == 2
        assert all(_contar_campos(r, "|") == 17 for r in registros)

    def test_quebra_em_arquivo_so_lf(self):
        # Sem CRLF para diferenciar: a remontagem é pela contagem de campos
        quebrada = _linha(1, "47176", "SIÀGE\nCONDICIONADOR")
        texto = "\n".join([HEADER, quebrada, _linha(2, "50732", "UOMINI")])
        reparado, reparos = reparar_quebras_de_linha_csv(texto, "|")
        assert reparos == 1
        assert len(reparado.split("\n")) == 3

    def test_duas_quebras_no_mesmo_registro(self):
        quebrada = _linha(1, "47176", "SIÀGE\nCOND\nGLOW")
        texto = "\r\n".join([HEADER, quebrada, _linha(2, "50732", "UOMINI")])
        reparado, reparos = reparar_quebras_de_linha_csv(texto, "|")
        assert reparos == 2
        assert len(reparado.split("\n")) == 3

    def test_separador_entre_aspas_nao_conta(self):
        nome = '"COMBO SIAGE ACELERA O CRESCIMENTO | SHAMPOO + CONDICIONADOR"'
        assert _contar_campos(_linha(1, "56785", nome), "|") == 17
        texto = "\r\n".join([HEADER, _linha(1, "56785", nome), _linha(2, "50732", "UOMINI")])
        _, reparos = reparar_quebras_de_linha_csv(texto, "|")
        assert reparos == 0

    def test_linha_curta_legitima_nao_engole_a_proxima(self):
        curta = f"{GER}|SETOR X|99"  # 3 campos: juntar com uma linha cheia passaria de 17
        texto = "\n".join([HEADER, curta, _linha(2, "50732", "UOMINI")])
        reparado, reparos = reparar_quebras_de_linha_csv(texto, "|")
        assert reparos == 0
        assert len(reparado.split("\n")) == 3


# ---------------------------------------------------------------------------
# Pipeline completo — CSV
# ---------------------------------------------------------------------------

class TestCsvComQuebra:
    def test_nenhuma_venda_some(self, conn):
        linhas = [
            HEADER,
            _linha(1, "47176", "SIÀGE CONDICIONADOR GLOW EXPERT 200ml\n", valor="31,12"),
            _linha(1, "50732", "UOMINI DES COL SPIRIT 100ml", valor="207,80", qtd="2"),
            _linha(2, "52583", "NIINA SECRETS HIDRA BALM VINHO 3,2g\n", valor="9,69"),
            _linha(3, "50732", "UOMINI", tipo="Brinde", valor="0,00"),
        ]
        res = _vendas(conn, ("\r\n".join(linhas) + "\r\n").encode("utf-8-sig"))
        df = res["df"]
        assert len(df) == 4
        assert df["Tipo"].null_count() == 0
        assert res["estatisticas"]["total_vendas"] == 3
        assert res["df_vendas"]["ValorPraticado"].cast(pl.Float64).sum() == pytest.approx(248.61)
        assert not any("\n" in n for n in df["NomeProduto"].to_list())
        assert df["NomeProduto"][0] == "SIÀGE CONDICIONADOR GLOW EXPERT 200ml"
        assert df["CicloFaturamento"].unique().to_list() == ["16/2026"]
        assert any("quebra(s) de linha" in a for a in res["avisos"])

    def test_arquivo_sem_quebra_sem_aviso_de_reparo(self, conn):
        linhas = [HEADER, _linha(1, "50732", "UOMINI"), _linha(2, "52583", "NIINA")]
        res = _vendas(conn, "\r\n".join(linhas).encode("utf-8"))
        assert res["estatisticas"]["total_vendas"] == 2
        assert not any("quebra" in a or "sem Tipo" in a for a in res["avisos"])

    def test_aviso_quando_sobra_linha_sem_tipo(self, conn):
        # Registro irrecuperável (Tipo vazio de verdade) → avisa em vez de sumir calado
        linhas = [HEADER, _linha(1, "50732", "UOMINI"), _linha(2, "52583", "NIINA", tipo="")]
        res = _vendas(conn, "\r\n".join(linhas).encode("utf-8"))
        assert any("ALERTA: 1 linha(s) sem Tipo" in a for a in res["avisos"])


# ---------------------------------------------------------------------------
# Pipeline completo — Excel
# ---------------------------------------------------------------------------

def _xlsx(linhas) -> bytes:
    from openpyxl import Workbook
    wb = Workbook()
    ws = wb.active
    for linha in linhas:
        ws.append(linha.split("|"))
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


class TestExcelComQuebra:
    def test_quebra_dentro_da_celula_nao_tira_venda(self, conn):
        linhas = [
            HEADER,
            _linha(1, "47176", "SIÀGE CONDICIONADOR GLOW EXPERT 200ml\n"),
            _linha(2, "52583", "NIINA SECRETS\nHIDRA BALM", tipo="Venda\n"),
            _linha(3, "50732", "UOMINI", tipo=" Venda "),
        ]
        res = _vendas(conn, _xlsx(linhas), nome="ConsultaRankingVendas.xlsx")
        df = res["df"]
        assert res["estatisticas"]["total_vendas"] == 3
        assert df["NomeProduto"].to_list()[:2] == [
            "SIÀGE CONDICIONADOR GLOW EXPERT 200ml", "NIINA SECRETS HIDRA BALM",
        ]
        assert set(df["Tipo"].to_list()) == {"Venda"}


# ---------------------------------------------------------------------------
# Bronze 5: Teotônio → Junqueiro (renomeado no início do ciclo 16/2026)
# ---------------------------------------------------------------------------

class TestBronze5Renomeado:
    def test_nome_antigo_e_novo_viram_um_setor(self, conn):
        linhas = [
            HEADER,
            _linha(1, "50732", "UOMINI", setor="BRONZE 5 / CORURIPE / TEOTÔNIO /"),
            _linha(2, "50732", "UOMINI", setor="BRONZE 5 / CORURIPE / JUNQUEIRO /"),
            _linha(3, "50732", "UOMINI", setor=" BRONZE 5 / CORURIPE /  TEOTÔNIO / "),
        ]
        res = _vendas(conn, "\r\n".join(linhas).encode("utf-8"))
        assert res["df_vendas"]["Setor"].unique().to_list() == ["BRONZE 5 / CORURIPE / JUNQUEIRO /"]

    def test_meta_do_rodrigo_casa_com_o_nome_novo(self):
        meta = encontrar_meta_setor("BRONZE 5 / CORURIPE / JUNQUEIRO /", ler_planilha_metas())
        assert meta is not None
        assert meta["supervisora"] == "RODRIGO"

    def test_bronze_3_com_teotonio_nao_e_afetado(self, conn):
        setor = "BRONZE 3 / PIAÇABUÇU / P.REAL / S.BRÁS / TEOTÔNIO /"
        linhas = [HEADER, _linha(1, "50732", "UOMINI", setor=setor)]
        res = _vendas(conn, "\r\n".join(linhas).encode("utf-8"))
        assert res["df_vendas"]["Setor"].to_list() == [setor]
