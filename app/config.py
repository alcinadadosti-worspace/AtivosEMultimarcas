"""
Configuration constants for Multimarks Analytics.
"""
import os
from pathlib import Path

# =============================================================================
# PATHS
# =============================================================================
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"

# Persistent directory — survives deploys via Render Disk.
# Mount the Render Disk at /opt/render/project/src/persistent (not inside data/
# to avoid hiding git-tracked static files like estoqueplanilha.xlsx).
PERSISTENT_DIR = Path(os.getenv("PERSISTENT_DIR", str(BASE_DIR / "persistent")))
PERSISTENT_DIR.mkdir(parents=True, exist_ok=True)

DATABASE_PATH = os.getenv("DATABASE_PATH", str(PERSISTENT_DIR / "produtos.db"))

# =============================================================================
# SALES SPREADSHEET COLUMNS
# =============================================================================
VENDAS_COL_SETOR = "Setor"
VENDAS_COL_NOME_REVENDEDORA = "NomeRevendedora"
VENDAS_COL_CODIGO_REVENDEDORA = "CodigoRevendedora"
VENDAS_COL_CICLO = "CicloFaturamento"
VENDAS_COL_CODIGO_PRODUTO = "CodigoProduto"
VENDAS_COL_NOME_PRODUTO = "NomeProduto"
VENDAS_COL_TIPO = "Tipo"
VENDAS_COL_QTD_ITENS = "QuantidadeItens"
VENDAS_COL_VALOR = "ValorPraticado"

VENDAS_REQUIRED_COLUMNS = [
    VENDAS_COL_SETOR,
    VENDAS_COL_NOME_REVENDEDORA,
    VENDAS_COL_CODIGO_REVENDEDORA,
    VENDAS_COL_CICLO,
    VENDAS_COL_CODIGO_PRODUTO,
    VENDAS_COL_NOME_PRODUTO,
    VENDAS_COL_TIPO,
    VENDAS_COL_QTD_ITENS,
    VENDAS_COL_VALOR,
]

# Optional columns
VENDAS_COL_MEIO_CAPTACAO = "MeioCaptacao"
VENDAS_COL_GERENCIA = "Gerencia"
VENDAS_COL_DATA = "DataCaptacao"          # xlsx: '2026-08-25T00:00:00.000' · CSV: '25/08/2026 00:00:00'
VENDAS_COL_DATA_ISO = "DataCaptacao_ISO"  # derivada no upload: 'AAAA-MM-DD' (recorte "hoje" da meta diária)

VENDAS_OPTIONAL_COLUMNS = [VENDAS_COL_MEIO_CAPTACAO, VENDAS_COL_GERENCIA, VENDAS_COL_DATA]

# Special values
TIPO_VENDA = "Venda"

# =============================================================================
# SETORES CANÔNICOS
# =============================================================================
# Setores que a planilha traz separados mas que a gerência acompanha como um só.
# Aplicado na normalização do Setor (venda.py), então vale para toda a análise
# derivada da planilha de vendas: metas, dashboard, ranking, IAF e filtros.
# Chave = nome exato como vem da planilha (após strip/colapso de espaços).
SETORES_CANONICOS = {
    "BERÇÁRIO PALMEIRA 13706": "BERÇÁRIO FRANQUIA",
    "BERÇÁRIO PENEDO 13707": "BERÇÁRIO FRANQUIA",
    # Bronze 5 (Rodrigo) foi renomeado no sistema no início do ciclo 16/2026
    # (~03/11): Teotônio → Junqueiro. Planilhas antigas e as poucas vendas
    # ainda com o nome velho entram no setor com o nome novo (o da meta).
    "BRONZE 5 / CORURIPE / TEOTÔNIO /": "BRONZE 5 / CORURIPE / JUNQUEIRO /",
}

# Setores com destaque visual na aba de metas (nome já canônico, maiúsculas).
SETORES_DESTAQUE = ["BERÇÁRIO FRANQUIA"]

# Setores unificados (SETORES_CANONICOS) que têm meta própria por unidade.
# O card do Slack traz o total e, na mesma mensagem, cada unidade contra a sua
# meta. "gerencia" = código no início da coluna Gerencia da planilha de vendas
# (ex.: "13706 - ACQUA ..."); "setor_meta" = linha da unidade no metas.xlsx.
UNIDADES_POR_SETOR = {
    "BERÇÁRIO FRANQUIA": [
        {"nome": "Palmeira", "gerencia": "13706", "setor_meta": "BERÇÁRIO PALMEIRA 13706"},
        {"nome": "Penedo",   "gerencia": "13707", "setor_meta": "BERÇÁRIO PENEDO 13707"},
    ],
}

# Setores cujo card do Slack (ciclo e diário) traz SÓ Clientes Ativos e RPA —
# pedido da gerência para o Berçário em 09/12/2026. Os demais indicadores
# continuam na tela; só não vão para a mensagem.
SLACK_SO_ATIVOS_RPA = {"BERÇÁRIO FRANQUIA"}

# =============================================================================
# SLACK
# =============================================================================
SLACK_BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN", "")

# Maps supervisora name (uppercase) → Slack user ID.
# Set via SLACK_USER_MAP env var as JSON, e.g.:
#   {"KARINE": "U0895CZ8HU7", "LAÍS": "U0123456789"}
# Falls back to SLACK_DEFAULT_USER_ID for any unmapped supervisora.
import json as _json
SLACK_DEFAULT_USER_ID = os.getenv("SLACK_DEFAULT_USER_ID", "U0895CZ8HU7")

# Mapa-padrão embutido para supervisoras que devem funcionar mesmo sem a env
# var (ex.: ambiente local). O SLACK_USER_MAP do ambiente (Render) é mesclado
# POR CIMA e sobrescreve estas entradas.
_DEFAULT_SLACK_USER_MAP = {
    "GESSICA": "U09G04R3CNP",    # ex-VIPs Penedo (até o ciclo 17)
    "EMANOELLE VIEIRA": "U08NTGXEK26",  # VIPs Penedo / Supervisora de Relacionamento Penedo (desde 09/12/2026)
    "GESSYCA": "U08JJH9BWP5",    # Berçário Franquia — NÃO é a GESSICA acima
    "ANALUIZA": "U08ERHMN6F9",   # Platina / Penedo (ciclo 10); cobre Prata 1 / Palmeira nas férias da Edna (09/12/2026)
    "RODRIGO": "U0922F5KB7U",    # Bronze 5 / Coruripe / Junqueiro (ex-Teotônio, ciclo 14)
    "MARILIA": "U0AKMRS669L",    # Prata 2 / Major... 13706 (desde 09/12/2026; antes Bronze 2)
    "VALESCA": "U087M7GCNMC",    # Bronze 2 / Todas as Cidades 13706 (desde 09/12/2026)
}

_raw_map = os.getenv("SLACK_USER_MAP", "{}")
try:
    _env_map = {k.upper(): v for k, v in _json.loads(_raw_map).items()}
except Exception:
    _env_map = {}

SLACK_USER_MAP: dict = {
    **{k.upper(): v for k, v in _DEFAULT_SLACK_USER_MAP.items()},
    **_env_map,
}

# =============================================================================
# SKU MATCHING CONSTANTS
# =============================================================================
MOTIVO_MATCH_EXATO = "MATCH_EXATO"
MOTIVO_MATCH_COM_ZERO = "MATCH_COM_ZERO"
MOTIVO_MATCH_SEM_ZERO = "MATCH_SEM_ZERO"
MOTIVO_NAO_ENCONTRADO = "NAO_ENCONTRADO"

# =============================================================================
# BRAND NORMALIZATION
# =============================================================================
MARCA_ALIASES = {
    # O Boticario (various spellings)
    "OBOTICÁRIO": "oBoticário",
    "OBOTICARIO": "oBoticário",
    "O BOTICÁRIO": "oBoticário",
    "O BOTICARIO": "oBoticário",
    "BOTICÁRIO": "oBoticário",
    "BOTICARIO": "oBoticário",
    "BOT": "oBoticário",

    # Eudora
    "EUD": "Eudora",
    "EUDORA": "Eudora",

    # Quem Disse Berenice
    "QDB": "Quem Disse Berenice",
    "QUEM DISSE BERENICE": "Quem Disse Berenice",
    "QUEM DISSE, BERENICE?": "Quem Disse Berenice",

    # O.U.I
    "OUI": "O.U.I",
    "O.U.I": "O.U.I",
    "O.U.I.": "O.U.I",

    # AuAmigos
    "AUMIGOS": "AuAmigos",
    "AU MIGOS": "AuAmigos",
    "AU AMIGOS": "AuAmigos",
}

MARCAS_GRUPO = ["oBoticário", "Eudora", "Quem Disse Berenice", "O.U.I", "AuAmigos"]

MARCA_DESCONHECIDA = "DESCONHECIDA"

# =============================================================================
# GEOGRAPHIC / CLIENTS SPREADSHEET COLUMNS
# =============================================================================
GEO_COL_NOME = "Nome"
GEO_COL_CPF = "CPF/CNPJ"
GEO_COL_SITUACAO = "Situacao"
GEO_COL_CICLOS_INATIVIDADE = "CiclosInatividade"
GEO_COL_PAPEL = "Papel"
GEO_COL_COD_ESTRUTURA = "CodigoEstruturaComercial"
GEO_COL_ESTRUTURA = "EstruturaComercial"
GEO_COL_COD_ESTRUTURA_PAI = "CodigoEstruturaComercialPai"
GEO_COL_TELEFONE = "TelCelular"
GEO_COL_RUA_RESID = "RuaResidencial"
GEO_COL_CEP_RESID = "CEPResidencial"
GEO_COL_BAIRRO_RESID = "BairroResidencial"
GEO_COL_CIDADE_RESID = "CidadeResidencial"
GEO_COL_RUA_ENTREGA = "RuaEntrega"
GEO_COL_BAIRRO_ENTREGA = "BairroEntrega"
GEO_COL_CIDADE_ENTREGA = "CidadeEntrega"
GEO_COL_ESTADO_ENTREGA = "EstadoEntrega"

GEO_REQUIRED_COLUMNS = [
    GEO_COL_NOME,
    GEO_COL_SITUACAO,
    GEO_COL_BAIRRO_RESID,
    GEO_COL_CIDADE_RESID,
]

GEO_UNIDADE_MATRIZ = "1048"   # Unidade Matriz Penedo
GEO_UNIDADE_FILIAL = "1515"   # Filial Palmeira dos Índios

# Persistent geo data (survives server restarts via Render Disk)
GEO_PARQUET_PATH = str(PERSISTENT_DIR / "clientes_geo.parquet")
GEO_STATS_PATH   = str(PERSISTENT_DIR / "clientes_geo_stats.json")

# =============================================================================
# ORDERS SPREADSHEET COLUMNS (ConsultaPedidos — "Mapa de Pedidos")
# =============================================================================
# Importada on-demand na sessão; NÃO é persistida no disco do Render.
PED_COL_PESSOA = "Pessoa"                         # id do revendedor
PED_COL_NOME = "NomePessoa"                        # nome do revendedor
PED_COL_PAPEL = "Papel"                            # segmentação (Bronze/Prata/Ouro/...)
PED_COL_QTDE_MATERIAIS = "QtdeMateriais"           # itens vendidos
PED_COL_VALOR = "ValorPraticado"                   # valor praticado do pedido
PED_COL_TIPO_ENTREGA = "Tipo de Entrega"           # Retirar na central / No endereço de entrega
PED_COL_CICLO = "Ciclo Marketing"                  # "10/2026" -> ciclo 10
PED_COL_ESTRUTURA_PAI = "EstruturaPai"             # 13707=Penedo / 13706=Palmeira
PED_COL_COD_ESTRUTURA = "Cód Estrutura"            # setor que atendeu
PED_COL_ESTRUTURA = "Estrutura"                    # nome do setor
PED_COL_TELEFONE = "Telefone"
# Cadastro (onde o revendedor é cadastrado)
PED_COL_LOGRADOURO = "Logradouro"
PED_COL_BAIRRO = "Bairro"
PED_COL_CIDADE = "Cidade"
# Entrega / retirada
PED_COL_LOGRADOURO_ENTREGA = "LogradouroEntrega"
PED_COL_BAIRRO_ENTREGA = "BairroEntregaRetirada"
PED_COL_CIDADE_ENTREGA = "CidadeEntregaRetirada"

PED_TIPO_RETIRADA = "Retirar na central de serviços"   # veio à unidade
PED_TIPO_ENTREGA_CASA = "No endereço de entrega"       # recebeu em casa

PED_REQUIRED_COLUMNS = [
    PED_COL_PESSOA,
    PED_COL_PAPEL,
    PED_COL_QTDE_MATERIAIS,
    PED_COL_VALOR,
    PED_COL_TIPO_ENTREGA,
    PED_COL_CIDADE_ENTREGA,
]

# EstruturaPai prefixo -> unidade gerenciadora
PED_UNIDADES = {
    "13707": "Penedo",
    "13706": "Palmeira dos Índios",
}

# =============================================================================
# RESELLER BASE (ConsultaRevendedores) — base permanente de cadastro
# =============================================================================
# 2 abas: 13707 (Penedo) e 13706 (Palmeira). Persistida no disco do Render.
REV_SHEETS = {"13707": "Penedo", "13706": "Palmeira dos Índios"}
REV_COL_CODIGO = "CodigoRevendedor"          # chave de cruzamento (~ Pessoa nos pedidos)
REV_COL_NOME = "Nome"
REV_COL_SITUACAO = "Situacao"                # Ativo / Inativo
REV_COL_CICLOS_INATIVIDADE = "CiclosInatividade"
REV_COL_PAPEL = "Papel"
REV_COL_COD_SETOR = "CodigoEstruturaComercial"
REV_COL_SETOR = "EstruturaComercial"
REV_COL_CICLO_PRIMEIRO = "CicloPrimeiroPedido"
REV_COL_CICLO_REATIVACAO = "CicloReativacao"
REV_COL_CICLO_CESSAMENTO = "CicloCessamento"
REV_COL_MOTIVO_CESSAMENTO = "MotivoCessamento"
REV_COL_TELEFONE = "TelCelular"
REV_COL_CIDADE = "CidadeResidencial"
REV_COL_BAIRRO = "BairroResidencial"        # drill-down do "Onde investir"

REV_REQUIRED_COLUMNS = [REV_COL_CODIGO, REV_COL_SITUACAO]

# Persistente (sobrevive a restart/deploy via Render Disk)
REV_PARQUET_PATH = str(PERSISTENT_DIR / "revendedores_base.parquet")
REV_STATS_PATH   = str(PERSISTENT_DIR / "revendedores_base_stats.json")

# =============================================================================
# MERCADO (Tabela - Cobertura por cidades) — população e meta de cobertura
# =============================================================================
# A planilha entra com a POPULAÇÃO de cada cidade (estática) + Tier/RPA de
# referência. O numerador da cobertura vem VIVO da base de revendedores:
# re-subir a ConsultaRevendedores atualiza cobertura/faltantes sozinho.
MERCADO_COL_CIDADE = "Cidade"
MERCADO_COL_TIER = "Tier"
MERCADO_COL_POP = "População"
MERCADO_COL_BASE_TOTAL = "Base Total"       # snapshot de referência (não usado na conta viva)
MERCADO_COL_RPA = "RPA"
MERCADO_COL_ATIVIDADE = "Atividade"

META_COBERTURA = 13.0        # clientes por mil habitantes, meta de fim de ano
CICLOS_POR_ANO = 17          # calendário GB (~17 ciclos/ano)

MERCADO_PARQUET_PATH = str(PERSISTENT_DIR / "mercado_cidades.parquet")
MERCADO_STATS_PATH   = str(PERSISTENT_DIR / "mercado_cidades_stats.json")
