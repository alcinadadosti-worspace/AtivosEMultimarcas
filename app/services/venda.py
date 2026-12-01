"""
Sales spreadsheet processing service.

This module handles reading, validating, and enriching sales data
from uploaded spreadsheets.
"""
import io
import re
import sqlite3
from typing import Any, Dict, List, Optional, Callable, Tuple

import polars as pl

from app.config import (
    VENDAS_COL_SETOR,
    VENDAS_COL_NOME_REVENDEDORA,
    VENDAS_COL_CODIGO_REVENDEDORA,
    VENDAS_COL_CICLO,
    VENDAS_COL_CODIGO_PRODUTO,
    VENDAS_COL_NOME_PRODUTO,
    VENDAS_COL_TIPO,
    VENDAS_COL_QTD_ITENS,
    VENDAS_COL_VALOR,
    VENDAS_COL_GERENCIA,
    VENDAS_COL_DATA,
    VENDAS_COL_DATA_ISO,
    VENDAS_REQUIRED_COLUMNS,
    SETORES_CANONICOS,
    TIPO_VENDA,
    MARCA_DESCONHECIDA,
    MOTIVO_NAO_ENCONTRADO,
    MOTIVO_MATCH_EXATO,
    MOTIVO_MATCH_COM_ZERO,
    MOTIVO_MATCH_SEM_ZERO,
)
from app.utils.normalizers import normalizar_sku
from app.services.produto import criar_indice_sku_em_memoria, buscar_sku_no_indice


def validar_colunas(df: pl.DataFrame) -> List[str]:
    """
    Validate that required columns exist in the DataFrame.

    Args:
        df: DataFrame to validate

    Returns:
        List of missing column names (empty if all present)
    """
    return [col for col in VENDAS_REQUIRED_COLUMNS if col not in df.columns]


def normalizar_valor_brasileiro(valor: str) -> str:
    """
    Normalize numeric value to standard format, auto-detecting the format.

    Handles:
    - Brazilian format: "1.234,56" -> "1234.56"
    - Standard format: "1,234.56" -> "1234.56"
    - Simple with comma: "95,45" -> "95.45"
    - Simple with dot: "95.45" -> "95.45" (unchanged)

    Args:
        valor: String value in any format

    Returns:
        String value in standard format (dot as decimal separator)
    """
    if valor is None:
        return None
    valor = str(valor).strip()
    if not valor:
        return None

    has_comma = "," in valor
    has_dot = "." in valor

    if has_comma and has_dot:
        # Both separators present - detect which is decimal
        last_comma = valor.rfind(",")
        last_dot = valor.rfind(".")

        if last_comma > last_dot:
            # Brazilian format: 1.234,56 (comma is decimal)
            valor = valor.replace(".", "").replace(",", ".")
        else:
            # Standard format: 1,234.56 (dot is decimal)
            valor = valor.replace(",", "")
    elif has_comma and not has_dot:
        # Only comma - likely Brazilian decimal (95,45)
        # Check if it looks like a decimal (1-2 digits after comma)
        parts = valor.split(",")
        if len(parts) == 2 and len(parts[1]) <= 2:
            valor = valor.replace(",", ".")
        else:
            # Multiple commas or too many digits - treat as thousand separator
            valor = valor.replace(",", "")
    # If only dot or no separators, leave as is (already standard format)

    return valor


def normalizar_data_iso(valor: Optional[str]) -> Optional[str]:
    """
    'AAAA-MM-DD' a partir da DataCaptacao, em qualquer formato que a planilha traga:
        '2026-08-25T00:00:00.000' (xlsx) · '25/08/2026 00:00:00' (CSV) · '2026-08-25'
    None se vazio ou irreconhecível.
    """
    s = str(valor or "").strip()
    if not s:
        return None
    cabeca = s[:10]
    if len(cabeca) == 10 and cabeca[4] == "-" and cabeca[7] == "-" and cabeca[:4].isdigit():
        return cabeca
    if len(cabeca) == 10 and cabeca[2] == "/" and cabeca[5] == "/" and cabeca[6:].isdigit():
        return f"{cabeca[6:]}-{cabeca[3:5]}-{cabeca[:2]}"
    return None


def _contar_campos(linha: str, sep: str) -> int:
    """
    Nº de campos de uma linha CSV. Separador dentro de campo entre aspas não
    conta (ex.: "COMBO SIAGE ... | SHAMPOO + CONDICIONADOR"), igual ao polars:
    aspas só abrem um campo quando estão no início dele; "" é aspas escapadas.
    """
    if '"' not in linha:
        return linha.count(sep) + 1
    campos, em_aspas, inicio_campo = 1, False, True
    i, n = 0, len(linha)
    while i < n:
        ch = linha[i]
        if em_aspas:
            if ch == '"':
                if i + 1 < n and linha[i + 1] == '"':
                    i += 1
                else:
                    em_aspas = False
        elif ch == '"' and inicio_campo:
            em_aspas = True
        elif ch == sep:
            campos += 1
            inicio_campo = True
            i += 1
            continue
        inicio_campo = False
        i += 1
    return campos


# Uma linha física quebrada em mais pedaços que isso não é remontada (evita
# que uma aspa perdida engula o resto do arquivo).
_MAX_PEDACOS_POR_REGISTRO = 6


def reparar_quebras_de_linha_csv(texto: str, sep: str) -> Tuple[str, int]:
    """
    Remonta registros que o exportador partiu com uma quebra de linha DENTRO
    de um campo — ex.: "SIÀGE CONDICIONADOR GLOW EXPERT 200ml\\n|Venda|...".
    Lida linha a linha, cada registro desses vira duas linhas pela metade, sem
    Tipo, e a venda some das contas (ciclo 16/2026: 332 vendas perdidas).

    Regra: enquanto o registro acumulado tem MENOS campos que o cabeçalho e
    juntar a próxima linha física não passa do total, as duas são unidas com
    um espaço. Não depende de CRLF x LF, então vale para qualquer exportação.
    Arquivo bem formado (toda linha com o nº de campos do cabeçalho) sai igual.

    Returns:
        (texto reparado com '\\n' entre registros, nº de quebras removidas)
    """
    linhas = re.split(r"\r\n|\n|\r", texto)
    if len(linhas) < 2:
        return texto, 0
    n = _contar_campos(linhas[0], sep)

    saida = [linhas[0]]
    buf: Optional[str] = None
    buf_campos = 0
    pedacos = 0
    reparos = 0
    for linha in linhas[1:]:
        if buf is not None and buf_campos < n and pedacos < _MAX_PEDACOS_POR_REGISTRO:
            candidato = buf + " " + linha
            c = _contar_campos(candidato, sep)
            if c <= n:
                buf, buf_campos = candidato, c
                pedacos += 1
                reparos += 1
                continue
        # Linha em branco entre registros completos: descarta (o polars também pularia)
        if not linha.strip() and (buf is None or buf_campos >= n):
            continue
        if buf is not None:
            saida.append(buf)
        buf, buf_campos, pedacos = linha, _contar_campos(linha, sep), 1
    if buf is not None:
        saida.append(buf)
    return "\n".join(saida), reparos


def ler_planilha(
    file_bytes: bytes,
    filename: str,
    avisos: Optional[List[str]] = None,
) -> pl.DataFrame:
    """
    Read a spreadsheet file (CSV or Excel) into a DataFrame.

    Args:
        file_bytes: File content as bytes
        filename: Original filename (for format detection)
        avisos: se informado, recebe avisos de leitura (ex.: linhas reparadas)

    Returns:
        Polars DataFrame

    Raises:
        ValueError: If file cannot be read
    """
    is_csv = not filename.lower().endswith(('.xlsx', '.xls'))

    if not is_csv:
        df = pl.read_excel(io.BytesIO(file_bytes), infer_schema_length=0)
    else:
        # Decodifica uma vez (utf-8-sig tira o BOM; latin-1 nunca falha)
        texto = None
        encoding_usado = None
        for encoding in ['utf-8-sig', 'latin-1', 'cp1252', 'iso-8859-1']:
            try:
                texto = file_bytes.decode(encoding)
                encoding_usado = encoding
                break
            except UnicodeDecodeError:
                continue
        if texto is None:
            raise ValueError("Nao foi possivel ler o arquivo CSV. Verifique o formato do arquivo.")

        # Detecta o separador pelo cabeçalho; os demais ficam como fallback
        separators = [',', ';', '|', '\t']  # comma, semicolon, pipe, tab
        primeira_linha = re.split(r"\r\n|\n|\r", texto, maxsplit=1)[0]
        sep_counts = {sep: primeira_linha.count(sep) for sep in separators}
        detected_separator = max(sep_counts, key=sep_counts.get)
        if sep_counts[detected_separator] > 0:
            separators = [detected_separator] + [s for s in separators if s != detected_separator]

        df = None
        for separator in separators:
            try:
                texto_ok, reparos = reparar_quebras_de_linha_csv(texto, separator)
                df = pl.read_csv(
                    io.BytesIO(texto_ok.encode("utf-8")),
                    encoding="utf8",
                    separator=separator,
                    infer_schema_length=0,
                    ignore_errors=True
                )
                # Check if we got reasonable number of columns (more than 5)
                if len(df.columns) >= 5:
                    print(f"[INFO] CSV lido com encoding={encoding_usado}, separator='{separator}'")
                    if reparos and avisos is not None:
                        avisos.append(
                            f"{reparos} quebra(s) de linha dentro de campos foram corrigidas "
                            f"(linhas que o arquivo trouxe partidas ao meio)"
                        )
                    break
                df = None
            except Exception:
                df = None
                continue

        if df is None:
            raise ValueError("Nao foi possivel ler o arquivo CSV. Verifique o formato do arquivo.")

    # Normalize column names (remove whitespace)
    df = df.rename({col: col.strip() for col in df.columns})

    # Normalize numeric columns with Brazilian format (comma as decimal separator)
    # Only for CSV files - Excel files already have proper number formats
    if is_csv:
        numeric_columns = [
            VENDAS_COL_VALOR,
            VENDAS_COL_QTD_ITENS,
            "Faturamento",
            "ValorVenda",
            "QuantidadePontos",
        ]

        for col in numeric_columns:
            if col in df.columns:
                df = df.with_columns([
                    pl.col(col)
                      .map_elements(normalizar_valor_brasileiro, return_dtype=pl.Utf8)
                      .alias(col)
                ])

    return df


def processar_planilha_vendas(
    file_bytes: bytes,
    filename: str,
    conn: sqlite3.Connection,
    progress_callback: Optional[Callable[[float], None]] = None
) -> Dict[str, Any]:
    """
    Process a sales spreadsheet uploaded by the user.

    Steps:
    1. Detect format (CSV/XLSX) and encoding
    2. Validate required columns
    3. Normalize SKUs
    4. Cross-reference with product DB (find brand)
    5. Calculate match statistics

    Args:
        file_bytes: File content as bytes
        filename: Original filename (for format detection)
        conn: SQLite connection
        progress_callback: Function to report progress (0.0 to 1.0)

    Returns:
        Dict containing:
        - df: Complete enriched DataFrame
        - df_vendas: DataFrame filtered to sales only
        - estatisticas: Dict with processing metrics
        - avisos: List of warnings/alerts

    Raises:
        ValueError: If required columns are missing
    """
    avisos = []

    # 1. READ FILE
    df = ler_planilha(file_bytes, filename, avisos)

    # 1b. LIMPEZA DE TEXTO (CSV e Excel): quebra de linha/tab dentro de uma
    # célula vira espaço e as pontas são aparadas. No Excel a linha não se
    # parte, mas um "Venda\n" no Tipo tiraria a venda das contas e o nome do
    # produto ficaria com a quebra.
    df = df.with_columns([
        pl.col(col).str.replace_all(r"[\r\n\t]+", " ").str.strip_chars()
        for col, dtype in df.schema.items()
        if dtype == pl.String
    ])

    # 2. VALIDATE REQUIRED COLUMNS
    colunas_faltando = validar_colunas(df)
    if colunas_faltando:
        raise ValueError(f"Colunas obrigatorias faltando: {', '.join(colunas_faltando)}")

    # 2a. GUARDA: linha sem Tipo quase sempre é linha quebrada que sobrou —
    # ela fica fora das contas, então o upload avisa em vez de perder calado.
    sem_tipo = df.filter(
        pl.col(VENDAS_COL_TIPO).is_null() | (pl.col(VENDAS_COL_TIPO).cast(pl.Utf8) == "")
    ).height
    if sem_tipo:
        avisos.append(
            f"ALERTA: {sem_tipo} linha(s) sem Tipo (Venda/Brinde/Doação) ficaram fora das contas "
            f"— confira se o arquivo veio com linhas quebradas"
        )

    # 2b. NORMALIZE SETOR WHITESPACE
    # O mesmo setor às vezes vem grafado de formas diferentes (espaço no fim,
    # espaços duplicados). Sem limpar, o group_by(Setor) cria grupos duplicados
    # — ex.: "SUPERVISORA DE RELACIONAMENTO PENEDO" e "...PENEDO " viram dois
    # setores na tela de metas. Tira espaços das pontas e colapsa os internos.
    # fill_null: no CSV o campo vazio vem como null (no xlsx vem como "");
    # sem isso, setores nulos quebram o cruzamento com as metas.
    # replace(SETORES_CANONICOS): setores que a planilha separa mas a gerência
    # acompanha como um só — ex.: Berçário Palmeira 13706 + Berçário Penedo
    # 13707 viram "BERÇÁRIO FRANQUIA". Vem depois da limpeza de espaços porque
    # as chaves do mapa são os nomes já limpos.
    df = df.with_columns(
        pl.col(VENDAS_COL_SETOR).cast(pl.Utf8)
          .fill_null("")
          .str.strip_chars()
          .str.replace_all(r"\s+", " ")
          .replace(SETORES_CANONICOS)
          .alias(VENDAS_COL_SETOR)
    )

    # 2c. DATA DE CAPTAÇÃO → 'AAAA-MM-DD' (coluna derivada). Serve ao recorte
    # "hoje" da meta diária e à detecção de planilha só-do-dia vs acumulada.
    if VENDAS_COL_DATA in df.columns:
        df = df.with_columns(
            pl.col(VENDAS_COL_DATA).cast(pl.Utf8)
              .map_elements(normalizar_data_iso, return_dtype=pl.Utf8)
              .alias(VENDAS_COL_DATA_ISO)
        )

    # 3. NORMALIZE SKUs
    df = df.with_columns([
        pl.col(VENDAS_COL_CODIGO_PRODUTO)
          .map_elements(normalizar_sku, return_dtype=pl.Utf8)
          .alias("CodigoProduto_normalizado")
    ])

    # 4. CREATE INDEX AND SEARCH BRANDS
    indice_sku = criar_indice_sku_em_memoria(conn)

    total_linhas = len(df)
    resultados_marca = []
    resultados_nome = []
    resultados_motivo = []

    for i, row in enumerate(df.iter_rows(named=True)):
        codigo = row["CodigoProduto_normalizado"]
        marca, nome, motivo = buscar_sku_no_indice(codigo, indice_sku)

        resultados_marca.append(marca if marca else MARCA_DESCONHECIDA)
        resultados_nome.append(nome if nome else row[VENDAS_COL_NOME_PRODUTO])
        resultados_motivo.append(motivo)

        # Report progress
        if progress_callback and i % 1000 == 0:
            progress_callback(i / total_linhas)

    # Add result columns
    df = df.with_columns([
        pl.Series("Marca_BD", resultados_marca),
        pl.Series("Nome_BD", resultados_nome),
        pl.Series("Motivo_Match", resultados_motivo),
    ])

    # 5. GENERATE CLIENT ID
    df = df.with_columns([
        pl.when(
            pl.col(VENDAS_COL_CODIGO_REVENDEDORA).is_not_null() &
            (pl.col(VENDAS_COL_CODIGO_REVENDEDORA).cast(pl.Utf8).str.strip_chars() != "")
        )
        .then(pl.col(VENDAS_COL_CODIGO_REVENDEDORA).cast(pl.Utf8).str.strip_chars())
        .otherwise(
            pl.concat_str([
                pl.col(VENDAS_COL_NOME_REVENDEDORA).cast(pl.Utf8),
                pl.lit("_"),
                pl.col(VENDAS_COL_SETOR).cast(pl.Utf8)
            ])
        )
        .alias("ClienteID")
    ])

    # 6. CALCULATE STATISTICS
    df_vendas = df.filter(pl.col(VENDAS_COL_TIPO).cast(pl.Utf8) == TIPO_VENDA)

    total_vendas = len(df_vendas)
    nao_encontrados = len(df_vendas.filter(pl.col("Motivo_Match") == MOTIVO_NAO_ENCONTRADO))
    match_exato = len(df_vendas.filter(pl.col("Motivo_Match") == MOTIVO_MATCH_EXATO))
    match_com_zero = len(df_vendas.filter(pl.col("Motivo_Match") == MOTIVO_MATCH_COM_ZERO))
    match_sem_zero = len(df_vendas.filter(pl.col("Motivo_Match") == MOTIVO_MATCH_SEM_ZERO))

    taxa_match = (total_vendas - nao_encontrados) / total_vendas if total_vendas > 0 else 0

    # Warnings
    avisos.append(f"Total de linhas processadas: {total_linhas}")
    avisos.append(f"Registros de venda: {total_vendas}")
    avisos.append(f"SKUs encontrados: {total_vendas - nao_encontrados} ({taxa_match*100:.1f}%)")

    if match_com_zero > 0:
        avisos.append(f"{match_com_zero} SKUs encontrados com match por zero a esquerda")

    if match_sem_zero > 0:
        avisos.append(f"{match_sem_zero} SKUs encontrados com match sem zero a esquerda")

    # Alert if many not found (> 5%)
    if total_vendas > 0 and nao_encontrados / total_vendas > 0.05:
        avisos.append(f"ALERTA: {nao_encontrados} SKUs ({nao_encontrados/total_vendas*100:.1f}%) nao encontrados no BD")

    if progress_callback:
        progress_callback(1.0)

    return {
        "df": df,
        "df_vendas": df_vendas,
        "estatisticas": {
            "total_linhas": total_linhas,
            "total_vendas": total_vendas,
            "encontrados": total_vendas - nao_encontrados,
            "nao_encontrados": nao_encontrados,
            "match_exato": match_exato,
            "match_com_zero": match_com_zero,
            "match_sem_zero": match_sem_zero,
            "taxa_match": taxa_match,
        },
        "avisos": avisos
    }


def obter_periodo_datas(df: pl.DataFrame) -> Dict[str, Any]:
    """
    Datas de captação presentes na planilha (só linhas de venda).

    Returns:
        tem_data, data_min, data_max ('AAAA-MM-DD'), n_dias, dias (ordenadas)
    """
    if df is None or VENDAS_COL_DATA_ISO not in df.columns:
        return {"tem_data": False, "data_min": None, "data_max": None, "n_dias": 0, "dias": []}
    dias = sorted(d for d in df[VENDAS_COL_DATA_ISO].unique().to_list() if d)
    return {
        "tem_data": bool(dias),
        "data_min": dias[0] if dias else None,
        "data_max": dias[-1] if dias else None,
        "n_dias": len(dias),
        "dias": dias,
    }


def obter_ciclos_unicos(df: pl.DataFrame) -> List[str]:
    """
    Get unique cycles from the DataFrame.

    Args:
        df: DataFrame with sales data

    Returns:
        Sorted list of unique cycle values
    """
    return sorted(
        df.select(pl.col(VENDAS_COL_CICLO).unique())
        .to_series()
        .to_list()
    )


def obter_setores_unicos(df: pl.DataFrame) -> List[str]:
    """
    Get unique sectors from the DataFrame.

    Args:
        df: DataFrame with sales data

    Returns:
        Sorted list of unique sector values
    """
    return sorted(
        df.select(pl.col(VENDAS_COL_SETOR).cast(pl.Utf8).unique())
        .to_series()
        .to_list()
    )


def obter_marcas_unicas(df: pl.DataFrame) -> List[str]:
    """
    Get unique brands from the DataFrame.

    Args:
        df: DataFrame with enriched sales data

    Returns:
        Sorted list of unique brand values
    """
    if "Marca_BD" not in df.columns:
        return []

    return sorted(
        df.select(pl.col("Marca_BD").unique())
        .to_series()
        .to_list()
    )


def obter_gerencias_unicas(df: pl.DataFrame) -> List[str]:
    """
    Get unique management codes from the DataFrame.

    Args:
        df: DataFrame with sales data

    Returns:
        Sorted list of unique management codes
    """
    if VENDAS_COL_GERENCIA not in df.columns:
        return []

    return sorted(
        df.select(pl.col(VENDAS_COL_GERENCIA).cast(pl.Utf8).unique())
        .filter(pl.col(VENDAS_COL_GERENCIA).is_not_null())
        .to_series()
        .to_list()
    )
