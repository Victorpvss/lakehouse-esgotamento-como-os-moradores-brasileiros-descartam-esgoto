# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze — Ingestão Parametrizada com Landing Imutável (API IBGE · 9397)
# MAGIC
# MAGIC Extrai a fatia regional da tabela **9397** (Censo Demográfico 2022) para arquivos **imutáveis** por versão e hash (`versao=YYYY-MM-DD_<sha8>/dados.json`) no volume `landing`, e carrega na Bronze via **Auto Loader (`cloudFiles`)** com `trigger(availableNow=True)`.
# MAGIC
# MAGIC A data de revisão (`modificacao_ibge`) e o identificador do lote (`_lote_versao`) são extraídos diretamente do caminho do arquivo ingerido (`_metadata.file_path`), evitando dessincronização entre a Bronze e arquivos de controle externos.

# COMMAND ----------

import hashlib
import json
from datetime import datetime
from pathlib import Path
import requests
from pyspark.sql import functions as F

# COMMAND ----------

REGIOES = {
    "norte": {"codigo_n2": "1", "qtd_ufs": 7},
    "nordeste": {"codigo_n2": "2", "qtd_ufs": 9},
    "sudeste": {"codigo_n2": "3", "qtd_ufs": 4},
    "sul": {"codigo_n2": "4", "qtd_ufs": 3},
    "centro_oeste": {"codigo_n2": "5", "qtd_ufs": 4},
}

dbutils.widgets.dropdown("regiao", "sudeste", list(REGIOES.keys()), "Região (fatia da API)")
dbutils.widgets.text("ano", "2022", "Ano da pesquisa")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"], "Extrair da API?")

REGIAO = dbutils.widgets.get("regiao").strip().lower()
ANO = int(dbutils.widgets.get("ano").strip())
EXTRAIR = dbutils.widgets.get("extrair").strip().lower() == "sim"

if REGIAO not in REGIOES:
    raise ValueError(f"Região inválida: '{REGIAO}'. Esperado: {list(REGIOES.keys())}")

CFG = REGIOES[REGIAO]
CATALOGO = "saneamento"
BASE_API = "https://servicodados.ibge.gov.br/api/v3/agregados/9397"

# Classificações selecionadas: 458 (banheiros: 9), 11558 (esgotamento: 10), 86 (cor/raça: 6)
QTD_COMBINACOES_POR_UF = 9 * 10 * 6
QTD_VARIAVEIS = 2
ESPERADO_SERIES = CFG["qtd_ufs"] * QTD_COMBINACOES_POR_UF * QTD_VARIAVEIS

LANDING_DIR = f"/Volumes/{CATALOGO}/bronze/landing/esgotamento/{REGIAO}/ano={ANO}"
CHECKPOINT_DIR = f"/Volumes/{CATALOGO}/bronze/checkpoints/esgotamento/{REGIAO}"
SCHEMA_DIR = f"{CHECKPOINT_DIR}/_schema"
TABELA_BRONZE = f"{CATALOGO}.bronze.{REGIAO}_raw"

print(f"Parâmetros -> regiao={REGIAO} | ano={ANO} | extrair={EXTRAIR}")
print(f"Landing    -> {LANDING_DIR}")
print(f"Checkpoint -> {CHECKPOINT_DIR}")
print(f"Tabela     -> {TABELA_BRONZE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 0 · Garantir estrutura no Unity Catalog

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.bronze")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.gold")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.checkpoints")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 1 · Extração Imutável (Versão + Hash) e Conferência contra a API

# COMMAND ----------

def consultar_modificacao_periodo(ano: int) -> str:
    """Consulta /periodos da tabela 9397 e retorna a data de modificação no formato YYYY-MM-DD."""
    resp = requests.get(f"{BASE_API}/periodos", timeout=30)
    resp.raise_for_status()
    periodos = resp.json()
    for p in periodos:
        if str(p.get("id")) == str(ano):
            return datetime.strptime(p["modificacao"], "%d/%m/%Y").strftime("%Y-%m-%d")
    raise ValueError(f"Ano {ano} não disponível no endpoint /periodos: {periodos}")


def contar_e_validar_payload(payload: list) -> int:
    """Valida quantidade de variáveis e séries recebidas no payload JSON do IBGE."""
    if len(payload) != QTD_VARIAVEIS:
        raise ValueError(f"Esperadas {QTD_VARIAVEIS} variáveis, API retornou {len(payload)}")

    total_series = sum(
        len(res.get("series", []))
        for var in payload
        for res in var.get("resultados", [])
    )
    if total_series != ESPERADO_SERIES:
        raise ValueError(
            f"Divergência na extração de {REGIAO}: esperado {ESPERADO_SERIES} séries, "
            f"recebido {total_series}"
        )
    return total_series


def extrair_regiao_para_landing() -> dict:
    """Baixa o JSON bruto e grava arquivo imutável em versao=<mod_iso>_<sha8>/dados.json."""
    mod_iso = consultar_modificacao_periodo(ANO)
    url = (
        f"{BASE_API}/periodos/{ANO}/variaveis/382|1000382"
        f"?localidades=N3[N2[{CFG['codigo_n2']}]]"
        f"&classificacao=458[all]|11558[all]|86[all]"
    )
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    raw_text = resp.text
    total_series = contar_e_validar_payload(resp.json())

    sha256_full = hashlib.sha256(raw_text.encode("utf-8")).hexdigest()
    lote_versao = f"{mod_iso}_{sha256_full[:8]}"
    lote_dir = Path(LANDING_DIR) / f"versao={lote_versao}"
    dados_file = lote_dir / "dados.json"

    if dados_file.exists():
        acao_arquivo = "inalterado (lote imutável já existe)"
    else:
        lote_dir.mkdir(parents=True, exist_ok=True)
        dados_file.write_text(raw_text, encoding="utf-8")
        acao_arquivo = "gravado novo lote imutável"

    print(
        f"API OK ({REGIAO}): versao={lote_versao} | "
        f"series={total_series}/{ESPERADO_SERIES} | arquivo={acao_arquivo}"
    )
    return {"lote_versao": lote_versao, "total_series": total_series}


def obter_lote_mais_recente_landing() -> dict:
    """Localiza o lote imutável mais recente na landing quando extrair=nao."""
    base = Path(LANDING_DIR)
    lotes = sorted(base.glob("versao=*/dados.json")) if base.exists() else []
    if not lotes:
        raise FileNotFoundError(
            f"extrair=nao, mas nenhum lote imutável (versao=*/dados.json) existe em {LANDING_DIR}"
        )
    ultimo = lotes[-1]
    lote_versao = ultimo.parent.name.replace("versao=", "", 1)
    payload = json.loads(ultimo.read_text(encoding="utf-8"))
    total_series = contar_e_validar_payload(payload)
    print(f"Extração pulada (extrair=nao). Lote mais recente na landing: {lote_versao} ({total_series} séries)")
    return {"lote_versao": lote_versao, "total_series": total_series}


lote_info = extrair_regiao_para_landing() if EXTRAIR else obter_lote_mais_recente_landing()
LOTE_ATUAL = lote_info["lote_versao"]
SERIES_ESPERADAS_LOTE = lote_info["total_series"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 · Carga na Bronze com Auto Loader (`cloudFiles`)

# COMMAND ----------

linhas_antes = (
    spark.table(TABELA_BRONZE).count()
    if spark.catalog.tableExists(TABELA_BRONZE)
    else 0
)

df_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("pathGlobFilter", "dados.json")
    .option("multiLine", "true")
    .option("cloudFiles.inferColumnTypes", "true")
    .option(
        "cloudFiles.schemaHints",
        "resultados.element.classificacoes.element.categoria MAP<STRING, STRING>, "
        "resultados.element.series.element.serie MAP<STRING, STRING>",
    )
    .option("cloudFiles.schemaLocation", SCHEMA_DIR)
    .load(LANDING_DIR)
    .withColumn("regiao", F.lit(REGIAO))
    .withColumn("ano", F.lit(ANO))
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_lote_versao", F.regexp_extract(F.col("_metadata.file_path"), r"versao=([^/]+)/", 1))
    .withColumn(
        "modificacao_ibge",
        F.to_date(F.regexp_extract(F.col("_metadata.file_path"), r"versao=([0-9]{4}-[0-9]{2}-[0-9]{2})_", 1), "yyyy-MM-dd"),
    )
    .withColumn("_ingested_at", F.current_timestamp())
)

query = (
    df_stream.writeStream
    .option("checkpointLocation", CHECKPOINT_DIR)
    .trigger(availableNow=True)
    .toTable(TABELA_BRONZE)
)
query.awaitTermination()

linhas_depois = spark.table(TABELA_BRONZE).count()
linhas_novas = linhas_depois - linhas_antes

print(f"{TABELA_BRONZE}")
print(f"  nesta execução: {linhas_novas} linhas")
print(f"  total na tabela: {linhas_depois} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 3 · Conferência do Lote Atual na Bronze vs. API

# COMMAND ----------

df_conf = spark.sql(f"""
    SELECT
      '{REGIAO}' AS regiao,
      '{LOTE_ATUAL}' AS lote_versao,
      count(*) AS linhas_lote,
      count_if(_rescued_data IS NOT NULL) AS linhas_rescued,
      count_if(modificacao_ibge IS NULL) AS linhas_sem_versao,
      sum(aggregate(resultados, 0, (acc, r) -> acc + size(r.series))) AS series_no_lote
    FROM {TABELA_BRONZE}
    WHERE _lote_versao = '{LOTE_ATUAL}'
""")
row = df_conf.collect()[0]

print(f"Conferência ({REGIAO} · lote={LOTE_ATUAL}):")
print(f"  linhas_lote       = {row['linhas_lote']} (esperado: {QTD_VARIAVEIS})")
print(f"  linhas_rescued    = {row['linhas_rescued']} (esperado: 0)")
print(f"  linhas_sem_versao = {row['linhas_sem_versao']} (esperado: 0)")
print(f"  series_no_lote    = {row['series_no_lote']} | esperado = {SERIES_ESPERADAS_LOTE}")

if row["linhas_lote"] != QTD_VARIAVEIS:
    raise ValueError(f"Lote {LOTE_ATUAL} não encontrado completo em {TABELA_BRONZE}: linhas={row['linhas_lote']}")
if row["linhas_rescued"] != 0 or row["linhas_sem_versao"] != 0:
    raise ValueError(f"Falha de auditoria em {TABELA_BRONZE}: rescued={row['linhas_rescued']}, sem_versao={row['linhas_sem_versao']}")
if row["series_no_lote"] != SERIES_ESPERADAS_LOTE:
    raise ValueError(
        f"Divergência Bronze vs API no lote {LOTE_ATUAL}: bronze={row['series_no_lote']} != api={SERIES_ESPERADAS_LOTE}"
    )
