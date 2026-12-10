# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze — Ingestão Parametrizada (API IBGE · Agregado 9397)
# MAGIC
# MAGIC Extrai a fatia regional da tabela **9397** (Censo Demográfico 2022 — Moradores por banheiro e tipo de esgotamento sanitário, segundo cor ou raça) para o volume `landing` e carrega na tabela Bronze via **Auto Loader (`cloudFiles`)** com `trigger(availableNow=True)`.
# MAGIC
# MAGIC Todos os caminhos (landing, checkpoint, schema e tabela destino) são derivados exclusivamente do parâmetro `regiao` e `ano`.

# COMMAND ----------

import hashlib
import json
from datetime import datetime, timezone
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

LANDING_DIR = f"/Volumes/{CATALOGO}/bronze/landing/esgotamento/{REGIAO}/ano={ANO}"
DADOS_PATH = f"{LANDING_DIR}/dados.json"
CONTROLE_DIR = f"/Volumes/{CATALOGO}/bronze/landing/esgotamento/_controle"
CONTROLE_PATH = f"{CONTROLE_DIR}/{REGIAO}_ano={ANO}.json"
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
# MAGIC ## Parte 1 · Extração para a Landing e Conferência contra a API

# COMMAND ----------

def consultar_modificacao_periodo(ano: int) -> str:
    """Consulta /periodos da tabela 9397 e retorna a data de modificação oficial do IBGE."""
    resp = requests.get(f"{BASE_API}/periodos", timeout=30)
    resp.raise_for_status()
    periodos = resp.json()
    for p in periodos:
        if str(p.get("id")) == str(ano):
            return p["modificacao"]
    raise ValueError(f"Ano {ano} não disponível no endpoint /periodos: {periodos}")


def extrair_regiao_para_landing() -> dict:
    """Baixa o JSON bruto da fatia regional, valida a contagem esperada e salva na landing."""
    modificacao = consultar_modificacao_periodo(ANO)
    url = (
        f"{BASE_API}/periodos/{ANO}/variaveis/382|1000382"
        f"?localidades=N3[N2[{CFG['codigo_n2']}]]"
        f"&classificacao=458[all]|11558[all]|86[all]"
    )
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    raw_text = resp.text
    payload = resp.json()

    if len(payload) != QTD_VARIAVEIS:
        raise ValueError(f"Esperadas {QTD_VARIAVEIS} variáveis, API retornou {len(payload)}")

    total_series = sum(
        len(res.get("series", []))
        for var in payload
        for res in var.get("resultados", [])
    )
    esperado_series = CFG["qtd_ufs"] * QTD_COMBINACOES_POR_UF * QTD_VARIAVEIS
    if total_series != esperado_series:
        raise ValueError(
            f"Divergência na extração de {REGIAO}: esperado {esperado_series} séries, "
            f"recebido {total_series}"
        )

    Path(LANDING_DIR).mkdir(parents=True, exist_ok=True)
    Path(CONTROLE_DIR).mkdir(parents=True, exist_ok=True)

    novo_hash = hashlib.sha256(raw_text.encode("utf-8")).hexdigest()
    dados_file = Path(DADOS_PATH)
    hash_atual = (
        hashlib.sha256(dados_file.read_bytes()).hexdigest()
        if dados_file.exists()
        else None
    )

    if novo_hash != hash_atual:
        dados_file.write_text(raw_text, encoding="utf-8")
        acao_arquivo = "gravado"
    else:
        acao_arquivo = "inalterado"

    controle = {
        "regiao": REGIAO,
        "codigo_n2": CFG["codigo_n2"],
        "ano": ANO,
        "modificacao_ibge": modificacao,
        "qtd_ufs_esperada": CFG["qtd_ufs"],
        "total_series_api": total_series,
        "sha256": novo_hash,
        "extraido_em_utc": datetime.now(timezone.utc).isoformat(),
    }
    Path(CONTROLE_PATH).write_text(json.dumps(controle, ensure_ascii=False, indent=2), encoding="utf-8")

    print(
        f"API OK ({REGIAO}): modificacao={modificacao} | "
        f"series={total_series}/{esperado_series} | arquivo={acao_arquivo}"
    )
    return controle


if EXTRAIR:
    extrair_regiao_para_landing()
else:
    if not Path(DADOS_PATH).exists() or not Path(CONTROLE_PATH).exists():
        raise FileNotFoundError(
            f"extrair=nao, mas arquivos não existem em {LANDING_DIR} ou {CONTROLE_PATH}"
        )
    print(f"Extração pulada (extrair=nao). Usando landing existente em {LANDING_DIR}")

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
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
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
# MAGIC ## Parte 3 · Conferência Bronze vs. Controle da API

# COMMAND ----------

controle_lido = json.loads(Path(CONTROLE_PATH).read_text(encoding="utf-8"))

df_conf = spark.sql(f"""
    SELECT
      '{REGIAO}' AS regiao,
      count(*) AS linhas_bronze,
      count_if(_rescued_data IS NOT NULL) AS linhas_rescued,
      sum(aggregate(resultados, 0, (acc, r) -> acc + size(r.series))) AS series_na_bronze
    FROM {TABELA_BRONZE}
""")
row = df_conf.collect()[0]

print(f"Conferência ({REGIAO}):")
print(f"  linhas_bronze    = {row['linhas_bronze']} (esperado: {QTD_VARIAVEIS})")
print(f"  linhas_rescued   = {row['linhas_rescued']} (esperado: 0)")
print(f"  series_na_bronze = {row['series_na_bronze']} | series_api = {controle_lido['total_series_api']}")

if row["linhas_rescued"] != 0:
    raise ValueError(f"Existem {row['linhas_rescued']} linhas com _rescued_data em {TABELA_BRONZE}")
if row["series_na_bronze"] != controle_lido["total_series_api"]:
    raise ValueError(
        f"Divergência Bronze vs API: bronze={row['series_na_bronze']} != api={controle_lido['total_series_api']}"
    )
