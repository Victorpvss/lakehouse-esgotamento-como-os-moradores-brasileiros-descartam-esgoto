# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — Contrato, Indicadores Separados, Data Quality e MERGE Idempotente
# MAGIC
# MAGIC Consolida os dados da Bronze (`saneamento.bronze.<regiao>_raw`) na tabela única **`saneamento.silver.moradores_esgotamento`**:
# MAGIC - **Versão acoplada ao lote da Bronze:** lê `modificacao_ibge` e `_lote_versao` diretamente da tabela Bronze, eliminando dependência de arquivos de controle separados.
# MAGIC - **Dois indicadores explícitos:** separa **Cobertura por Rede** (`72110`, `72111`) de **Adequação Sanitária** (que inclui fossa séptica não ligada à rede `72112`).
# MAGIC - **Grão:** 1 linha = 1 combinação única `(ano, uf_id, banheiro_id, esgotamento_id, idade_id, cor_raca_id)`.

# COMMAND ----------

from pyspark.sql import Window, functions as F

# COMMAND ----------

QTD_UFS_REGIAO = {
    "norte": 7,
    "nordeste": 9,
    "sudeste": 4,
    "sul": 3,
    "centro_oeste": 4,
}

dbutils.widgets.dropdown("regiao", "sudeste", list(QTD_UFS_REGIAO.keys()), "Região")
dbutils.widgets.text("ano", "2022", "Ano")

REGIAO = dbutils.widgets.get("regiao").strip().lower()
ANO = int(dbutils.widgets.get("ano").strip())

if REGIAO not in QTD_UFS_REGIAO:
    raise ValueError(f"Região inválida: '{REGIAO}'. Esperado: {list(QTD_UFS_REGIAO.keys())}")

CATALOGO = "saneamento"
TABELA_BRONZE = f"{CATALOGO}.bronze.{REGIAO}_raw"
TABELA_SILVER = f"{CATALOGO}.silver.moradores_esgotamento"

FOLHAS_BANHEIRO = ["12033", "12034", "12035", "12036", "72118", "72119", "12046"]
FOLHAS_ESGOTAMENTO = ["72110", "72111", "72112", "72113", "92858", "72114", "72115", "92861"]
FOLHAS_COR_RACA = ["2776", "2777", "2778", "2779", "2780"]

print(f"Processando Silver -> regiao={REGIAO} | ano={ANO} | origem={TABELA_BRONZE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 0 · Contrato da Tabela Silver (`CREATE TABLE IF NOT EXISTS`)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABELA_SILVER} (
  ano INT NOT NULL COMMENT 'Ano de referência do Censo Demográfico (ex.: 2022)',
  regiao STRING NOT NULL COMMENT 'Grande Região do Brasil (norte, nordeste, sudeste, sul, centro_oeste)',
  uf_id STRING NOT NULL COMMENT 'Código IBGE da Unidade da Federação (N3)',
  uf_nome STRING NOT NULL COMMENT 'Nome da Unidade da Federação',
  banheiro_id STRING NOT NULL COMMENT 'Código da categoria da classificação 458 (banheiro ou sanitário)',
  banheiro_nome STRING NOT NULL COMMENT 'Descrição da existência/número de banheiros de uso exclusivo',
  banheiro_eh_folha BOOLEAN NOT NULL COMMENT 'True para categorias folha (exclui Total 72117 e subtotal 12032)',
  esgotamento_id STRING NOT NULL COMMENT 'Código da categoria da classificação 11558 (tipo de esgotamento sanitário)',
  esgotamento_nome STRING NOT NULL COMMENT 'Descrição do tipo de esgotamento sanitário',
  esgotamento_eh_folha BOOLEAN NOT NULL COMMENT 'True para categorias folha (exclui Total 46292 e subtotal 46290)',
  cobertura_rede STRING NOT NULL COMMENT 'Indicador 1 (Rede): Ligado à rede (72110, 72111), Não ligado à rede, Sem banheiro ou Agregado',
  adequacao_sanitaria STRING NOT NULL COMMENT 'Indicador 2 (Adequação): Adequado (Rede), Adequado (Fossa séptica 72112), Precário, Sem banheiro ou Agregado',
  eh_ligado_rede BOOLEAN NOT NULL COMMENT 'True quando ligado à rede geral/pluvial ou fossa ligada à rede (72110, 72111)',
  eh_adequado_sanitario BOOLEAN NOT NULL COMMENT 'True quando ligado à rede ou fossa séptica não ligada à rede (72110, 72111, 72112)',
  idade_id STRING NOT NULL COMMENT 'Código da categoria da classificação 58 (grupo de idade; 95253 = Total)',
  idade_nome STRING NOT NULL COMMENT 'Descrição do grupo de idade',
  cor_raca_id STRING NOT NULL COMMENT 'Código da categoria da classificação 86 (cor ou raça)',
  cor_raca_nome STRING NOT NULL COMMENT 'Descrição de cor ou raça',
  cor_raca_eh_folha BOOLEAN NOT NULL COMMENT 'True para as 5 categorias declaradas (exclui Total 95251)',
  moradores BIGINT NOT NULL COMMENT 'Quantidade de moradores (variável 382). Valor "-" da API convertido para 0',
  pct_total_uf DOUBLE NOT NULL COMMENT 'Percentual do total geral da UF (variável 1000382). Valor "-" convertido para 0.0',
  eh_valor_traco BOOLEAN NOT NULL COMMENT 'True quando a API retornou "-" (célula sem ocorrência/zerada)',
  eh_categoria_folha BOOLEAN NOT NULL COMMENT 'True quando banheiro, esgotamento e cor_raca são todos categorias folha',
  modificacao_ibge DATE NOT NULL COMMENT 'Data de modificação oficial da tabela 9397 lida da Bronze (controle de versão no MERGE)',
  _lote_versao STRING NOT NULL COMMENT 'Identificador imutável do lote na landing (<mod_iso>_<sha8>)',
  atualizado_em TIMESTAMP NOT NULL COMMENT 'Timestamp UTC do processamento na Silver',
  CONSTRAINT moradores_esgotamento_pk PRIMARY KEY (ano, uf_id, banheiro_id, esgotamento_id, idade_id, cor_raca_id)
)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
COMMENT 'Moradores em domicílios particulares permanentes ocupados por banheiro, esgotamento sanitário e cor/raça (IBGE 9397)'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 1 · Grão: Explodir `resultados` e `series` mantendo o lote da Bronze

# COMMAND ----------

df_bronze = spark.table(TABELA_BRONZE).where(F.col("ano") == ANO)

df_explodido = (
    df_bronze
    .select(
        F.col("ano"),
        F.col("regiao"),
        F.col("modificacao_ibge"),
        F.col("_lote_versao"),
        F.col("_ingested_at"),
        F.col("id").alias("variavel_id"),
        F.explode("resultados").alias("res"),
    )
    .select(
        "ano", "regiao", "modificacao_ibge", "_lote_versao", "_ingested_at", "variavel_id",
        F.expr("map_keys(filter(res.classificacoes, c -> c.id = '458')[0].categoria)[0]").alias("banheiro_id"),
        F.expr("map_values(filter(res.classificacoes, c -> c.id = '458')[0].categoria)[0]").alias("banheiro_nome"),
        F.expr("map_keys(filter(res.classificacoes, c -> c.id = '11558')[0].categoria)[0]").alias("esgotamento_id"),
        F.expr("map_values(filter(res.classificacoes, c -> c.id = '11558')[0].categoria)[0]").alias("esgotamento_nome"),
        F.expr("map_keys(filter(res.classificacoes, c -> c.id = '58')[0].categoria)[0]").alias("idade_id"),
        F.expr("map_values(filter(res.classificacoes, c -> c.id = '58')[0].categoria)[0]").alias("idade_nome"),
        F.expr("map_keys(filter(res.classificacoes, c -> c.id = '86')[0].categoria)[0]").alias("cor_raca_id"),
        F.expr("map_values(filter(res.classificacoes, c -> c.id = '86')[0].categoria)[0]").alias("cor_raca_nome"),
        F.explode("res.series").alias("ser"),
    )
    .select(
        "ano", "regiao", "modificacao_ibge", "_lote_versao", "_ingested_at", "variavel_id",
        "banheiro_id", "banheiro_nome",
        "esgotamento_id", "esgotamento_nome",
        "idade_id", "idade_nome",
        "cor_raca_id", "cor_raca_nome",
        F.col("ser.localidade.id").alias("uf_id"),
        F.col("ser.localidade.nome").alias("uf_nome"),
        F.col("ser.serie")[str(ANO)].alias("valor_bruto"),
    )
)

# Pivot sempre dentro do mesmo lote (_lote_versao, modificacao_ibge) para nunca misturar variáveis de lotes distintos
chaves_lote = [
    "ano", "regiao", "modificacao_ibge", "_lote_versao",
    "uf_id", "uf_nome",
    "banheiro_id", "banheiro_nome",
    "esgotamento_id", "esgotamento_nome",
    "idade_id", "idade_nome",
    "cor_raca_id", "cor_raca_nome",
]

df_pivot_por_lote = (
    df_explodido
    .groupBy(*chaves_lote)
    .agg(
        F.max(F.when(F.col("variavel_id") == "382", F.col("valor_bruto"))).alias("moradores_raw"),
        F.max(F.when(F.col("variavel_id") == "1000382", F.col("valor_bruto"))).alias("pct_raw"),
        F.max("_ingested_at").alias("_ingested_at"),
    )
)

# Seleciona a revisão mais nova por chave natural antes das regras de Data Quality e do MERGE
pk_cols = ["ano", "uf_id", "banheiro_id", "esgotamento_id", "idade_id", "cor_raca_id"]
janela_mais_nova = Window.partitionBy(*pk_cols).orderBy(
    F.col("modificacao_ibge").desc(),
    F.col("_ingested_at").desc(),
    F.col("_lote_versao").desc(),
)
df_pivot = (
    df_pivot_por_lote
    .withColumn("_ord", F.row_number().over(janela_mais_nova))
    .where("_ord = 1")
    .drop("_ord", "_ingested_at")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 · Tipagem, Indicadores Separados e Contrato de Colunas

# COMMAND ----------

df_tipado = (
    df_pivot
    .withColumn("banheiro_eh_folha", F.col("banheiro_id").isin(FOLHAS_BANHEIRO))
    .withColumn("esgotamento_eh_folha", F.col("esgotamento_id").isin(FOLHAS_ESGOTAMENTO))
    .withColumn("cor_raca_eh_folha", F.col("cor_raca_id").isin(FOLHAS_COR_RACA))
    .withColumn("eh_ligado_rede", F.col("esgotamento_id").isin("72110", "72111"))
    .withColumn("eh_adequado_sanitario", F.col("esgotamento_id").isin("72110", "72111", "72112"))
    .withColumn(
        "cobertura_rede",
        F.when(F.col("esgotamento_id").isin("72110", "72111"), F.lit("Ligado à rede"))
        .when(F.col("esgotamento_id").isin("72112", "72113", "92858", "72114", "72115"), F.lit("Não ligado à rede"))
        .when(F.col("esgotamento_id") == "92861", F.lit("Sem banheiro"))
        .otherwise(F.lit("Agregado")),
    )
    .withColumn(
        "adequacao_sanitaria",
        F.when(F.col("esgotamento_id").isin("72110", "72111"), F.lit("Adequado (Rede)"))
        .when(F.col("esgotamento_id") == "72112", F.lit("Adequado (Fossa séptica)"))
        .when(F.col("esgotamento_id").isin("72113", "92858", "72114", "72115"), F.lit("Precário"))
        .when(F.col("esgotamento_id") == "92861", F.lit("Sem banheiro"))
        .otherwise(F.lit("Agregado")),
    )
    .withColumn("eh_valor_traco", F.col("moradores_raw") == "-")
    .withColumn(
        "moradores",
        F.when(F.col("moradores_raw") == "-", F.lit(0).cast("bigint"))
        .otherwise(F.expr("try_cast(moradores_raw as bigint)")),
    )
    .withColumn(
        "pct_total_uf",
        F.when(F.col("pct_raw") == "-", F.lit(0.0).cast("double"))
        .otherwise(F.expr("try_cast(pct_raw as double)")),
    )
    .withColumn(
        "eh_categoria_folha",
        F.col("banheiro_eh_folha") & F.col("esgotamento_eh_folha") & F.col("cor_raca_eh_folha"),
    )
    .withColumn("atualizado_em", F.current_timestamp())
)

colunas_contrato = [f.name for f in spark.table(TABELA_SILVER).schema.fields]
df_silver = df_tipado.select(*colunas_contrato)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 3 · Regras de Data Quality (baseadas no dado real do IBGE)

# COMMAND ----------

# Regra 1: Chave composta sem nulos e sem duplicidade
cond_nulo_pk = " OR ".join([f"{c} IS NULL" for c in pk_cols])
violacoes_pk_nula = df_silver.where(cond_nulo_pk).count()
total_linhas = df_silver.count()
total_chaves_distintas = df_silver.select(*pk_cols).distinct().count()
violacoes_duplicidade = total_linhas - total_chaves_distintas

print(f"[DQ Regra 1] Chave sem nulos e única: nulos={violacoes_pk_nula} | duplicadas={violacoes_duplicidade} -> Ação: FALHAR se > 0")
if violacoes_pk_nula > 0 or violacoes_duplicidade > 0:
    raise ValueError(f"Falha DQ Regra 1: pk_nula={violacoes_pk_nula}, duplicadas={violacoes_duplicidade}")

# Regra 2: Valores "-" tratados + ausência de negativos, nulos pós-cast ou percentuais fora de [0, 100]
qtd_traco = df_silver.where("eh_valor_traco = true").count()
violacoes_dominio = df_silver.where(
    "moradores IS NULL OR moradores < 0 OR pct_total_uf IS NULL OR pct_total_uf < 0 OR pct_total_uf > 100"
).count()

print(f"[DQ Regra 2] Células '-' (legítimo IBGE -> 0): {qtd_traco} | Violações de domínio (<0, >100, inválido): {violacoes_dominio} -> Ação: FALHAR se violações > 0")
if violacoes_dominio > 0:
    raise ValueError(f"Falha DQ Regra 2: {violacoes_dominio} linhas com moradores/percentual inválidos")

# Regra 3: Consistência Hierárquica (Banheiro x Esgotamento folhas == Total Oficial da API por UF)
df_totais_uf = (
    df_silver
    .where("banheiro_id = '72117' AND esgotamento_id = '46292' AND cor_raca_id = '95251'")
    .select("uf_id", F.col("moradores").alias("total_api"))
)
df_folhas_uf = (
    df_silver
    .where("banheiro_eh_folha = true AND esgotamento_eh_folha = true AND cor_raca_id = '95251'")
    .groupBy("uf_id")
    .agg(F.sum("moradores").alias("soma_folhas"))
)
df_sem_decl_cor = (
    df_silver
    .where("eh_categoria_folha = true")
    .groupBy("uf_id")
    .agg(F.sum("moradores").alias("soma_cores_declaradas"))
)
df_reconc = (
    df_totais_uf
    .join(df_folhas_uf, "uf_id", "full")
    .join(df_sem_decl_cor, "uf_id", "left")
    .withColumn("divergencia_banh_esgot", F.col("total_api") - F.col("soma_folhas"))
    .withColumn("sem_declaracao_cor_raca", F.col("total_api") - F.col("soma_cores_declaradas"))
)
violacoes_hierarquia = df_reconc.where("divergencia_banh_esgot != 0 OR divergencia_banh_esgot IS NULL").count()
total_sem_decl_cor = df_reconc.agg(F.sum("sem_declaracao_cor_raca")).collect()[0][0]

print(f"[DQ Regra 3] UFs com divergência Banheiro x Esgotamento != Total API: {violacoes_hierarquia} -> Ação: FALHAR se > 0")
print(f"[DQ Info]    Moradores sem declaração de cor/raça em {REGIAO} (dado real Censo 2022): {total_sem_decl_cor}")
if violacoes_hierarquia > 0:
    df_reconc.show(truncate=False)
    raise ValueError(f"Falha DQ Regra 3: {violacoes_hierarquia} UFs com divergência hierárquica")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 4 · `MERGE` Idempotente por Versão (`modificacao_ibge`)

# COMMAND ----------

df_silver.createOrReplaceTempView("origem_silver")

merge_stats = spark.sql(f"""
MERGE INTO {TABELA_SILVER} AS t
USING origem_silver AS s
ON  t.ano = s.ano
AND t.uf_id = s.uf_id
AND t.banheiro_id = s.banheiro_id
AND t.esgotamento_id = s.esgotamento_id
AND t.idade_id = s.idade_id
AND t.cor_raca_id = s.cor_raca_id
WHEN MATCHED AND s.modificacao_ibge > t.modificacao_ibge THEN
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *
""")

display(merge_stats)
stats_row = merge_stats.collect()[0].asDict()
print(f"MERGE ({REGIAO}) -> {stats_row}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 5 · Conferência Silver vs. Esperado da Região

# COMMAND ----------

df_conf_silver = spark.sql(f"""
SELECT
  regiao,
  count(DISTINCT uf_id) AS qtd_ufs,
  count(*) AS linhas_na_silver,
  count_if(eh_categoria_folha) AS linhas_folha_3d,
  count_if(NOT eh_categoria_folha) AS linhas_agregadas,
  sum(CASE WHEN banheiro_id = '72117' AND esgotamento_id = '46292' AND cor_raca_id = '95251' THEN moradores ELSE 0 END) AS moradores_total_oficial
FROM {TABELA_SILVER}
WHERE regiao = '{REGIAO}' AND ano = {ANO}
GROUP BY regiao
""")
display(df_conf_silver)

res_silver = df_conf_silver.collect()[0]
esperado_linhas = QTD_UFS_REGIAO[REGIAO] * 9 * 10 * 6
if res_silver["linhas_na_silver"] != esperado_linhas:
    raise ValueError(
        f"Divergência Silver ({REGIAO}): esperado {esperado_linhas} linhas, obtido {res_silver['linhas_na_silver']}"
    )
print(f"Conferência OK ({REGIAO}): {res_silver['linhas_na_silver']} linhas | {res_silver['qtd_ufs']} UFs | {res_silver['moradores_total_oficial']:,} moradores")
