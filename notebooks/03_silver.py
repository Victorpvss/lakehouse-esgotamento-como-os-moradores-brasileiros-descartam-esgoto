# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — Contrato, Leitura do Lote Mais Recente, Data Quality e MERGE
# MAGIC
# MAGIC Consolida a Bronze (`saneamento.bronze.<regiao>_raw`) na tabela única **`saneamento.silver.moradores_esgotamento`**:
# MAGIC - **Eficiência (custo):** filtra na Bronze apenas o `_lote_versao` mais recente da região/ano antes de explodir os arrays;
# MAGIC - **Código modular:** transformação, regras de qualidade, `MERGE` e conferência isolados em funções;
# MAGIC - **Dois indicadores explícitos:** separa **Cobertura por Rede** (`72110`, `72111`) de **Adequação Sanitária** (inclui fossa séptica não ligada à rede `72112`).

# COMMAND ----------

from pyspark.sql import DataFrame, functions as F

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

PK_COLS = ["ano", "uf_id", "banheiro_id", "esgotamento_id", "idade_id", "cor_raca_id"]
FOLHAS_BANHEIRO = ["12033", "12034", "12035", "12036", "72118", "72119", "12046"]
FOLHAS_ESGOTAMENTO = ["72110", "72111", "72112", "72113", "92858", "72114", "72115", "92861"]
FOLHAS_COR_RACA = ["2776", "2777", "2778", "2779", "2780"]

print(f"Processando Silver -> regiao={REGIAO} | ano={ANO} | origem={TABELA_BRONZE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 0 · Contrato da Tabela Silver (`CREATE TABLE IF NOT EXISTS`)

# COMMAND ----------

def garantir_tabela_silver(tabela_silver: str) -> None:
    """Garante a existência da tabela Silver com contrato explícito, PK informativa e Change Data Feed."""
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {tabela_silver} (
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


garantir_tabela_silver(TABELA_SILVER)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 1 · Leitura Somente do Lote Mais Recente e Transformação para o Contrato Silver

# COMMAND ----------

def obter_lote_mais_recente(tabela_bronze: str, ano: int) -> str:
    """Seleciona na Bronze o _lote_versao mais recente do ano para evitar reprocessar lotes históricos."""
    rows = spark.sql(f"""
        SELECT _lote_versao
        FROM {tabela_bronze}
        WHERE ano = {ano}
        ORDER BY modificacao_ibge DESC, _ingested_at DESC, _lote_versao DESC
        LIMIT 1
    """).collect()
    if not rows:
        raise ValueError(f"Nenhum lote encontrado em {tabela_bronze} para ano={ano}")
    lote = rows[0]["_lote_versao"]
    print(f"Lote selecionado na Bronze ({tabela_bronze}): _lote_versao={lote}")
    return lote


def transformar_para_silver(df_bronze: DataFrame, ano: int, colunas_contrato: list[str]) -> DataFrame:
    """Explode resultados/series do lote único, pivota variáveis 382 e 1000382 e aplica tipagem do contrato."""
    df_explodido = (
        df_bronze
        .select(
            "ano", "regiao", "modificacao_ibge", "_lote_versao",
            F.col("id").alias("variavel_id"),
            F.explode("resultados").alias("res"),
        )
        .select(
            "ano", "regiao", "modificacao_ibge", "_lote_versao", "variavel_id",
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
            "ano", "regiao", "modificacao_ibge", "_lote_versao", "variavel_id",
            "banheiro_id", "banheiro_nome",
            "esgotamento_id", "esgotamento_nome",
            "idade_id", "idade_nome",
            "cor_raca_id", "cor_raca_nome",
            F.col("ser.localidade.id").alias("uf_id"),
            F.col("ser.localidade.nome").alias("uf_nome"),
            F.col("ser.serie")[str(ano)].alias("valor_bruto"),
        )
    )

    chaves_lote = [
        "ano", "regiao", "modificacao_ibge", "_lote_versao",
        "uf_id", "uf_nome",
        "banheiro_id", "banheiro_nome",
        "esgotamento_id", "esgotamento_nome",
        "idade_id", "idade_nome",
        "cor_raca_id", "cor_raca_nome",
    ]
    df_pivot = (
        df_explodido
        .groupBy(*chaves_lote)
        .agg(
            F.max(F.when(F.col("variavel_id") == "382", F.col("valor_bruto"))).alias("moradores_raw"),
            F.max(F.when(F.col("variavel_id") == "1000382", F.col("valor_bruto"))).alias("pct_raw"),
        )
    )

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
    return df_tipado.select(*colunas_contrato)


lote_mais_recente = obter_lote_mais_recente(TABELA_BRONZE, ANO)
df_bronze_lote = spark.table(TABELA_BRONZE).where(
    (F.col("ano") == ANO) & (F.col("_lote_versao") == lote_mais_recente)
)
colunas_contrato = [f.name for f in spark.table(TABELA_SILVER).schema.fields]
df_silver = transformar_para_silver(df_bronze_lote, ANO, colunas_contrato)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 · Regras de Data Quality (Modularizadas)

# COMMAND ----------

def validar_regra_chave(df_silver: DataFrame, pk_cols: list[str]) -> None:
    """Regra 1: garante ausência de nulos e duplicidades na chave composta."""
    cond_nulo_pk = " OR ".join([f"{c} IS NULL" for c in pk_cols])
    violacoes_pk_nula = df_silver.where(cond_nulo_pk).count()
    violacoes_duplicidade = df_silver.count() - df_silver.select(*pk_cols).distinct().count()

    print(f"[DQ Regra 1] Chave sem nulos e única: nulos={violacoes_pk_nula} | duplicadas={violacoes_duplicidade} -> Ação: FALHAR se > 0")
    if violacoes_pk_nula > 0 or violacoes_duplicidade > 0:
        raise ValueError(f"Falha DQ Regra 1: pk_nula={violacoes_pk_nula}, duplicadas={violacoes_duplicidade}")


def validar_regra_dominio(df_silver: DataFrame) -> None:
    """Regra 2: contabiliza células '-' e falha se houver negativos, nulos pós-cast ou % fora de [0, 100]."""
    qtd_traco = df_silver.where("eh_valor_traco = true").count()
    violacoes_dominio = df_silver.where(
        "moradores IS NULL OR moradores < 0 OR pct_total_uf IS NULL OR pct_total_uf < 0 OR pct_total_uf > 100"
    ).count()

    print(f"[DQ Regra 2] Células '-' (legítimo IBGE -> 0): {qtd_traco} | Violações de domínio (<0, >100, inválido): {violacoes_dominio} -> Ação: FALHAR se > 0")
    if violacoes_dominio > 0:
        raise ValueError(f"Falha DQ Regra 2: {violacoes_dominio} linhas com moradores/percentual inválidos")


def validar_regra_hierarquia(df_silver: DataFrame, regiao: str) -> None:
    """Regra 3: reconcilia soma das folhas de Banheiro x Esgotamento contra o Total Oficial da API por UF."""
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
    violacoes = df_reconc.where("divergencia_banh_esgot != 0 OR divergencia_banh_esgot IS NULL").count()
    total_sem_decl = df_reconc.agg(F.sum("sem_declaracao_cor_raca")).collect()[0][0]

    print(f"[DQ Regra 3] UFs com divergência Banheiro x Esgotamento != Total API: {violacoes} -> Ação: FALHAR se > 0")
    print(f"[DQ Info]    Moradores sem declaração de cor/raça em {regiao} (dado real Censo 2022): {total_sem_decl}")
    if violacoes > 0:
        df_reconc.show(truncate=False)
        raise ValueError(f"Falha DQ Regra 3: {violacoes} UFs com divergência hierárquica")


def validar_qualidade(df_silver: DataFrame, regiao: str, pk_cols: list[str]) -> None:
    """Executa todas as regras de Data Quality da camada Silver."""
    validar_regra_chave(df_silver, pk_cols)
    validar_regra_dominio(df_silver)
    validar_regra_hierarquia(df_silver, regiao)


validar_qualidade(df_silver, REGIAO, PK_COLS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 3 · `MERGE` Idempotente e Conferência da Região

# COMMAND ----------

def executar_merge_silver(df_silver: DataFrame, tabela_silver: str, regiao: str) -> dict:
    """Executa MERGE idempotente por chave composta protegendo versões mais novas por modificacao_ibge."""
    df_silver.createOrReplaceTempView("origem_silver")
    merge_stats = spark.sql(f"""
    MERGE INTO {tabela_silver} AS t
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
    stats = merge_stats.collect()[0].asDict()
    print(f"MERGE ({regiao}) -> {stats}")
    return stats


def conferir_silver(tabela_silver: str, regiao: str, ano: int) -> None:
    """Confere contagem exata de linhas e UFs gravadas na Silver para a região."""
    df_conf = spark.sql(f"""
    SELECT
      regiao,
      count(DISTINCT uf_id) AS qtd_ufs,
      count(*) AS linhas_na_silver,
      count_if(eh_categoria_folha) AS linhas_folha_3d,
      count_if(NOT eh_categoria_folha) AS linhas_agregadas,
      sum(CASE WHEN banheiro_id = '72117' AND esgotamento_id = '46292' AND cor_raca_id = '95251' THEN moradores ELSE 0 END) AS moradores_total_oficial
    FROM {tabela_silver}
    WHERE regiao = '{regiao}' AND ano = {ano}
    GROUP BY regiao
    """)
    display(df_conf)

    res = df_conf.collect()[0]
    esperado_linhas = QTD_UFS_REGIAO[regiao] * 9 * 10 * 6
    if res["linhas_na_silver"] != esperado_linhas:
        raise ValueError(f"Divergência Silver ({regiao}): esperado {esperado_linhas} linhas, obtido {res['linhas_na_silver']}")
    print(f"Conferência OK ({regiao}): {res['linhas_na_silver']} linhas | {res['qtd_ufs']} UFs | {res['moradores_total_oficial']:,} moradores")


executar_merge_silver(df_silver, TABELA_SILVER, REGIAO)
conferir_silver(TABELA_SILVER, REGIAO, ANO)
