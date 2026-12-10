-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold — Staging, Validação por Ano/Região e Publicação Atômica (IBGE 9397)
-- MAGIC
-- MAGIC Este notebook segue o padrão **validar antes de publicar**:
-- MAGIC 1. Constrói as agregações em **views temporárias (staging)** sem tocar nas tabelas publicadas;
-- MAGIC 2. Executa a reconciliação completa com **`FULL OUTER JOIN`** por `(ano, regiao)` exigindo todas as **5 regiões esperadas** por ano;
-- MAGIC 3. Só publica via `CREATE OR REPLACE TABLE` se a validação com `assert_true` passar integralmente.
-- MAGIC
-- MAGIC Publica os dois indicadores separados: **Cobertura por Rede** (`72110`, `72111`) e **Adequação Sanitária** (inclui fossa séptica não ligada à rede `72112`).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Staging Temporário (Sem Alterar a Gold Publicada)

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW stg_esgotamento_por_uf AS
SELECT
  ano,
  regiao,
  uf_id,
  uf_nome,
  esgotamento_id,
  esgotamento_nome,
  cobertura_rede,
  adequacao_sanitaria,
  eh_ligado_rede,
  eh_adequado_sanitario,
  sum(moradores) AS moradores,
  sum(sum(moradores)) OVER (PARTITION BY ano, uf_id) AS denominador_uf,
  round(100.0 * sum(moradores) / sum(sum(moradores)) OVER (PARTITION BY ano, uf_id), 2) AS pct_na_uf
FROM saneamento.silver.moradores_esgotamento
WHERE banheiro_eh_folha = true
  AND esgotamento_eh_folha = true
  AND cor_raca_id = '95251'
GROUP BY ALL;

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW stg_indicadores_por_uf AS
SELECT
  ano,
  regiao,
  uf_id,
  uf_nome,
  sum(moradores) AS moradores_total_uf,
  sum(CASE WHEN eh_ligado_rede THEN moradores ELSE 0 END) AS moradores_cobertura_rede,
  round(100.0 * sum(CASE WHEN eh_ligado_rede THEN moradores ELSE 0 END) / sum(moradores), 2) AS pct_cobertura_rede,
  sum(CASE WHEN eh_adequado_sanitario THEN moradores ELSE 0 END) AS moradores_adequacao_sanitaria,
  round(100.0 * sum(CASE WHEN eh_adequado_sanitario THEN moradores ELSE 0 END) / sum(moradores), 2) AS pct_adequacao_sanitaria,
  sum(CASE WHEN NOT eh_adequado_sanitario THEN moradores ELSE 0 END) AS moradores_precario_ou_sem_banheiro,
  round(100.0 * sum(CASE WHEN NOT eh_adequado_sanitario THEN moradores ELSE 0 END) / sum(moradores), 2) AS pct_deficit_direto
FROM stg_esgotamento_por_uf
GROUP BY ALL;

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW stg_esgotamento_por_cor_raca AS
SELECT
  ano,
  regiao,
  cor_raca_id,
  cor_raca_nome,
  cobertura_rede,
  adequacao_sanitaria,
  eh_ligado_rede,
  eh_adequado_sanitario,
  sum(moradores) AS moradores,
  sum(sum(moradores)) OVER (PARTITION BY ano, regiao, cor_raca_id) AS denominador_cor_raca_regiao,
  round(100.0 * sum(moradores) / sum(sum(moradores)) OVER (PARTITION BY ano, regiao, cor_raca_id), 2) AS pct_na_cor_raca_regiao
FROM saneamento.silver.moradores_esgotamento
WHERE eh_categoria_folha = true
GROUP BY ALL;

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW stg_banheiros_por_regiao AS
SELECT
  ano,
  regiao,
  banheiro_id,
  banheiro_nome,
  sum(moradores) AS moradores,
  sum(sum(moradores)) OVER (PARTITION BY ano, regiao) AS denominador_regiao,
  round(100.0 * sum(moradores) / sum(sum(moradores)) OVER (PARTITION BY ano, regiao), 2) AS pct_na_regiao
FROM saneamento.silver.moradores_esgotamento
WHERE banheiro_eh_folha = true
  AND esgotamento_eh_folha = true
  AND cor_raca_id = '95251'
GROUP BY ALL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · Validação Completa do Staging Antes da Publicação (`FULL OUTER JOIN` + 5 Regiões)

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW stg_validacao_reconciliacao AS
WITH anos_presentes AS (
  SELECT DISTINCT ano FROM saneamento.silver.moradores_esgotamento
),
regioes_esperadas AS (
  SELECT regiao FROM VALUES ('norte'), ('nordeste'), ('sudeste'), ('sul'), ('centro_oeste') AS r(regiao)
),
grade_esperada AS (
  SELECT a.ano, r.regiao FROM anos_presentes a CROSS JOIN regioes_esperadas r
),
s_oficial AS (
  SELECT ano, regiao, sum(moradores) AS silver_oficial
  FROM saneamento.silver.moradores_esgotamento
  WHERE banheiro_eh_folha = true AND esgotamento_eh_folha = true AND cor_raca_id = '95251'
  GROUP BY ano, regiao
),
s_cor AS (
  SELECT ano, regiao, sum(moradores) AS silver_cor
  FROM saneamento.silver.moradores_esgotamento
  WHERE eh_categoria_folha = true
  GROUP BY ano, regiao
),
g_uf AS (
  SELECT ano, regiao, sum(moradores) AS gold_uf FROM stg_esgotamento_por_uf GROUP BY ano, regiao
),
g_ind AS (
  SELECT ano, regiao, sum(moradores_total_uf) AS gold_ind FROM stg_indicadores_por_uf GROUP BY ano, regiao
),
g_cor AS (
  SELECT ano, regiao, sum(moradores) AS gold_cor FROM stg_esgotamento_por_cor_raca GROUP BY ano, regiao
),
g_banh AS (
  SELECT ano, regiao, sum(moradores) AS gold_banh FROM stg_banheiros_por_regiao GROUP BY ano, regiao
)
SELECT
  coalesce(ge.ano, s_oficial.ano, g_uf.ano, g_ind.ano, g_cor.ano, g_banh.ano) AS ano,
  coalesce(ge.regiao, s_oficial.regiao, g_uf.regiao, g_ind.regiao, g_cor.regiao, g_banh.regiao) AS regiao,
  (ge.regiao IS NOT NULL) AS regiao_esperada,
  s_oficial.silver_oficial,
  g_uf.gold_uf,
  g_ind.gold_ind,
  g_banh.gold_banh,
  s_cor.silver_cor,
  g_cor.gold_cor,
  (
    ge.regiao IS NOT NULL
    AND s_oficial.silver_oficial IS NOT NULL
    AND g_uf.gold_uf IS NOT NULL
    AND g_ind.gold_ind IS NOT NULL
    AND g_banh.gold_banh IS NOT NULL
    AND s_cor.silver_cor IS NOT NULL
    AND g_cor.gold_cor IS NOT NULL
    AND s_oficial.silver_oficial = g_uf.gold_uf
    AND s_oficial.silver_oficial = g_ind.gold_ind
    AND s_oficial.silver_oficial = g_banh.gold_banh
    AND s_cor.silver_cor = g_cor.gold_cor
  ) AS tudo_ok
FROM grade_esperada ge
FULL OUTER JOIN s_oficial ON ge.ano = s_oficial.ano AND ge.regiao = s_oficial.regiao
FULL OUTER JOIN s_cor     ON ge.ano = s_cor.ano     AND ge.regiao = s_cor.regiao
FULL OUTER JOIN g_uf      ON ge.ano = g_uf.ano      AND ge.regiao = g_uf.regiao
FULL OUTER JOIN g_ind     ON ge.ano = g_ind.ano     AND ge.regiao = g_ind.regiao
FULL OUTER JOIN g_cor     ON ge.ano = g_cor.ano     AND ge.regiao = g_cor.regiao
FULL OUTER JOIN g_banh    ON ge.ano = g_banh.ano    AND ge.regiao = g_banh.regiao;

SELECT * FROM stg_validacao_reconciliacao ORDER BY ano, regiao;

-- COMMAND ----------

-- Trava qualquer publicação caso falte uma das 5 regiões ou haja divergência numérica
SELECT assert_true(
  count(*) >= 5
  AND count(*) % 5 = 0
  AND bool_and(tudo_ok)
) AS validacao_staging_aprovada
FROM stg_validacao_reconciliacao;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Publicação das Tabelas Gold Validadas

-- COMMAND ----------

CREATE OR REPLACE TABLE saneamento.gold.esgotamento_por_uf
COMMENT 'Moradores por UF, região e tipo de esgotamento (IBGE 9397), com os dois indicadores separados: cobertura_rede (72110, 72111) e adequacao_sanitaria (inclui fossa séptica 72112). Denominador: total oficial da UF (cor_raca_id=95251).'
AS SELECT * FROM stg_esgotamento_por_uf ORDER BY ano, regiao, uf_id, moradores DESC;

-- COMMAND ----------

CREATE OR REPLACE TABLE saneamento.gold.indicadores_por_uf
COMMENT 'Comparativo consolidado por UF entre Cobertura por Rede (72110+72111) e Adequação Sanitária (72110+72111+72112). Denominador explícito: moradores_total_uf.'
AS SELECT * FROM stg_indicadores_por_uf ORDER BY ano, pct_cobertura_rede DESC;

-- COMMAND ----------

CREATE OR REPLACE TABLE saneamento.gold.esgotamento_por_cor_raca
COMMENT 'Acesso ao esgotamento por região e cor/raça declarada (IBGE 9397), separando cobertura_rede de adequacao_sanitaria. Denominador explícito: moradores com cor/raça declarada (exclui sem declaração).'
AS SELECT * FROM stg_esgotamento_por_cor_raca ORDER BY ano, regiao, cor_raca_id, moradores DESC;

-- COMMAND ----------

CREATE OR REPLACE TABLE saneamento.gold.banheiros_por_regiao
COMMENT 'Moradores por região e disponibilidade/número de banheiros exclusivos (IBGE 9397). Denominador: total oficial da região (cor_raca_id=95251).'
AS SELECT * FROM stg_banheiros_por_regiao ORDER BY ano, regiao, moradores DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Consultas de Negócio (Os Dois Indicadores Lado a Lado)

-- COMMAND ----------

-- Indicadores no Brasil e por Região (Denominador: 202.083.020 moradores)
SELECT
  regiao,
  sum(moradores_total_uf) AS denominador_moradores,
  round(100.0 * sum(moradores_cobertura_rede) / sum(moradores_total_uf), 2) AS pct_cobertura_rede,
  round(100.0 * sum(moradores_adequacao_sanitaria) / sum(moradores_total_uf), 2) AS pct_adequacao_sanitaria,
  round(100.0 * sum(moradores_precario_ou_sem_banheiro) / sum(moradores_total_uf), 2) AS pct_deficit_direto
FROM saneamento.gold.indicadores_por_uf
GROUP BY regiao
ORDER BY pct_cobertura_rede DESC;

-- COMMAND ----------

-- Os dois indicadores por Cor ou Raça (Denominador: 202.075.856 moradores com cor/raça declarada)
SELECT
  cor_raca_nome,
  sum(moradores) AS denominador_cor_declarada,
  round(100.0 * sum(CASE WHEN eh_ligado_rede THEN moradores ELSE 0 END) / sum(moradores), 2) AS pct_cobertura_rede,
  round(100.0 * sum(CASE WHEN eh_adequado_sanitario THEN moradores ELSE 0 END) / sum(moradores), 2) AS pct_adequacao_sanitaria,
  round(100.0 * sum(CASE WHEN NOT eh_adequado_sanitario THEN moradores ELSE 0 END) / sum(moradores), 2) AS pct_deficit_direto
FROM saneamento.gold.esgotamento_por_cor_raca
GROUP BY cor_raca_nome
ORDER BY pct_cobertura_rede DESC;
