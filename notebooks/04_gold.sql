-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold — Tabelas Analíticas de Esgotamento Sanitário (IBGE 9397)
-- MAGIC
-- MAGIC Camada puramente em SQL, recriada de forma atômica (`CREATE OR REPLACE TABLE`) a partir de `saneamento.silver.moradores_esgotamento`.
-- MAGIC Inclui conferência matemática obrigatória contra a Silver usando `assert_true`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Gold: Esgotamento Sanitário por UF e Região (`gold.esgotamento_por_uf`)

-- COMMAND ----------

CREATE OR REPLACE TABLE saneamento.gold.esgotamento_por_uf
COMMENT 'Moradores por UF, região e tipo de esgotamento sanitário (Censo 2022, tabela IBGE 9397). Filtra categorias folha de banheiro e esgotamento com cor_raca_id=95251 (Total) para bater 100% com a população oficial sem dupla contagem.'
AS
SELECT
  ano,
  regiao,
  uf_id,
  uf_nome,
  esgotamento_id,
  esgotamento_nome,
  esgotamento_adequacao,
  sum(moradores) AS moradores,
  round(100.0 * sum(moradores) / sum(sum(moradores)) OVER (PARTITION BY ano, uf_id), 2) AS pct_na_uf
FROM saneamento.silver.moradores_esgotamento
WHERE banheiro_eh_folha = true
  AND esgotamento_eh_folha = true
  AND cor_raca_id = '95251'
GROUP BY ALL
ORDER BY ano, regiao, uf_id, moradores DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · Gold: Acesso ao Esgotamento por Cor ou Raça e Região (`gold.esgotamento_por_cor_raca`)

-- COMMAND ----------

CREATE OR REPLACE TABLE saneamento.gold.esgotamento_por_cor_raca
COMMENT 'Moradores por região, cor/raça declarada e grupo de adequação do esgotamento (Censo 2022, IBGE 9397). Filtra eh_categoria_folha=true (exclui totais e subtotais; não inclui moradores sem declaração de cor/raça).'
AS
SELECT
  ano,
  regiao,
  cor_raca_id,
  cor_raca_nome,
  esgotamento_adequacao,
  sum(moradores) AS moradores,
  round(100.0 * sum(moradores) / sum(sum(moradores)) OVER (PARTITION BY ano, regiao, cor_raca_id), 2) AS pct_na_cor_raca_regiao
FROM saneamento.silver.moradores_esgotamento
WHERE eh_categoria_folha = true
GROUP BY ALL
ORDER BY ano, regiao, cor_raca_id, moradores DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Gold: Existência e Número de Banheiros por Região (`gold.banheiros_por_regiao`)

-- COMMAND ----------

CREATE OR REPLACE TABLE saneamento.gold.banheiros_por_regiao
COMMENT 'Moradores por região e disponibilidade/número de banheiros exclusivos no domicílio (Censo 2022, IBGE 9397). Filtra folhas de banheiro e esgotamento com cor_raca_id=95251 (Total).'
AS
SELECT
  ano,
  regiao,
  banheiro_id,
  banheiro_nome,
  sum(moradores) AS moradores,
  round(100.0 * sum(moradores) / sum(sum(moradores)) OVER (PARTITION BY ano, regiao), 2) AS pct_na_regiao
FROM saneamento.silver.moradores_esgotamento
WHERE banheiro_eh_folha = true
  AND esgotamento_eh_folha = true
  AND cor_raca_id = '95251'
GROUP BY ALL
ORDER BY ano, regiao, moradores DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Conferência Silver vs. Todas as Golds (Divergência Zero)

-- COMMAND ----------

WITH s_oficial AS (
  SELECT regiao, sum(moradores) AS silver_oficial
  FROM saneamento.silver.moradores_esgotamento
  WHERE banheiro_eh_folha = true
    AND esgotamento_eh_folha = true
    AND cor_raca_id = '95251'
  GROUP BY regiao
),
s_cor AS (
  SELECT regiao, sum(moradores) AS silver_cor_declarada
  FROM saneamento.silver.moradores_esgotamento
  WHERE eh_categoria_folha = true
  GROUP BY regiao
),
g_uf AS (
  SELECT regiao, sum(moradores) AS gold_uf
  FROM saneamento.gold.esgotamento_por_uf
  GROUP BY regiao
),
g_cor AS (
  SELECT regiao, sum(moradores) AS gold_cor_raca
  FROM saneamento.gold.esgotamento_por_cor_raca
  GROUP BY regiao
),
g_banh AS (
  SELECT regiao, sum(moradores) AS gold_banheiros
  FROM saneamento.gold.banheiros_por_regiao
  GROUP BY regiao
)
SELECT
  s_oficial.regiao,
  s_oficial.silver_oficial,
  g_uf.gold_uf,
  g_banh.gold_banheiros,
  s_cor.silver_cor_declarada,
  g_cor.gold_cor_raca,
  (s_oficial.silver_oficial = g_uf.gold_uf) AS bate_uf,
  (s_oficial.silver_oficial = g_banh.gold_banheiros) AS bate_banheiros,
  (s_cor.silver_cor_declarada = g_cor.gold_cor_raca) AS bate_cor_raca
FROM s_oficial
JOIN s_cor USING (regiao)
JOIN g_uf USING (regiao)
JOIN g_cor USING (regiao)
JOIN g_banh USING (regiao)
ORDER BY s_oficial.regiao;

-- COMMAND ----------

-- Falha o Job automaticamente se houver qualquer divergência entre Silver e Gold
SELECT assert_true(
  bool_and(
    s_oficial.silver_oficial = g_uf.gold_uf
    AND s_oficial.silver_oficial = g_banh.gold_banheiros
    AND s_cor.silver_cor_declarada = g_cor.gold_cor_raca
  )
) AS reconciliacao_ok
FROM (
  SELECT regiao, sum(moradores) AS silver_oficial
  FROM saneamento.silver.moradores_esgotamento
  WHERE banheiro_eh_folha = true AND esgotamento_eh_folha = true AND cor_raca_id = '95251'
  GROUP BY regiao
) s_oficial
JOIN (
  SELECT regiao, sum(moradores) AS silver_cor_declarada
  FROM saneamento.silver.moradores_esgotamento
  WHERE eh_categoria_folha = true
  GROUP BY regiao
) s_cor USING (regiao)
JOIN (SELECT regiao, sum(moradores) AS gold_uf FROM saneamento.gold.esgotamento_por_uf GROUP BY regiao) g_uf USING (regiao)
JOIN (SELECT regiao, sum(moradores) AS gold_cor_raca FROM saneamento.gold.esgotamento_por_cor_raca GROUP BY regiao) g_cor USING (regiao)
JOIN (SELECT regiao, sum(moradores) AS gold_banheiros FROM saneamento.gold.banheiros_por_regiao GROUP BY regiao) g_banh USING (regiao);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5 · Respostas às Perguntas de Negócio

-- COMMAND ----------

-- Pergunta 1: Panorama nacional por adequação do esgotamento
SELECT
  esgotamento_adequacao,
  sum(moradores) AS moradores_brasil,
  round(100.0 * sum(moradores) / sum(sum(moradores)) OVER (), 2) AS pct_brasil
FROM saneamento.gold.esgotamento_por_uf
GROUP BY esgotamento_adequacao
ORDER BY moradores_brasil DESC;

-- COMMAND ----------

-- Pergunta 2: Percentual com esgotamento Adequado por cor ou raça no Brasil
SELECT
  cor_raca_nome,
  sum(moradores) AS total_moradores,
  sum(CASE WHEN esgotamento_adequacao = 'Adequado' THEN moradores ELSE 0 END) AS moradores_adequado,
  round(
    100.0 * sum(CASE WHEN esgotamento_adequacao = 'Adequado' THEN moradores ELSE 0 END) / sum(moradores),
    2
  ) AS pct_adequado
FROM saneamento.gold.esgotamento_por_cor_raca
GROUP BY cor_raca_nome
ORDER BY pct_adequado DESC;
