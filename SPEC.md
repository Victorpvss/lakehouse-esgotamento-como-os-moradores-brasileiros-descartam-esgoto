# SPEC — Lakehouse de Esgotamento Sanitário no Brasil (Censo IBGE 2022 · Tabela 9397)

> **Objetivo:** Construir um pipeline completo em arquitetura Medalhão (Landing → Bronze → Silver → Gold) no **Databricks Free Edition** com **Unity Catalog**, versionado no **GitHub** (via Git folder + VS Code) e orquestrado por **Databricks Asset Bundles (`databricks.yml`)**, usando exclusivamente a API pública de Agregados do IBGE (Tabela 9397 — Censo Demográfico 2022).

---

## 1. Pergunta de Negócio

**Pergunta principal:**
> *Como os moradores brasileiros descartam o esgoto de casa por Grande Região e UF no Censo 2022, quantos moradores vivem em domicílios com esgotamento adequado (rede geral/pluvial ou fossa séptica ligada à rede) versus formas precárias (fossa rudimentar, vala, rio/lago/mar ou sem banheiro/sanitário), e como esse acesso varia segundo cor ou raça e número de banheiros?*

**Perguntas derivadas (respondidas pelas tabelas Gold):**
1. **Panorama territorial (`gold.esgotamento_por_uf`):** Quantos moradores e qual o percentual de cada UF/Região em cada tipo de esgotamento sanitário (adequado vs. precário/inexistente)?
2. **Desigualdade demográfica (`gold.esgotamento_por_cor_raca`):** Quantos moradores de cada grupo de cor ou raça (`Branca`, `Preta`, `Amarela`, `Parda`, `Indígena`) têm acesso à rede geral/ligada à rede versus ausência de saneamento adequado por região?

---

## 2. Análise da API Escolhida (IBGE Agregados · Tabela 9397)

- **Endpoint de metadados:** `https://servicodados.ibge.gov.br/api/v3/agregados/9397/metadados`
- **Endpoint de períodos (versão):** `https://servicodados.ibge.gov.br/api/v3/agregados/9397/periodos`
  - Retorna: `[{"id":"2022","literals":["2022"],"modificacao":"23/02/2024"}]`
- **Endpoint de dados:**
  `https://servicodados.ibge.gov.br/api/v3/agregados/9397/periodos/{ano}/variaveis/382|1000382?localidades=N3[N2[{codigo_regiao}]]&classificacao=458[all]|11558[all]|86[all]`
- **Autenticação:** Pública, sem chave de API (`sem token`).

### Por que a API obriga a fatiar?
- A tabela 9397 cruza 4 classificações (`458` Banheiros: 9 categorias; `11558` Tipo de esgotamento: 10 categorias; `58` Idade: 22 categorias; `86` Cor ou raça: 6 categorias) × 27 UFs (`N3`) × 2 variáveis (`382` Pessoas e `1000382` %).
- Requisitar todas as UFs e todas as 4 classificações juntas ultrapassa o limite de células por requisição da API do IBGE e retorna **HTTP 500 (Internal Server Error)**.
- **Decisão de fatiamento e escopo:**
  - **Fatia natural (widget `regiao`):** As 5 Grandes Regiões do Brasil (`norte`, `nordeste`, `sudeste`, `sul`, `centro_oeste`), consultando as UFs de cada região (`N3[N2[1..5]]`).
  - **Recorte de classificações:** `458[all]` (Banheiro) × `11558[all]` (Esgotamento) × `86[all]` (Cor ou raça), mantendo `58[95253]` (Grupo de idade = Total).
  - **Volume resultante:** 27 UFs × 9 × 10 × 6 = **14.580 combinações por variável** (**29.160 registros no total** considerando variáveis `382` e `1000382`, ~4 MB de JSON no total). Cabe com folga na cota diária do Databricks Free Edition.

### Particularidades reais da API encontradas na exploração
1. **Totais e subtotais misturados às categorias folha:**
   - Em `11558` (Esgotamento), existem `46292` (`Total`, nível 0) e `46290` (`Rede geral, rede pluvial ou fossa ligada à rede`, nível 1, que soma `72110` + `72111`).
   - Em `458` (Banheiros), existem `72117` (`Total`, nível 0) e `12032` (`Tinham banheiro de uso exclusivo`, nível 1, que soma `12033..12036`).
   - Em `86` (Cor ou raça), existe `95251` (`Total`, nível 0).
   - **Risco crítico:** Somar diretamente sem filtrar gera **dupla/tripla contagem** da população!
2. **Células zeradas ou sem ocorrência vêm como `"-"`:**
   - O campo `serie["2022"]` retorna string numérica (`"70817809"`) ou `"-"` quando não há registros naquela célula.
3. **Diferença real do Censo em `Cor ou raça` ("Ignorado / Sem declaração"):**
   - Em `Banheiro` (`458`) × `Esgotamento` (`11558`) com `Cor ou raça = Total (95251)`, a soma das categorias folha bate **exatamente** com o Total Geral da UF (ex.: em SP, `44.117.616 = 44.117.616`, diferença `0`).
   - Já na dimensão `Cor ou raça` (`86`), o `Total (95251)` inclui moradores sem declaração de cor/raça que não aparecem nas 5 categorias declaradas (em SP, `44.117.616 - 44.115.357 = 2.259` moradores). **É dado real do IBGE, não erro de carga** — por isso cada Gold usa o filtro explícito adequado ao seu grão.

---

## 3. Arquitetura Medalhão & Unity Catalog

### Estrutura no Unity Catalog
- **Catálogo:** `saneamento`
- **Schemas:** `bronze`, `silver`, `gold`
- **Volumes (em `saneamento.bronze`):**
  - `/Volumes/saneamento/bronze/landing` — arquivos JSON brutos da API
  - `/Volumes/saneamento/bronze/checkpoints` — memória e schema do Auto Loader (um diretório por região, nunca compartilhado)

### Visão das Camadas

| Camada | Artefato / Tabela | Grão | Responsabilidade & Garantia |
| :--- | :--- | :--- | :--- |
| **Landing** | `/Volumes/saneamento/bronze/landing/esgotamento/{regiao}/ano={ano}/dados.json` | 1 arquivo JSON por `(regiao, ano)` | Resposta bruta da API byte a byte + controle separado em `_controle/` com `modificacao` (`/periodos`) e contagem esperada. |
| **Bronze** | `saneamento.bronze.{regiao}_raw` (ex.: `norte_raw`, `sudeste_raw`...) | 1 linha por variável da resposta JSON (2 linhas por arquivo: var `382` e `1000382`) | **Fidelidade e auditoria.** Auto Loader (`cloudFiles`, `availableNow=True`) com `_ingested_at`, `_source_file`, `_rescued_data`. Rodar 2x = 0 linhas novas. |
| **Silver** | `saneamento.silver.moradores_esgotamento` | 1 linha por `(ano, uf_id, banheiro_id, esgotamento_id, idade_id, cor_raca_id)` | **Contrato, limpeza, escopo e versão.** Schema explícito, `COMMENT` por coluna, pivot das variáveis `382` e `1000382`, flag `eh_categoria_folha`, `MERGE` idempotente com `modificacao_ibge` e Change Data Feed ligado. |
| **Gold 1** | `saneamento.gold.esgotamento_por_uf` | 1 linha por `(ano, regiao, uf_id, uf_nome, esgotamento_id)` (`banheiro_eh_folha AND esgotamento_eh_folha AND cor_raca_id = '95251'`) | **Resposta de negócio 1:** Distribuição oficial de todos os moradores e percentual por tipo de esgotamento e classe (`Adequado` vs. `Precário/Inexistente`) por UF e Região. |
| **Gold 2** | `saneamento.gold.esgotamento_por_cor_raca` | 1 linha por `(ano, regiao, cor_raca_id, esgotamento_grupo)` (`banheiro_eh_folha AND esgotamento_eh_folha AND cor_raca_eh_folha`) | **Resposta de negócio 2:** Acesso ao saneamento adequado vs. precário por cor ou raça declarada (`Branca`, `Preta`, `Amarela`, `Parda`, `Indígena`) e região. |
| **Gold 3 (Opcional)** | `saneamento.gold.banheiros_por_regiao` | 1 linha por `(ano, regiao, banheiro_id)` (`banheiro_eh_folha AND esgotamento_eh_folha AND cor_raca_id = '95251'`) | **Resposta complementar:** Existência e número de banheiros exclusivos por região. |

---

## 4. Contrato da Silver, `MERGE` e Data Quality

### Chave, Versão e Escopo (`saneamento.silver.moradores_esgotamento`)
- **Chave Primária (informativa no Unity Catalog + chave do `MERGE`):**
  `(ano, uf_id, banheiro_id, esgotamento_id, idade_id, cor_raca_id)`
- **Colunas principais do contrato:**
  - `ano INT`, `regiao STRING`, `uf_id STRING`, `uf_nome STRING`
  - `banheiro_id STRING`, `banheiro_nome STRING`, `banheiro_eh_folha BOOLEAN`
  - `esgotamento_id STRING`, `esgotamento_nome STRING`, `esgotamento_eh_folha BOOLEAN`, `esgotamento_adequacao STRING` (`Adequado`, `Semiadequado/Alternativa`, `Precário`, `Sem banheiro`, `Agregado/Total`)
  - `idade_id STRING`, `idade_nome STRING`
  - `cor_raca_id STRING`, `cor_raca_nome STRING`, `cor_raca_eh_folha BOOLEAN`
  - `moradores BIGINT` (variável `382`; `"-"` convertido para `0`)
  - `pct_total_uf DOUBLE` (variável `1000382`; `"-"` convertido para `0.0`)
  - `eh_valor_suprimido_ou_zero BOOLEAN` (`true` quando a API retornou `"-"`)
  - `eh_categoria_folha BOOLEAN` (`banheiro_eh_folha AND esgotamento_eh_folha AND cor_raca_eh_folha`)
  - `modificacao_ibge DATE` (campo `modificacao` do `/periodos`, convertido de `dd/MM/yyyy`)
  - `atualizado_em TIMESTAMP`
- **Propriedades da tabela:** `TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')`
- **Regra de `MERGE` (idempotência):**
  - `ON t.ano = s.ano AND t.uf_id = s.uf_id AND t.banheiro_id = s.banheiro_id AND t.esgotamento_id = s.esgotamento_id AND t.idade_id = s.idade_id AND t.cor_raca_id = s.cor_raca_id`
  - `WHEN MATCHED AND s.modificacao_ibge > t.modificacao_ibge THEN UPDATE SET *`
  - `WHEN NOT MATCHED THEN INSERT *`
  - **Garantia:** Se o IBGE não publicar revisão (`modificacao` continua `23/02/2024`), a 2ª execução altera **0 linhas**.
- **Decisão de Escopo (escrita e mensurável):**
  - Na Silver **mantemos** todas as linhas retornadas pela API (folhas + totais/subtotais) com as flags `banheiro_eh_folha`, `esgotamento_eh_folha`, `cor_raca_eh_folha` e `eh_categoria_folha`, registrando a contagem exata de linhas folha vs. agregadas. As tabelas Gold aplicam o filtro explícito de escopo (`cor_raca_id = '95251'` para totais populacionais por UF; `cor_raca_eh_folha = true` para análise por cor ou raça declarada) evitando dupla contagem, enquanto os totais da Silver servem de prova real na reconciliação matemática.

### Regras de Data Quality na Silver (mínimo 3, baseadas no dado real)
Cada regra deve imprimir **quantas linhas a violam** e **a ação tomada**:
1. **Regra 1 — Integridade da chave composta (Nulos e Duplicidade):**
   - Nenhuma coluna da chave `(ano, uf_id, banheiro_id, esgotamento_id, idade_id, cor_raca_id)` pode ser `NULL`, e não pode haver duplicatas antes do `MERGE`.
   - **Ação:** **Falha o Job** (`raise ValueError`), pois impede um `MERGE` determinístico.
2. **Regra 2 — Domínio numérico após tratamento de `"-"` e ausência de negativos:**
   - Na API 9397, células sem ocorrência vêm como `"-"`. Após conversão (`"-"` → `0` com `eh_valor_suprimido_ou_zero = true`), `moradores >= 0` e `0.0 <= pct_total_uf <= 100.0`, sem strings inválidas não tratadas (ex.: `"X"`, `".."`).
   - **Ação:** Exibe contagem de linhas com `"-"` (dado esperado do IBGE, mantido como `0` e marcado) e **falha o Job** se houver `moradores < 0` ou valor não-numérico inesperado.
3. **Regra 3 — Consistência Hierárquica IBGE (Folhas de Banheiro × Esgotamento == Total da API):**
   - Para cada UF, `SUM(moradores)` onde `banheiro_eh_folha = true AND esgotamento_eh_folha = true AND cor_raca_id = '95251'` deve ser exatamente igual ao registro `Total` da API (`banheiro_id='72117' AND esgotamento_id='46292' AND cor_raca_id='95251'`). Já a diferença entre `Total (95251)` e a soma das 5 categorias declaradas de `cor_raca` (`>= 0`) é impressa como métrica informativa de *sem declaração*.
   - **Ação:** **Falha o Job** se qualquer UF tiver divergência `!= 0` em Banheiro × Esgotamento; apenas **registra em log** a parcela *sem declaração* de cor ou raça (dado real do Censo).

---

## 5. Comandos SQL de Conferência entre Camadas (Divergência Zero)

Execute estes comandos a cada mudança de camada para provar que nenhuma linha foi perdida ou duplicada.

### Transição 1: Landing / API → Bronze (`02` / `bronze_ingestao`)
> Conferir se cada região tem as 2 variáveis (`382` e `1000382`) e se a quantidade de séries na Bronze bate com o esperado pela API (ex.: `norte`: 7 UFs × 540 = 3.780 séries por variável).

```sql
-- Conferência por tabela Bronze (exemplo: sudeste_raw; repetir ou unir as 5 regiões)
SELECT
  'sudeste' AS regiao,
  count(*) AS arquivos_linhas_raw,
  count_if(_rescued_data IS NOT NULL) AS linhas_com_rescued_data,
  sum(size(resultados)) AS total_combinacoes_classif,
  sum(aggregate(resultados, 0, (acc, r) -> acc + size(r.series))) AS total_series_na_bronze
FROM saneamento.bronze.sudeste_raw;
```

### Transição 2: Bronze → Silver (`03_silver`)
> Conferir se a quantidade de combinações únicas por UF e o total de moradores por região batem exatamente entre a Bronze (filtrando variável `382` e categorias Total) e a Silver.

```sql
-- 2A. Contagem de linhas por região na Silver vs esperado (27 UFs * 540 combinações = 14.580 linhas)
SELECT
  regiao,
  count(DISTINCT uf_id) AS qtd_ufs,
  count(*) AS total_linhas_silver,
  count_if(eh_categoria_folha) AS linhas_folha,
  count_if(NOT eh_categoria_folha) AS linhas_totais_subtotais,
  count_if(eh_valor_suprimido_ou_zero) AS celulas_com_traco
FROM saneamento.silver.moradores_esgotamento
GROUP BY regiao
ORDER BY regiao;

-- 2B. Reconciliação matemática Silver: Total da API vs Soma Banheiro x Esgotamento (folhas) por UF
WITH total_api AS (
  SELECT uf_id, uf_nome, moradores AS moradores_total_api
  FROM saneamento.silver.moradores_esgotamento
  WHERE banheiro_id = '72117' AND esgotamento_id = '46292' AND cor_raca_id = '95251'
),
soma_folhas_uf AS (
  SELECT uf_id, sum(moradores) AS moradores_soma_folhas
  FROM saneamento.silver.moradores_esgotamento
  WHERE banheiro_eh_folha = true
    AND esgotamento_eh_folha = true
    AND cor_raca_id = '95251'
  GROUP BY uf_id
)
SELECT
  t.uf_id,
  t.uf_nome,
  t.moradores_total_api,
  s.moradores_soma_folhas,
  (t.moradores_total_api - s.moradores_soma_folhas) AS divergencia,
  (t.moradores_total_api = s.moradores_soma_folhas) AS bate
FROM total_api t
JOIN soma_folhas_uf s USING (uf_id)
ORDER BY abs(t.moradores_total_api - s.moradores_soma_folhas) DESC, t.uf_id;
```

### Transição 3: Silver → Gold (`04_gold`)
> Conferir se a soma de moradores em **cada** tabela Gold bate exatamente com o respectivo recorte na Silver (`divergencia = 0` e `bate = true`).

```sql
-- Conferência única da Silver contra as duas tabelas Gold por região
WITH s_uf AS (
  SELECT regiao, sum(moradores) AS silver_total_oficial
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
g1 AS (
  SELECT regiao, sum(moradores) AS na_gold_uf
  FROM saneamento.gold.esgotamento_por_uf
  GROUP BY regiao
),
g2 AS (
  SELECT regiao, sum(moradores) AS na_gold_cor_raca
  FROM saneamento.gold.esgotamento_por_cor_raca
  GROUP BY regiao
)
SELECT
  s_uf.regiao,
  s_uf.silver_total_oficial,
  g1.na_gold_uf,
  (s_uf.silver_total_oficial = g1.na_gold_uf) AS bate_uf,
  s_cor.silver_cor_declarada,
  g2.na_gold_cor_raca,
  (s_cor.silver_cor_declarada = g2.na_gold_cor_raca) AS bate_cor_raca
FROM s_uf
JOIN s_cor USING (regiao)
JOIN g1 USING (regiao)
JOIN g2 USING (regiao)
ORDER BY s_uf.regiao;
```

---

## 6. Estrutura do Repositório e Orquestração (`databricks.yml`)

```text
Projeto-esgotamento-sanitário-como-os-moradores-brasileiros-descartam-o-esgoto-de-casa/
├── README.md
├── SPEC.md
├── databricks.yml
└── notebooks/
    ├── bronze_ingestao.py    # Parametrizado: widgets regiao, ano, extrair
    ├── 03_silver.py          # Parametrizado: widget regiao; contrato, DQ e MERGE
    └── 04_gold.sql           # SQL puro: CREATE OR REPLACE das Golds + conferência
```

### Desenho do Job no `databricks.yml`
- **Parâmetros no nível do Job:** `ano: "2022"`, `extrair: "nao"` (default `nao` para reprocessamento seguro no Job; `sim` na 1ª carga ou atualização).
- **`max_concurrent_runs: 1`**
- **Tasks & `depends_on`:**
  1. `bronze_norte`, `bronze_nordeste`, `bronze_sudeste`, `bronze_sul`, `bronze_centro_oeste` — rodam **em paralelo**, todas usando `./notebooks/bronze_ingestao.py` com `base_parameters: { regiao: "<regiao>" }`.
  2. `silver_norte` (`depends_on: [bronze_norte]`) → `silver_nordeste` (`depends_on: [bronze_nordeste, silver_norte]`) → `silver_sudeste` (`depends_on: [bronze_sudeste, silver_nordeste]`) → `silver_sul` (`depends_on: [bronze_sul, silver_sudeste]`) → `silver_centro_oeste` (`depends_on: [bronze_centro_oeste, silver_sul]`) — rodam **em sequência** na Silver para evitar `ConcurrentAppendException` no `MERGE` da mesma tabela `silver.moradores_esgotamento`.
  3. `gold` (`depends_on: [silver_centro_oeste]`) — roda `./notebooks/04_gold.sql` e valida a reconciliação final.

---

## 7. Passo a Passo de Execução (Databricks + VS Code + GitHub)

1. **Preparar GitHub & VS Code:**
   - Inicializar o repositório local (`git init`), criar o repositório **público** no GitHub e configurar um *Fine-grained Personal Access Token* com permissão apenas de `Contents: Read and write` para este repositório.
   - Fazer o 1º commit inicial com `README.md` e `SPEC.md`.
2. **Preparar Databricks Free Edition & Unity Catalog:**
   - Criar conta/workspace no Databricks Free Edition.
   - No **SQL Editor**, criar catálogo, schemas e volumes com `IF NOT EXISTS`:
     ```sql
     CREATE CATALOG IF NOT EXISTS saneamento;
     CREATE SCHEMA IF NOT EXISTS saneamento.bronze;
     CREATE SCHEMA IF NOT EXISTS saneamento.silver;
     CREATE SCHEMA IF NOT EXISTS saneamento.gold;
     CREATE VOLUME IF NOT EXISTS saneamento.bronze.landing;
     CREATE VOLUME IF NOT EXISTS saneamento.bronze.checkpoints;
     ```
   - Vincular o GitHub em **Settings → Linked accounts → Git integration** e criar o **Git folder** no Workspace apontando para o repositório.
3. **Implementar e testar a Bronze (`notebooks/bronze_ingestao.py`):**
   - Criar widgets `regiao`, `ano`, `extrair`.
   - Consultar `/periodos` (pegar `modificacao`) e `/variaveis/382|1000382?...` por região, salvar na `landing` apenas se `extrair == "sim"`, conferir contagem de registros recebidos vs esperados e carregar com Auto Loader (`cloudFiles`, `multiLine=true`, `inferColumnTypes=true`, `availableNow=True`).
   - Rodar a conferência SQL da Transição 1. Commitar no Git.
4. **Implementar e testar a Silver (`notebooks/03_silver.py`):**
   - Criar tabela `saneamento.silver.moradores_esgotamento` com schema explícito, `COMMENT` em todas as colunas, `PRIMARY KEY` informativa e `delta.enableChangeDataFeed = true`.
   - Explodir `resultados` e `series`, pivotar variáveis `382` e `1000382`, converter tipos (`"-"` → `0`), calcular `eh_categoria_folha`, executar as 3 regras de Data Quality imprimindo violações, deduplicar por chave e executar `MERGE`.
   - Rodar para uma região, rodar de novo (confirmar 0 linhas alteradas) e depois rodar para todas as 5 regiões. Rodar a conferência SQL da Transição 2. Commitar no Git.
5. **Implementar e testar a Gold (`notebooks/04_gold.sql`):**
   - Criar `gold.esgotamento_por_uf` e `gold.esgotamento_por_cor_raca` com `CREATE OR REPLACE TABLE` e `COMMENT`, filtrando `eh_categoria_folha = true`.
   - Rodar a conferência SQL da Transição 3. Commitar no Git.
6. **Criar e rodar o Asset Bundle (`databricks.yml`) pelo VS Code / Terminal:**
   - Instalar a Databricks CLI (`winget install Databricks.DatabricksCLI`), autenticar (`databricks auth login --host https://<workspace>.cloud.databricks.com --profile saneamento`).
   - Escrever `databricks.yml`, rodar `databricks bundle validate -p saneamento`, `databricks bundle deploy -p saneamento` e `databricks bundle run pipeline_esgotamento -p saneamento`.
   - Commitar `databricks.yml` e atualizar o `README.md` com os resultados reais obtidos.

---

## 8. Dois Testes Finais para Validar Tudo

### Teste 1 — Teste de Idempotência Ponta a Ponta (Execução Repetida)
- **Como executar:** Após a primeira execução bem-sucedida (`extrair="sim"`), execute o Job novamente pelo terminal com:
  ```powershell
  databricks bundle run pipeline_esgotamento -p saneamento --params ano=2022,extrair=nao
  ```
  *(ou rode com `extrair="sim"` sem mudança na API)*.
- **Critério de aprovação:**
  - Todas as 11 tasks do Job terminam verdes (`SUCCESS`).
  - Na Bronze (`DESCRIBE HISTORY`), nenhuma versão nova de dados é gravada (0 arquivos novos lidos pelo Auto Loader).
  - Na Silver (`DESCRIBE HISTORY` / saída da task), os 5 `MERGE`s reportam `num_affected_rows = 0`, `num_updated_rows = 0`, `num_inserted_rows = 0`.
  - Na Gold, as contagens permanecem idênticas.

### Teste 2 — Teste de Reconciliação SQL e Data Quality entre Camadas
- **Como executar:** No **SQL Editor** do Databricks, execute as consultas da **Seção 5 (Transições 1, 2 e 3)** e verifique os logs das 3 regras de Data Quality do `03_silver.py`.
- **Critério de aprovação:**
  - **Bronze:** `_rescued_data` nulo em todas as linhas; 5 regiões carregadas.
  - **Silver:** 27 UFs, 14.580 linhas totais (`27 × 9 × 10 × 6`); Regra 1 (0 nulos/duplicatas na chave); Regra 2 (0 valores `< 0` ou inválidos); Regra 3 (`divergencia = 0` e `bate = true` entre `moradores_total_api` e a soma das folhas de Banheiro × Esgotamento em todas as 27 UFs).
  - **Gold:** `bate_uf = true` e `bate_cor_raca = true` em todas as 5 regiões comparando `esgotamento_por_uf` e `esgotamento_por_cor_raca` contra a Silver.
