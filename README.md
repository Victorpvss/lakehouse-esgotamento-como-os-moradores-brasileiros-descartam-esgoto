# Lakehouse de Esgotamento Sanitário no Brasil (IBGE · Censo 2022)

Pipeline completo em arquitetura Medalhão (Landing Imutável → Bronze → Silver → Gold Validada) construído no **Databricks Free Edition** com **Unity Catalog**, orquestrado via **Databricks Asset Bundles (`databricks.yml`)**, usando a API pública de Agregados do IBGE (Tabela **9397**).

> **Painel Interativo:** [Abrir apresentação interativa no navegador (GitHub Pages)](https://victorpvss.github.io/lakehouse-esgotamento-como-os-moradores-brasileiros-descartam-esgoto/)  
> *(Caso prefira rodar offline após clonar o repositório, abra [`docs/index.html`](./docs/index.html) direto no navegador — ele traz filtros por região, ordenação das 27 UFs e alternância entre os indicadores sobre o snapshot consolidado da camada Gold.)*

---

## 1. A API e a Pergunta de Negócio

- **Fonte:** API de Agregados do IBGE (Censo Demográfico 2022 — Tabela **9397**):
  - Metadados: `https://servicodados.ibge.gov.br/api/v3/agregados/9397/metadados`
  - Períodos (versão): `https://servicodados.ibge.gov.br/api/v3/agregados/9397/periodos` (`modificacao = 23/02/2024`)
  - Autenticação: pública (sem chave de API).
- **Pergunta de Negócio:**
  > *Como os moradores brasileiros descartam o esgoto de casa por Grande Região e UF no Censo 2022, qual a cobertura por rede coletora em comparação à adequação sanitária (incluindo fossa séptica não ligada à rede), e como esses dois indicadores variam segundo cor ou raça e número de banheiros?*

### Principais Resultados Obtidos na Camada Gold

| Indicador (Brasil · Denominador: **202.083.020** moradores) | Moradores | % Brasil |
| :--- | ---: | ---: |
| **Cobertura por Rede** (`72110` Rede geral/pluvial + `72111` Fossa ligada à rede) | 126.325.822 | **62,51%** |
| **Fossa séptica não ligada à rede** (`72112`) | 26.726.877 | **13,23%** |
| **Adequação Sanitária** (`72110` + `72111` + `72112`) | 153.052.699 | **75,74%** |
| **Déficit Direto** (Precário: fossa rudimentar, vala, rio/mar, outra + Sem banheiro) | 49.030.321 | **24,26%** |

*Por Cor ou Raça declarada (Denominador: **202.075.856** moradores; exclui 7.164 sem declaração no Censo 2022):*

| Cor ou Raça Declarada | Denominador | Cobertura por Rede (%) | Adequação Sanitária (%) | Déficit Direto (%) |
| :--- | ---: | ---: | ---: | ---: |
| **Amarela** | 845.845 | 85,14% | 91,79% | 8,21% |
| **Branca** | 87.880.356 | 70,91% | 83,54% | 16,46% |
| **Preta** | 20.517.410 | 63,20% | 74,99% | 25,01% |
| **Parda** | 91.613.309 | 54,67% | 68,88% | 31,12% |
| **Indígena** | 1.218.936 | 18,74% | 29,92% | 70,08% |

### Visualização e Análise Completa

![Composição por Grande Região](./docs/charts/01_regioes_adequacao.svg)

![Extremos Estaduais](./docs/charts/02_extremos_ufs.svg)

![Desigualdade Racial](./docs/charts/03_desigualdade_cor_raca.svg)

> Veja os rankings revisados pelos dois indicadores e os limites analíticos do recorte (sem variáveis de renda/urbano-rural na tabela 9397) em [ANALISE.md](./ANALISE.md).

---

## 2. Desenho das Camadas (Unity Catalog: `saneamento`)

```text
API IBGE 9397 ──▶ Landing Imutável (/Volumes/.../landing/esgotamento/<regiao>/ano=2022/versao=<data>_<sha8>/dados.json)
                     │
                     ▼  [notebooks/bronze_ingestao.py · Auto Loader · 5 tasks em paralelo]
                  Bronze (saneamento.bronze.<regiao>_raw · com modificacao_ibge e _lote_versao)
                     │
                     ▼  [notebooks/03_silver.py · Contrato + 3 Regras DQ + MERGE · 5 tasks sequenciais]
                  Silver (saneamento.silver.moradores_esgotamento · cobertura_rede + adequacao_sanitaria)
                     │
                     ▼  [notebooks/04_gold.sql · Staging -> FULL OUTER JOIN (5 regiões) -> assert_true -> Publicação]
                  Gold   (esgotamento_por_uf, indicadores_por_uf, esgotamento_por_cor_raca, banheiros_por_regiao)
```

---

## 3. Decisões de Arquitetura

- **Fatiamento natural (`regiao`):** Requisitar todas as 27 UFs com as 4 classificações juntas retorna `HTTP 500` na API do IBGE. O notebook `bronze_ingestao.py` recebe `regiao` (`norte`, `nordeste`, `sudeste`, `sul`, `centro_oeste`), `ano` e `extrair`.
- **Arquivos imutáveis na Landing (`versao=<mod_iso>_<sha8>/dados.json`):** Evita que uma retificação da fonte sobrescreva o mesmo `dados.json` (o que faria o Auto Loader ignorar a mudança com `allowOverwrites = false`). A data de revisão e o lote (`modificacao_ibge`, `_lote_versao`) são extraídos direto do `_metadata.file_path` para dentro da Bronze, eliminando arquivos de controle paralelos.
- **Indicadores separados na Silver e Gold:** Separa explicitamente **Cobertura por Rede** (`72110` + `72111`) de **Adequação Sanitária** (que inclui fossa séptica não ligada à rede `72112`), com flags `eh_ligado_rede` e `eh_adequado_sanitario`.
- **Grão, Chave e Versão (`MERGE` na Silver):** Grão `(ano, uf_id, banheiro_id, esgotamento_id, idade_id, cor_raca_id)` (14.580 linhas ao todo nas 27 UFs). Pivot feito dentro de cada `_lote_versao` antes da deduplicação por `modificacao_ibge` mais recente. `MERGE` atualiza somente quando `s.modificacao_ibge > t.modificacao_ibge`, com `delta.enableChangeDataFeed = true`.
- **Validação em Staging antes de publicar a Gold (`04_gold.sql`):** As tabelas Gold são montadas primeiro em `TEMPORARY VIEW`s, conferidas por `(ano, regiao)` via **`FULL OUTER JOIN`** exigindo explicitamente as **5 regiões esperadas** por ano, validadas com `assert_true(...)` e **só então** publicadas via `CREATE OR REPLACE TABLE`.
- **Orquestração sequencial na Silver (`databricks.yml`):** 5 Bronze em paralelo → 5 Silver em sequência (`depends_on`, evitando `ConcurrentAppendException`) → 1 Gold.

---

## 4. Regras de Data Quality (`notebooks/03_silver.py`)

1. **Regra 1 — Integridade da chave composta:** Zero nulos e zero duplicidades em `(ano, uf_id, banheiro_id, esgotamento_id, idade_id, cor_raca_id)`. **Ação:** Falha o Job (`0` violações).
2. **Regra 2 — Tratamento de `"-"` e domínio numérico:** Células sem ocorrência vêm como `"-"` (**2.904 células** nas 5 regiões) → convertidas para `0` com `eh_valor_traco = true`, validando `moradores >= 0` e `0 <= pct_total_uf <= 100`. **Ação:** Falha o Job se inválido (`0` violações).
3. **Regra 3 — Reconciliação Hierárquica por UF:** Soma das folhas de Banheiro × Esgotamento (`cor_raca_id = '95251'`) igual ao Total Oficial da API em todas as **27 UFs**. **Ação:** Falha o Job se divergência `!= 0` (**27/27 UFs com divergência = 0**).

---

## 5. Testes de Aceite Executados (`tests/run_acceptance_tests.py`)

1. **Teste de Aceite 1 — Revisão da fonte (v1 → v2 → repetição da v2):**
   - Publicado lote imutável sintético `v2` (`2026-12-10_b761cf40`) na landing do Sul com `+1.000` moradores em rede geral de Santa Catarina.
   - Auto Loader ingeriu o novo arquivo (`sul_raw`: `2` → `4` linhas), Silver `MERGE` atualizou SC e Gold refletiu `4.055.136` → `4.056.136`.
   - Ao repetir a mesma `v2`, Bronze permaneceu com `4` linhas, os 5 `MERGE`s registraram **`0` inseridas / `0` atualizadas / `0` removidas** e Gold permaneceu inalterada. Ao final, os dados oficiais (`v1`) foram restaurados.
2. **Teste de Aceite 2 — Falha de validação sem substituir a Gold publicada:**
   - Retirada a região `sul` na entrada da validação de staging da Gold (`FULL OUTER JOIN` + exigência de 5 regiões).
   - A validação falhou (`state = FAILED` no `assert_true`), mantendo `saneamento.gold.esgotamento_por_uf` intacta na mesma versão Delta (`version = 3`, `5` regiões, `202.083.020` moradores).

---

## 6. Estrutura do Repositório e Branches

- **Branches:** `main` (versão inicial completa do pipeline e documentação) e `feat/melhorias-e-validacao` (5 commits com landing imutável, separação dos dois indicadores, staging na Gold antes de publicar, testes de aceite e atualização da análise/documentação).

```text
.
├── databricks.yml                 # Definição do Asset Bundle e do Job (11 tasks)
├── notebooks/
│   ├── bronze_ingestao.py         # Extração imutável da API IBGE + Auto Loader (Bronze)
│   ├── 03_silver.py               # Contrato, 2 indicadores, 3 regras DQ e MERGE
│   └── 04_gold.sql                # Staging, FULL OUTER JOIN (5 regiões), assert_true e publicação Gold
├── tests/
│   └── run_acceptance_tests.py    # Testes de aceite 1 (revisão v2) e 2 (falha de validação)
├── docs/
│   ├── index.html                 # Painel interativo standalone (GitHub Pages / uso local)
│   └── charts/                    # Gráficos SVG gerados a partir das tabelas Gold
├── ANALISE.md                     # Interpretação detalhada com os dois indicadores
├── SPEC.md                        # Especificação técnica e SQLs de conferência
└── README.md                      # Visão geral, decisões e guia de execução
```

---

## 7. Como Executar do Zero (Databricks + VS Code + CLI)

### Pré-requisitos
- Conta no **Databricks Free Edition** (com Unity Catalog habilitado).
- **Git** instalado e **Databricks CLI (`>= 0.218`)** instalada (no Windows: `winget install Databricks.DatabricksCLI`).

### Passo a passo
```powershell
# 1. Clonar o repositório e escolher a branch mais recente
git clone https://github.com/Victorpvss/lakehouse-esgotamento-como-os-moradores-brasileiros-descartam-esgoto.git
cd lakehouse-esgotamento-como-os-moradores-brasileiros-descartam-esgoto
git checkout feat/melhorias-e-validacao

# 2. Autenticar a Databricks CLI no seu workspace
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse

# 3. Validar e publicar o Asset Bundle
databricks bundle validate -p lakehouse
databricks bundle deploy -p lakehouse

# 4. Primeira carga completa (API IBGE -> Landing imutável -> Bronze -> Silver -> Gold)
databricks bundle run pipeline_esgotamento -p lakehouse --params ano=2022,extrair=sim

# 5. Reexecução idempotente (lê a landing existente; MERGE altera 0 linhas)
databricks bundle run pipeline_esgotamento -p lakehouse --params ano=2022,extrair=nao

# 6. (Opcional) Executar os dois testes de aceite no Databricks
python tests/run_acceptance_tests.py --profile lakehouse
```

> **Nota sobre catálogo no Free Edition:** os notebooks utilizam o catálogo próprio `saneamento`. Caso o seu workspace gratuito não permita `CREATE CATALOG`, substitua `saneamento.` por `workspace.` nos três notebooks antes do `deploy`.

### Conferência rápida pós-execução (SQL Editor)
```sql
SELECT
  regiao,
  sum(moradores_total_uf) AS denominador_moradores,
  round(100.0 * sum(moradores_cobertura_rede) / sum(moradores_total_uf), 2) AS pct_cobertura_rede,
  round(100.0 * sum(moradores_adequacao_sanitaria) / sum(moradores_total_uf), 2) AS pct_adequacao_sanitaria
FROM saneamento.gold.indicadores_por_uf
GROUP BY regiao
ORDER BY pct_cobertura_rede DESC;
```

Consulte também a especificação técnica e os SQLs de reconciliação entre camadas em [SPEC.md](./SPEC.md).
