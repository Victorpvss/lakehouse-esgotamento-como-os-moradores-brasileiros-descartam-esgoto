# Lakehouse de Esgotamento Sanitário no Brasil (IBGE · Censo 2022)

Pipeline em arquitetura Medalhão (Landing Imutável → Bronze → Silver → Gold Validada) no **Databricks Free Edition** com **Unity Catalog** e **Databricks Asset Bundles (`databricks.yml`)**, consumindo a API pública de Agregados do IBGE (**Tabela 9397**, sem chave).

- **Pergunta de Negócio:** *Como os moradores brasileiros descartam o esgoto de casa por Região e UF no Censo 2022, qual a cobertura por rede coletora frente à adequação sanitária (incluindo fossa séptica não ligada à rede), e como esses dois indicadores variam por cor ou raça e número de banheiros?*

---

## 1. Principais Resultados na Gold

| Indicador (Brasil · Denominador: **202.083.020** moradores) | Moradores | % Brasil |
| :--- | ---: | ---: |
| **Cobertura por Rede** (`72110` Rede geral/pluvial + `72111` Fossa ligada à rede) | 126.325.822 | **62,51%** |
| **Adequação Sanitária** (`72110` + `72111` + `72112` Fossa séptica s/ rede) | 153.052.699 | **75,74%** |
| **Déficit Direto** (Precário: fossa rudimentar, vala, rio/mar, outra + Sem banheiro) | 49.030.321 | **24,26%** |

*Por Cor ou Raça declarada (Denominador: **202.075.856** moradores; exclui 7.164 sem declaração no Censo):* **Amarela** (`85,14%` rede / `91,79%` adeq.), **Branca** (`70,91%` / `83,54%`), **Preta** (`63,20%` / `74,99%`), **Parda** (`54,67%` / `68,88%`), **Indígena** (`18,74%` / `29,92%`).

![Composição por Grande Região](./docs/charts/01_regioes_adequacao.svg)

---

## 2. Arquitetura e Tabela de Decisões

```text
API IBGE 9397 ─▶ Landing Imutável (versao=<data>_<sha8>/dados.json)
                    │
                    ▼  [bronze_ingestao.py · Auto Loader · 5 tasks paralelas]
                 Bronze (saneamento.bronze.<regiao>_raw · com _lote_versao e modificacao_ibge)
                    │
                    ▼  [03_silver.py · lê só último _lote_versao · 3 regras DQ · MERGE · 5 tasks sequenciais]
                 Silver (saneamento.silver.moradores_esgotamento · 14.580 linhas)
                    │
                    ▼  [04_gold.sql · Staging -> FULL OUTER JOIN (5 regiões) -> assert_true -> Publicação]
                 Gold   (esgotamento_por_uf, indicadores_por_uf, esgotamento_por_cor_raca, banheiros_por_regiao)
```

| Decisão | Definição Adotada |
| :--- | :--- |
| **Fatia (`regiao`)** | 5 Grandes Regiões (`norte`, `nordeste`, `sudeste`, `sul`, `centro_oeste`), pois pedir 27 UFs juntas com todas as classificações retorna `HTTP 500`. |
| **Landing & Custo** | Arquivos imutáveis (`versao=<data>_<sha8>/dados.json`) evitam que o Auto Loader ignore sobrescritas; a Silver filtra apenas o `_lote_versao` mais recente antes do `explode`. |
| **Grão (Silver)** | 1 linha = 1 combinação única `(ano, uf_id, banheiro_id, esgotamento_id, idade_id, cor_raca_id)` (variáveis `382` e `1000382` pivotadas dentro do lote). |
| **Chave & Versão** | Chave composta do grão (`PRIMARY KEY` informativa + `enableChangeDataFeed = true`). `MERGE` compara `modificacao_ibge` (`/periodos` lido da Bronze), mexendo em **0 linhas** na repetição. |
| **Escopo (com contagens)** | Recorte em `idade = Total (95253)` (sem 22 faixas etárias) para caber no Free Edition. Na Silver (`14.580` linhas): mantém todas as linhas da API (`7.560` folhas 3D + `7.020` totais/subtotais sinalizados por `eh_categoria_folha`) e `2.904` células `"-"` convertidas para `0` (`eh_valor_traco`). Na Gold: filtra `cor_raca_id='95251'` para totais por UF (`202.083.020`) e `eh_categoria_folha=true` para cor/raça (`202.075.856`). Não mede renda nem urbano/rural (ausentes na tabela 9397). |
| **Data Quality (Silver)** | 1) Chave sem nulos/duplicatas; 2) Domínio numérico após `"-"` (`>= 0` e `%` em `[0, 100]`); 3) Soma das folhas Banheiro × Esgotamento == Total Oficial nas **27/27 UFs** (`divergencia = 0`). Todas falham o Job se violadas. |
| **Validação Gold** | Staging em `TEMPORARY VIEW`s conferido por `(ano, regiao)` via `FULL OUTER JOIN` exigindo **5 regiões por ano** (`assert_true`) antes do `CREATE OR REPLACE TABLE`. |

---

## 3. Como Executar (`databricks.yml` e Testes de Aceite)

```powershell
# 1. Clonar e entrar na branch com as correções (branches: main e feat/melhorias-e-validacao)
git clone https://github.com/Victorpvss/lakehouse-esgotamento-como-os-moradores-brasileiros-descartam-esgoto.git
cd lakehouse-esgotamento-como-os-moradores-brasileiros-descartam-esgoto
git checkout feat/melhorias-e-validacao

# 2. Autenticar CLI (Databricks Free Edition + Unity Catalog) e publicar bundle
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse
databricks bundle validate -p lakehouse
databricks bundle deploy -p lakehouse

# 3. Primeira carga completa e reexecução idempotente (MERGE = 0 linhas)
databricks bundle run pipeline_esgotamento -p lakehouse --params ano=2022,extrair=sim
databricks bundle run pipeline_esgotamento -p lakehouse --params ano=2022,extrair=nao

# 4. Rodar os dois testes de aceite (revisão v1->v2->repetição e falha sem substituir Gold)
python tests/run_acceptance_tests.py --profile lakehouse
```

> **Nota (Free Edition):** se seu workspace não permitir `CREATE CATALOG saneamento`, substitua `saneamento.` por `workspace.` nos notebooks antes do `deploy`.

---

## 4. Anexos (Aprofundamento Opcional)

- **Especificação e SQLs de conferência por camada:** [SPEC.md](./SPEC.md)
- **Análise detalhada dos indicadores e gráficos:** [ANALISE.md](./ANALISE.md) e [docs/charts/](./docs/charts)
- **Painel interativo (GitHub Pages / local):** [Abrir online](https://victorpvss.github.io/lakehouse-esgotamento-como-os-moradores-brasileiros-descartam-esgoto/) ou abrir [`docs/index.html`](./docs/index.html) no navegador.
