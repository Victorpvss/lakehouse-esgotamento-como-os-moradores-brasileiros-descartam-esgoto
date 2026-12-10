# Lakehouse de Esgotamento Sanitário no Brasil (IBGE · Censo 2022)

Pipeline completo em arquitetura Medalhão (Landing → Bronze → Silver → Gold) construído no **Databricks Free Edition** com **Unity Catalog**, orquestrado via **Databricks Asset Bundles (`databricks.yml`)**, usando a API pública de Agregados do IBGE (Tabela **9397**).

> **Painel Interativo:** [Abrir apresentação interativa no navegador (GitHub Pages)](https://victorpvss.github.io/lakehouse-esgotamento-como-os-moradores-brasileiros-descartam-esgoto/)  
> *(Caso prefira rodar offline após clonar o repositório, basta abrir o arquivo [`docs/index.html`](./docs/index.html) direto no navegador — ele traz filtros por região e ordenação das 27 UFs sobre o snapshot consolidado da camada Gold.)*

---

## 1. A API e a Pergunta de Negócio

- **Fonte:** API de Agregados do IBGE (Censo Demográfico 2022 — Tabela **9397**):
  - Metadados: `https://servicodados.ibge.gov.br/api/v3/agregados/9397/metadados`
  - Períodos (versão): `https://servicodados.ibge.gov.br/api/v3/agregados/9397/periodos` (`modificacao = 23/02/2024`)
  - Autenticação: pública (sem chave de API).
- **Pergunta de Negócio:**
  > *Como os moradores brasileiros descartam o esgoto de casa por Grande Região e UF no Censo 2022, quantos moradores vivem com esgotamento adequado versus formas precárias ou ausência de banheiro, e como esse acesso varia segundo cor ou raça e número de banheiros?*

### Principais Resultados Obtidos na Camada Gold (202.083.020 moradores)

| Adequação do Esgotamento | Moradores (Brasil) | % Brasil |
| :--- | ---: | ---: |
| **Adequado** (Rede geral/pluvial ou fossa ligada à rede) | 126.325.822 | 62,51% |
| **Precário** (Fossa rudimentar/buraco, vala, rio/lago/mar, outra forma) | 47.847.972 | 23,68% |
| **Semiadequado** (Fossa séptica não ligada à rede) | 26.726.877 | 13,23% |
| **Sem banheiro** (Nem banheiro nem sanitário) | 1.182.349 | 0,59% |

| Cor ou Raça Declarada | Moradores | Esgotamento Adequado | % Adequado |
| :--- | ---: | ---: | ---: |
| **Amarela** | 845.845 | 720.140 | 85,14% |
| **Branca** | 87.880.356 | 62.317.034 | 70,91% |
| **Preta** | 20.517.410 | 12.966.098 | 63,20% |
| **Parda** | 91.613.309 | 50.089.078 | 54,67% |
| **Indígena** | 1.218.936 | 228.388 | 18,74% |

### Visualização e Análise Completa

![Composição por Grande Região](./docs/charts/01_regioes_adequacao.svg)

![Extremos Estaduais](./docs/charts/02_extremos_ufs.svg)

![Desigualdade Racial](./docs/charts/03_desigualdade_cor_raca.svg)

> Veja a interpretação detalhada por tipo de esgotamento, UF, cor/raça e banheiros em [ANALISE.md](./ANALISE.md).

---

## 2. Desenho das Camadas (Unity Catalog: `saneamento`)

```text
API IBGE 9397 ──▶ Landing (/Volumes/saneamento/bronze/landing/esgotamento/<regiao>/ano=2022/)
                     │
                     ▼  [notebooks/bronze_ingestao.py · Auto Loader · 5 tasks em paralelo]
                  Bronze (saneamento.bronze.<regiao>_raw)
                     │
                     ▼  [notebooks/03_silver.py · Contrato + 3 Regras DQ + MERGE · 5 tasks sequenciais]
                  Silver (saneamento.silver.moradores_esgotamento)
                     │
                     ▼  [notebooks/04_gold.sql · CREATE OR REPLACE + assert_true · 1 task]
                  Gold   (gold.esgotamento_por_uf, gold.esgotamento_por_cor_raca, gold.banheiros_por_regiao)
```

---

## 3. Decisões de Arquitetura

- **Fatiamento natural (`regiao`):** Requisitar todas as 27 UFs com as 4 classificações juntas retorna `HTTP 500` na API do IBGE por excesso de células. O notebook `bronze_ingestao.py` recebe `regiao` (`norte`, `nordeste`, `sudeste`, `sul`, `centro_oeste`), `ano` e `extrair`, derivando automaticamente o caminho da `landing`, do `checkpoint` (isolado por região, evitando `LOCATION_OVERLAP`) e da tabela `<regiao>_raw`.
- **Grão da Silver:** 1 linha = 1 combinação única `(ano, uf_id, banheiro_id, esgotamento_id, idade_id, cor_raca_id)` (14.580 linhas ao todo nas 27 UFs, pivotando as variáveis `382` e `1000382`).
- **Chave estável do `MERGE`:** Chave composta `(ano, uf_id, banheiro_id, esgotamento_id, idade_id, cor_raca_id)` declarada como `PRIMARY KEY` informativa no Unity Catalog, com `delta.enableChangeDataFeed = true`.
- **Critério de Versão (`MERGE`):** Campo `modificacao` retornado pelo endpoint `/agregados/9397/periodos` (`23/02/2024`, convertido para `DATE` em `modificacao_ibge`). O `MERGE` só atualiza quando `s.modificacao_ibge > t.modificacao_ibge`, garantindo que execuções repetidas alterem **0 linhas**.
- **Escopo (Totais vs. Categorias Folha):** A API do IBGE mistura totais (`46292`, `72117`, `95251`) e subtotais (`46290`, `12032`) com categorias folha. Na Silver mantemos todos os registros com flags explícitas (`banheiro_eh_folha`, `esgotamento_eh_folha`, `cor_raca_eh_folha`, `eh_categoria_folha`). Na Gold filtramos o escopo exato para nunca contar em dobro — preservando inclusive a diferença real do Censo entre o total oficial (202.083.020) e o total com cor/raça declarada (202.075.856, diferença de 7.164 moradores sem declaração de cor/raça).
- **Orquestração sequencial na Silver (`databricks.yml`):** As 5 tasks Bronze rodam em paralelo (cada uma escreve na sua própria tabela), enquanto as 5 tasks Silver rodam em sequência (`depends_on`) para evitar `ConcurrentAppendException` no `MERGE` da mesma tabela Delta.

---

## 4. Regras de Data Quality (`notebooks/03_silver.py`)

Baseadas na inspeção real dos dados da API 9397:
1. **Regra 1 — Integridade da chave composta:** Zero nulos e zero duplicidades na chave `(ano, uf_id, banheiro_id, esgotamento_id, idade_id, cor_raca_id)`. **Ação:** Falha o Job se houver violação (`0` violações observadas).
2. **Regra 2 — Tratamento de `"-"` e domínio numérico:** Na API do IBGE, células sem ocorrência chegam como `"-"` (**2.904 células** observadas nas 5 regiões). Elas são convertidas legitimamente para `0` com `eh_valor_traco = true`, e validamos `moradores >= 0` e `0 <= pct_total_uf <= 100`. **Ação:** Falha o Job se houver valor negativo ou não numérico inesperado (`0` violações observadas).
3. **Regra 3 — Reconciliação Hierárquica por UF:** A soma das categorias folha de Banheiro × Esgotamento (com `cor_raca_id = '95251'`) deve bater exatamente com o Total Oficial da API em todas as **27 UFs**. **Ação:** Falha o Job se qualquer UF tiver divergência `!= 0` (**27/27 UFs bateram com divergência = 0**).

---

## 5. Conferências entre Camadas e Prova de Idempotência

### Bronze (5 tabelas `<regiao>_raw`)
- **2 linhas por região** (variáveis `382` e `1000382`), **`0` linhas com `_rescued_data`** e **29.160 séries** no total (`norte=7.560`, `nordeste=9.720`, `sudeste=4.320`, `sul=3.240`, `centro_oeste=4.320`).
- Na 2ª execução do Job, o Auto Loader não gravou nenhuma versão nova no `DESCRIBE HISTORY`.

### Silver (`saneamento.silver.moradores_esgotamento`)
- **1ª execução (`extrair=sim`):** `MERGE`s das 5 regiões inseriram `3.780 + 4.860 + 2.160 + 1.620 + 2.160 = 14.580` linhas (`0` atualizadas, `0` removidas).
- **2ª execução (`extrair=nao`):** todos os 5 `MERGE`s (versões Delta 6 a 10) registraram **`0` inseridas, `0` atualizadas, `0` removidas**.

### Gold (`esgotamento_por_uf`, `esgotamento_por_cor_raca`, `banheiros_por_regiao`)
- Conferência automática com `assert_true` em `notebooks/04_gold.sql`: **`bate_uf = true`**, **`bate_banheiros = true`** e **`bate_cor_raca = true`** nas 5 regiões.

---

## 6. Estrutura do Repositório

```text
.
├── databricks.yml                 # Definição do Asset Bundle e do Job (11 tasks)
├── notebooks/
│   ├── bronze_ingestao.py         # Extração parametrizada da API IBGE + Auto Loader (Bronze)
│   ├── 03_silver.py               # Contrato explícito, 3 regras de Data Quality e MERGE
│   └── 04_gold.sql                # Criação das 3 tabelas Gold e reconciliação (assert_true)
├── docs/
│   ├── index.html                 # Painel interativo standalone (GitHub Pages / uso local)
│   └── charts/                    # Gráficos SVG gerados a partir das tabelas Gold
├── ANALISE.md                     # Interpretação detalhada dos resultados da camada Gold
├── SPEC.md                        # Especificação técnica completa e SQLs de conferência
└── README.md                      # Visão geral, decisões e guia de execução
```

---

## 7. Como Executar do Zero (Databricks + VS Code + CLI)

### Pré-requisitos
- Conta no **Databricks Free Edition** (com Unity Catalog habilitado).
- **Git** instalado e **Databricks CLI (`>= 0.218`)** instalada (no Windows: `winget install Databricks.DatabricksCLI`).

### Passo a passo
```powershell
# 1. Clonar o repositório e entrar na pasta
git clone https://github.com/Victorpvss/lakehouse-esgotamento-como-os-moradores-brasileiros-descartam-esgoto.git
cd lakehouse-esgotamento-como-os-moradores-brasileiros-descartam-esgoto

# 2. Autenticar a Databricks CLI no seu workspace (o nome do perfil fica a seu critério)
databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse

# 3. Validar e publicar o Asset Bundle (cria o Job e envia os notebooks)
databricks bundle validate -p lakehouse
databricks bundle deploy -p lakehouse

# 4. Primeira carga completa (extrai da API do IBGE para Landing -> Bronze -> Silver -> Gold)
databricks bundle run pipeline_esgotamento -p lakehouse --params ano=2022,extrair=sim

# 5. Reexecução idempotente (lê a landing existente; MERGE altera 0 linhas)
databricks bundle run pipeline_esgotamento -p lakehouse --params ano=2022,extrair=nao
```

> **Nota sobre catálogo no Free Edition:** os notebooks utilizam o catálogo próprio `saneamento` (`CREATE CATALOG IF NOT EXISTS saneamento`). Caso o seu workspace gratuito não permita criar novos catálogos, substitua `saneamento.` por `workspace.` nos três notebooks antes do `deploy`.

### Conferência rápida pós-execução (SQL Editor)
```sql
SELECT esgotamento_adequacao, sum(moradores) AS moradores
FROM saneamento.gold.esgotamento_por_uf
GROUP BY esgotamento_adequacao
ORDER BY moradores DESC;
```

Consulte também a especificação técnica completa e todos os SQLs de reconciliação entre camadas em [SPEC.md](./SPEC.md).
