# Análise dos Dados — Esgotamento Sanitário no Brasil (Censo IBGE 2022 · Tabela 9397)

Este documento apresenta a interpretação visual e quantitativa dos dados consolidados na camada **Gold** (`saneamento.gold.esgotamento_por_uf`, `saneamento.gold.esgotamento_por_cor_raca` e `saneamento.gold.banheiros_por_regiao`), cobrindo **202.083.020 moradores** em domicílios particulares permanentes ocupados nas 27 Unidades da Federação.

---

## 1. Panorama Nacional e Contraste entre Regiões

![Composição por Grande Região](./docs/charts/01_regioes_adequacao.svg)

| Tipo de Esgotamento (IBGE 9397) | Grupo | Moradores (Brasil) | % Brasil |
| :--- | :--- | ---: | ---: |
| Rede geral ou pluvial | Adequado | 117.776.427 | 58,28% |
| Fossa rudimentar ou buraco | Precário | 39.291.581 | 19,44% |
| Fossa séptica ou fossa filtro não ligada à rede | Semiadequado | 26.726.877 | 13,23% |
| Fossa séptica ou fossa filtro ligada à rede | Adequado | 8.549.395 | 4,23% |
| Rio, lago, córrego ou mar | Precário | 4.072.681 | 2,02% |
| Vala | Precário | 2.980.178 | 1,47% |
| Outra forma | Precário | 1.503.532 | 0,74% |
| Não tinham banheiro nem sanitário | Sem banheiro | 1.182.349 | 0,59% |

### Principais leituras
- **Fossa rudimentar ou buraco ainda atende quase 1 em cada 5 brasileiros (19,44%):** são **39,29 milhões** de moradores utilizando soluções que não garantem isolamento sanitário seguro.
- **Fosso estrutural Sudeste × Norte:** no **Sudeste**, **86,11%** dos moradores contam com coleta adequada (rede geral ou fossa ligada à rede). No **Norte**, o índice cai para **22,80%**, e **52,32%** vivem com esgotamento precário.
- **Perfil particular do Sul:** apesar de ter **62,89%** de coleta adequada, **20,97%** da população sulista utiliza *fossa séptica não ligada à rede* (chegando a **35,65%** em Santa Catarina).

---

## 2. Extremos Estaduais (27 UFs)

![Extremos Estaduais](./docs/charts/02_extremos_ufs.svg)

- **Maior cobertura adequada:** **São Paulo (90,77%)**, **Distrito Federal (84,72%)**, **Rio de Janeiro (83,78%)**, **Minas Gerais (80,11%)** e **Espírito Santo (74,20%)**.
- **Menor cobertura adequada:** **Amapá (10,95%)**, **Rondônia (13,29%)**, **Maranhão (16,55%)**, **Piauí (18,26%)** e **Pará (18,60%)**.
- **Ausência total de banheiro ou sanitário:** atinge **1.182.349 brasileiros**. Proporcionalmente, lidera o **Piauí (5,03%)**, seguido por **Acre (3,82%)**, **Maranhão (3,80%)** e **Roraima (3,72%)**. Em números absolutos, o **Nordeste** concentra **868.505** pessoas sem banheiro (**73,5%** do total nacional).

---

## 3. Desigualdade no Acesso por Cor ou Raça

![Desigualdade Racial](./docs/charts/03_desigualdade_cor_raca.svg)

| Cor ou Raça Declarada | Brasil (% Adequado) | Norte (% Adequado) | Sudeste (% Adequado) |
| :--- | ---: | ---: | ---: |
| **Amarela** | 85,14% | 35,94% | 93,79% |
| **Branca** | 70,91% | 28,99% | 88,72% |
| **Preta** | 63,20% | 22,81% | 84,99% |
| **Parda** | 54,67% | 21,65% | 83,00% |
| **Indígena** | **18,74%** | **5,52%** | 65,98% |

### Principais leituras
- **Vulnerabilidade extrema da população Indígena:** apenas **18,74%** têm esgotamento adequado no Brasil. No **Norte**, somente **5,52%** têm acesso adequado, **66,01%** utilizam esgotamento precário e **20,88%** não possuem banheiro nem sanitário. No **Centro-Oeste**, **17,10%** dos moradores indígenas também não possuem banheiro nem sanitário.
- **Desigualdade combinada (renda + geografia):** no Brasil, a diferença entre moradores **Brancos (70,91%)** e **Pardos (54,67%)** é de **16,24 pontos percentuais**, refletindo tanto desigualdades urbanas quanto a maior concentração relativa da população parda no Norte e Nordeste.

---

## 4. Disponibilidade de Banheiros Exclusivos por Região (`gold.banheiros_por_regiao`)

- **1 banheiro exclusivo:** predomina em todas as regiões (entre **55,38%** no Centro-Oeste e **66,03%** no Nordeste).
- **2 ou mais banheiros exclusivos:** maior presença no **Centro-Oeste (43,94%)**, **Sudeste (38,51%)** e **Sul (36,45%)**, contra **29,23%** no **Nordeste** e **27,25%** no **Norte**.
- **Apenas sanitário ou buraco no terreno / uso comum / sem banheiro:** soma **9,46%** dos moradores no **Norte** (destaque para `5,86%` apenas com sanitário/buraco) e **4,73%** no **Nordeste**, contra **0,15%** no **Sudeste** e **0,27%** no **Sul**.
