# Análise dos Dados — Esgotamento Sanitário no Brasil (Censo IBGE 2022 · Tabela 9397)

Este documento apresenta a interpretação dos resultados das tabelas Gold (`saneamento.gold.esgotamento_por_uf`, `saneamento.gold.indicadores_por_uf`, `saneamento.gold.esgotamento_por_cor_raca` e `saneamento.gold.banheiros_por_regiao`), separando explicitamente **Cobertura por Rede** de **Adequação Sanitária** e informando o denominador de cada recorte.

---

## 1. Definição dos Dois Indicadores e Denominadores

| Indicador | O que inclui (IBGE 9397) | Total Brasil | % Brasil | Denominador |
| :--- | :--- | ---: | ---: | ---: |
| **Cobertura por Rede** | `72110` (Rede geral/pluvial) + `72111` (Fossa séptica ligada à rede) | 126.325.822 | **62,51%** | 202.083.020 |
| **Fossa séptica s/ rede** | `72112` (Fossa séptica ou filtro não ligada à rede) | 26.726.877 | **13,23%** | 202.083.020 |
| **Adequação Sanitária** | `72110` + `72111` + `72112` (Rede + Fossa séptica) | 153.052.699 | **75,74%** | 202.083.020 |
| **Déficit Direto** | Precário (`72113`, `92858`, `72114`, `72115`) + Sem banheiro (`92861`) | 49.030.321 | **24,26%** | 202.083.020 |

> **Nota sobre denominadores:** nas análises por UF/Região (`indicadores_por_uf`, `esgotamento_por_uf`, `banheiros_por_regiao`), o denominador nacional é o total oficial de moradores em domicílios particulares permanentes ocupados (**202.083.020**). Na análise por Cor ou Raça (`esgotamento_por_cor_raca`), o denominador nacional é o total com cor ou raça declarada (**202.075.856**), excluindo os **7.164** moradores sem declaração de cor ou raça no Censo 2022.

---

## 2. Panorama Regional: Cobertura por Rede vs. Adequação Sanitária

![Composição por Grande Região](./docs/charts/01_regioes_adequacao.svg)

| Grande Região | Denominador (Moradores) | Cobertura por Rede (%) | Adequação Sanitária (%) | Déficit Direto (%) |
| :--- | ---: | ---: | ---: | ---: |
| **Sudeste** | 84.353.495 | 86,11% | 90,73% | 9,27% |
| **Sul** | 29.781.074 | 62,89% | 83,85% | 16,15% |
| **Centro-Oeste** | 16.188.367 | 52,97% | 73,38% | 26,62% |
| **Nordeste** | 54.487.152 | 41,19% | 58,11% | 41,89% |
| **Norte** | 17.272.932 | 22,80% | 46,34% | 53,66% |

### Principais leituras
- **Separar os indicadores muda o diagnóstico do Sul e do Norte:** no Sul, a cobertura por rede é de **62,89%**, mas a adequação sanitária sobe para **83,85%** porque **20,97%** da população usa fossa séptica não ligada à rede. No Norte, a cobertura por rede é de apenas **22,80%** (e a adequação chega a **46,34%** com fossas sépticas), mantendo mais da metade da população (**53,66%**) em déficit direto (precário + sem banheiro).
- **Fossa rudimentar ou buraco (`72113`):** é isoladamente a segunda forma mais comum de descarte no Brasil, atendendo **39.291.581 moradores (19,44%)**.

---

## 3. Rankings Estaduais Revisados pelos Dois Indicadores (27 UFs)

![Extremos Estaduais](./docs/charts/02_extremos_ufs.svg)

- **Top 5 em Cobertura por Rede:** São Paulo (**90,77%**), Distrito Federal (**84,72%**), Rio de Janeiro (**83,78%**), Minas Gerais (**80,11%**) e Espírito Santo (**74,20%**).
- **Top 5 em Adequação Sanitária (Rede + Fossa séptica):** São Paulo (**94,46%**), Distrito Federal (**94,09%**), Rio de Janeiro (**90,59%**), **Santa Catarina (89,20%)** e Minas Gerais (**84,33%**). *Santa Catarina salta da 9ª posição em rede (53,54%) para a 4ª em adequação sanitária (89,20%), por ter 35,65% em fossa séptica não ligada à rede.*
- **Menores índices de Cobertura por Rede:** Amapá (**10,95%**), Rondônia (**13,29%**), Maranhão (**16,54%**), Piauí (**18,26%**) e Pará (**18,60%**).
- **Menores índices de Adequação Sanitária (maior déficit direto):** Rondônia (**39,36%** adequada / **60,64%** déficit), Maranhão (**40,98%** / **59,02%**), Pará (**44,99%** / **55,01%**), Piauí (**46,46%** / **53,54%**) e Acre (**46,59%** / **53,41%**). *O Amapá passa de 27º em rede (10,95%) para 21º em adequação (47,08%) devido a 36,13% em fossa séptica.*
- **Ausência total de banheiro ou sanitário (`92861`):** atinge **1.182.349 moradores (0,59%)**, liderando proporcionalmente no Piauí (**5,03%**), Acre (**3,82%**), Maranhão (**3,80%**) e Roraima (**3,72%**).

---

## 4. Desigualdade por Cor ou Raça nos Dois Indicadores

![Desigualdade Racial](./docs/charts/03_desigualdade_cor_raca.svg)

*Denominador nacional: **202.075.856** moradores com cor ou raça declarada.*

| Cor ou Raça Declarada | Denominador (Moradores) | Cobertura por Rede (%) | Adequação Sanitária (%) | Déficit Direto (%) |
| :--- | ---: | ---: | ---: | ---: |
| **Amarela** | 845.845 | 85,14% | 91,79% | 8,21% |
| **Branca** | 87.880.356 | 70,91% | 83,54% | 16,46% |
| **Preta** | 20.517.410 | 63,20% | 74,99% | 25,01% |
| **Parda** | 91.613.309 | 54,67% | 68,88% | 31,12% |
| **Indígena** | 1.218.936 | 18,74% | 29,92% | 70,08% |

### Principais leituras e limites do escopo
- **Desigualdade persistente nos dois indicadores:** entre moradores **Brancos** e **Pardos**, a diferença é de **16,24 p.p.** em cobertura por rede (**70,91%** vs. **54,67%**) e **14,66 p.p.** em adequação sanitária (**83,54%** vs. **68,88%**).
- **População Indígena concentra o maior déficit do país:** apenas **18,74%** contam com cobertura por rede e **29,92%** atingem adequação sanitária (**70,08%** vivem em déficit direto). No **Norte**, apenas **5,52%** estão ligados à rede e **20,88%** não têm banheiro nem sanitário.
- **Limites deste recorte (análises futuras):** a tabela **9397** do IBGE não traz variáveis de **renda domiciliar** nem de **situação do domicílio (urbano/rural)**. Portanto, este estudo descreve a associação observada por UF/Região e cor ou raça, **não medindo o efeito da renda nem da localização urbano/rural** — cruzamentos que ficam como evolução recomendada com outras tabelas do Censo 2022.

---

## 5. Disponibilidade de Banheiros por Região (`gold.banheiros_por_regiao`)

*Denominador nacional: **202.083.020** moradores (total oficial por região).*

- **1 banheiro exclusivo:** entre **55,38%** (Centro-Oeste) e **66,03%** (Nordeste).
- **2 ou mais banheiros exclusivos:** **43,94%** no Centro-Oeste, **38,51%** no Sudeste e **36,45%** no Sul, contra **29,23%** no Nordeste e **27,25%** no Norte.
- **Uso comum / sanitário-buraco / sem banheiro:** **9,46%** no Norte (`5,86%` apenas sanitário/buraco) e **4,73%** no Nordeste, contra **0,15%** no Sudeste e **0,27%** no Sul.
