"""
Testes de Aceite do Pipeline Lakehouse Esgotamento (IBGE 9397)

Executa dois testes de aceite reais contra o workspace Databricks:
1. Revisão da fonte (v1 -> v2 -> repetição da v2) e restauração dos dados oficiais;
2. Falha controlada de validação na Gold (retirando uma região) sem substituir a tabela publicada.

Requer Databricks CLI autenticada (perfil padrão: lakehouse) e warehouse ativo.
"""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path

WAREHOUSE_ID = "d3e9036eb98a48b3"


def run_cli(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    res = subprocess.run(cmd, capture_output=True, text=True)
    if check and res.returncode != 0:
        raise RuntimeError(f"Comando falhou ({' '.join(cmd)}):\n{res.stdout}\n{res.stderr}")
    return res


def run_sql(sql: str, profile: str, allow_failure: bool = False) -> dict:
    payload = json.dumps({
        "warehouse_id": WAREHOUSE_ID,
        "statement": sql.strip(),
        "wait_timeout": "50s",
    })
    res = run_cli(["databricks", "api", "post", "/api/2.0/sql/statements", "-p", profile, "--json", payload])
    data = json.loads(res.stdout)
    state = data.get("status", {}).get("state")
    if state != "SUCCEEDED" and not allow_failure:
        raise RuntimeError(f"SQL falhou ({state}): {data.get('status', {}).get('error')}\nSQL:\n{sql}")
    return data


def query_rows(sql: str, profile: str) -> list[dict]:
    data = run_sql(sql, profile)
    cols = [c["name"] for c in data.get("manifest", {}).get("schema", {}).get("columns", [])]
    return [dict(zip(cols, r)) for r in data.get("result", {}).get("data_array", [])]


def criar_revisao_v2_sul(payload: list, delta: int = 1000) -> list:
    """Altera SC (42) em +delta mantendo consistência hierárquica completa para DQ Regra 3."""
    banheiros_alvo = {"12033", "12032", "72117"}  # 1 banheiro + subtotal + total geral
    esgotamentos_alvo = {"72110", "46290", "46292"}  # rede geral + subtotal rede + total geral

    for var in payload:
        if str(var.get("id")) != "382":
            continue
        for res in var.get("resultados", []):
            cats = {str(c["id"]): list(c["categoria"].keys())[0] for c in res["classificacoes"]}
            if (
                cats.get("86") == "95251"
                and cats.get("458") in banheiros_alvo
                and cats.get("11558") in esgotamentos_alvo
            ):
                for ser in res.get("series", []):
                    if str(ser["localidade"]["id"]) == "42":
                        atual = int(ser["serie"]["2022"])
                        ser["serie"]["2022"] = str(atual + delta)
    return payload


def teste_aceite_1_revisao_fonte(profile: str) -> None:
    print("\n=== TESTE DE ACEITE 1: Revisão da fonte (v1 -> v2 -> repetição da v2) ===")

    sc_v1 = query_rows(
        "SELECT moradores_total_uf, moradores_cobertura_rede FROM saneamento.gold.indicadores_por_uf WHERE uf_id = '42'",
        profile,
    )[0]
    total_v1 = int(sc_v1["moradores_total_uf"])
    rede_v1 = int(sc_v1["moradores_cobertura_rede"])
    print(f"1. Estado oficial v1 (SC): total={total_v1:,} | cobertura_rede={rede_v1:,}")

    ls_out = run_cli(
        ["databricks", "fs", "ls", "dbfs:/Volumes/saneamento/bronze/landing/esgotamento/sul/ano=2022", "-p", profile]
    ).stdout
    lotes_v1 = [line.strip().rstrip("/") for line in ls_out.splitlines() if "versao=" in line]
    if not lotes_v1:
        raise RuntimeError(f"Nenhum lote v1 encontrado na landing do Sul: {ls_out}")
    lote_v1 = sorted(lotes_v1)[0]

    with tempfile.TemporaryDirectory() as tmpdir:
        local_v1 = os.path.join(tmpdir, "dados_v1.json")
        local_v2 = os.path.join(tmpdir, "dados_v2.json")
        run_cli([
            "databricks", "fs", "cp",
            f"dbfs:/Volumes/saneamento/bronze/landing/esgotamento/sul/ano=2022/{lote_v1}/dados.json",
            local_v1, "-p", profile,
        ])
        payload_v2 = criar_revisao_v2_sul(json.loads(Path(local_v1).read_text(encoding="utf-8")), delta=1000)
        raw_v2 = json.dumps(payload_v2, ensure_ascii=False)
        Path(local_v2).write_text(raw_v2, encoding="utf-8")

        sha8_v2 = hashlib.sha256(raw_v2.encode("utf-8")).hexdigest()[:8]
        lote_v2 = f"versao=2026-12-10_{sha8_v2}"
        remote_v2_dir = f"dbfs:/Volumes/saneamento/bronze/landing/esgotamento/sul/ano=2022/{lote_v2}"
        run_cli(["databricks", "fs", "mkdirs", remote_v2_dir, "-p", profile])
        run_cli(["databricks", "fs", "cp", local_v2, f"{remote_v2_dir}/dados.json", "-p", profile])
        print(f"2. Lote imutável v2 publicado na landing: {lote_v2}")

    try:
        print("3. Executando pipeline com extrair=nao (deve ingerir v2 -> MERGE Silver -> Gold)...")
        run_cli(["databricks", "bundle", "run", "pipeline_esgotamento", "-p", profile, "--params", "ano=2022,extrair=nao"])

        bronze_cnt = int(query_rows("SELECT count(*) AS c FROM saneamento.bronze.sul_raw", profile)[0]["c"])
        sc_v2 = query_rows(
            "SELECT moradores_total_uf, moradores_cobertura_rede FROM saneamento.gold.indicadores_por_uf WHERE uf_id = '42'",
            profile,
        )[0]
        total_v2 = int(sc_v2["moradores_total_uf"])
        rede_v2 = int(sc_v2["moradores_cobertura_rede"])
        print(f"   Bronze sul_raw linhas={bronze_cnt} (esperado 4) | Gold SC rede v2={rede_v2:,} (esperado {rede_v1 + 1000:,})")
        assert bronze_cnt == 4, f"Esperado 4 linhas em sul_raw, obtido {bronze_cnt}"
        assert total_v2 == total_v1 + 1000, f"Total SC não atualizou para +1000: {total_v2}"
        assert rede_v2 == rede_v1 + 1000, f"Rede SC não atualizou para +1000: {rede_v2}"

        versao_antes_rep = int(
            query_rows("SELECT max(version) AS v FROM (DESCRIBE HISTORY saneamento.silver.moradores_esgotamento)", profile)[0]["v"]
        )
        print("4. Repetindo mesma v2 (deve manter Bronze=4, MERGE Silver=0 linhas, Gold inalterada)...")
        run_cli(["databricks", "bundle", "run", "pipeline_esgotamento", "-p", profile, "--params", "ano=2022,extrair=nao"])

        bronze_cnt_rep = int(query_rows("SELECT count(*) AS c FROM saneamento.bronze.sul_raw", profile)[0]["c"])
        merges_rep = query_rows(
            f"""
            SELECT version,
                   operationMetrics.numTargetRowsInserted AS ins,
                   operationMetrics.numTargetRowsUpdated AS upd,
                   operationMetrics.numTargetRowsDeleted AS del
            FROM (DESCRIBE HISTORY saneamento.silver.moradores_esgotamento)
            WHERE version > {versao_antes_rep}
            ORDER BY version
            """,
            profile,
        )
        sc_rep = query_rows(
            "SELECT moradores_cobertura_rede FROM saneamento.gold.indicadores_por_uf WHERE uf_id = '42'",
            profile,
        )[0]
        print(f"   Bronze linhas={bronze_cnt_rep} | MERGEs repetição={merges_rep} | Gold SC rede={int(sc_rep['moradores_cobertura_rede']):,}")
        assert bronze_cnt_rep == 4
        assert len(merges_rep) == 5 and all(
            int(m["ins"]) == 0 and int(m["upd"]) == 0 and int(m["del"]) == 0 for m in merges_rep
        ), f"Esperado 0 linhas mexidas na repetição da v2: {merges_rep}"
        assert int(sc_rep["moradores_cobertura_rede"]) == rede_v1 + 1000

        print("TESTE DE ACEITE 1 APROVADO!")
    finally:
        print("5. Restaurando dados oficiais (removendo v2 sintética e recarregando Sul oficial)...")
        run_cli(["databricks", "fs", "rm", "-r", f"dbfs:/Volumes/saneamento/bronze/landing/esgotamento/sul/ano=2022/{lote_v2}", "-p", profile], check=False)
        run_cli(["databricks", "fs", "rm", "-r", "dbfs:/Volumes/saneamento/bronze/checkpoints/esgotamento/sul", "-p", profile], check=False)
        run_sql("DROP TABLE IF EXISTS saneamento.bronze.sul_raw", profile)
        run_sql("DELETE FROM saneamento.silver.moradores_esgotamento WHERE regiao = 'sul'", profile)
        run_cli(["databricks", "bundle", "run", "pipeline_esgotamento", "-p", profile, "--params", "ano=2022,extrair=nao"])
        sc_final = query_rows(
            "SELECT moradores_total_uf, moradores_cobertura_rede FROM saneamento.gold.indicadores_por_uf WHERE uf_id = '42'",
            profile,
        )[0]
        assert int(sc_final["moradores_total_uf"]) == total_v1
        assert int(sc_final["moradores_cobertura_rede"]) == rede_v1
        print(f"   Restauração confirmada (SC): total={int(sc_final['moradores_total_uf']):,} | rede={int(sc_final['moradores_cobertura_rede']):,}")


def teste_aceite_2_falha_validacao_gold(profile: str) -> None:
    print("\n=== TESTE DE ACEITE 2: Falha de validação (região ausente) sem substituir Gold publicada ===")

    hist_antes = query_rows(
        "SELECT max(version) AS v FROM (DESCRIBE HISTORY saneamento.gold.esgotamento_por_uf)", profile
    )[0]["v"]
    resumo_antes = query_rows(
        "SELECT count(DISTINCT regiao) AS regioes, sum(moradores) AS moradores FROM saneamento.gold.esgotamento_por_uf",
        profile,
    )[0]
    print(f"1. Estado publicado antes: version={hist_antes} | regioes={resumo_antes['regioes']} | moradores={int(resumo_antes['moradores']):,}")

    # Executa exatamente a lógica de staging + FULL OUTER JOIN de 04_gold.sql removendo 'sul' da entrada
    sql_validacao_quebrada = """
    WITH entrada_incompleta AS (
      SELECT * FROM saneamento.silver.moradores_esgotamento WHERE regiao <> 'sul'
    ),
    anos_presentes AS (
      SELECT DISTINCT ano FROM entrada_incompleta
    ),
    regioes_esperadas AS (
      SELECT regiao FROM VALUES ('norte'), ('nordeste'), ('sudeste'), ('sul'), ('centro_oeste') AS r(regiao)
    ),
    grade_esperada AS (
      SELECT a.ano, r.regiao FROM anos_presentes a CROSS JOIN regioes_esperadas r
    ),
    s_oficial AS (
      SELECT ano, regiao, sum(moradores) AS silver_oficial
      FROM entrada_incompleta
      WHERE banheiro_eh_folha = true AND esgotamento_eh_folha = true AND cor_raca_id = '95251'
      GROUP BY ano, regiao
    ),
    stg_uf AS (
      SELECT ano, regiao, sum(moradores) AS gold_uf
      FROM entrada_incompleta
      WHERE banheiro_eh_folha = true AND esgotamento_eh_folha = true AND cor_raca_id = '95251'
      GROUP BY ano, regiao
    ),
    validacao AS (
      SELECT
        coalesce(ge.ano, s_oficial.ano, stg_uf.ano) AS ano,
        coalesce(ge.regiao, s_oficial.regiao, stg_uf.regiao) AS regiao,
        (
          ge.regiao IS NOT NULL
          AND s_oficial.silver_oficial IS NOT NULL
          AND stg_uf.gold_uf IS NOT NULL
          AND s_oficial.silver_oficial = stg_uf.gold_uf
        ) AS tudo_ok
      FROM grade_esperada ge
      FULL OUTER JOIN s_oficial ON ge.ano = s_oficial.ano AND ge.regiao = s_oficial.regiao
      FULL OUTER JOIN stg_uf    ON ge.ano = stg_uf.ano    AND ge.regiao = stg_uf.regiao
    )
    SELECT assert_true(count(*) >= 5 AND count(*) % 5 = 0 AND bool_and(tudo_ok)) AS validacao_staging_aprovada
    FROM validacao
    """
    resp = run_sql(sql_validacao_quebrada, profile, allow_failure=True)
    state = resp.get("status", {}).get("state")
    print(f"2. Resultado da validação com região 'sul' retirada: state={state}")
    assert state == "FAILED", f"Validação deveria ter falhado ao retirar uma região, mas retornou {state}"

    hist_depois = query_rows(
        "SELECT max(version) AS v FROM (DESCRIBE HISTORY saneamento.gold.esgotamento_por_uf)", profile
    )[0]["v"]
    resumo_depois = query_rows(
        "SELECT count(DISTINCT regiao) AS regioes, sum(moradores) AS moradores FROM saneamento.gold.esgotamento_por_uf",
        profile,
    )[0]
    print(f"3. Estado publicado depois: version={hist_depois} | regioes={resumo_depois['regioes']} | moradores={int(resumo_depois['moradores']):,}")

    assert hist_antes == hist_depois, f"Versão da Gold foi alterada indevidamente: {hist_antes} -> {hist_depois}"
    assert resumo_antes == resumo_depois, f"Conteúdo da Gold mudou: {resumo_antes} -> {resumo_depois}"
    print("TESTE DE ACEITE 2 APROVADO!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", default="lakehouse")
    args = parser.parse_args()

    teste_aceite_1_revisao_fonte(args.profile)
    teste_aceite_2_falha_validacao_gold(args.profile)
    print("\nTodos os testes de aceite passaram com sucesso!")
