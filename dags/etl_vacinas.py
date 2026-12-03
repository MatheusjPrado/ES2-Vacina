import logging
from datetime import datetime, timedelta, date

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


CIDADES = {
    "curitiba": "Curitiba",
    "londrina": "Londrina",
    "maringa": "Maringá",
    "maringá": "Maringá",
    "foz do iguacu": "Foz do Iguaçu",
    "foz do iguaçu": "Foz do Iguaçu",
    "cascavel": "Cascavel",
    "ponta grossa": "Ponta Grossa",
    "guarapuava": "Guarapuava",
    "sao jose dos pinhais": "São José dos Pinhais",
    "são josé dos pinhais": "São José dos Pinhais",
}

ESTADOS = {
    "pr": "PR",
    "parana": "PR",
    "paraná": "PR",
}

VACINAS = {
    "influenza quadrivalente": "Influenza Quadrivalente",
    "covid-19 bivalente": "COVID-19 Bivalente",
    "hepatite b": "Hepatite B",
    "hepatite a": "Hepatite A",
    "febre amarela": "Febre Amarela",
    "tríplice viral (scr)": "Tríplice Viral (SCR)",
    "triplice viral (scr)": "Tríplice Viral (SCR)",
    "hpv quadrivalente": "HPV Quadrivalente",
    "pneumocócica 23": "Pneumocócica 23",
    "pneumococica 23": "Pneumocócica 23",
    "tétano / difteria (dt)": "Tétano / Difteria (dT)",
    "tetano / difteria (dt)": "Tétano / Difteria (dT)",
}

REGIAO = {
    "Curitiba": "Região Metropolitana de Curitiba",
    "São José dos Pinhais": "Região Metropolitana de Curitiba",
    "Foz do Iguaçu": "Oeste do Paraná",
    "Cascavel": "Oeste do Paraná",
    "Londrina": "Norte do Paraná",
    "Maringá": "Noroeste do Paraná",
    "Ponta Grossa": "Campos Gerais",
    "Guarapuava": "Centro-Sul do Paraná",
}

CUSTO = {
    "Influenza Quadrivalente": 48.90,
    "Hepatite B": 35.50,
    "Tétano / Difteria (dT)": 22.00,
    "COVID-19 Bivalente": 85.00,
    "Febre Amarela": 40.00,
    "Tríplice Viral (SCR)": 55.00,
    "HPV Quadrivalente": 120.00,
    "Pneumocócica 23": 95.00,
    "Hepatite A": 70.00,
}


def limpa_txt(v):
    if not v:
        return ""
    return " ".join(str(v).strip().lower().split())


def cidade_ok(v):
    if not v or not str(v).strip():
        return "Não informado"
    k = limpa_txt(v)
    return CIDADES.get(k, str(v).strip().title())


def estado_ok(v):
    if not v or not str(v).strip():
        return "PR"
    return ESTADOS.get(limpa_txt(v), str(v).strip().upper()[:2])


def vacina_ok(v):
    if not v:
        return "Não informado"
    return VACINAS.get(limpa_txt(v), str(v).strip())


def faixa(nasc):
    if not nasc:
        return "Não informado"
    if isinstance(nasc, str):
        nasc = datetime.strptime(nasc[:10], "%Y-%m-%d").date()
    elif isinstance(nasc, datetime):
        nasc = nasc.date()
    hoje = date.today()
    idade = hoje.year - nasc.year - ((hoje.month, hoje.day) < (nasc.month, nasc.day))
    if idade < 18:
        return "Até 17 anos"
    if idade <= 30:
        return "18 a 30 anos"
    if idade <= 40:
        return "31 a 40 anos"
    if idade <= 50:
        return "41 a 50 anos"
    if idade <= 60:
        return "51 a 60 anos"
    return "Acima de 60 anos"


def para_data(v):
    if v is None:
        return None
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    return datetime.strptime(str(v)[:10], "%Y-%m-%d").date()


log = logging.getLogger("airflow.task")


def resumo(etapa, dados, detalhe=""):
    """Registra no log da tarefa quantos registros seguem para a próxima etapa."""
    log.info(
        "[ETL] %-22s empregados=%d locais=%d vacinas=%d aplicacoes=%d%s",
        etapa, len(dados["empregados"]), len(dados["locais"]), len(dados["vacinas"]),
        len(dados["aplicacoes"]), (" | " + detalhe) if detalhe else "",
    )


def rows_to_dicts(cur, cols):
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def extract_mariadb(**context):
    conn = MySqlHook(mysql_conn_id="mariadb_vacinas").get_conn()
    cur = conn.cursor()

    cur.execute(
        "SELECT empregado_id, nome_empregado, sexo, data_nascimento, cargo, departamento, cidade, estado FROM empregado"
    )
    empregados = rows_to_dicts(
        cur,
        ["empregado_id", "nome_empregado", "sexo", "data_nascimento", "cargo", "departamento", "cidade", "estado"],
    )
    for e in empregados:
        if e["data_nascimento"]:
            e["data_nascimento"] = str(e["data_nascimento"])

    cur.execute("SELECT local_id, nome_local, tipo_local, cidade, estado, regiao FROM local_vacinacao")
    locais = rows_to_dicts(cur, ["local_id", "nome_local", "tipo_local", "cidade", "estado", "regiao"])

    cur.execute(
        "SELECT vacina_id, nome_vacina, fabricante, tipo_vacina, doenca_prevencao, quantidade_doses, valor_custo_padrao FROM vacina"
    )
    vacinas = rows_to_dicts(
        cur,
        [
            "vacina_id",
            "nome_vacina",
            "fabricante",
            "tipo_vacina",
            "doenca_prevencao",
            "quantidade_doses",
            "valor_custo_padrao",
        ],
    )
    for v in vacinas:
        if v["valor_custo_padrao"] is not None:
            v["valor_custo_padrao"] = float(v["valor_custo_padrao"])

    cur.execute(
        "SELECT aplicacao_id, empregado_id, local_id, vacina_id, data_aplicacao, quantidade_dose, valor_custo FROM aplicacao"
    )
    aplicacoes = rows_to_dicts(
        cur,
        ["aplicacao_id", "empregado_id", "local_id", "vacina_id", "data_aplicacao", "quantidade_dose", "valor_custo"],
    )
    for a in aplicacoes:
        if a["data_aplicacao"]:
            a["data_aplicacao"] = str(a["data_aplicacao"])
        if a["valor_custo"] is not None:
            a["valor_custo"] = float(a["valor_custo"])

    cur.close()
    conn.close()

    dados = {"empregados": empregados, "locais": locais, "vacinas": vacinas, "aplicacoes": aplicacoes}
    resumo("extract_mariadb", dados, "lidos da origem (MariaDB)")
    context["ti"].xcom_push(key="dados", value=dados)


def validate_required(**context):
    dados = context["ti"].xcom_pull(key="dados", task_ids="extract_mariadb")
    ok = []
    for a in dados["aplicacoes"]:
        if a.get("empregado_id") and a.get("local_id") and a.get("vacina_id") and a.get("data_aplicacao"):
            ok.append(a)
    descartadas = len(dados["aplicacoes"]) - len(ok)
    dados["aplicacoes"] = ok
    resumo("validate_required", dados, f"{descartadas} aplicacoes sem campo obrigatorio descartadas")
    context["ti"].xcom_push(key="dados", value=dados)


def treat_nulls(**context):
    dados = context["ti"].xcom_pull(key="dados", task_ids="validate_required")

    campos = ("sexo", "cargo", "departamento", "cidade", "estado")
    emp_nulo = sum(1 for e in dados["empregados"] if any(not e.get(c) for c in campos))
    for e in dados["empregados"]:
        e["sexo"] = e.get("sexo") or "N"
        e["cargo"] = e.get("cargo") or "Não informado"
        e["departamento"] = e.get("departamento") or "Não informado"
        e["cidade"] = e.get("cidade") or "Não informado"
        e["estado"] = e.get("estado") or "PR"

    for l in dados["locais"]:
        l["tipo_local"] = l.get("tipo_local") or "Não informado"
        l["cidade"] = l.get("cidade") or "Não informado"
        l["estado"] = l.get("estado") or "PR"
        l["regiao"] = l.get("regiao") or "Não informado"

    for v in dados["vacinas"]:
        v["fabricante"] = v.get("fabricante") or "Não informado"
        v["tipo_vacina"] = v.get("tipo_vacina") or "Não informado"
        v["doenca_prevencao"] = v.get("doenca_prevencao") or "Não informado"
        if v.get("quantidade_doses") is None:
            v["quantidade_doses"] = 1
        if v.get("valor_custo_padrao") is None:
            v["valor_custo_padrao"] = 0.0

    custos = {v["vacina_id"]: v["valor_custo_padrao"] for v in dados["vacinas"]}
    custo_nulo = 0
    for a in dados["aplicacoes"]:
        if not a.get("quantidade_dose") or a["quantidade_dose"] <= 0:
            a["quantidade_dose"] = 1
        if a.get("valor_custo") is None:
            a["valor_custo"] = float(custos.get(a["vacina_id"], 0))
            custo_nulo += 1

    resumo("treat_nulls", dados,
           f"{emp_nulo} empregados com campo nulo preenchido, {custo_nulo} custos nulos preenchidos")
    context["ti"].xcom_push(key="dados", value=dados)


def remove_duplicates(**context):
    dados = context["ti"].xcom_pull(key="dados", task_ids="treat_nulls")

    def uniq(lista, chave):
        visto = set()
        out = []
        for item in lista:
            k = item[chave]
            if k in visto:
                continue
            visto.add(k)
            out.append(item)
        return out

    antes = {k: len(v) for k, v in dados.items()}
    dados["empregados"] = uniq(dados["empregados"], "empregado_id")
    dados["locais"] = uniq(dados["locais"], "local_id")
    dados["vacinas"] = uniq(dados["vacinas"], "vacina_id")

    visto = set()
    apps = []
    for a in dados["aplicacoes"]:
        k = (a["empregado_id"], a["local_id"], a["vacina_id"], a["data_aplicacao"], a["quantidade_dose"])
        if k in visto:
            continue
        visto.add(k)
        apps.append(a)
    dados["aplicacoes"] = apps
    removidos = ", ".join(f"{antes[k] - len(v)} {k}" for k, v in dados.items())
    resumo("remove_duplicates", dados, f"duplicados removidos: {removidos}")
    context["ti"].xcom_push(key="dados", value=dados)


def standardize_names(**context):
    dados = context["ti"].xcom_pull(key="dados", task_ids="remove_duplicates")

    alterados = 0
    for e in dados["empregados"]:
        antes = (e.get("cidade"), e.get("estado"))
        e["cidade"] = cidade_ok(e.get("cidade"))
        e["estado"] = estado_ok(e.get("estado"))
        alterados += antes != (e["cidade"], e["estado"])
        if e.get("nome_empregado"):
            e["nome_empregado"] = " ".join(p.capitalize() for p in e["nome_empregado"].split())

    for l in dados["locais"]:
        l["cidade"] = cidade_ok(l.get("cidade"))
        l["estado"] = estado_ok(l.get("estado"))

    for v in dados["vacinas"]:
        v["nome_vacina"] = vacina_ok(v.get("nome_vacina"))

    resumo("standardize_names", dados, f"{alterados} empregados com cidade/UF padronizada")
    context["ti"].xcom_push(key="dados", value=dados)


def apply_business_rules(**context):
    dados = context["ti"].xcom_pull(key="dados", task_ids="standardize_names")

    for e in dados["empregados"]:
        nasc = para_data(e.get("data_nascimento"))
        e["data_nascimento"] = nasc.isoformat() if nasc else None
        e["faixa_etaria"] = faixa(nasc)
        if e["sexo"] not in ("M", "F", "N"):
            e["sexo"] = "N"

    for l in dados["locais"]:
        if not l.get("regiao") or l["regiao"] == "Não informado":
            l["regiao"] = REGIAO.get(l.get("cidade"), "Não informado")

    for v in dados["vacinas"]:
        if not v.get("valor_custo_padrao"):
            v["valor_custo_padrao"] = CUSTO.get(v["nome_vacina"], 0.0)

    # Regra: a mesma vacina cadastrada mais de uma vez (mesmo nome padronizado e
    # fabricante, ids diferentes) é unificada no menor vacina_id, e as aplicações
    # que apontavam para o cadastro duplicado são redirecionadas para ele.
    canonica = {}
    remap = {}
    for v in sorted(dados["vacinas"], key=lambda x: x["vacina_id"]):
        chave = (v["nome_vacina"].lower(), (v.get("fabricante") or "").lower())
        if chave in canonica:
            remap[v["vacina_id"]] = canonica[chave]
        else:
            canonica[chave] = v["vacina_id"]
    dados["vacinas"] = [v for v in dados["vacinas"] if v["vacina_id"] not in remap]
    for a in dados["aplicacoes"]:
        a["vacina_id"] = remap.get(a["vacina_id"], a["vacina_id"])

    custos = {v["vacina_id"]: float(v["valor_custo_padrao"]) for v in dados["vacinas"]}
    nomes = {v["vacina_id"]: v["nome_vacina"] for v in dados["vacinas"]}

    for a in dados["aplicacoes"]:
        a["quantidade_dose"] = int(a.get("quantidade_dose") or 1)
        if not a.get("valor_custo") or float(a["valor_custo"]) <= 0:
            a["valor_custo"] = custos.get(a["vacina_id"], CUSTO.get(nomes.get(a["vacina_id"], ""), 0))
        a["valor_custo"] = round(float(a["valor_custo"]), 2)

    emps = {e["empregado_id"] for e in dados["empregados"]}
    locs = {l["local_id"] for l in dados["locais"]}
    vacs = {v["vacina_id"] for v in dados["vacinas"]}
    validas = []
    visto = set()
    for a in dados["aplicacoes"]:
        if a["empregado_id"] not in emps or a["local_id"] not in locs or a["vacina_id"] not in vacs:
            continue
        # após a unificação de vacinas podem surgir novas duplicatas
        k = (a["empregado_id"], a["local_id"], a["vacina_id"], a["data_aplicacao"], a["quantidade_dose"])
        if k in visto:
            continue
        visto.add(k)
        validas.append(a)
    descartadas = len(dados["aplicacoes"]) - len(validas)
    dados["aplicacoes"] = validas
    resumo("apply_business_rules", dados,
           f"{len(remap)} vacina(s) duplicada(s) unificada(s) {remap}, "
           f"{descartadas} aplicacao(oes) orfa(s) ou repetida(s) apos a unificacao descartada(s)")
    context["ti"].xcom_push(key="dados", value=dados)


def generate_surrogate_keys(**context):
    dados = context["ti"].xcom_pull(key="dados", task_ids="apply_business_rules")

    dim_emp = []
    map_emp = {}
    for i, e in enumerate(sorted(dados["empregados"], key=lambda x: x["empregado_id"]), start=1):
        sk = 1000 + i
        map_emp[e["empregado_id"]] = sk
        dim_emp.append(
            {
                "empregado_sk": sk,
                "empregado_id": e["empregado_id"],
                "nome_empregado": e["nome_empregado"],
                "sexo": e["sexo"],
                "data_nascimento": e["data_nascimento"],
                "faixa_etaria": e["faixa_etaria"],
                "cargo": e["cargo"],
                "departamento": e["departamento"],
                "cidade": e["cidade"],
                "estado": e["estado"],
            }
        )

    dim_loc = []
    map_loc = {}
    for i, l in enumerate(sorted(dados["locais"], key=lambda x: x["local_id"]), start=1):
        sk = 2000 + i
        map_loc[l["local_id"]] = sk
        dim_loc.append(
            {
                "local_sk": sk,
                "local_id": l["local_id"],
                "nome_local": l["nome_local"],
                "tipo_local": l["tipo_local"],
                "cidade": l["cidade"],
                "estado": l["estado"],
                "regiao": l["regiao"],
            }
        )

    dim_vac = []
    map_vac = {}
    for i, v in enumerate(sorted(dados["vacinas"], key=lambda x: x["vacina_id"]), start=1):
        sk = 3000 + i
        map_vac[v["vacina_id"]] = sk
        dim_vac.append(
            {
                "vacina_sk": sk,
                "vacina_id": v["vacina_id"],
                "nome_vacina": v["nome_vacina"],
                "fabricante": v["fabricante"],
                "tipo_vacina": v["tipo_vacina"],
                "doenca_prevencao": v["doenca_prevencao"],
                "quantidade_doses": int(v["quantidade_doses"]),
            }
        )

    fato = []
    for i, a in enumerate(sorted(dados["aplicacoes"], key=lambda x: (x["data_aplicacao"], x["aplicacao_id"])), start=1):
        d = para_data(a["data_aplicacao"])
        if not d:
            continue
        fato.append(
            {
                "aplicacao_sk": 50000 + i,
                "empregado_sk": map_emp[a["empregado_id"]],
                "local_sk": map_loc[a["local_id"]],
                "vacina_sk": map_vac[a["vacina_id"]],
                "data_sk": int(d.strftime("%Y%m%d")),
                "quantidade_dose": int(a["quantidade_dose"]),
                "valor_custo": float(a["valor_custo"]),
            }
        )

    for nome, linhas, chave in [("dim_empregado", dim_emp, "empregado_sk"), ("dim_local_vacinacao", dim_loc, "local_sk"),
                                ("dim_vacina", dim_vac, "vacina_sk"), ("fato_aplicacao", fato, "aplicacao_sk")]:
        if linhas:
            log.info("[ETL] %-22s %d chaves substitutas (%d a %d)", nome, len(linhas), linhas[0][chave], linhas[-1][chave])
    context["ti"].xcom_push(
        key="dw",
        value={"dim_empregado": dim_emp, "dim_local": dim_loc, "dim_vacina": dim_vac, "fato": fato},
    )


def load_dimensions(**context):
    dw = context["ti"].xcom_pull(key="dw", task_ids="generate_surrogate_keys")
    conn = PostgresHook(postgres_conn_id="postgres_dw").get_conn()
    cur = conn.cursor()

    cur.execute("TRUNCATE TABLE fato_aplicacao RESTART IDENTITY CASCADE")
    cur.execute("TRUNCATE TABLE dim_empregado RESTART IDENTITY CASCADE")
    cur.execute("TRUNCATE TABLE dim_local_vacinacao RESTART IDENTITY CASCADE")
    cur.execute("TRUNCATE TABLE dim_vacina RESTART IDENTITY CASCADE")

    cur.executemany(
        """
        INSERT INTO dim_empregado (
            empregado_sk, empregado_id, nome_empregado, sexo, data_nascimento,
            faixa_etaria, cargo, departamento, cidade, estado
        ) VALUES (
            %(empregado_sk)s, %(empregado_id)s, %(nome_empregado)s, %(sexo)s, %(data_nascimento)s,
            %(faixa_etaria)s, %(cargo)s, %(departamento)s, %(cidade)s, %(estado)s
        )
        """,
        dw["dim_empregado"],
    )
    cur.executemany(
        """
        INSERT INTO dim_local_vacinacao (
            local_sk, local_id, nome_local, tipo_local, cidade, estado, regiao
        ) VALUES (
            %(local_sk)s, %(local_id)s, %(nome_local)s, %(tipo_local)s, %(cidade)s, %(estado)s, %(regiao)s
        )
        """,
        dw["dim_local"],
    )
    cur.executemany(
        """
        INSERT INTO dim_vacina (
            vacina_sk, vacina_id, nome_vacina, fabricante, tipo_vacina,
            doenca_prevencao, quantidade_doses
        ) VALUES (
            %(vacina_sk)s, %(vacina_id)s, %(nome_vacina)s, %(fabricante)s, %(tipo_vacina)s,
            %(doenca_prevencao)s, %(quantidade_doses)s
        )
        """,
        dw["dim_vacina"],
    )

    conn.commit()
    cur.close()
    conn.close()
    log.info("[ETL] load_dimensions        dim_empregado=%d dim_local_vacinacao=%d dim_vacina=%d linhas carregadas",
             len(dw["dim_empregado"]), len(dw["dim_local"]), len(dw["dim_vacina"]))


def load_fact(**context):
    dw = context["ti"].xcom_pull(key="dw", task_ids="generate_surrogate_keys")
    conn = PostgresHook(postgres_conn_id="postgres_dw").get_conn()
    cur = conn.cursor()

    datas = list({r["data_sk"] for r in dw["fato"]})
    if datas:
        cur.execute("SELECT data_sk FROM dim_calendar WHERE data_sk = ANY(%s)", (datas,))
        existentes = {r[0] for r in cur.fetchall()}
        for data_sk in sorted(set(datas) - existentes):
            d = datetime.strptime(str(data_sk), "%Y%m%d").date()
            cur.execute(
                """
                INSERT INTO dim_calendar (
                    data_sk, data_completa, dia, mes, nome_mes, trimestre, semestre, ano,
                    dia_semana, nome_dia, fim_semana
                )
                SELECT
                    %s, %s,
                    EXTRACT(DAY FROM %s::date),
                    EXTRACT(MONTH FROM %s::date),
                    CASE EXTRACT(MONTH FROM %s::date)::int
                        WHEN 1 THEN 'Janeiro' WHEN 2 THEN 'Fevereiro' WHEN 3 THEN 'Março'
                        WHEN 4 THEN 'Abril' WHEN 5 THEN 'Maio' WHEN 6 THEN 'Junho'
                        WHEN 7 THEN 'Julho' WHEN 8 THEN 'Agosto' WHEN 9 THEN 'Setembro'
                        WHEN 10 THEN 'Outubro' WHEN 11 THEN 'Novembro' WHEN 12 THEN 'Dezembro'
                    END,
                    EXTRACT(QUARTER FROM %s::date),
                    CASE WHEN EXTRACT(MONTH FROM %s::date) <= 6 THEN 1 ELSE 2 END,
                    EXTRACT(YEAR FROM %s::date),
                    EXTRACT(ISODOW FROM %s::date),
                    CASE EXTRACT(ISODOW FROM %s::date)::int
                        WHEN 1 THEN 'Segunda-feira' WHEN 2 THEN 'Terça-feira' WHEN 3 THEN 'Quarta-feira'
                        WHEN 4 THEN 'Quinta-feira' WHEN 5 THEN 'Sexta-feira' WHEN 6 THEN 'Sábado'
                        WHEN 7 THEN 'Domingo'
                    END,
                    CASE WHEN EXTRACT(ISODOW FROM %s::date) IN (6,7) THEN 'S' ELSE 'N' END
                ON CONFLICT (data_sk) DO NOTHING
                """,
                (data_sk, d, d, d, d, d, d, d, d, d, d),
            )

    cur.execute("TRUNCATE TABLE fato_aplicacao RESTART IDENTITY")
    cur.executemany(
        """
        INSERT INTO fato_aplicacao (
            aplicacao_sk, empregado_sk, local_sk, vacina_sk, data_sk,
            quantidade_dose, valor_custo
        ) VALUES (
            %(aplicacao_sk)s, %(empregado_sk)s, %(local_sk)s, %(vacina_sk)s, %(data_sk)s,
            %(quantidade_dose)s, %(valor_custo)s
        )
        """,
        dw["fato"],
    )
    conn.commit()
    cur.execute("SELECT COUNT(*), SUM(valor_custo) FROM fato_aplicacao")
    linhas, custo = cur.fetchone()
    log.info("[ETL] load_fact              fato_aplicacao=%d linhas carregadas, custo total=%.2f", linhas, custo or 0)
    cur.close()
    conn.close()


def refresh_views(**context):
    hook = PostgresHook(postgres_conn_id="postgres_dw")
    with open("/opt/airflow/sql/postgres/03_views.sql", "r", encoding="utf-8") as f:
        hook.run(f.read())
    hook.run(
        """
        GRANT SELECT ON
            vw_aplicacoes_mes,
            vw_cobertura_departamento,
            vw_aplicacoes_vacina,
            vw_aplicacoes_local,
            vw_kpi_totais,
            vw_aplicacoes_regiao,
            vw_aplicacoes_cidade
        TO powerbi_vacinas
        """
    )
    log.info("[ETL] refresh_views          7 views recriadas e SELECT concedido a powerbi_vacinas")


with DAG(
    dag_id="etl_vacinas",
    default_args={
        "owner": "aluno",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:
    t1 = PythonOperator(task_id="extract_mariadb", python_callable=extract_mariadb)
    t2 = PythonOperator(task_id="validate_required", python_callable=validate_required)
    t3 = PythonOperator(task_id="treat_nulls", python_callable=treat_nulls)
    t4 = PythonOperator(task_id="remove_duplicates", python_callable=remove_duplicates)
    t5 = PythonOperator(task_id="standardize_names", python_callable=standardize_names)
    t6 = PythonOperator(task_id="apply_business_rules", python_callable=apply_business_rules)
    t7 = PythonOperator(task_id="generate_surrogate_keys", python_callable=generate_surrogate_keys)
    t8 = PythonOperator(task_id="load_dimensions", python_callable=load_dimensions)
    t9 = PythonOperator(task_id="load_fact", python_callable=load_fact)
    t10 = PythonOperator(task_id="refresh_views", python_callable=refresh_views)

    t1 >> t2 >> t3 >> t4 >> t5 >> t6 >> t7 >> t8 >> t9 >> t10
