import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine

st.set_page_config(page_title="Vacinas BI", layout="wide")

DB_URL = os.getenv(
    "DW_URL",
    "postgresql+psycopg2://powerbi_vacinas:powerbi123@localhost:5432/vacinas_dw",
)


@st.cache_data(ttl=60)
def load(sql: str) -> pd.DataFrame:
    eng = create_engine(DB_URL)
    with eng.connect() as conn:
        return pd.read_sql(sql, conn)


def kpi_row(kpi: pd.DataFrame):
    c1, c2, c3 = st.columns(3)
    row = kpi.iloc[0]
    c1.metric("Total de Aplicações", int(row["total_aplicacoes"]))
    c2.metric("Cobertura Vacinal", f"{float(row['cobertura_vacinal_percentual']):.2f}%")
    c3.metric("Custo Total", f"R$ {float(row['custo_total_campanhas']):,.2f}")


pagina = st.sidebar.radio(
    "Páginas",
    ["Visão Executiva", "Análise de Vacinas", "Análise Geográfica"],
)

try:
    kpi = load("SELECT * FROM vw_kpi_totais")
    mes = load("SELECT * FROM vw_aplicacoes_mes ORDER BY ano, mes")
    vac = load("SELECT * FROM vw_aplicacoes_vacina ORDER BY total_aplicacoes DESC")
    local = load("SELECT * FROM vw_aplicacoes_local ORDER BY total_aplicacoes DESC")
    cob = load("SELECT * FROM vw_cobertura_departamento ORDER BY cobertura_percentual DESC")
    cidade = load("SELECT * FROM vw_aplicacoes_cidade ORDER BY total_aplicacoes DESC")
    regiao = load("SELECT * FROM vw_aplicacoes_regiao ORDER BY total_aplicacoes DESC")
except Exception as e:
    st.error(f"Não conectou no DW. Suba o docker e rode a DAG. Detalhe: {e}")
    st.stop()

mes["periodo"] = mes["ano"].astype(str) + "-" + mes["mes"].astype(str).str.zfill(2)

if pagina == "Visão Executiva":
    st.title("Visão Executiva")
    kpi_row(kpi)

    c1, c2 = st.columns(2)
    with c1:
        fig = px.line(
            mes,
            x="periodo",
            y="total_aplicacoes",
            markers=True,
            title="Evolução das aplicações",
        )
        st.plotly_chart(fig, use_container_width=True)
    with c2:
        fig = px.pie(
            vac,
            names="nome_vacina",
            values="total_aplicacoes",
            title="Participação das vacinas",
            hole=0.35,
        )
        st.plotly_chart(fig, use_container_width=True)

    st.subheader("Cobertura por departamento")
    st.dataframe(cob, use_container_width=True)

elif pagina == "Análise de Vacinas":
    st.title("Análise de Vacinas")
    kpi_row(kpi)

    fig = px.bar(
        vac,
        x="nome_vacina",
        y="total_aplicacoes",
        color="fabricante",
        title="Aplicações por vacina",
    )
    fig.update_layout(xaxis_tickangle=-30)
    st.plotly_chart(fig, use_container_width=True)

    st.subheader("Ranking")
    ranking = vac[["nome_vacina", "fabricante", "total_aplicacoes", "custo_total"]].copy()
    ranking.insert(0, "pos", range(1, len(ranking) + 1))
    st.dataframe(ranking, use_container_width=True)

else:
    st.title("Análise Geográfica")
    kpi_row(kpi)

    mapa = cidade.dropna(subset=["latitude", "longitude"]).copy()
    if not mapa.empty:
        fig = px.scatter_mapbox(
            mapa,
            lat="latitude",
            lon="longitude",
            size="total_aplicacoes",
            color="total_aplicacoes",
            hover_name="cidade",
            hover_data={"estado": True, "regiao": True, "custo_total": True, "latitude": False, "longitude": False},
            zoom=5.5,
            title="Distribuição por cidade",
            mapbox_style="open-street-map",
            height=480,
        )
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.warning("Sem coordenadas para o mapa.")

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Por local")
        st.dataframe(local, use_container_width=True)
    with c2:
        st.subheader("Por região")
        st.dataframe(regiao, use_container_width=True)
