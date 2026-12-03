CREATE OR REPLACE VIEW vw_aplicacoes_mes AS
SELECT
    c.ano,
    c.mes,
    c.nome_mes,
    SUM(f.quantidade_dose) AS total_aplicacoes,
    SUM(f.valor_custo) AS custo_total,
    TO_CHAR(MAKE_DATE(c.ano, c.mes, 1), 'YYYY-MM') AS periodo
FROM fato_aplicacao f
JOIN dim_calendar c ON c.data_sk = f.data_sk
GROUP BY c.ano, c.mes, c.nome_mes
ORDER BY c.ano, c.mes;

CREATE OR REPLACE VIEW vw_cobertura_departamento AS
SELECT
    e.departamento,
    COUNT(DISTINCT e.empregado_sk) AS total_empregados,
    COUNT(DISTINCT CASE WHEN f.aplicacao_sk IS NOT NULL THEN e.empregado_sk END) AS empregados_vacinados,
    ROUND(
        100.0 * COUNT(DISTINCT CASE WHEN f.aplicacao_sk IS NOT NULL THEN e.empregado_sk END)
        / NULLIF(COUNT(DISTINCT e.empregado_sk), 0),
        2
    ) AS cobertura_percentual,
    COALESCE(SUM(f.quantidade_dose), 0) AS total_aplicacoes
FROM dim_empregado e
LEFT JOIN fato_aplicacao f ON f.empregado_sk = e.empregado_sk
GROUP BY e.departamento
ORDER BY cobertura_percentual DESC NULLS LAST, e.departamento;

CREATE OR REPLACE VIEW vw_aplicacoes_vacina AS
SELECT
    v.nome_vacina,
    v.fabricante,
    v.tipo_vacina,
    v.doenca_prevencao,
    SUM(f.quantidade_dose) AS total_aplicacoes,
    SUM(f.valor_custo) AS custo_total
FROM fato_aplicacao f
JOIN dim_vacina v ON v.vacina_sk = f.vacina_sk
GROUP BY v.nome_vacina, v.fabricante, v.tipo_vacina, v.doenca_prevencao
ORDER BY total_aplicacoes DESC;

CREATE OR REPLACE VIEW vw_aplicacoes_local AS
SELECT
    l.nome_local,
    l.tipo_local,
    l.cidade,
    l.estado,
    l.regiao,
    SUM(f.quantidade_dose) AS total_aplicacoes,
    SUM(f.valor_custo) AS custo_total
FROM fato_aplicacao f
JOIN dim_local_vacinacao l ON l.local_sk = f.local_sk
GROUP BY l.nome_local, l.tipo_local, l.cidade, l.estado, l.regiao
ORDER BY total_aplicacoes DESC;

CREATE OR REPLACE VIEW vw_kpi_totais AS
SELECT
    COALESCE(SUM(quantidade_dose), 0) AS total_aplicacoes,
    COALESCE(SUM(valor_custo), 0) AS custo_total_campanhas,
    (SELECT COUNT(*) FROM dim_empregado) AS total_empregados,
    (SELECT COUNT(DISTINCT empregado_sk) FROM fato_aplicacao) AS empregados_vacinados,
    ROUND(
        100.0 * (SELECT COUNT(DISTINCT empregado_sk)::NUMERIC FROM fato_aplicacao)
        / NULLIF((SELECT COUNT(*)::NUMERIC FROM dim_empregado), 0),
        2
    ) AS cobertura_vacinal_percentual
FROM fato_aplicacao;

CREATE OR REPLACE VIEW vw_aplicacoes_regiao AS
SELECT
    l.regiao,
    l.estado,
    SUM(f.quantidade_dose) AS total_aplicacoes,
    SUM(f.valor_custo) AS custo_total
FROM fato_aplicacao f
JOIN dim_local_vacinacao l ON l.local_sk = f.local_sk
GROUP BY l.regiao, l.estado
ORDER BY total_aplicacoes DESC;

CREATE OR REPLACE VIEW vw_aplicacoes_cidade AS
SELECT
    l.cidade,
    l.estado,
    l.regiao,
    CASE l.cidade
        WHEN 'Curitiba' THEN -25.4284
        WHEN 'Londrina' THEN -23.3045
        WHEN 'Maringá' THEN -23.4205
        WHEN 'Foz do Iguaçu' THEN -25.5163
        WHEN 'Cascavel' THEN -24.9578
        WHEN 'Ponta Grossa' THEN -25.0916
        WHEN 'Guarapuava' THEN -25.3907
        WHEN 'São José dos Pinhais' THEN -25.5705
        ELSE NULL
    END AS latitude,
    CASE l.cidade
        WHEN 'Curitiba' THEN -49.2733
        WHEN 'Londrina' THEN -51.1696
        WHEN 'Maringá' THEN -51.9333
        WHEN 'Foz do Iguaçu' THEN -54.5854
        WHEN 'Cascavel' THEN -53.4595
        WHEN 'Ponta Grossa' THEN -50.1668
        WHEN 'Guarapuava' THEN -51.4626
        WHEN 'São José dos Pinhais' THEN -49.1908
        ELSE NULL
    END AS longitude,
    SUM(f.quantidade_dose) AS total_aplicacoes,
    SUM(f.valor_custo) AS custo_total,
    l.cidade || ', ' || l.estado || ', Brasil' AS local_mapa
FROM fato_aplicacao f
JOIN dim_local_vacinacao l ON l.local_sk = f.local_sk
GROUP BY l.cidade, l.estado, l.regiao
ORDER BY total_aplicacoes DESC;
