DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'powerbi_vacinas') THEN
        CREATE ROLE powerbi_vacinas LOGIN PASSWORD 'powerbi123';
    ELSE
        ALTER ROLE powerbi_vacinas WITH LOGIN PASSWORD 'powerbi123';
    END IF;
END
$$;

REVOKE ALL ON DATABASE vacinas_dw FROM PUBLIC;
GRANT CONNECT ON DATABASE vacinas_dw TO powerbi_vacinas;
GRANT USAGE ON SCHEMA public TO powerbi_vacinas;

REVOKE ALL ON ALL TABLES IN SCHEMA public FROM powerbi_vacinas;

GRANT SELECT ON
    vw_aplicacoes_mes,
    vw_cobertura_departamento,
    vw_aplicacoes_vacina,
    vw_aplicacoes_local,
    vw_kpi_totais,
    vw_aplicacoes_regiao,
    vw_aplicacoes_cidade
TO powerbi_vacinas;

ALTER DEFAULT PRIVILEGES IN SCHEMA public
    REVOKE ALL ON TABLES FROM powerbi_vacinas;
