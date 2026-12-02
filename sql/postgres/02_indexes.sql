CREATE INDEX IF NOT EXISTS idx_fato_empregado_sk ON fato_aplicacao (empregado_sk);
CREATE INDEX IF NOT EXISTS idx_fato_local_sk ON fato_aplicacao (local_sk);
CREATE INDEX IF NOT EXISTS idx_fato_vacina_sk ON fato_aplicacao (vacina_sk);
CREATE INDEX IF NOT EXISTS idx_fato_data_sk ON fato_aplicacao (data_sk);
CREATE INDEX IF NOT EXISTS idx_fato_data_vacina ON fato_aplicacao (data_sk, vacina_sk);
CREATE INDEX IF NOT EXISTS idx_fato_data_local ON fato_aplicacao (data_sk, local_sk);

CREATE INDEX IF NOT EXISTS idx_dim_emp_departamento ON dim_empregado (departamento);
CREATE INDEX IF NOT EXISTS idx_dim_emp_faixa_etaria ON dim_empregado (faixa_etaria);

CREATE INDEX IF NOT EXISTS idx_dim_local_cidade ON dim_local_vacinacao (cidade);
CREATE INDEX IF NOT EXISTS idx_dim_local_regiao ON dim_local_vacinacao (regiao);

CREATE INDEX IF NOT EXISTS idx_dim_vacina_nome ON dim_vacina (nome_vacina);
CREATE INDEX IF NOT EXISTS idx_dim_vacina_fabricante ON dim_vacina (fabricante);

CREATE INDEX IF NOT EXISTS idx_dim_cal_ano ON dim_calendar (ano);
CREATE INDEX IF NOT EXISTS idx_dim_cal_mes ON dim_calendar (mes);
CREATE INDEX IF NOT EXISTS idx_dim_cal_ano_mes ON dim_calendar (ano, mes);
