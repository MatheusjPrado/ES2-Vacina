CREATE TABLE dim_empregado (
    empregado_sk    INTEGER      NOT NULL PRIMARY KEY,
    empregado_id    VARCHAR(20)  NOT NULL,
    nome_empregado  VARCHAR(120) NOT NULL,
    sexo            CHAR(1),
    data_nascimento DATE,
    faixa_etaria    VARCHAR(30),
    cargo           VARCHAR(80),
    departamento    VARCHAR(80),
    cidade          VARCHAR(80),
    estado          VARCHAR(40),
    CONSTRAINT uq_dim_empregado_id UNIQUE (empregado_id)
);

CREATE TABLE dim_local_vacinacao (
    local_sk   INTEGER      NOT NULL PRIMARY KEY,
    local_id   VARCHAR(20)  NOT NULL,
    nome_local VARCHAR(120) NOT NULL,
    tipo_local VARCHAR(40),
    cidade     VARCHAR(80),
    estado     VARCHAR(40),
    regiao     VARCHAR(80),
    CONSTRAINT uq_dim_local_id UNIQUE (local_id)
);

CREATE TABLE dim_vacina (
    vacina_sk          INTEGER       NOT NULL PRIMARY KEY,
    vacina_id          VARCHAR(20)   NOT NULL,
    nome_vacina        VARCHAR(120)  NOT NULL,
    fabricante         VARCHAR(120),
    tipo_vacina        VARCHAR(80),
    doenca_prevencao   VARCHAR(120),
    quantidade_doses   INTEGER,
    CONSTRAINT uq_dim_vacina_id UNIQUE (vacina_id)
);

CREATE TABLE dim_calendar (
    data_sk        INTEGER     NOT NULL PRIMARY KEY,
    data_completa  DATE        NOT NULL,
    dia            SMALLINT    NOT NULL,
    mes            SMALLINT    NOT NULL,
    nome_mes       VARCHAR(20) NOT NULL,
    trimestre      SMALLINT    NOT NULL,
    semestre       SMALLINT    NOT NULL,
    ano            SMALLINT    NOT NULL,
    dia_semana     SMALLINT    NOT NULL,
    nome_dia       VARCHAR(20) NOT NULL,
    fim_semana     CHAR(1)     NOT NULL,
    CONSTRAINT uq_dim_calendar_data UNIQUE (data_completa)
);

CREATE TABLE fato_aplicacao (
    aplicacao_sk     INTEGER        NOT NULL PRIMARY KEY,
    empregado_sk     INTEGER        NOT NULL,
    local_sk         INTEGER        NOT NULL,
    vacina_sk        INTEGER        NOT NULL,
    data_sk          INTEGER        NOT NULL,
    quantidade_dose  INTEGER        NOT NULL,
    valor_custo      NUMERIC(10, 2) NOT NULL,
    CONSTRAINT fk_fato_empregado FOREIGN KEY (empregado_sk) REFERENCES dim_empregado (empregado_sk),
    CONSTRAINT fk_fato_local     FOREIGN KEY (local_sk)     REFERENCES dim_local_vacinacao (local_sk),
    CONSTRAINT fk_fato_vacina    FOREIGN KEY (vacina_sk)    REFERENCES dim_vacina (vacina_sk),
    CONSTRAINT fk_fato_calendar  FOREIGN KEY (data_sk)      REFERENCES dim_calendar (data_sk)
);

INSERT INTO dim_calendar (
    data_sk, data_completa, dia, mes, nome_mes, trimestre, semestre, ano,
    dia_semana, nome_dia, fim_semana
)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER,
    d,
    EXTRACT(DAY FROM d)::SMALLINT,
    EXTRACT(MONTH FROM d)::SMALLINT,
    CASE EXTRACT(MONTH FROM d)::INT
        WHEN 1 THEN 'Janeiro'
        WHEN 2 THEN 'Fevereiro'
        WHEN 3 THEN 'Março'
        WHEN 4 THEN 'Abril'
        WHEN 5 THEN 'Maio'
        WHEN 6 THEN 'Junho'
        WHEN 7 THEN 'Julho'
        WHEN 8 THEN 'Agosto'
        WHEN 9 THEN 'Setembro'
        WHEN 10 THEN 'Outubro'
        WHEN 11 THEN 'Novembro'
        WHEN 12 THEN 'Dezembro'
    END,
    EXTRACT(QUARTER FROM d)::SMALLINT,
    CASE WHEN EXTRACT(MONTH FROM d)::INT <= 6 THEN 1 ELSE 2 END,
    EXTRACT(YEAR FROM d)::SMALLINT,
    EXTRACT(ISODOW FROM d)::SMALLINT,
    CASE EXTRACT(ISODOW FROM d)::INT
        WHEN 1 THEN 'Segunda-feira'
        WHEN 2 THEN 'Terça-feira'
        WHEN 3 THEN 'Quarta-feira'
        WHEN 4 THEN 'Quinta-feira'
        WHEN 5 THEN 'Sexta-feira'
        WHEN 6 THEN 'Sábado'
        WHEN 7 THEN 'Domingo'
    END,
    CASE WHEN EXTRACT(ISODOW FROM d)::INT IN (6, 7) THEN 'S' ELSE 'N' END
FROM generate_series('2024-01-01'::DATE, '2027-12-31'::DATE, '1 day'::INTERVAL) AS d;
