USE vacinas_oltp;

CREATE TABLE empregado (
    empregado_id   VARCHAR(20)  NOT NULL PRIMARY KEY,
    nome_empregado VARCHAR(120) NOT NULL,
    sexo           CHAR(1)      NULL,
    data_nascimento DATE        NULL,
    cargo          VARCHAR(80)  NULL,
    departamento   VARCHAR(80)  NULL,
    cidade         VARCHAR(80)  NULL,
    estado         VARCHAR(40)  NULL
);

CREATE TABLE local_vacinacao (
    local_id   VARCHAR(20)  NOT NULL PRIMARY KEY,
    nome_local VARCHAR(120) NOT NULL,
    tipo_local VARCHAR(40)  NULL,
    cidade     VARCHAR(80)  NULL,
    estado     VARCHAR(40)  NULL,
    regiao     VARCHAR(80)  NULL
);

CREATE TABLE vacina (
    vacina_id          VARCHAR(20)   NOT NULL PRIMARY KEY,
    nome_vacina        VARCHAR(120)  NOT NULL,
    fabricante         VARCHAR(120)  NULL,
    tipo_vacina        VARCHAR(80)   NULL,
    doenca_prevencao   VARCHAR(120)  NULL,
    quantidade_doses   INT           NULL,
    valor_custo_padrao DECIMAL(10,2) NULL
);

CREATE TABLE aplicacao (
    aplicacao_id     INT            NOT NULL AUTO_INCREMENT PRIMARY KEY,
    empregado_id     VARCHAR(20)    NOT NULL,
    local_id         VARCHAR(20)    NOT NULL,
    vacina_id        VARCHAR(20)    NOT NULL,
    data_aplicacao   DATE           NOT NULL,
    quantidade_dose  INT            NULL,
    valor_custo      DECIMAL(10,2)  NULL,
    CONSTRAINT fk_aplicacao_empregado FOREIGN KEY (empregado_id) REFERENCES empregado (empregado_id),
    CONSTRAINT fk_aplicacao_local     FOREIGN KEY (local_id)     REFERENCES local_vacinacao (local_id),
    CONSTRAINT fk_aplicacao_vacina    FOREIGN KEY (vacina_id)    REFERENCES vacina (vacina_id)
);

CREATE INDEX idx_aplicacao_data ON aplicacao (data_aplicacao);
CREATE INDEX idx_aplicacao_empregado ON aplicacao (empregado_id);
CREATE INDEX idx_aplicacao_vacina ON aplicacao (vacina_id);
