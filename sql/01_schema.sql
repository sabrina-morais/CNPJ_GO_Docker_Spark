CREATE SCHEMA IF NOT EXISTS cnpj;

CREATE TABLE IF NOT EXISTS cnpj.empresa (
    cnpj_basico CHAR(8) PRIMARY KEY,
    razao_social TEXT,
    natureza_juridica CHAR(4),
    qualificacao_responsavel CHAR(2),
    capital_social TEXT,
    porte_empresa CHAR(2),
    ente_federativo_responsavel TEXT
);

CREATE TABLE IF NOT EXISTS cnpj.estabelecimento (
    cnpj_completo CHAR(14) PRIMARY KEY,
    cnpj_basico CHAR(8),
    cnpj_ordem CHAR(4),
    cnpj_dv CHAR(2),
    identificador_matriz_filial CHAR(1),
    nome_fantasia TEXT,
    situacao_cadastral CHAR(2),
    data_situacao_cadastral CHAR(8),
    motivo_situacao_cadastral CHAR(2),
    nome_cidade_exterior TEXT,
    pais CHAR(3),
    data_inicio_atividade CHAR(8),
    cnae_fiscal_principal CHAR(7),
    cnae_fiscal_secundaria TEXT,
    tipo_logradouro TEXT,
    logradouro TEXT,
    numero TEXT,
    complemento TEXT,
    bairro TEXT,
    cep CHAR(8),
    uf CHAR(2),
    municipio CHAR(4),
    ddd1 CHAR(4),
    telefone1 TEXT,
    ddd2 CHAR(4),
    telefone2 TEXT,
    ddd_fax CHAR(4),
    fax TEXT,
    correio_eletronico TEXT,
    situacao_especial TEXT,
    data_situacao_especial CHAR(8)
);

CREATE TABLE IF NOT EXISTS cnpj.socio (
    id BIGSERIAL PRIMARY KEY,
    cnpj_basico CHAR(8),
    identificador_socio CHAR(1),
    nome_socio_razao_social TEXT,
    cpf_cnpj_socio TEXT,
    qualificacao_socio CHAR(2),
    data_entrada_sociedade CHAR(8),
    pais CHAR(3),
    representante_legal TEXT,
    nome_representante TEXT,
    qualificacao_representante_legal CHAR(2),
    faixa_etaria CHAR(1)
);

CREATE TABLE IF NOT EXISTS cnpj.simples (
    cnpj_basico CHAR(8) PRIMARY KEY,
    opcao_simples CHAR(1),
    data_opcao_simples CHAR(8),
    data_exclusao_simples CHAR(8),
    opcao_mei CHAR(1),
    data_opcao_mei CHAR(8),
    data_exclusao_mei CHAR(8)
);

CREATE TABLE IF NOT EXISTS cnpj.cnae (
    codigo CHAR(7) PRIMARY KEY,
    descricao TEXT
);
CREATE TABLE IF NOT EXISTS cnpj.municipio (
    codigo CHAR(4) PRIMARY KEY,
    descricao TEXT
);
CREATE TABLE IF NOT EXISTS cnpj.natureza_juridica (
    codigo CHAR(4) PRIMARY KEY,
    descricao TEXT
);
CREATE TABLE IF NOT EXISTS cnpj.qualificacao (
    codigo CHAR(2) PRIMARY KEY,
    descricao TEXT
);
CREATE TABLE IF NOT EXISTS cnpj.pais (
    codigo CHAR(3) PRIMARY KEY,
    descricao TEXT
);
CREATE TABLE IF NOT EXISTS cnpj.motivo_situacao (
    codigo CHAR(2) PRIMARY KEY,
    descricao TEXT
);

CREATE INDEX IF NOT EXISTS ix_estab_basico ON cnpj.estabelecimento(cnpj_basico);
CREATE INDEX IF NOT EXISTS ix_estab_municipio ON cnpj.estabelecimento(municipio);
CREATE INDEX IF NOT EXISTS ix_estab_cnae ON cnpj.estabelecimento(cnae_fiscal_principal);
CREATE INDEX IF NOT EXISTS ix_estab_situacao ON cnpj.estabelecimento(situacao_cadastral);
CREATE INDEX IF NOT EXISTS ix_socio_basico ON cnpj.socio(cnpj_basico);
CREATE INDEX IF NOT EXISTS ix_empresa_razao ON cnpj.empresa USING gin (to_tsvector('simple', coalesce(razao_social,'')));
