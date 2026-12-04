CREATE SCHEMA IF NOT EXISTS ml;

CREATE TABLE IF NOT EXISTS ml.polos_municipio (
    competencia VARCHAR(7) NOT NULL,
    municipio VARCHAR(4) NOT NULL,
    nome_municipio TEXT,
    cluster INTEGER,
    perfil_cluster TEXT,
    total_estabelecimentos BIGINT,
    empresas_distintas BIGINT,
    estabelecimentos_ativos BIGINT,
    estabelecimentos_baixados BIGINT,
    estabelecimentos_suspensos BIGINT,
    estabelecimentos_inaptos BIGINT,
    inicios_atividade_ultimos_36_meses BIGINT,
    diversidade_cnae BIGINT,
    diversidade_divisao_cnae BIGINT,
    empresas_microporte BIGINT,
    empresas_pequeno_porte BIGINT,
    empresas_simples BIGINT,
    empresas_mei BIGINT,
    capital_social_medio_declarado DOUBLE PRECISION,
    taxa_atividade DOUBLE PRECISION,
    taxa_baixas DOUBLE PRECISION,
    taxa_suspensao DOUBLE PRECISION,
    taxa_inaptidao DOUBLE PRECISION,
    taxa_abertura_recente_36m DOUBLE PRECISION,
    taxa_mei DOUBLE PRECISION,
    taxa_simples DOUBLE PRECISION,
    taxa_microporte DOUBLE PRECISION,
    taxa_pequeno_porte DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS ix_polos_municipio_comp_cluster
    ON ml.polos_municipio (competencia, cluster);

CREATE TABLE IF NOT EXISTS ml.perfis_cluster (
    cluster INTEGER,
    media_log_ativos DOUBLE PRECISION,
    media_log_diversidade DOUBLE PRECISION,
    media_taxa_abertura_recente DOUBLE PRECISION,
    media_taxa_atividade DOUBLE PRECISION,
    media_taxa_baixas DOUBLE PRECISION,
    quantidade_municipios BIGINT,
    indice_perfil DOUBLE PRECISION,
    ordem_perfil BIGINT,
    perfil_cluster TEXT,
    competencia VARCHAR(7) NOT NULL
);

CREATE TABLE IF NOT EXISTS ml.metricas_kmeans (
    competencia VARCHAR(7) NOT NULL,
    k INTEGER,
    silhouette DOUBLE PRECISION,
    municipios BIGINT,
    modelo_escolhido INTEGER
);

CREATE TABLE IF NOT EXISTS ml.ranking_cnae_municipio (
    municipio VARCHAR(4),
    cnae VARCHAR(7),
    estabelecimentos_cnae BIGINT,
    total_municipio BIGINT,
    participacao_cnae DOUBLE PRECISION,
    ranking BIGINT,
    cluster INTEGER,
    competencia VARCHAR(7) NOT NULL
);
