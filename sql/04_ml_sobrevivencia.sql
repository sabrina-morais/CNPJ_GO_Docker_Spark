-- Resultados do modelo Random Forest de risco de encerramento (app/ml/modelo_sobrevivencia.py).
-- O próprio script cria estas tabelas se não existirem; este arquivo documenta o esquema.

CREATE SCHEMA IF NOT EXISTS ml;

-- Registro de execução: versão do Spark, modo, núcleos, partições, tempos e tamanho da base.
CREATE TABLE IF NOT EXISTS ml.rf_execucao (competencia VARCHAR(7) NOT NULL, chave TEXT, valor TEXT);

-- Métricas no conjunto de teste: Random Forest e modelos de referência (baseline).
CREATE TABLE IF NOT EXISTS ml.rf_metricas (
    competencia VARCHAR(7) NOT NULL, modelo TEXT, limiar DOUBLE PRECISION,
    auc_roc DOUBLE PRECISION, auc_pr DOUBLE PRECISION, acuracia DOUBLE PRECISION,
    precisao DOUBLE PRECISION, recall DOUBLE PRECISION, f1 DOUBLE PRECISION,
    tp BIGINT, fp BIGINT, fn BIGINT, tn BIGINT);

-- Grade de hiperparâmetros avaliada no ajuste (AUC de validação).
CREATE TABLE IF NOT EXISTS ml.rf_ajuste (
    competencia VARCHAR(7) NOT NULL, num_trees INTEGER, max_depth INTEGER,
    min_instances INTEGER, auc_validacao DOUBLE PRECISION, escolhido INTEGER);

-- Importância das variáveis do Random Forest escolhido.
CREATE TABLE IF NOT EXISTS ml.rf_importancias (
    competencia VARCHAR(7) NOT NULL, ranking INTEGER, variavel TEXT, descricao TEXT,
    importancia DOUBLE PRECISION);

-- Precisão, recall e volume acionado para cada limiar de probabilidade (0,05 a 0,95).
CREATE TABLE IF NOT EXISTS ml.rf_limiares (
    competencia VARCHAR(7) NOT NULL, limiar DOUBLE PRECISION, tp BIGINT, fp BIGINT,
    fn BIGINT, tn BIGINT, precisao DOUBLE PRECISION, recall DOUBLE PRECISION,
    f1 DOUBLE PRECISION, taxa_acionada DOUBLE PRECISION);

-- Taxa real de encerramento por decil de risco previsto (decil 1 = maior risco).
CREATE TABLE IF NOT EXISTS ml.rf_decis (
    competencia VARCHAR(7) NOT NULL, decil INTEGER, empresas BIGINT, encerradas BIGINT,
    taxa_encerramento DOUBLE PRECISION, captura_acumulada DOUBLE PRECISION,
    prob_min DOUBLE PRECISION, prob_max DOUBLE PRECISION);

-- Pontos da curva ROC no conjunto de teste, por modelo.
CREATE TABLE IF NOT EXISTS ml.rf_roc (
    competencia VARCHAR(7) NOT NULL, modelo TEXT, fpr DOUBLE PRECISION, tpr DOUBLE PRECISION);

-- Consultas de exemplo -------------------------------------------------------------------
-- SELECT modelo, auc_roc, acuracia, precisao, recall, f1 FROM ml.rf_metricas WHERE competencia = 'AAAA-MM';
-- SELECT ranking, descricao, importancia FROM ml.rf_importancias WHERE competencia = 'AAAA-MM' ORDER BY ranking;
-- SELECT decil, taxa_encerramento, captura_acumulada FROM ml.rf_decis WHERE competencia = 'AAAA-MM' ORDER BY decil;
-- SELECT limiar, precisao, recall, taxa_acionada FROM ml.rf_limiares WHERE competencia = 'AAAA-MM' ORDER BY limiar;
