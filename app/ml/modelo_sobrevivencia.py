#!/usr/bin/env python3
"""
Random Forest (pyspark.ml) para estimar o risco de encerramento de empresas novas em Goiás.

Pergunta de negócio
    Entre as empresas (matrizes) abertas em Goiás há 2 a 5 anos, quais têm maior risco de
    já ter encerrado as atividades? Um gestor de apoio a pequenos negócios usa o risco
    estimado para priorizar orientação e crédito preventivo.

Alvo (label)
    1 = encerrada na competência analisada (situação 03 suspensa, 04 inapta ou 08 baixada)
    0 = ativa (situação 02). Situação 01 (nula) é descartada.
    Só entram entidades empresariais (natureza jurídica 2xxx): CNPJs de campanha eleitoral
    (4090) eram ~4% da coorte e encerram 100% por regra, inflando o desempenho.

Variáveis explicativas (somente informações disponíveis na abertura, para evitar vazamento)
    cnae_divisao, natureza_juridica, porte_empresa, idade_meses, mes_abertura,
    log_capital_social, qtd_cnae_secundaria, mei_na_abertura, simples_na_abertura,
    log_estoque_municipio; quadro societário (nº de sócios, sócios PJ, sócio estrangeiro,
    faixas etárias); filial aberta no 1º ano; taxa histórica de encerramento da atividade
    (subclasse CNAE) e do município, medida em coortes anteriores (5 a 10 anos).
    O grupo CNAE (3 dígitos, ~250 categorias) foi testado como categoria e estourou a memória
    do executor; a taxa histórica por subclasse leva essa informação ao modelo.
    E-mail e telefone foram testados e descartados: estão preenchidos em ~100% da coorte.
    Ficam de fora: data e motivo da situação cadastral, situação especial e a opção ATUAL
    pelo Simples/MEI (todas mudam quando a empresa encerra).

Entrada esperada (gerada por app/etl_cnpj_go.py):
    <parquet>/competencia=AAAA-MM/{estabelecimentos_go, empresas_go, simples_go, socios_go}

Saídas:
    <output>/competencia=AAAA-MM/resumo.json   métricas, ajuste, limiares, decis, importâncias
    <output>/competencia=AAAA-MM/modelo_rf      PipelineModel do melhor Random Forest
    PostgreSQL, schema ml: rf_execucao, rf_metricas, rf_ajuste, rf_importancias,
                           rf_limiares, rf_decis, rf_roc
"""
import argparse
import json
import os
import time
from pathlib import Path

import psycopg
from pyspark import __version__ as SPARK_VERSION
from pyspark.ml import Pipeline
from pyspark.ml.classification import (DecisionTreeClassifier, GBTClassifier,
                                       LogisticRegression, RandomForestClassifier)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import (Bucketizer, OneHotEncoder, StandardScaler, StringIndexer,
                                VectorAssembler)
from pyspark.ml.functions import vector_to_array
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder, TrainValidationSplit
from pyspark.sql import SparkSession, functions as F

ATIVA = "02"
ENCERRADAS = ["03", "04", "08"]
CAT_COLS = ["cnae_divisao", "natureza_juridica", "porte_empresa"]
NUM_COLS = [
    "idade_meses", "mes_abertura", "log_capital_social", "qtd_cnae_secundaria",
    "mei_na_abertura", "simples_na_abertura", "log_estoque_municipio",
    "qtd_socios", "qtd_socios_pj", "socio_estrangeiro", "faixa_etaria_min",
    "faixa_etaria_max", "filial_1o_ano", "taxa_hist_cnae", "taxa_hist_municipio",
]
FEATURES_RF = [f"{c}_idx" for c in CAT_COLS] + NUM_COLS
NOMES_LEGIVEIS = {
    "cnae_divisao_idx": "Atividade (divisão CNAE)",
    "natureza_juridica_idx": "Natureza jurídica",
    "porte_empresa_idx": "Porte declarado",
    "idade_meses": "Idade da empresa (meses)",
    "mes_abertura": "Mês de abertura",
    "log_capital_social": "Capital social (log)",
    "qtd_cnae_secundaria": "Nº de atividades secundárias",
    "mei_na_abertura": "Abriu como MEI",
    "simples_na_abertura": "Abriu no Simples Nacional",
    "log_estoque_municipio": "Tamanho do município (log)",
    "qtd_socios": "Nº de sócios",
    "qtd_socios_pj": "Nº de sócios pessoa jurídica",
    "socio_estrangeiro": "Tem sócio estrangeiro",
    "faixa_etaria_min": "Faixa etária do sócio mais novo",
    "faixa_etaria_max": "Faixa etária do sócio mais velho",
    "filial_1o_ano": "Abriu filial no 1º ano",
    "taxa_hist_cnae": "Encerramento histórico da atividade",
    "taxa_hist_municipio": "Encerramento histórico do município",
}


def parse_args():
    p = argparse.ArgumentParser(description="Random Forest: risco de encerramento de empresas novas em GO.")
    p.add_argument("--competencia", required=True, help="Competência do snapshot, AAAA-MM.")
    p.add_argument("--parquet", default="/data/parquet", help="Raiz dos Parquets do ETL.")
    p.add_argument("--output", default="/data/ml/sobrevivencia", help="Diretório de saída.")
    p.add_argument("--idade-min", type=int, default=24, help="Idade mínima da empresa, em meses.")
    p.add_argument("--idade-max", type=int, default=60, help="Idade máxima da empresa, em meses.")
    p.add_argument("--amostra", type=float, default=1.0, help="Fração da base usada (0 < f <= 1).")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--cv", action="store_true",
                   help="Usa CrossValidator (3 folds) em vez de TrainValidationSplit.")
    p.add_argument("--balancear", action="store_true",
                   help="Pondera as classes pelo inverso da frequência (weightCol).")
    p.add_argument("--sem-postgres", action="store_true", help="Não grava no PostgreSQL.")
    p.add_argument("--gbt", action="store_true",
                   help="Treina também um Gradient Boosting só para comparação.")
    p.add_argument("--paralelismo", type=int, default=1,
                   help="Modelos treinados ao mesmo tempo no ajuste. Mais que 1 exige mais memória.")
    return p.parse_args()


def to_date(col):
    return F.to_date(F.col(col), "yyyyMMdd")


def build_dataset(spark, base, competencia, idade_min, idade_max):
    comp_dir = Path(base) / f"competencia={competencia}"
    estab = spark.read.parquet(str(comp_dir / "estabelecimentos_go"))
    empresas = spark.read.parquet(str(comp_dir / "empresas_go"))
    simples = spark.read.parquet(str(comp_dir / "simples_go"))
    socios = spark.read.parquet(str(comp_dir / "socios_go"))

    as_of = F.last_day(F.to_date(F.lit(competencia + "-01")))
    inicio_coorte = F.add_months(as_of, -idade_max)
    fim_coorte = F.add_months(as_of, -idade_min)

    e = estab.select(
        "cnpj_basico", "identificador_matriz_filial", "situacao_cadastral", "municipio",
        "cnae_fiscal_principal", "cnae_fiscal_secundaria",
        to_date("data_inicio_atividade").alias("data_inicio"),
    )

    # Contexto do município medido ANTES da janela da coorte (sem olhar o desfecho).
    estoque = (e.filter(F.col("data_inicio") < inicio_coorte)
                .groupBy("municipio").agg(F.count("*").alias("estoque_municipio")))

    # Taxa de encerramento de coortes ANTERIORES (abertas 5 a 10 anos antes da competência),
    # por subclasse CNAE e por município. São outras empresas, então não há vazamento do alvo;
    # mede o quanto a atividade e o lugar historicamente "matam" negócios.
    nat_emp = (empresas.select("cnpj_basico", "natureza_juridica")
               .dropDuplicates(["cnpj_basico"])
               .filter(F.col("natureza_juridica").startswith("2")).select("cnpj_basico"))
    hist = (e.filter(F.col("identificador_matriz_filial") == "1")
             .filter((F.col("data_inicio") > F.add_months(as_of, -120))
                     & (F.col("data_inicio") <= inicio_coorte))
             .filter(F.col("situacao_cadastral").isin([ATIVA] + ENCERRADAS))
             .join(nat_emp, "cnpj_basico")
             .withColumn("enc", (F.col("situacao_cadastral") != ATIVA).cast("double"))
             .cache())
    taxa_global = hist.agg(F.avg("enc")).first()[0]
    suav = 30.0  # suavização: categorias pequenas puxadas para a média geral

    def taxa_hist(chave, nome):
        return (hist.groupBy(chave)
                .agg(((F.sum("enc") + F.lit(suav * taxa_global)) / (F.count("*") + F.lit(suav)))
                     .alias(nome)))

    hist_cnae = taxa_hist("cnae_fiscal_principal", "taxa_hist_cnae")
    hist_mun = taxa_hist("municipio", "taxa_hist_municipio")

    # Sócios: composição do quadro societário (sem nomes nem CPFs).
    soc = (socios.groupBy("cnpj_basico").agg(
        F.count("*").cast("double").alias("qtd_socios"),
        F.sum((F.col("identificador_socio") == "1").cast("int")).cast("double").alias("qtd_socios_pj"),
        F.max((F.col("identificador_socio") == "3").cast("int")).cast("double").alias("socio_estrangeiro"),
        F.min(F.when(F.col("faixa_etaria").cast("int") > 0, F.col("faixa_etaria").cast("int")))
         .cast("double").alias("faixa_etaria_min"),
        F.max(F.when(F.col("faixa_etaria").cast("int") > 0, F.col("faixa_etaria").cast("int")))
         .cast("double").alias("faixa_etaria_max"),
    ))

    # Filial aberta até 12 meses depois da matriz (sinal de expansão precoce).
    matriz_inicio = (e.filter(F.col("identificador_matriz_filial") == "1")
                      .select("cnpj_basico", F.col("data_inicio").alias("inicio_matriz")))
    filial = (e.filter(F.col("identificador_matriz_filial") == "2")
               .join(matriz_inicio, "cnpj_basico")
               .filter(F.months_between("data_inicio", "inicio_matriz") <= 12)
               .select("cnpj_basico").distinct()
               .withColumn("filial_1o_ano", F.lit(1.0)))

    emp = (empresas.select(
        "cnpj_basico", "natureza_juridica", "porte_empresa",
        F.regexp_replace(F.col("capital_social"), ",", ".").cast("double").alias("capital_social"),
    ).dropDuplicates(["cnpj_basico"]))

    sim = (simples.select(
        "cnpj_basico",
        to_date("data_opcao_simples").alias("data_opcao_simples"),
        to_date("data_opcao_mei").alias("data_opcao_mei"),
    ).dropDuplicates(["cnpj_basico"]))

    def na_abertura(col):
        # Optou pelo regime até 180 dias da abertura. A data de opção é mantida pela Receita
        # mesmo após a exclusão, então não depende do desfecho.
        return (F.col(col).isNotNull()
                & (F.abs(F.datediff(F.col(col), F.col("data_inicio"))) <= 180)).cast("double")

    df = (e.filter(F.col("identificador_matriz_filial") == "1")
           .filter((F.col("data_inicio") > inicio_coorte) & (F.col("data_inicio") <= fim_coorte))
           .filter(F.col("situacao_cadastral").isin([ATIVA] + ENCERRADAS))
           .join(emp, "cnpj_basico", "left")
           # Somente entidades empresariais (natureza jurídica 2xxx). Ficam de fora CNPJs de
           # campanha eleitoral (4090, encerrados por regra após a eleição), condomínios,
           # associações, partidos e órgãos públicos, que não são negócios.
           .filter(F.col("natureza_juridica").startswith("2"))
           .join(sim, "cnpj_basico", "left")
           .join(estoque, "municipio", "left")
           .join(soc, "cnpj_basico", "left")
           .join(filial, "cnpj_basico", "left")
           .join(F.broadcast(hist_cnae), "cnae_fiscal_principal", "left")
           .join(F.broadcast(hist_mun), "municipio", "left")
           .select(
               F.when(F.col("situacao_cadastral") == ATIVA, 0.0).otherwise(1.0).alias("label"),
               F.coalesce(F.substring("cnae_fiscal_principal", 1, 2), F.lit("NA")).alias("cnae_divisao"),
               F.coalesce(F.col("natureza_juridica"), F.lit("NA")).alias("natureza_juridica"),
               F.coalesce(F.col("porte_empresa"), F.lit("NA")).alias("porte_empresa"),
               F.months_between(as_of, F.col("data_inicio")).cast("double").alias("idade_meses"),
               F.month("data_inicio").cast("double").alias("mes_abertura"),
               F.log1p(F.greatest(F.coalesce(F.col("capital_social"), F.lit(0.0)), F.lit(0.0)))
                .alias("log_capital_social"),
               F.when(F.col("cnae_fiscal_secundaria").isNull(), 0)
                .otherwise(F.size(F.split("cnae_fiscal_secundaria", ","))).cast("double")
                .alias("qtd_cnae_secundaria"),
               na_abertura("data_opcao_mei").alias("mei_na_abertura"),
               na_abertura("data_opcao_simples").alias("simples_na_abertura"),
               F.log1p(F.coalesce(F.col("estoque_municipio"), F.lit(0)).cast("double"))
                .alias("log_estoque_municipio"),
               F.coalesce(F.col("qtd_socios"), F.lit(0.0)).alias("qtd_socios"),
               F.coalesce(F.col("qtd_socios_pj"), F.lit(0.0)).alias("qtd_socios_pj"),
               F.coalesce(F.col("socio_estrangeiro"), F.lit(0.0)).alias("socio_estrangeiro"),
               F.coalesce(F.col("faixa_etaria_min"), F.lit(0.0)).alias("faixa_etaria_min"),
               F.coalesce(F.col("faixa_etaria_max"), F.lit(0.0)).alias("faixa_etaria_max"),
               F.coalesce(F.col("filial_1o_ano"), F.lit(0.0)).alias("filial_1o_ano"),
               F.coalesce(F.col("taxa_hist_cnae"), F.lit(taxa_global)).alias("taxa_hist_cnae"),
               F.coalesce(F.col("taxa_hist_municipio"), F.lit(taxa_global)).alias("taxa_hist_municipio"),
           ))
    return df


def indexers():
    return [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CAT_COLS]


def prob_positiva(pred):
    return pred.withColumn("p1", vector_to_array("probability")[1])


def avaliar(pred, nome, limiar=0.5):
    """Métricas de classificação no conjunto de teste (classe positiva = encerrada)."""
    auc_roc = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(pred)
    auc_pr = BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(pred)
    p = prob_positiva(pred).withColumn("pred_lim", (F.col("p1") >= limiar).cast("double"))
    cm = {(r["label"], r["pred_lim"]): r["count"]
          for r in p.groupBy("label", "pred_lim").count().collect()}
    tp, fp = cm.get((1.0, 1.0), 0), cm.get((0.0, 1.0), 0)
    fn, tn = cm.get((1.0, 0.0), 0), cm.get((0.0, 0.0), 0)
    total = tp + fp + fn + tn
    precisao = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precisao * recall / (precisao + recall) if precisao + recall else 0.0
    return {
        "modelo": nome, "limiar": limiar, "auc_roc": auc_roc, "auc_pr": auc_pr,
        "acuracia": (tp + tn) / total, "precisao": precisao, "recall": recall, "f1": f1,
        "tp": tp, "fp": fp, "fn": fn, "tn": tn,
    }


def histograma_prob(pred):
    """Contagem por faixa de 1% de probabilidade e classe real (até 200 linhas)."""
    p = prob_positiva(pred).withColumn(
        "faixa", F.least(F.floor(F.col("p1") * 100), F.lit(99)).cast("int"))
    hist = {(r["faixa"], r["label"]): r["count"]
            for r in p.groupBy("faixa", "label").count().collect()}
    pos = [hist.get((i, 1.0), 0) for i in range(100)]
    neg = [hist.get((i, 0.0), 0) for i in range(100)]
    return pos, neg


def curva_roc(pos, neg):
    total_pos, total_neg = sum(pos), sum(neg)
    pontos = []
    for t in range(100, -1, -1):  # limiar decrescente: FPR e TPR crescem
        tp, fp = sum(pos[t:]), sum(neg[t:])
        pontos.append((fp / total_neg, tp / total_pos))
    return pontos


def tabela_limiares(pos, neg):
    total = sum(pos) + sum(neg)
    linhas = []
    for t in range(5, 100, 5):
        tp, fp = sum(pos[t:]), sum(neg[t:])
        fn, tn = sum(pos) - tp, sum(neg) - fp
        precisao = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precisao * recall / (precisao + recall) if precisao + recall else 0.0
        linhas.append({"limiar": t / 100, "tp": tp, "fp": fp, "fn": fn, "tn": tn,
                       "precisao": precisao, "recall": recall, "f1": f1,
                       "taxa_acionada": (tp + fp) / total})
    return linhas


def tabela_decis(pred):
    """Taxa real de encerramento por decil de risco previsto (decil 1 = maior risco)."""
    p = prob_positiva(pred)
    cortes = sorted(set(p.approxQuantile("p1", [i / 10 for i in range(1, 10)], 0.001)))
    faixas = Bucketizer(splits=[-float("inf")] + cortes + [float("inf")],
                        inputCol="p1", outputCol="faixa")  # faixa 0 = menor risco
    n_faixas = len(cortes) + 1
    linhas = (faixas.transform(p)
               .withColumn("decil", (F.lit(n_faixas) - F.col("faixa")).cast("int"))
               .groupBy("decil")
               .agg(F.count("*").alias("empresas"), F.sum("label").alias("encerradas"),
                    F.min("p1").alias("prob_min"), F.max("p1").alias("prob_max"))
               .orderBy("decil").collect())
    total_enc = sum(r["encerradas"] for r in linhas)
    acumulado, saida = 0, []
    for r in linhas:
        acumulado += r["encerradas"]
        saida.append({"decil": r["decil"], "empresas": r["empresas"],
                      "encerradas": int(r["encerradas"]),
                      "taxa_encerramento": r["encerradas"] / r["empresas"],
                      "captura_acumulada": acumulado / total_enc,
                      "prob_min": r["prob_min"], "prob_max": r["prob_max"]})
    return saida


DDL = """
CREATE SCHEMA IF NOT EXISTS ml;
CREATE TABLE IF NOT EXISTS ml.rf_execucao (competencia VARCHAR(7) NOT NULL, chave TEXT, valor TEXT);
CREATE TABLE IF NOT EXISTS ml.rf_metricas (
    competencia VARCHAR(7) NOT NULL, modelo TEXT, limiar DOUBLE PRECISION,
    auc_roc DOUBLE PRECISION, auc_pr DOUBLE PRECISION, acuracia DOUBLE PRECISION,
    precisao DOUBLE PRECISION, recall DOUBLE PRECISION, f1 DOUBLE PRECISION,
    tp BIGINT, fp BIGINT, fn BIGINT, tn BIGINT);
CREATE TABLE IF NOT EXISTS ml.rf_ajuste (
    competencia VARCHAR(7) NOT NULL, num_trees INTEGER, max_depth INTEGER,
    min_instances INTEGER, auc_validacao DOUBLE PRECISION, escolhido INTEGER);
CREATE TABLE IF NOT EXISTS ml.rf_importancias (
    competencia VARCHAR(7) NOT NULL, ranking INTEGER, variavel TEXT, descricao TEXT,
    importancia DOUBLE PRECISION);
CREATE TABLE IF NOT EXISTS ml.rf_limiares (
    competencia VARCHAR(7) NOT NULL, limiar DOUBLE PRECISION, tp BIGINT, fp BIGINT,
    fn BIGINT, tn BIGINT, precisao DOUBLE PRECISION, recall DOUBLE PRECISION,
    f1 DOUBLE PRECISION, taxa_acionada DOUBLE PRECISION);
CREATE TABLE IF NOT EXISTS ml.rf_decis (
    competencia VARCHAR(7) NOT NULL, decil INTEGER, empresas BIGINT, encerradas BIGINT,
    taxa_encerramento DOUBLE PRECISION, captura_acumulada DOUBLE PRECISION,
    prob_min DOUBLE PRECISION, prob_max DOUBLE PRECISION);
CREATE TABLE IF NOT EXISTS ml.rf_roc (
    competencia VARCHAR(7) NOT NULL, modelo TEXT, fpr DOUBLE PRECISION, tpr DOUBLE PRECISION);
"""


def gravar_postgres(competencia, resumo):
    tabelas = {
        "ml.rf_execucao": [(competencia, k, str(v)) for k, v in resumo["execucao"].items()],
        "ml.rf_metricas": [(competencia, m["modelo"], m["limiar"], m["auc_roc"], m["auc_pr"],
                            m["acuracia"], m["precisao"], m["recall"], m["f1"],
                            m["tp"], m["fp"], m["fn"], m["tn"]) for m in resumo["metricas"]],
        "ml.rf_ajuste": [(competencia, a["num_trees"], a["max_depth"], a["min_instances"],
                          a["auc_validacao"], a["escolhido"]) for a in resumo["ajuste"]],
        "ml.rf_importancias": [(competencia, i["ranking"], i["variavel"], i["descricao"],
                                i["importancia"]) for i in resumo["importancias"]],
        "ml.rf_limiares": [(competencia, l["limiar"], l["tp"], l["fp"], l["fn"], l["tn"],
                            l["precisao"], l["recall"], l["f1"], l["taxa_acionada"])
                           for l in resumo["limiares"]],
        "ml.rf_decis": [(competencia, d["decil"], d["empresas"], d["encerradas"],
                         d["taxa_encerramento"], d["captura_acumulada"], d["prob_min"],
                         d["prob_max"]) for d in resumo["decis"]],
        "ml.rf_roc": [(competencia, modelo, fpr, tpr)
                      for modelo, pontos in resumo["roc"].items() for fpr, tpr in pontos],
    }
    with psycopg.connect(
        host=os.getenv("PGHOST", "postgres"), port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "cnpj_go"),
        user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"],
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(DDL)
            for tabela, linhas in tabelas.items():
                cur.execute(f"DELETE FROM {tabela} WHERE competencia = %s", (competencia,))
                if linhas:
                    marcadores = ", ".join(["%s"] * len(linhas[0]))
                    cur.executemany(f"INSERT INTO {tabela} VALUES ({marcadores})", linhas)
        conn.commit()


def main():
    args = parse_args()
    if len(args.competencia) != 7 or args.competencia[4] != "-":
        raise ValueError("--competencia deve estar no formato AAAA-MM")
    if not 0 < args.amostra <= 1:
        raise ValueError("--amostra deve estar entre 0 (exclusivo) e 1")

    spark = (SparkSession.builder
             .appName(f"CNPJ-GO-ML-RandomForest-{args.competencia}")
             # Datas "00000000" da Receita viram nulo em vez de erro (ANSI é padrão no Spark 4).
             .config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.sql.shuffle.partitions", "48")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    t_inicio = time.time()

    try:
        # 1) Base de modelagem ---------------------------------------------------------
        df = build_dataset(spark, args.parquet, args.competencia, args.idade_min, args.idade_max)
        if args.amostra < 1:
            df = df.sample(fraction=args.amostra, seed=args.seed)
        df = df.cache()
        n = df.count()
        n_pos = int(df.agg(F.sum("label")).first()[0])
        print(f"[DADOS] empresas na coorte: {n}; encerradas: {n_pos} ({n_pos / n:.1%})")
        niveis = {c: df.select(c).distinct().count() for c in CAT_COLS}
        max_bins = max(32, max(niveis.values()) + 2)
        print(f"[DADOS] categorias: {niveis}; maxBins={max_bins}")

        if args.balancear:
            w1, w0 = n / (2 * n_pos), n / (2 * (n - n_pos))
            df = df.withColumn("peso", F.when(F.col("label") == 1, w1).otherwise(w0))
        else:
            df = df.withColumn("peso", F.lit(1.0))

        treino, teste = df.randomSplit([0.8, 0.2], seed=args.seed)
        treino, teste = treino.cache(), teste.cache()
        n_treino, n_teste = treino.count(), teste.count()
        print(f"[DADOS] treino: {n_treino}; teste: {n_teste} (o teste só é usado na avaliação final)")
        t_dados = time.time()

        # 2) Random Forest com ajuste de hiperparâmetros (somente no treino) ---------------
        rf = RandomForestClassifier(
            labelCol="label", featuresCol="features", weightCol="peso",
            maxBins=max_bins, featureSubsetStrategy="sqrt", subsamplingRate=0.8,
            seed=args.seed,
        )
        pipeline_rf = Pipeline(stages=indexers() + [
            VectorAssembler(inputCols=FEATURES_RF, outputCol="features"), rf])
        grade = (ParamGridBuilder()
                 .addGrid(rf.numTrees, [50, 100])
                 .addGrid(rf.maxDepth, [8, 12])
                 .addGrid(rf.minInstancesPerNode, [10, 50])
                 .build())
        avaliador = BinaryClassificationEvaluator(metricName="areaUnderROC")
        if args.cv:
            ajuste = CrossValidator(estimator=pipeline_rf, estimatorParamMaps=grade,
                                    evaluator=avaliador, numFolds=3, parallelism=args.paralelismo, seed=args.seed)
        else:
            ajuste = TrainValidationSplit(estimator=pipeline_rf, estimatorParamMaps=grade,
                                          evaluator=avaliador, trainRatio=0.8, parallelism=args.paralelismo,
                                          seed=args.seed)
        modelo_ajuste = ajuste.fit(treino)
        t_ajuste = time.time()
        metricas_val = (modelo_ajuste.avgMetrics if args.cv else modelo_ajuste.validationMetrics)
        melhor_i = max(range(len(metricas_val)), key=lambda i: metricas_val[i])
        tabela_ajuste = [{
            "num_trees": grade[i][rf.numTrees], "max_depth": grade[i][rf.maxDepth],
            "min_instances": grade[i][rf.minInstancesPerNode],
            "auc_validacao": metricas_val[i], "escolhido": int(i == melhor_i),
        } for i in range(len(grade))]
        for a in tabela_ajuste:
            print(f"[AJUSTE] arvores={a['num_trees']} profundidade={a['max_depth']} "
                  f"min_folha={a['min_instances']} AUC_validacao={a['auc_validacao']:.4f}"
                  f"{'  <- escolhido' if a['escolhido'] else ''}")
        melhor_rf = modelo_ajuste.bestModel

        # 3) Modelos de referência (baseline) ------------------------------------------------
        pipeline_lr = Pipeline(stages=indexers() + [
            OneHotEncoder(inputCols=[f"{c}_idx" for c in CAT_COLS],
                          outputCols=[f"{c}_ohe" for c in CAT_COLS], handleInvalid="keep"),
            VectorAssembler(inputCols=NUM_COLS, outputCol="num_raw"),
            StandardScaler(inputCol="num_raw", outputCol="num_std", withMean=True, withStd=True),
            VectorAssembler(inputCols=[f"{c}_ohe" for c in CAT_COLS] + ["num_std"],
                            outputCol="features"),
            LogisticRegression(labelCol="label", featuresCol="features", weightCol="peso",
                               maxIter=100, regParam=0.001),
        ])
        pipeline_dt = Pipeline(stages=indexers() + [
            VectorAssembler(inputCols=FEATURES_RF, outputCol="features"),
            DecisionTreeClassifier(labelCol="label", featuresCol="features", weightCol="peso",
                                   maxDepth=8, maxBins=max_bins, seed=args.seed),
        ])
        pipeline_gbt = Pipeline(stages=indexers() + [
            VectorAssembler(inputCols=FEATURES_RF, outputCol="features"),
            GBTClassifier(labelCol="label", featuresCol="features", weightCol="peso",
                          maxIter=60, maxDepth=6, stepSize=0.1, subsamplingRate=0.8,
                          maxBins=max_bins, seed=args.seed),
        ])
        modelo_lr = pipeline_lr.fit(treino)
        modelo_dt = pipeline_dt.fit(treino)
        modelo_gbt = pipeline_gbt.fit(treino) if args.gbt else None
        t_baseline = time.time()

        # 4) Avaliação no conjunto de teste ------------------------------------------------
        pred = {
            "Random Forest": melhor_rf.transform(teste).cache(),
            "Regressão logística": modelo_lr.transform(teste),
            "Árvore de decisão": modelo_dt.transform(teste),
        }
        if modelo_gbt is not None:
            pred["Gradient Boosting (comparação)"] = modelo_gbt.transform(teste)
        metricas = [avaliar(p, nome) for nome, p in pred.items()]
        taxa_pos_teste = teste.agg(F.avg("label")).first()[0]
        maioria = max(taxa_pos_teste, 1 - taxa_pos_teste)
        metricas.append({
            "modelo": "Classe majoritária", "limiar": None, "auc_roc": 0.5, "auc_pr": taxa_pos_teste,
            "acuracia": maioria, "precisao": 0.0, "recall": 0.0 if taxa_pos_teste < 0.5 else 1.0,
            "f1": 0.0, "tp": None, "fp": None, "fn": None, "tn": None,
        })
        for m in metricas:
            print(f"[TESTE] {m['modelo']:22s} AUC={m['auc_roc']:.4f} AUC-PR={m['auc_pr']:.4f} "
                  f"acuracia={m['acuracia']:.4f} precisao={m['precisao']:.4f} "
                  f"recall={m['recall']:.4f} F1={m['f1']:.4f}")

        roc, limiares = {}, []
        for nome in pred:
            pos, neg = histograma_prob(pred[nome])
            roc[nome] = curva_roc(pos, neg)
            if nome == "Random Forest":
                limiares = tabela_limiares(pos, neg)
        decis = tabela_decis(pred["Random Forest"])
        for d in decis:
            print(f"[DECIL] {d['decil']:2d} taxa_real={d['taxa_encerramento']:.1%} "
                  f"captura_acumulada={d['captura_acumulada']:.1%}")

        rf_final = melhor_rf.stages[-1]
        imp = rf_final.featureImportances.toArray()
        ordem = sorted(range(len(FEATURES_RF)), key=lambda i: -imp[i])
        importancias = [{"ranking": r + 1, "variavel": FEATURES_RF[i],
                         "descricao": NOMES_LEGIVEIS[FEATURES_RF[i]], "importancia": float(imp[i])}
                        for r, i in enumerate(ordem)]
        for i in importancias:
            print(f"[IMPORTANCIA] {i['ranking']:2d}. {i['descricao']:32s} {i['importancia']:.4f}")
        t_fim = time.time()

        execucao = {
            "spark_version": SPARK_VERSION,
            "master": sc.master,
            "default_parallelism": sc.defaultParallelism,
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "executor_cores": spark.conf.get("spark.executor.cores", "n/d"),
            "executor_memory": spark.conf.get("spark.executor.memory", "n/d"),
            "seed": args.seed,
            "ajuste": "CrossValidator 3 folds" if args.cv else "TrainValidationSplit 80/20",
            "balanceamento": args.balancear,
            "amostra": args.amostra,
            "janela_idade_meses": f"{args.idade_min}-{args.idade_max}",
            "empresas": n, "encerradas": n_pos, "treino": n_treino, "teste": n_teste,
            "melhor_num_trees": rf_final.getNumTrees,
            "melhor_max_depth": rf_final.getOrDefault("maxDepth"),
            "melhor_min_instances": rf_final.getOrDefault("minInstancesPerNode"),
            "tempo_preparo_s": round(t_dados - t_inicio, 1),
            "tempo_ajuste_rf_s": round(t_ajuste - t_dados, 1),
            "tempo_baselines_s": round(t_baseline - t_ajuste, 1),
            "tempo_avaliacao_s": round(t_fim - t_baseline, 1),
            "tempo_total_s": round(t_fim - t_inicio, 1),
        }
        for k, v in execucao.items():
            print(f"[EXECUCAO] {k}={v}")

        resumo = {"competencia": args.competencia, "execucao": execucao, "metricas": metricas,
                  "ajuste": tabela_ajuste, "importancias": importancias, "limiares": limiares,
                  "decis": decis, "roc": roc}

        out = Path(args.output) / f"competencia={args.competencia}"
        out.mkdir(parents=True, exist_ok=True)
        (out / "resumo.json").write_text(json.dumps(resumo, ensure_ascii=False, indent=2),
                                         encoding="utf-8")
        melhor_rf.write().overwrite().save(str(out / "modelo_rf"))
        print(f"[SAIDA] {out / 'resumo.json'} e {out / 'modelo_rf'}")

        if not args.sem_postgres:
            gravar_postgres(args.competencia, resumo)
            print("[SAIDA] tabelas ml.rf_* atualizadas no PostgreSQL")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
