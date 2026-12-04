#!/usr/bin/env python3
"""
Clusterização de municípios goianos com Apache Spark MLlib (pyspark.ml).

Entrada esperada (gerada por app/etl_cnpj_go.py):
  /dados/parquet/competencia=AAAA-MM/estabelecimentos_go
  /dados/parquet/competencia=AAAA-MM/empresas_go
  /dados/parquet/competencia=AAAA-MM/simples_go
  /dados/parquet/dimensoes/municipio

A análise é transversal: uma competência permite caracterizar perfis cadastrais,
mas não comprova crescimento temporal nem prevê crescimento futuro.
"""
import argparse
import os
from pathlib import Path

import psycopg
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml import Pipeline
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window


STATUS_ATIVA = "02"
STATUS_BAIXADA = "08"
STATUS_SUSPENSA = "03"
STATUS_INAPTA = "04"


def parse_args():
    p = argparse.ArgumentParser(description="K-Means para perfis empresariais municipais de GO.")
    p.add_argument("--competencia", required=True, help="Competência do snapshot, formato AAAA-MM.")
    p.add_argument("--parquet", default="/dados/parquet", help="Raiz dos Parquets produzidos pelo ETL.")
    p.add_argument("--output", default="/dados/ml/polos", help="Diretório de saída dos resultados.")
    p.add_argument("--k-min", type=int, default=2)
    p.add_argument("--k-max", type=int, default=6)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--max-iter", type=int, default=50)
    p.add_argument("--overwrite-parquet", action="store_true")
    return p.parse_args()


def read_required(spark, path, description):
    if not Path(path).exists():
        raise FileNotFoundError(
            f"Não encontrei {description}: {path}. Execute primeiro o ETL da competência."
        )
    return spark.read.parquet(path)


def safe_rate(numerator, denominator):
    return F.when(denominator > 0, numerator.cast("double") / denominator).otherwise(F.lit(0.0))


def build_municipal_features(spark, base, competencia):
    comp_dir = str(Path(base) / f"competencia={competencia}")
    estab = read_required(spark, str(Path(comp_dir) / "estabelecimentos_go"), "estabelecimentos_go")
    empresas = read_required(spark, str(Path(comp_dir) / "empresas_go"), "empresas_go")
    simples_path = str(Path(comp_dir) / "simples_go")
    municipio_path = str(Path(base) / "dimensoes" / "municipio")

    # Simples é opcional para permitir a análise mesmo se a dimensão não foi carregada.
    simples = spark.read.parquet(simples_path) if Path(simples_path).exists() else None
    municipios = read_required(spark, municipio_path, "dimensão de municípios")

    # Tipagem e saneamento de campos cadastrais.
    e = (estab
         .withColumn("municipio", F.trim(F.col("municipio").cast("string")))
         .withColumn("uf", F.upper(F.trim(F.col("uf"))))
         .withColumn("situacao_cadastral", F.trim(F.col("situacao_cadastral")))
         .withColumn("cnae_fiscal_principal", F.trim(F.col("cnae_fiscal_principal")))
         .withColumn("data_inicio", F.to_date(F.col("data_inicio_atividade"), "yyyyMMdd"))
         .filter((F.col("uf") == "GO") & F.col("municipio").isNotNull() & (F.col("municipio") != "")))

    as_of = F.last_day(F.to_date(F.lit(competencia + "-01")))
    cutoff = F.add_months(as_of, -36)
    e = e.withColumn("data_referencia", as_of)

    # Agregação cadastral por município.
    agg = (e.groupBy("municipio")
        .agg(
            F.count("*").alias("total_estabelecimentos"),
            F.countDistinct("cnpj_basico").alias("empresas_distintas"),
            F.sum(F.when(F.col("situacao_cadastral") == STATUS_ATIVA, 1).otherwise(0)).alias("estabelecimentos_ativos"),
            F.sum(F.when(F.col("situacao_cadastral") == STATUS_BAIXADA, 1).otherwise(0)).alias("estabelecimentos_baixados"),
            F.sum(F.when(F.col("situacao_cadastral") == STATUS_SUSPENSA, 1).otherwise(0)).alias("estabelecimentos_suspensos"),
            F.sum(F.when(F.col("situacao_cadastral") == STATUS_INAPTA, 1).otherwise(0)).alias("estabelecimentos_inaptos"),
            F.sum(F.when(
                F.col("data_inicio").between(cutoff, as_of), 1
            ).otherwise(0)).alias("inicios_atividade_ultimos_36_meses"),
            F.countDistinct("cnae_fiscal_principal").alias("diversidade_cnae"),
            F.countDistinct(F.substring("cnae_fiscal_principal", 1, 2)).alias("diversidade_divisao_cnae")
        ))

    # Perfil de porte e capital: uma observação por raiz de CNPJ antes de agregar município.
    emp = (empresas
        .select(
            F.trim(F.col("cnpj_basico")).alias("cnpj_basico"),
            F.trim(F.col("porte_empresa")).alias("porte_empresa"),
            F.regexp_replace(F.trim(F.col("capital_social")), ",", ".").cast("double").alias("capital_social_num")
        ).dropDuplicates(["cnpj_basico"]))

    root_municipio = e.select("municipio", "cnpj_basico").dropDuplicates()
    emp_mun = (root_municipio.join(emp, "cnpj_basico", "left")
        .groupBy("municipio")
        .agg(
            F.countDistinct(F.when(F.col("porte_empresa") == "01", F.col("cnpj_basico"))).alias("empresas_microporte"),
            F.countDistinct(F.when(F.col("porte_empresa") == "03", F.col("cnpj_basico"))).alias("empresas_pequeno_porte"),
            F.avg("capital_social_num").alias("capital_social_medio_declarado")
        ))

    result = agg.join(emp_mun, "municipio", "left")

    # Indicadores Simples/MEI vinculados às raízes presentes em cada município.
    if simples is not None:
        s = (simples
             .select(
                 F.trim(F.col("cnpj_basico")).alias("cnpj_basico"),
                 F.upper(F.trim(F.col("opcao_simples"))).alias("opcao_simples"),
                 F.upper(F.trim(F.col("opcao_mei"))).alias("opcao_mei")
             ).dropDuplicates(["cnpj_basico"]))
        sim_mun = (root_municipio.join(s, "cnpj_basico", "left")
            .groupBy("municipio")
            .agg(
                F.countDistinct(F.when(F.col("opcao_simples") == "S", F.col("cnpj_basico"))).alias("empresas_simples"),
                F.countDistinct(F.when(F.col("opcao_mei") == "S", F.col("cnpj_basico"))).alias("empresas_mei")
            ))
        result = result.join(sim_mun, "municipio", "left")
    else:
        result = (result.withColumn("empresas_simples", F.lit(0))
                        .withColumn("empresas_mei", F.lit(0)))

    result = (result
        .join(
            municipios.select(
                F.trim(F.col("codigo")).alias("municipio"),
                F.col("descricao").alias("nome_municipio")
            ).dropDuplicates(["municipio"]),
            "municipio", "left"
        )
        .fillna(0, subset=[
            "empresas_microporte", "empresas_pequeno_porte",
            "empresas_simples", "empresas_mei",
            "capital_social_medio_declarado"
        ])
        .withColumn("competencia", F.lit(competencia))
        .withColumn("taxa_atividade", safe_rate(F.col("estabelecimentos_ativos"), F.col("total_estabelecimentos")))
        .withColumn("taxa_baixas", safe_rate(F.col("estabelecimentos_baixados"), F.col("total_estabelecimentos")))
        .withColumn("taxa_suspensao", safe_rate(F.col("estabelecimentos_suspensos"), F.col("total_estabelecimentos")))
        .withColumn("taxa_inaptidao", safe_rate(F.col("estabelecimentos_inaptos"), F.col("total_estabelecimentos")))
        .withColumn("taxa_abertura_recente_36m", safe_rate(F.col("inicios_atividade_ultimos_36_meses"), F.col("total_estabelecimentos")))
        .withColumn("taxa_mei", safe_rate(F.col("empresas_mei"), F.col("empresas_distintas")))
        .withColumn("taxa_simples", safe_rate(F.col("empresas_simples"), F.col("empresas_distintas")))
        .withColumn("taxa_microporte", safe_rate(F.col("empresas_microporte"), F.col("empresas_distintas")))
        .withColumn("taxa_pequeno_porte", safe_rate(F.col("empresas_pequeno_porte"), F.col("empresas_distintas")))
        .withColumn("log_estabelecimentos_ativos", F.log(F.col("estabelecimentos_ativos").cast("double") + F.lit(1.0)))
        .withColumn("log_empresas_distintas", F.log(F.col("empresas_distintas").cast("double") + F.lit(1.0)))
        .withColumn("log_diversidade_cnae", F.log(F.col("diversidade_cnae").cast("double") + F.lit(1.0)))
        .withColumn("log_capital_social_medio", F.log(F.greatest(F.col("capital_social_medio_declarado"), F.lit(0.0)) + F.lit(1.0)))
    )
    return result


def build_cnae_ranking(estab, assignments, competencia):
    e = (estab
         .filter(F.trim(F.col("municipio")).isNotNull())
         .filter(F.trim(F.col("cnae_fiscal_principal")) != "")
         .groupBy(F.trim(F.col("municipio")).alias("municipio"),
                  F.trim(F.col("cnae_fiscal_principal")).alias("cnae"))
         .agg(F.count("*").alias("estabelecimentos_cnae")))
    totals = e.groupBy("municipio").agg(F.sum("estabelecimentos_cnae").alias("total_municipio"))
    w = Window.partitionBy("municipio").orderBy(F.desc("estabelecimentos_cnae"), F.asc("cnae"))
    return (e.join(totals, "municipio")
        .withColumn("participacao_cnae", F.col("estabelecimentos_cnae") / F.col("total_municipio"))
        .withColumn("ranking", F.row_number().over(w))
        .filter(F.col("ranking") <= 5)
        .join(assignments.select("municipio", "cluster"), "municipio", "left")
        .withColumn("competencia", F.lit(competencia)))




def add_cluster_profiles(assignments):
    # Cria as variáveis logarítmicas utilizadas no perfil dos clusters.
    # log1p(x) = log(1 + x), reduzindo a assimetria dos valores.
    assignments = (
        assignments
        .withColumn(
            "log_estabelecimentos_ativos",
            F.log1p(F.col("estabelecimentos_ativos").cast("double"))
        )
        .withColumn(
            "log_diversidade_cnae",
            F.log1p(F.col("diversidade_cnae").cast("double"))
        )
    )

    # Índice interpretativo para ordenar clusters;
    # não representa crescimento econômico observado.
    profile = (
        assignments
        .groupBy("cluster")
        .agg(
            F.avg("log_estabelecimentos_ativos").alias("media_log_ativos"),
            F.avg("log_diversidade_cnae").alias("media_log_diversidade"),
            F.avg("taxa_abertura_recente_36m").alias("media_taxa_abertura_recente"),
            F.avg("taxa_atividade").alias("media_taxa_atividade"),
            F.avg("taxa_baixas").alias("media_taxa_baixas"),
            F.count("*").alias("quantidade_municipios")
        )
        .withColumn(
            "indice_perfil",
            F.col("media_log_ativos")
            + F.col("media_log_diversidade")
            + F.col("media_taxa_abertura_recente")
        )
    )

    w = Window.orderBy(F.desc("indice_perfil"))

    profile = profile.withColumn(
        "ordem_perfil",
        F.row_number().over(w)
    )

    profile = profile.withColumn(
        "perfil_cluster",
        F.when(
            F.col("ordem_perfil") == 1,
            "Maior concentracao e dinamismo cadastral"
        )
        .when(
            F.col("ordem_perfil")
            == F.max("ordem_perfil").over(
                Window.rowsBetween(
                    Window.unboundedPreceding,
                    Window.unboundedFollowing
                )
            ),
            "Menor concentracao e dinamismo cadastral"
        )
        .otherwise("Perfil intermediario")
    )

    return profile



def write_jdbc(df, table, jdbc_url, user, password):
    (df.write.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", table)
        .option("user", user)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "2000")
        .mode("append").save())


def main():
    args = parse_args()
    if len(args.competencia) != 7 or args.competencia[4] != "-":
        raise ValueError("--competencia deve estar no formato AAAA-MM")
    if args.k_min < 2 or args.k_max < args.k_min:
        raise ValueError("Informe intervalo válido de k (k-min >= 2 e k-max >= k-min)")

    spark = (SparkSession.builder
        .appName(f"CNPJ-GO-ML-Polos-{args.competencia}")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "48")
        .config("spark.driver.maxResultSize", "1g")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    try:
        base = args.parquet
        comp_dir = str(Path(base) / f"competencia={args.competencia}")
        estab = read_required(spark, str(Path(comp_dir) / "estabelecimentos_go"), "estabelecimentos_go")
        features = build_municipal_features(spark, base, args.competencia).cache()
        n = features.count()
        if n < args.k_min:
            raise ValueError(f"Somente {n} municípios com dados; não é possível testar k={args.k_min}.")

        feature_cols = [
            "log_estabelecimentos_ativos",
            "log_empresas_distintas",
            "taxa_atividade",
            "taxa_baixas",
            "taxa_suspensao",
            "taxa_inaptidao",
            "taxa_abertura_recente_36m",
            "log_diversidade_cnae",
            "log_capital_social_medio",
            "taxa_mei",
            "taxa_simples",
            "taxa_microporte",
            "taxa_pequeno_porte"
        ]

        assembler = VectorAssembler(inputCols=feature_cols, outputCol="features_raw", handleInvalid="keep")
        scaler = StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True)
        prep = Pipeline(stages=[assembler, scaler]).fit(features)
        prepared = prep.transform(features).cache()

        evaluator = ClusteringEvaluator(
            featuresCol="features", predictionCol="cluster", metricName="silhouette",
            distanceMeasure="squaredEuclidean"
        )
        candidates = []
        max_k = min(args.k_max, n - 1)
        for k in range(args.k_min, max_k + 1):
            model = KMeans(
                k=k, seed=args.seed, maxIter=args.max_iter, tol=1e-4,
                featuresCol="features", predictionCol="cluster",
                initMode="k-means||"
            ).fit(prepared)
            predicted = model.transform(prepared)
            score = evaluator.evaluate(predicted)
            candidates.append((score, k, model))
            print(f"[AVALIACAO] k={k} silhouette={score:.6f}")

        if not candidates:
            raise ValueError("Não foi possível treinar K-Means: quantidade de municípios insuficiente.")
        best_score, best_k, best_model = max(candidates, key=lambda x: x[0])
        print(f"[MODELO] Melhor k={best_k}; silhouette={best_score:.6f}")

        assignments = (best_model.transform(prepared)
            .select(
                "competencia", "municipio", "nome_municipio", "cluster",
                "total_estabelecimentos", "empresas_distintas",
                "estabelecimentos_ativos", "estabelecimentos_baixados",
                "estabelecimentos_suspensos", "estabelecimentos_inaptos",
                "inicios_atividade_ultimos_36_meses", "diversidade_cnae",
                "diversidade_divisao_cnae", "empresas_microporte",
                "empresas_pequeno_porte", "empresas_simples", "empresas_mei",
                "capital_social_medio_declarado", "taxa_atividade", "taxa_baixas",
                "taxa_suspensao", "taxa_inaptidao", "taxa_abertura_recente_36m",
                "taxa_mei", "taxa_simples", "taxa_microporte", "taxa_pequeno_porte"
            ))
        profiles = add_cluster_profiles(assignments)
        assignments = assignments.join(
            profiles.select("cluster", "perfil_cluster"), "cluster", "left"
        )

        metrics = spark.createDataFrame(
            [(args.competencia, int(k), float(score), int(n), int(best_k == k))
             for score, k, _ in candidates],
            schema="competencia string, k int, silhouette double, municipios int, modelo_escolhido int"
        )

        cnae_rank = build_cnae_ranking(estab, assignments, args.competencia)

        out = Path(args.output) / f"competencia={args.competencia}"
        mode = "overwrite" if args.overwrite_parquet else "error"
        (assignments.write.mode(mode).parquet(str(out / "municipios")))
        (profiles.withColumn("competencia", F.lit(args.competencia))
            .write.mode(mode).parquet(str(out / "perfis_clusters")))
        (metrics.write.mode(mode).parquet(str(out / "metricas_k")))
        (cnae_rank.write.mode(mode).parquet(str(out / "ranking_cnae")))

        # Persistência idempotente no PostgreSQL: remove somente a competência em execução.
        jdbc_url = os.environ["PG_JDBC_URL"]
        pg_user = os.environ["PGUSER"]
        pg_password = os.environ["PGPASSWORD"]
        with psycopg.connect(
            host=os.getenv("PGHOST", "postgres"),
            port=int(os.getenv("PGPORT", "5432")),
            dbname=os.getenv("PGDATABASE", "cnpj_go"),
            user=pg_user, password=pg_password
        ) as conn:
            with conn.cursor() as cur:
                for table in [
                    "ml.polos_municipio", "ml.perfis_cluster",
                    "ml.metricas_kmeans", "ml.ranking_cnae_municipio"
                ]:
                    cur.execute(f"DELETE FROM {table} WHERE competencia = %s", (args.competencia,))
            conn.commit()

        write_jdbc(assignments, "ml.polos_municipio", jdbc_url, pg_user, pg_password)
        write_jdbc(profiles.withColumn("competencia", F.lit(args.competencia)),
                   "ml.perfis_cluster", jdbc_url, pg_user, pg_password)
        write_jdbc(metrics, "ml.metricas_kmeans", jdbc_url, pg_user, pg_password)
        write_jdbc(cnae_rank, "ml.ranking_cnae_municipio", jdbc_url, pg_user, pg_password)

        print("=== RESULTADO DA CLUSTERIZACAO ===")
        profiles.orderBy("ordem_perfil").show(truncate=False)
        print(f"Municípios analisados: {n}; k selecionado: {best_k}; silhouette: {best_score:.4f}")
        print(f"Parquet salvo em: {out}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
