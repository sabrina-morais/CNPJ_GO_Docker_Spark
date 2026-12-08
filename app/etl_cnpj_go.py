import argparse
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

LAYOUTS = {
    "empresas": ("Empresas", [
        "cnpj_basico", "razao_social", "natureza_juridica",
        "qualificacao_responsavel", "capital_social", "porte_empresa",
        "ente_federativo_responsavel"
    ]),
    "estabelecimentos": ("Estabelecimentos", [
        "cnpj_basico", "cnpj_ordem", "cnpj_dv", "identificador_matriz_filial",
        "nome_fantasia", "situacao_cadastral", "data_situacao_cadastral",
        "motivo_situacao_cadastral", "nome_cidade_exterior", "pais",
        "data_inicio_atividade", "cnae_fiscal_principal",
        "cnae_fiscal_secundaria", "tipo_logradouro", "logradouro", "numero",
        "complemento", "bairro", "cep", "uf", "municipio", "ddd1",
        "telefone1", "ddd2", "telefone2", "ddd_fax", "fax",
        "correio_eletronico", "situacao_especial", "data_situacao_especial"
    ]),
    "socios": ("Socios", [
        "cnpj_basico", "identificador_socio", "nome_socio_razao_social",
        "cpf_cnpj_socio", "qualificacao_socio", "data_entrada_sociedade",
        "pais", "representante_legal", "nome_representante",
        "qualificacao_representante_legal", "faixa_etaria"
    ]),
    "simples": ("Simples", [
        "cnpj_basico", "opcao_simples", "data_opcao_simples",
        "data_exclusao_simples", "opcao_mei", "data_opcao_mei",
        "data_exclusao_mei"
    ]),
    "cnae": ("Cnaes", ["codigo", "descricao"]),
    "municipio": ("Municipios", ["codigo", "descricao"]),
    "natureza_juridica": ("Naturezas", ["codigo", "descricao"]),
    "qualificacao": ("Qualificacoes", ["codigo", "descricao"]),
    "pais": ("Paises", ["codigo", "descricao"]),
    "motivo_situacao": ("Motivos", ["codigo", "descricao"])
}

def read_group(spark, prefix, columns, input_dir):
    paths = sorted(str(p) for p in Path(input_dir).glob(f"{prefix}*.csv"))
    if not paths:
        raise FileNotFoundError(f"Não encontrei {prefix}*.csv em {input_dir}")
    df = (spark.read.option("header", "false")
          .option("sep", ";")
          .option("encoding", "ISO-8859-1")
          .option("quote", '"')
          .option("escape", '"')
          .option("mode", "PERMISSIVE")
          .csv(paths))
    if len(df.columns) != len(columns):
        raise ValueError(
            f"{prefix}: {len(df.columns)} colunas encontradas; "
            f"{len(columns)} esperadas. Confira o layout da competência."
        )
    df = df.toDF(*columns)
    for c in df.columns:
        df = df.withColumn(c, F.trim(F.col(c)))
        df = df.withColumn(c, F.when(F.col(c) == "", None).otherwise(F.col(c)))
    return df

def write_parquet(df, path):
    df.write.mode("overwrite").parquet(path)

def write_jdbc(df, table, jdbc_url, user, password, mode="append"):
    (df.write.format("jdbc")
     .option("url", jdbc_url)
     .option("dbtable", table)
     .option("user", user)
     .option("password", password)
     .option("driver", "org.postgresql.Driver")
     .option("batchsize", "3000")
     .mode(mode).save())

def main():
    parser = argparse.ArgumentParser(description="ETL nacional -> recorte Goiás.")
    parser.add_argument("--competencia", required=True, help="AAAA-MM")
    parser.add_argument("--input", default="/data/extraidos")
    parser.add_argument("--parquet", default="/data/parquet")
    args = parser.parse_args()

    if len(args.competencia) != 7 or args.competencia[4] != "-":
        raise ValueError("Informe --competencia no formato AAAA-MM")

    jdbc_url = os.environ["PG_JDBC_URL"]
    pg_user = os.environ["PGUSER"]
    pg_password = os.environ["PGPASSWORD"]
    spark = (SparkSession.builder
             .appName(f"CNPJ-GO-{args.competencia}")
             .config("spark.sql.shuffle.partitions", "32")
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.sql.files.maxPartitionBytes", str(128 * 1024 * 1024))
             .config("spark.driver.maxResultSize", "1g")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    comp = args.competencia
    out = Path(args.parquet) / f"competencia={comp}"

    # 1) Estabelecimentos: leitura de todas as partes e filtro de GO ainda no Spark.
    estab_all = read_group(spark, *LAYOUTS["estabelecimentos"], args.input)
    estab_go = (estab_all
                .filter(F.upper(F.col("uf")) == "GO")
                .withColumn("cnpj_completo",
                            F.concat("cnpj_basico", "cnpj_ordem", "cnpj_dv"))
                .withColumn("competencia", F.lit(comp)))

    # Grava o recorte de GO primeiro e relê do Parquet: assim os CSVs nacionais de
    # Estabelecimentos são varridos uma única vez, e não a cada join ou gravação.
    write_parquet(estab_go, str(out / "estabelecimentos_go"))
    print(f"[Parquet] estabelecimentos_go: {out / 'estabelecimentos_go'}")
    estab_go = spark.read.parquet(str(out / "estabelecimentos_go"))

    # 2) Empresas e sócios são nacionais: mantemos apenas raízes de CNPJ presentes em GO.
    roots_go = estab_go.select("cnpj_basico").distinct().cache()
    empresas_all = read_group(spark, *LAYOUTS["empresas"], args.input)
    empresas_go = empresas_all.join(roots_go, "cnpj_basico", "left_semi")

    socios_all = read_group(spark, *LAYOUTS["socios"], args.input)
    socios_go = socios_all.join(roots_go, "cnpj_basico", "left_semi")

    # 3) Simples também é filtrado pelas raízes de CNPJ presentes em Goiás.
    simples_all = read_group(spark, *LAYOUTS["simples"], args.input)
    simples_go = simples_all.join(roots_go, "cnpj_basico", "left_semi")

    # 4) Tabelas de domínio são pequenas e completas.
    dimensions = {}
    for key in ["cnae", "municipio", "natureza_juridica",
                 "qualificacao", "pais", "motivo_situacao"]:
        prefix, cols = LAYOUTS[key]
        dimensions[key] = read_group(spark, prefix, cols, args.input)

    # 5) Grava Parquet com partição de competência; detalhe de Goiás e dimensões.
    for name, df in {
        "empresas_go": empresas_go,
        "socios_go": socios_go,
        "simples_go": simples_go
    }.items():
        write_parquet(df, str(out / name))
        print(f"[Parquet] {name}: {out / name}")

    for name, df in dimensions.items():
        write_parquet(df, str(Path(args.parquet) / "dimensoes" / name))

    # A carga no PostgreSQL parte dos Parquets já gravados, sem reprocessar os CSVs.
    empresas_go = spark.read.parquet(str(out / "empresas_go"))
    socios_go = spark.read.parquet(str(out / "socios_go"))
    simples_go = spark.read.parquet(str(out / "simples_go"))
    dimensions = {
        name: spark.read.parquet(str(Path(args.parquet) / "dimensoes" / name))
        for name in dimensions
    }

    # 6) Substitui as tabelas de detalhe para a competência corrente.
    # O PostgreSQL guarda o snapshot mais recente; Parquet mantém as competências históricas.
    import psycopg
    conn = psycopg.connect(
        host=os.getenv("PGHOST", "postgres"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "cnpj_go"),
        user=pg_user, password=pg_password
    )
    try:
        with conn.cursor() as cur:
            cur.execute("""
                TRUNCATE TABLE cnpj.socio, cnpj.simples, cnpj.estabelecimento,
                              cnpj.empresa, cnpj.cnae, cnpj.municipio,
                              cnpj.natureza_juridica, cnpj.qualificacao,
                              cnpj.pais, cnpj.motivo_situacao;
            """)
        conn.commit()
    finally:
        conn.close()

    jdbc_tables = [
        (empresas_go, "cnpj.empresa"),
        (estab_go.drop("competencia"), "cnpj.estabelecimento"),
        (socios_go.drop("competencia"), "cnpj.socio"),
        (simples_go, "cnpj.simples")
    ]
    for key, df in dimensions.items():
        jdbc_tables.append((df, f"cnpj.{key}"))

    for df, table in jdbc_tables:
        write_jdbc(df, table, jdbc_url, pg_user, pg_password)
        print(f"[PostgreSQL] carregada {table}")

    print("ETL Goiás concluído.")
    spark.stop()

if __name__ == "__main__":
    main()
