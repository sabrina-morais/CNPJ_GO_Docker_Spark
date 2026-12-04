
import argparse
import re
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def argumentos():
    parser = argparse.ArgumentParser(
        description="Consultas CNPJ Goiás utilizando Apache Spark"
    )

    filtros = parser.add_mutually_exclusive_group(required=True)

    filtros.add_argument("--cnpj", type=str)
    filtros.add_argument("--razao", type=str)
    filtros.add_argument("--municipio", type=str)
    filtros.add_argument("--cnae", type=str)
    filtros.add_argument("--socio", type=str)

    parser.add_argument(
        "--competencia",
        default="2026-11",
        help="Competência dos dados Parquet"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=100,
        help="Quantidade máxima de resultados exibidos"
    )

    return parser.parse_args()


def ler_parquet(spark, competencia, nome):

    caminho = (
        f"/data/parquet/competencia={competencia}/{nome}"
    )

    if not Path(caminho).exists():
        raise FileNotFoundError(
            f"Diretório Parquet não encontrado: {caminho}"
        )

    return spark.read.parquet(caminho)


def selecionar_colunas(df, alias, colunas):

    return [
        F.col(f"{alias}.{col}")
        for col in colunas
        if col in df.columns
    ]


def montar_base(estab, empresas):

    e = estab.alias("e")
    em = empresas.alias("em")

    base = e.join(
        em,
        F.col("e.cnpj_basico") == F.col("em.cnpj_basico"),
        "left"
    )

    colunas = [
        F.col("e.cnpj_basico").alias("cnpj_basico")
    ]

    colunas += selecionar_colunas(
        estab,
        "e",
        [
            "cnpj_completo",
            "cnpj_ordem",
            "cnpj_dv",
            "uf",
            "municipio",
            "cnae_fiscal_principal",
            "cnae_fiscal_secundaria",
            "nome_fantasia",
            "situacao_cadastral",
            "logradouro",
            "numero",
            "bairro",
            "cep"
        ]
    )

    colunas += selecionar_colunas(
        empresas,
        "em",
        [
            "razao_social",
            "natureza_juridica",
            "capital_social",
            "porte_empresa"
        ]
    )

    return base.select(*colunas)


def executar_consulta(spark, args):

    estabelecimentos = ler_parquet(
        spark, args.competencia, "estabelecimentos_go"
    )

    empresas = ler_parquet(
        spark, args.competencia, "empresas_go"
    )

    base = montar_base(estabelecimentos, empresas)

    # ---------------------------------------
    # 1. CONSULTA POR CNPJ
    # ---------------------------------------

    if args.cnpj:

        cnpj = re.sub(r"\D", "", args.cnpj)

        if len(cnpj) == 14:

            if "cnpj_completo" in estabelecimentos.columns:
                condicao = (
                    F.regexp_replace(
                        F.col("e.cnpj_completo"), r"\D", ""
                    ) == cnpj
                )
            else:
                cnpj_calculado = F.concat(
                    F.col("e.cnpj_basico"),
                    F.col("e.cnpj_ordem"),
                    F.col("e.cnpj_dv")
                )
                condicao = cnpj_calculado == cnpj

        elif len(cnpj) == 8:

            condicao = F.col("e.cnpj_basico") == cnpj

        else:
            raise ValueError(
                "Informe o CNPJ completo (14 dígitos) "
                "ou o CNPJ básico (8 dígitos)."
            )

        resultado = base.filter(condicao)

    # ---------------------------------------
    # 2. CONSULTA POR RAZÃO SOCIAL
    # ---------------------------------------

    elif args.razao:

        termo = args.razao.strip().lower()

        resultado = base.filter(
            F.lower(
                F.coalesce(F.col("em.razao_social"), F.lit(""))
            ).contains(termo)
        )

        # Recria a seleção com as colunas de saída
        resultado = resultado.select(
            F.col("cnpj_basico").alias("cnpj_basico"),
            *selecionar_colunas(
                estabelecimentos, "e",
                ["cnpj_completo", "uf", "municipio",
                 "cnae_fiscal_principal", "nome_fantasia"]
            ),
            F.col("em.razao_social")
        )

    # ---------------------------------------
    # 3. CONSULTA POR MUNICÍPIO
    # ---------------------------------------

    elif args.municipio:

        codigo = args.municipio.strip()

        resultado = base.filter(
            F.col("e.municipio").cast("string") == codigo
        )

    # ---------------------------------------
    # 4. CONSULTA POR CNAE
    # ---------------------------------------

    elif args.cnae:

        codigo = args.cnae.strip()

        if not codigo.isdigit():
            raise ValueError("O CNAE deve conter somente números.")

        condicao_principal = (
            F.col("e.cnae_fiscal_principal").cast("string")
            == codigo
        )

        # CNAEs secundários são armazenados como uma lista
        # separada por vírgulas no layout da Receita Federal.
        if "cnae_fiscal_secundaria" in estabelecimentos.columns:

            condicao_secundaria = (
                F.coalesce(
                    F.col("e.cnae_fiscal_secundaria"),
                    F.lit("")
                ).rlike(
                    rf"(^|[,;])\s*{codigo}\s*([,;]|$)"
                )
            )

            condicao = (
                condicao_principal | condicao_secundaria
            )

        else:
            condicao = condicao_principal

        resultado = base.filter(condicao)

    # ---------------------------------------
    # 5. CONSULTA POR SÓCIO
    # ---------------------------------------

    elif args.socio:

        socios = ler_parquet(
            spark, args.competencia, "socios_go"
        )

        termo = args.socio.strip().lower()

        s = socios.alias("s")
        e = estabelecimentos.alias("e")
        em = empresas.alias("em")

        resultado = (
            s.join(
                e,
                F.col("s.cnpj_basico") == F.col("e.cnpj_basico"),
                "inner"
            )
            .join(
                em,
                F.col("s.cnpj_basico") == F.col("em.cnpj_basico"),
                "left"
            )
            .filter(
                F.lower(
                    F.coalesce(
                        F.col("s.nome_socio"), F.lit("")
                    )
                ).contains(termo)
            )
        )

        colunas = [
            F.col("s.cnpj_basico").alias("cnpj_basico")
        ]

        colunas += selecionar_colunas(
            estabelecimentos,
            "e",
            [
                "cnpj_completo",
                "uf",
                "municipio",
                "cnae_fiscal_principal",
                "nome_fantasia"
            ]
        )

        colunas += selecionar_colunas(
            empresas,
            "em",
            ["razao_social"]
        )

        colunas += selecionar_colunas(
            socios,
            "s",
            [
                "nome_socio",
                "cpf_cnpj_socio",
                "qualificacao_socio"
            ]
        )

        resultado = resultado.select(*colunas)

    else:
        raise ValueError("Nenhum filtro informado.")

    print("\n======================================")
    print("CONSULTA CNPJ - SPARK")
    print("======================================")

    print("Competência:", args.competencia)

    print("\nRESULTADOS:\n")

    resultado.show(args.limit, truncate=False)

    print("\nPLANO DE EXECUÇÃO:")

    resultado.explain("formatted")


def main():

    args = argumentos()

    spark = (
        SparkSession.builder
        .appName("Consulta-CNPJ-GO")
        .getOrCreate()
    )

    try:
        executar_consulta(spark, args)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
