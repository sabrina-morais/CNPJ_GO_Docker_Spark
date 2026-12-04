# CNPJ Goiás — ETL, consultas e identificação de polos empresariais

Pipeline de dados para processar os arquivos públicos do Cadastro Nacional da Pessoa Jurídica (CNPJ), disponibilizados pela Receita Federal do Brasil, selecionar os estabelecimentos de Goiás (GO), consolidar os dados em Parquet e PostgreSQL e executar análises distribuídas com Apache Spark. O projeto também inclui uma etapa de aprendizado não supervisionado para segmentar municípios goianos por perfil cadastral empresarial.

> **Escopo da versão atual:** processamento de uma competência (snapshot) por execução. Os arquivos Parquet são organizados por competência, mas as tabelas operacionais `cnpj` no PostgreSQL representam somente a carga mais recente. A análise de polos pode ser executada por competência e grava seus resultados identificados pela competência.

## Sumário

- [Objetivos](#objetivos)
- [Arquitetura](#arquitetura)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Tecnologias e requisitos](#tecnologias-e-requisitos)
- [Configuração inicial](#configuração-inicial)
- [Obtenção e preparação dos dados](#obtenção-e-preparação-dos-dados)
- [Execução do pipeline ETL](#execução-do-pipeline-etl)
- [Consultas com Spark](#consultas-com-spark)
- [Modelo de polos empresariais](#modelo-de-polos-empresariais)
- [Metabase e visualização](#metabase-e-visualização)
- [Validação e monitoramento](#validação-e-monitoramento)
- [Limitações e cuidados](#limitações-e-cuidados)
- [Próximos passos: análise temporal](#próximos-passos:-análise-temporal)


## Objetivos

1. Processar os arquivos nacionais da Receita Federal sem limitar previamente os arquivos de Empresas e Sócios por UF.
2. Identificar os estabelecimentos localizados em Goiás.
3. Recuperar, pelo CNPJ básico, os registros nacionais de Empresas, Sócios e Simples relacionados às raízes que possuem estabelecimentos em GO.
4. Persistir os dados detalhados em Parquet e disponibilizar uma camada relacional para consultas.
5. Permitir consultas cadastrais com Spark.
6. Agrupar os municípios goianos em perfis empresariais usando K-Means do `pyspark.ml`.
7. Disponibilizar resultados analíticos no PostgreSQL para exploração e dashboards no Metabase.

## Arquitetura

```text
Arquivos oficiais da Receita Federal (ZIP)
                 |
                 v
          dados/raw/*.zip
                 |
                 v
        app/extract_zips.py
                 |
                 v
        dados/extraidos/*.csv
                 |
                 v
        app/etl_cnpj_go.py  <------ Apache Spark 4.0.1
                 |
          +------+------+
          |             |
          v             v
  dados/parquet/     PostgreSQL 17
  snapshots por      schema cnpj
  competência             |
          |                |
          v                v
 app/ml/modelo_polos.py  SQL / consultas
          |
     Spark MLlib
          |
     +----+----------------+
     |                     |
     v                     v
 Parquet de ML         PostgreSQL
 dados/ml/polos        schema ml
                            |
                            v
                        Metabase
```

### Responsabilidades dos componentes

| Componente | Responsabilidade |
|---|---|
| Receita Federal | Fonte pública dos dados cadastrais e tabelas de domínio |
| `extract_zips.py` | Extrair o arquivo de maior conteúdo de cada ZIP para CSV |
| Apache Spark 4.0.1 | Leitura distribuída, filtros, cruzamentos, transformações e consultas |
| Parquet | Armazenamento analítico por competência, adequado a reprocessamento |
| PostgreSQL 17 | Camada relacional para consultas e persistência dos resultados analíticos |
| `pyspark.ml` | Padronização de atributos, treinamento e avaliação do K-Means |
| Metabase | Exploração visual dos dados e construção de dashboards |
| Docker Compose | Orquestração dos serviços |

### Regra de relacionamento dos dados

O filtro geográfico é aplicado à tabela de Estabelecimentos (`UF = GO`). A partir dela, o pipeline obtém as raízes `cnpj_basico` presentes em Goiás. Empresas, Sócios e Simples são então relacionados por essas raízes usando `left_semi join`.

Essa estratégia é importante porque uma empresa pode ter sede em outra UF e possuir filial em Goiás. Filtrar diretamente Empresas ou Sócios por UF eliminaria registros válidos.

## Estrutura do repositório

```text
CNPJ_GO_Docker_Spark/
├── app/
│   ├── extract_zips.py
│   ├── etl_cnpj_go.py
│   ├── consulta_spark.py
│   ├── ml/
│   │   └── modelo_polos.py
│   └── requirements-local.txt
├── docker/
│   └── spark/
│       └── Dockerfile
├── sql/
│   ├── 01_schema.sql
│   ├── 02_consultas.sql
│   └── 03_ml_resultados.sql
├── dados/                  # diretórios locais; conteúdo de dados não versionado
│   ├── raw/
│   ├── extraidos/
│   ├── parquet/
│   └── logs/
├── ivy-cache/              # cache local de dependências Spark/Maven
├── .gitignore
├── docker-compose.yml
├── consultar.ps1
└── README.md
```

Os diretórios de dados e o cache podem não aparecer no Git quando estiverem vazios ou ignorados pelo `.gitignore`.

## Tecnologias e requisitos

### Tecnologias utilizadas

- Docker Desktop e Docker Compose
- Apache Spark 4.0.1 (imagem `apache/spark:4.0.1`)
- Java 17 (ambiente da imagem Spark)
- Python 3 e PySpark incluído na imagem Spark
- NumPy 1.26.4 e `psycopg[binary]` na imagem customizada
- PostgreSQL 17
- Driver JDBC PostgreSQL `42.7.8` obtido via `--packages`
- Metabase

### Ambiente de referência

A configuração Compose deste repositório define:

- PostgreSQL com limite de memória de 2 GB;
- Spark Master com limite de 1 GB;
- três Spark Workers, cada um com limite de container de 5 GB, anunciando 4 GB ao Spark e 4 cores;
- serviço de submissão Spark sob o profile `tools`, com limite de 4 GB;
- `spark.cores.max=12`, `executor-cores=4` e `executor-memory=3g` nos comandos de execução documentados;
- Metabase na porta local 3000.

Os limites são os valores configurados no Compose, não uma garantia de que toda a memória física do computador esteja disponível para os containers. Ajuste-os conforme a RAM disponível e os recursos reservados ao Windows/Docker Desktop.

### Requisitos recomendados

- Windows 10/11 64 bits com WSL2, ou Linux compatível;
- Docker Desktop atualizado com integração WSL2, ou Docker Engine + Compose;
- memória RAM suficiente para o sistema operacional e os containers; 16 GB é uma configuração de entrada e 32 GB oferece maior folga para processamento;
- SSD e espaço livre amplo: ZIPs nacionais, CSVs extraídos, Parquets e arquivos temporários podem ocupar dezenas de GB ou mais, conforme a competência.

## Configuração inicial

Clone o repositório e abra o terminal na raiz:

```powershell
git clone <URL_DO_REPOSITORIO>
cd CNPJ_GO_Docker_Spark
```

Crie o arquivo `.env` local. O repositório disponibilizado não contém `.env.example`; portanto, crie `.env` manualmente:

```powershell
@'
POSTGRES_USER=cnpj
POSTGRES_PASSWORD=COLOQUE_UMA_SENHA_FORTE_AQUI
'@ | Set-Content -Encoding ascii .env
```

Não publique o `.env` nem compartilhe a senha. O Compose exige `POSTGRES_PASSWORD`.

Construa a imagem Spark e inicie os serviços:

```powershell
docker compose build
docker compose up -d postgres spark-master spark-worker spark-worker-2 spark-worker-3
docker compose ps
```

Endereços locais:

| Serviço | Endereço |
|---|---|
| Spark Master UI | http://localhost:8081 |
| PostgreSQL (acesso pelo host) | `localhost:5433` |
| Metabase | http://localhost:3000 |
| Spark Master (rede Docker) | `spark://spark-master:7077` |

O PostgreSQL usa o banco `cnpj_go`. Na primeira inicialização de um volume vazio, `sql/01_schema.sql` cria o schema `cnpj` e suas tabelas. 

## Obtenção e preparação dos dados

Fonte dos arquivos públicos:

- [Arquivos públicos do CNPJ — Receita Federal](https://arquivos.receitafederal.gov.br/index.php/s/YggdBLfdninEJX9)
- [Dados Abertos CNPJ — documentação e metadados](https://www.gov.br/receitafederal/pt-br/acesso-a-informacao/dados-abertos/cadastro-nacional-da-pessoa-juridica-cnpj)

Baixe os arquivos de uma mesma competência mensal. Para a cobertura completa do recorte estadual, inclua:

- `Estabelecimentos0.zip` até `Estabelecimentos9.zip`;
- `Empresas0.zip` até `Empresas9.zip`;
- `Socios0.zip` até `Socios9.zip`;
- `Simples.zip`;
- tabelas auxiliares: `Cnaes.zip`, `Municipios.zip`, `Naturezas.zip`, `Qualificacoes.zip`, `Paises.zip` e `Motivos.zip`.

Coloque os ZIPs em `dados/raw/`. Não misture arquivos de competências diferentes. As partes numeradas não são intercambiáveis: para uma carga abrangente, baixe todas as partes disponibilizadas.

### Extração

```powershell
docker compose --profile tools run --rm --entrypoint python3 spark-submit /opt/cnpj/app/extract_zips.py
```

Para substituir CSVs já extraídos:

```powershell
docker compose --profile tools run --rm --entrypoint python3 spark-submit /opt/cnpj/app/extract_zips.py --overwrite
```

O script grava os CSVs em `dados/extraidos/`, usando o nome-base do ZIP. Ele seleciona o membro de maior tamanho dentro de cada arquivo compactado.

## Execução do pipeline ETL

Execute uma competência por vez. O valor deve corresponder aos arquivos que foram baixados e extraídos:

```powershell
docker compose --profile tools run --rm spark-submit `
  --master spark://spark-master:7077 `
  --deploy-mode client `
  --driver-memory 2g `
  --executor-memory 3g `
  --executor-cores 4 `
  --conf spark.cores.max=12 `
  --conf spark.dynamicAllocation.enabled=false `
  --conf spark.sql.shuffle.partitions=32 `
  --conf spark.sql.adaptive.enabled=true `
  --conf spark.driver.maxResultSize=1g `
  --conf spark.jars.ivy=/tmp/.ivy2 `
  --packages org.postgresql:postgresql:42.7.8 `
  /opt/cnpj/app/etl_cnpj_go.py `
  --competencia AAAA-MM
```

Substitua `AAAA-MM` pela competência real, por exemplo `2026-11` somente se esse for o mês dos arquivos preparados.

### Etapas realizadas pelo ETL

1. Lê todas as partes nacionais de Estabelecimentos.
2. Filtra os estabelecimentos com UF igual a `GO`.
3. Obtém as raízes de CNPJ presentes no recorte goiano.
4. Lê Empresas e Sócios nacionais e mantém os registros relacionados às raízes encontradas em Goiás.
5. Filtra Simples Nacional pelas mesmas raízes.
6. Lê as tabelas auxiliares.
7. Grava os conjuntos em Parquet na pasta da competência.
8. Substitui as tabelas do schema `cnpj` no PostgreSQL pela carga executada.

### Saídas Parquet

```text
dados/parquet/
├── competencia=AAAA-MM/
│   ├── estabelecimentos_go/
│   ├── empresas_go/
│   ├── socios_go/
│   └── simples_go/
└── dimensoes/
    ├── cnae/
    ├── municipio/
    ├── natureza_juridica/
    ├── qualificacao/
    ├── pais/
    └── motivo_situacao/
```

Os dados de cada competência são gravados em diretório próprio. As dimensões ficam em `dimensoes/` e são sobrescritas pelo ETL; se houver mudanças nos cadastros auxiliares entre competências, essa camada ainda não preserva versões históricas das dimensões.

**Atenção:** embora os Parquets detalhados sejam separados por competência, o ETL executa `TRUNCATE` nas tabelas `cnpj` antes de recarregá-las. Portanto, o PostgreSQL operacional não mantém histórico das cargas. Não execute duas cargas simultaneamente no mesmo banco.

## Consultas com Spark

O script `app/consulta_spark.py` consulta os Parquets da competência informada. Os filtros disponíveis são:

- `--cnpj`: CNPJ completo (14 dígitos) ou básico (8 dígitos);
- `--razao`: trecho da razão social;
- `--municipio`: código do município;
- `--cnae`: código CNAE;
- `--socio`: nome do sócio;
- `--competencia`: competência dos Parquets (o padrão atual do script é `2026-11`);
- `--limit`: máximo de linhas exibidas (padrão 100).

Exemplo por razão social:

```powershell
docker compose --profile tools run --rm spark-submit `
  --master spark://spark-master:7077 `
  --deploy-mode client `
  --driver-memory 2g `
  --executor-memory 3g `
  --executor-cores 4 `
  --conf spark.cores.max=12 `
  --conf spark.dynamicAllocation.enabled=false `
  --conf spark.sql.shuffle.partitions=48 `
  --conf spark.sql.adaptive.enabled=true `
  /opt/cnpj/app/consulta_spark.py `
  --razao "COMERCIO" --competencia AAAA-MM --limit 100
```

Altere o filtro e o valor conforme a consulta desejada. Para utilizar o atalho `consultar.ps1`:

```powershell
.\consultar.ps1 -Filtro "--razao" -Valor "MARIA"
```

O atalho atual não expõe o argumento `--competencia` e usa o valor padrão definido em `consulta_spark.py`. Para outra competência, invoque o `spark-submit` diretamente e informe `--competencia`.

O script imprime os resultados e o plano de execução (`explain("formatted")`). O volume consultado é o Parquet, não uma consulta direta às tabelas PostgreSQL.

## Modelo de polos empresariais

### Objetivo e método

`app/ml/modelo_polos.py` aplica K-Means do `pyspark.ml` para agrupar municípios de Goiás de acordo com indicadores cadastrais empresariais. A análise inclui:

- volume de estabelecimentos e empresas distintas;
- estabelecimentos ativos, baixados, suspensos e inaptos;
- inícios de atividade nos 36 meses anteriores à data de referência;
- diversidade de CNAEs e de divisões CNAE;
- porte empresarial, capital social declarado, Simples Nacional e MEI;
- taxas derivadas desses indicadores.

As variáveis selecionadas são montadas com `VectorAssembler` e padronizadas com `StandardScaler`. O modelo avalia os valores de `k` no intervalo solicitado e utiliza silhouette para selecionar, entre os candidatos testados, o melhor resultado. A semente padrão é 42.

### Pré-requisitos

- ETL concluído para a competência analisada;
- Parquets em `dados/parquet/competencia=AAAA-MM/`;
- dimensão municipal em `dados/parquet/dimensoes/municipio/`;
- tabelas de destino criadas no PostgreSQL pelo script `sql/03_ml_resultados.sql`;
- serviços PostgreSQL e Spark ativos.

Crie as tabelas analíticas (uma vez por banco):

```powershell
Get-Content .\sql\03_ml_resultados.sql | docker compose exec -T postgres psql -U cnpj -d cnpj_go
```

Se o usuário PostgreSQL tiver outro nome, substitua `cnpj`.

### Execução

```powershell
docker compose --profile tools run --rm spark-submit `
  --master spark://spark-master:7077 `
  --deploy-mode client `
  --driver-memory 2g `
  --executor-memory 3g `
  --executor-cores 4 `
  --conf spark.cores.max=12 `
  --conf spark.dynamicAllocation.enabled=false `
  --conf spark.sql.shuffle.partitions=48 `
  --conf spark.sql.adaptive.enabled=true `
  --conf spark.driver.maxResultSize=1g `
  --conf spark.jars.ivy=/tmp/.ivy2 `
  --packages org.postgresql:postgresql:42.7.8 `
  /opt/cnpj/app/ml/modelo_polos.py `
  --competencia AAAA-MM `
  --parquet /data/parquet `
  --output /data/ml/polos `
  --k-min 2 `
  --k-max 6
```

Parâmetros adicionais disponíveis:

| Parâmetro | Padrão | Descrição |
|---|---:|---|
| `--competencia` | obrigatório | Competência `AAAA-MM` |
| `--parquet` | `/data/parquet` | Diretório raiz dos Parquets de entrada |
| `--output` | `/data/ml/polos` | Diretório de saída dos resultados |
| `--k-min` | 2 | Menor quantidade de clusters testada |
| `--k-max` | 6 | Maior quantidade de clusters testada |
| `--seed` | 42 | Semente aleatória do K-Means |
| `--max-iter` | 50 | Máximo de iterações do K-Means |
| `--overwrite-parquet` | desativado | Permite sobrescrever a saída Parquet da competência |

### Resultados gerados

Os Parquets de saída são organizados por competência:

```text
dados/ml/polos/
└── competencia=AAAA-MM/
    ├── municipios/
    ├── perfis_clusters/
    ├── metricas_k/
    └── ranking_cnae/
```

O PostgreSQL recebe os resultados no schema `ml`:

| Tabela | Conteúdo |
|---|---|
| `ml.polos_municipio` | Município, cluster, perfil e indicadores |
| `ml.perfis_cluster` | Estatísticas agregadas e rótulos interpretativos dos clusters |
| `ml.metricas_kmeans` | Silhouette por valor de k e indicação do modelo escolhido |
| `ml.ranking_cnae_municipio` | Até cinco CNAEs principais por município, com participação e cluster |

A rotina remove previamente apenas os registros da competência em execução e insere os novos resultados. Assim, as competências de resultados de ML podem coexistir no schema `ml`, desde que a carga de entrada correspondente esteja disponível e seja executada corretamente.

### Consultas SQL de exemplo

```sql
-- Distribuição dos municípios por cluster
SELECT competencia, cluster, perfil_cluster, COUNT(*) AS municipios
FROM ml.polos_municipio
WHERE competencia = 'AAAA-MM'
GROUP BY competencia, cluster, perfil_cluster
ORDER BY cluster;

-- Indicadores municipais
SELECT municipio, nome_municipio, cluster, perfil_cluster,
       estabelecimentos_ativos, empresas_distintas,
       taxa_atividade, taxa_abertura_recente_36m
FROM ml.polos_municipio
WHERE competencia = 'AAAA-MM'
ORDER BY estabelecimentos_ativos DESC;

-- Comparação dos valores de k
SELECT k, silhouette, municipios, modelo_escolhido
FROM ml.metricas_kmeans
WHERE competencia = 'AAAA-MM'
ORDER BY k;

-- Perfil agregado dos clusters
SELECT *
FROM ml.perfis_cluster
WHERE competencia = 'AAAA-MM'
ORDER BY ordem_perfil;

-- CNAEs mais representativos por município
SELECT *
FROM ml.ranking_cnae_municipio
WHERE competencia = 'AAAA-MM'
ORDER BY municipio, ranking;
```

Substitua `AAAA-MM` pela competência processada.

### Interpretação e limites metodológicos

- Silhouette é uma métrica relativa de coesão e separação dos clusters entre os valores de `k` avaliados; não existe um limiar universal que garanta qualidade.
- Examine os indicadores por cluster antes de atribuir significado econômico aos grupos.
- Os identificadores numéricos dos clusters são rótulos técnicos e não representam uma hierarquia.
- O índice usado para ordenar os perfis é interpretativo; não é uma medida observada de crescimento econômico.
- `taxa_abertura_recente_36m` mede a proporção de estabelecimentos cuja data de início de atividade está nos 36 meses anteriores à competência. Não é uma série de aberturas mensais.
- Uma única competência permite segmentação transversal dos municípios, mas não permite afirmar tendência, crescimento histórico, causalidade ou previsão.

## Metabase e visualização

O serviço Metabase é disponibilizado em http://localhost:3000. Na configuração inicial:

1. Conclua o assistente inicial do Metabase.
2. Adicione uma conexão PostgreSQL para o banco `cnpj_go`.
3. Se o Metabase estiver no mesmo Docker Compose, utilize `postgres` como host e `5432` como porta (não `localhost:5433`).
4. Utilize o usuário e a senha definidos no `.env`.
5. Explore o schema `ml` para construir perguntas e dashboards sobre os resultados de polos.

A configuração persistente do Metabase fica no volume Docker `metabase_data`. O dashboard é configurado pela interface do Metabase e não é criado automaticamente pelos scripts SQL deste repositório.

## Validação e monitoramento

### Estado dos serviços

```powershell
docker compose ps
docker compose logs -f postgres
docker compose logs -f spark-master
docker compose logs -f spark-worker
docker compose logs -f spark-worker-2
docker compose logs -f spark-worker-3

docker compose down

Cuidado: `docker compose down -v` remove o volume do PostgreSQL e apaga o banco persistido.

```

### Verificação dos Workers

Abra http://localhost:8081 e confira se os três Workers estão registrados, com cores e memória disponíveis. Durante uma aplicação, a Spark Application UI (porta 4040, quando publicada pelo driver) permite inspecionar executores, stages e tarefas. A presença de três Workers ativos não significa, por si só, que todos receberam tarefas; confira a distribuição dos executores e das tasks na aplicação.

### Validações no PostgreSQL

```powershell
docker compose exec postgres psql -U cnpj -d cnpj_go
```

Consultas:

```sql
SELECT COUNT(*) AS estabelecimentos_go
FROM cnpj.estabelecimento;

SELECT COUNT(DISTINCT cnpj_basico) AS raizes_cnpj
FROM cnpj.estabelecimento;

SELECT uf, COUNT(*) AS quantidade
FROM cnpj.estabelecimento
GROUP BY uf;

SELECT COUNT(*) AS empresas FROM cnpj.empresa;
SELECT COUNT(*) AS socios FROM cnpj.socio;

SELECT competencia, COUNT(*) AS municipios
FROM ml.polos_municipio
GROUP BY competencia
ORDER BY competencia;
```

Na carga estadual, a consulta de UF deve retornar somente `GO`.

## Limitações e cuidados

- Os arquivos oficiais são CSV sem cabeçalho, delimitados por `;` e lidos com codificação ISO-8859-1.
- Os identificadores cadastrais são tratados como texto para preservar zeros à esquerda.
- O pipeline valida a quantidade de colunas esperada pelo layout codificado. Mudanças no layout oficial exigem revisão do ETL.
- A extração pressupõe que cada ZIP contenha o CSV de dados como seu maior membro.
- Não misture arquivos de competências distintas em `dados/raw/` e `dados/extraidos/`; limpe ou mova os arquivos antes de preparar outra competência.
- O PostgreSQL do schema `cnpj` é atualizado como snapshot, por meio de `TRUNCATE` e recarga. Não há histórico relacional dessas tabelas nesta versão.
- O script de ETL sobrescreve a pasta Parquet da competência executada. Preserve cópias se precisar manter uma versão anterior do mesmo snapshot.
- A camada `dimensoes` não está versionada por competência.
- Os dados de sócios podem conter identificadores descaracterizados pela Receita Federal. Não tente reconstruir informações mascaradas.
- `docker compose down` interrompe e remove os containers, mas preserva volumes nomeados. **Não utilize `docker compose down -v` sem compreender que isso remove os volumes persistentes**, incluindo o banco PostgreSQL e os dados internos do Metabase.
- Os arquivos de dados da Receita Federal não devem ser enviados ao GitHub neste repositório.

## Próximos passos: análise temporal

A próxima evolução recomendada é incorporar outras competências mensais da Receita Federal para construir uma série histórica consistente. A estrutura Parquet já organiza os dados detalhados por `competencia=AAAA-MM`, mas a análise temporal ainda precisa de uma camada de modelagem e validação específica.

Etapas sugeridas:

1. **Coleta histórica:** baixar e processar várias competências, mantendo cada snapshot original e registrando a competência de referência.
2. **Dimensões versionadas:** preservar as tabelas auxiliares por competência ou definir uma estratégia documentada de dimensão histórica.
3. **Histórico relacional:** evoluir as tabelas de `cnpj` para tabelas históricas ou fatos com competência e chaves adequadas, sem depender do `TRUNCATE` do snapshot atual.
4. **Qualidade e comparabilidade:** padronizar códigos, tratar alterações de layout e distinguir mudanças reais de mudanças cadastrais ou de metodologia.
5. **Indicadores temporais:** calcular variação do estoque de estabelecimentos ativos, aberturas e baixas por período, saldo líquido, taxas de crescimento e evolução por CNAE e município.
6. **Clusters ao longo do tempo:** avaliar estabilidade dos perfis, transição de municípios entre grupos e mudanças na concentração setorial. Como o K-Means pode renumerar clusters entre execuções, será necessário alinhar os grupos entre competências antes de interpretar transições.
7. **Validação analítica:** definir período mínimo, cobertura, tratamento de dados ausentes e critérios para comparar municípios e setores.
8. **Visualização:** acrescentar séries temporais, mapas e indicadores comparativos ao dashboard do Metabase.

Com múltiplas competências comparáveis, o projeto poderá investigar evolução e dinâmica empresarial. A análise temporal deverá ser implementada e validada antes de apresentar conclusões de crescimento ou tendência.

