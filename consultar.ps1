
param(
    [Parameter(Mandatory=$true)]
    [string]$Filtro,

    [Parameter(Mandatory=$true)]
    [string]$Valor
)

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
  $Filtro $Valor
