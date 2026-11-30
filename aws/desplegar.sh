#!/usr/bin/env bash
# Despliegue de PrecioJusto en AWS (Ruta B, producción). Idempotente: se puede
# relanzar; crea lo que falta y actualiza el código y los jobs.
#
#   AWS_PROFILE=bigdata ./aws/desplegar.sh
#
# Crea: bucket S3 del data lake (privado, cifrado), secreto con la sal de
# seudonimización, rol IAM de Glue, 4 jobs de Glue (Spark 3.5), base de datos
# y crawler del Glue Data Catalog, grupo de trabajo de Athena con tope de
# escaneo, y un flujo de trabajo de Glue mensual que encadena todo.
# La zona cruda de PDF (con nombres, DNI y teléfonos) NO se sube: se queda local.
set -euo pipefail
cd "$(dirname "$0")/.."

REGION="${AWS_REGION:-us-east-1}"
export AWS_DEFAULT_REGION="$REGION"
CUENTA=$(aws sts get-caller-identity --query Account --output text)
BUCKET="preciojusto-datalake-${CUENTA}"
ROL="PreciojustoGlueRole"
SECRETO="preciojusto/sal-seudonimizacion"
BD="preciojusto"
ETIQUETAS="Key=Proyecto,Value=PrecioJusto"
paso() { printf '\n== %s\n' "$*"; }

paso "1. Bucket s3://${BUCKET}"
if ! aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  aws s3api create-bucket --bucket "$BUCKET" >/dev/null
fi
aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-encryption --bucket "$BUCKET" --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"},"BucketKeyEnabled":true}]}'
aws s3api put-bucket-tagging --bucket "$BUCKET" --tagging "TagSet=[{${ETIQUETAS}}]"
aws s3api put-bucket-lifecycle-configuration --bucket "$BUCKET" --lifecycle-configuration '{"Rules":[
  {"ID":"temporales","Status":"Enabled","Filter":{"Prefix":"tmp/"},"Expiration":{"Days":7}},
  {"ID":"resultados-athena","Status":"Enabled","Filter":{"Prefix":"athena-resultados/"},"Expiration":{"Days":30}}]}'

paso "2. Secreto ${SECRETO} (la sal sale de .env; nunca se imprime)"
SAL_TMP=$(mktemp); chmod 600 "$SAL_TMP"; trap 'rm -f "$SAL_TMP"' EXIT
grep -E '^PRECIOJUSTO_SALT=' .env | head -1 | cut -d= -f2- | tr -d '\r\n"' > "$SAL_TMP"
[ "$(wc -c < "$SAL_TMP")" -ge 32 ] || { echo "PRECIOJUSTO_SALT vacía o corta en .env"; exit 1; }
if aws secretsmanager describe-secret --secret-id "$SECRETO" >/dev/null 2>&1; then
  aws secretsmanager put-secret-value --secret-id "$SECRETO" --secret-string "file://$SAL_TMP" >/dev/null
else
  aws secretsmanager create-secret --name "$SECRETO" --tags "$ETIQUETAS" \
    --description "Sal HMAC para seudonimizar RUC de personas naturales (PrecioJusto)" \
    --secret-string "file://$SAL_TMP" >/dev/null
fi
rm -f "$SAL_TMP"
SECRETO_ARN=$(aws secretsmanager describe-secret --secret-id "$SECRETO" --query ARN --output text)

paso "3. Rol IAM ${ROL} (mínimo privilegio: su bucket y su secreto)"
if ! aws iam get-role --role-name "$ROL" >/dev/null 2>&1; then
  aws iam create-role --role-name "$ROL" --tags "$ETIQUETAS" --assume-role-policy-document \
    '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"glue.amazonaws.com"},"Action":"sts:AssumeRole"}]}' >/dev/null
  aws iam attach-role-policy --role-name "$ROL" --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole
fi
aws iam put-role-policy --role-name "$ROL" --policy-name preciojusto-datos --policy-document "{
  \"Version\":\"2012-10-17\",\"Statement\":[
   {\"Effect\":\"Allow\",\"Action\":[\"s3:ListBucket\",\"s3:GetBucketLocation\"],\"Resource\":\"arn:aws:s3:::${BUCKET}\"},
   {\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\",\"s3:PutObject\",\"s3:DeleteObject\"],\"Resource\":\"arn:aws:s3:::${BUCKET}/*\"},
   {\"Effect\":\"Allow\",\"Action\":\"secretsmanager:GetSecretValue\",\"Resource\":\"${SECRETO_ARN}\"}]}"
ROL_ARN=$(aws iam get-role --role-name "$ROL" --query Role.Arn --output text)

paso "4. Código: paquete del repositorio y script de Glue"
PAQ=$(mktemp -d)/preciojusto.zip
zip -qr "$PAQ" src analisis config -x '*__pycache__*' 'config/config.yaml'
aws s3 cp "$PAQ" "s3://${BUCKET}/codigo/preciojusto.zip" --only-show-errors
aws s3 cp aws/glue_job.py "s3://${BUCKET}/codigo/glue_job.py" --only-show-errors

paso "5. Datos: zona cruda de la Fuente 1 (CSV públicos) y tablas de la Fuente 2 ya extraídas"
aws s3 sync datalake/raw/ordenes_compra "s3://${BUCKET}/datalake/raw/ordenes_compra" --only-show-errors
for t in items_orden_mpt ordenes_mpt_integradas resoluciones_mpt_resumen; do
  aws s3 sync "datalake/processed/$t" "s3://${BUCKET}/datalake/processed/$t" --only-show-errors --delete
done
aws s3 sync datalake/consumo/items_muestra_nacional "s3://${BUCKET}/datalake/consumo/items_muestra_nacional" \
  --only-show-errors --delete

paso "6. Jobs de Glue (Glue 5.0 = Spark 3.5 / Python 3.11; 2 workers G.1X)"
crear_job() {  # nombre modulo secreto
  local def
  def=$(cat <<JSON
{"Role":"${ROL_ARN}","GlueVersion":"5.0","WorkerType":"G.1X","NumberOfWorkers":2,"Timeout":30,"MaxRetries":0,
 "ExecutionProperty":{"MaxConcurrentRuns":1},
 "Command":{"Name":"glueetl","ScriptLocation":"s3://${BUCKET}/codigo/glue_job.py","PythonVersion":"3"},
 "DefaultArguments":{"--bucket":"${BUCKET}","--modulo":"$2","--secreto":"$3",
   "--TempDir":"s3://${BUCKET}/tmp/","--enable-continuous-cloudwatch-log":"true","--enable-metrics":"true",
   "--job-language":"python","--additional-python-modules":"PyYAML==6.0.2,requests==2.32.3",
   "--extra-py-files":"s3://${BUCKET}/codigo/preciojusto.zip"}}
JSON
)
  if aws glue get-job --job-name "$1" >/dev/null 2>&1; then
    aws glue update-job --job-name "$1" --job-update "$def" >/dev/null
  else
    aws glue create-job --name "$1" --tags Proyecto=PrecioJusto --cli-input-json "$def" >/dev/null
  fi
  echo "   $1 -> $2"
}
crear_job preciojusto-ingesta-f1     src.ingesta.fuente1_ordenes     "-"
crear_job preciojusto-limpieza-f1    src.limpieza.fuente1_limpieza   "-"
crear_job preciojusto-consumo        src.consumo.construir_consumo   "$SECRETO"
crear_job preciojusto-modelo-mllib   analisis.modelo_mllib           "-"

paso "7. Glue Data Catalog: base ${BD} y crawler de la zona de consumo"
aws glue get-database --name "$BD" >/dev/null 2>&1 || aws glue create-database --database-input \
  "{\"Name\":\"${BD}\",\"Description\":\"PrecioJusto: zona de consumo (sin datos personales)\"}"
OBJ_CRAWLER="{\"S3Targets\":[{\"Path\":\"s3://${BUCKET}/datalake/consumo/\",\"Exclusions\":[\"**/_SUCCESS\",\"**.__*/**\"]}]}"
if aws glue get-crawler --name preciojusto-consumo >/dev/null 2>&1; then
  aws glue update-crawler --name preciojusto-consumo --role "$ROL_ARN" --database-name "$BD" --targets "$OBJ_CRAWLER" >/dev/null
else
  aws glue create-crawler --name preciojusto-consumo --role "$ROL_ARN" --database-name "$BD" --targets "$OBJ_CRAWLER" \
    --tags Proyecto=PrecioJusto \
    --configuration '{"Version":1.0,"Grouping":{"TableLevelConfiguration":4}}' >/dev/null
fi

paso "8. Athena: grupo de trabajo con resultados en el bucket y tope de 1 GB por consulta"
CONF_WG="ResultConfiguration={OutputLocation=s3://${BUCKET}/athena-resultados/},EnforceWorkGroupConfiguration=true,PublishCloudWatchMetricsEnabled=true,BytesScannedCutoffPerQuery=1073741824"
if aws athena get-work-group --work-group preciojusto >/dev/null 2>&1; then
  aws athena update-work-group --work-group preciojusto --configuration-updates \
    "ResultConfigurationUpdates={OutputLocation=s3://${BUCKET}/athena-resultados/},BytesScannedCutoffPerQuery=1073741824"
else
  aws athena create-work-group --name preciojusto --configuration "$CONF_WG" --tags "$ETIQUETAS"
fi

paso "9. Flujo de trabajo mensual: ingesta -> limpieza -> consumo -> crawler -> modelo"
WF=preciojusto-mensual
aws glue get-workflow --name "$WF" >/dev/null 2>&1 || aws glue create-workflow --name "$WF" --tags Proyecto=PrecioJusto \
  --description "Pipeline PrecioJusto completo; Perú Compras publica un CSV por mes" >/dev/null
disparador() {  # nombre json
  # Se recrea para aplicar cambios; el borrado de Glue es asíncrono, así que se espera.
  if aws glue get-trigger --name "$1" >/dev/null 2>&1; then
    aws glue delete-trigger --name "$1" >/dev/null 2>&1 || true
    while aws glue get-trigger --name "$1" >/dev/null 2>&1; do sleep 3; done
  fi
  aws glue create-trigger --cli-input-json "$2" >/dev/null
}
# Día 10 de cada mes, 06:00 de Lima (11:00 UTC): el CSV del mes anterior ya está publicado.
disparador pj-01-mensual "{\"Name\":\"pj-01-mensual\",\"WorkflowName\":\"${WF}\",\"Type\":\"SCHEDULED\",
  \"Schedule\":\"cron(0 11 10 * ? *)\",\"StartOnCreation\":true,\"Actions\":[{\"JobName\":\"preciojusto-ingesta-f1\"}]}"
despues_de_job() {  # nombre job_previo job_siguiente|crawler:nombre
  local accion
  case "$3" in crawler:*) accion="{\"CrawlerName\":\"${3#crawler:}\"}";; *) accion="{\"JobName\":\"$3\"}";; esac
  disparador "$1" "{\"Name\":\"$1\",\"WorkflowName\":\"${WF}\",\"Type\":\"CONDITIONAL\",\"StartOnCreation\":true,
    \"Predicate\":{\"Conditions\":[{\"LogicalOperator\":\"EQUALS\",\"JobName\":\"$2\",\"State\":\"SUCCEEDED\"}]},
    \"Actions\":[${accion}]}"
}
despues_de_job pj-02-limpieza preciojusto-ingesta-f1  preciojusto-limpieza-f1
despues_de_job pj-03-consumo  preciojusto-limpieza-f1 preciojusto-consumo
despues_de_job pj-04-catalogo preciojusto-consumo     crawler:preciojusto-consumo
disparador pj-05-modelo "{\"Name\":\"pj-05-modelo\",\"WorkflowName\":\"${WF}\",\"Type\":\"CONDITIONAL\",\"StartOnCreation\":true,
  \"Predicate\":{\"Conditions\":[{\"LogicalOperator\":\"EQUALS\",\"CrawlerName\":\"preciojusto-consumo\",\"CrawlState\":\"SUCCEEDED\"}]},
  \"Actions\":[{\"JobName\":\"preciojusto-modelo-mllib\"}]}"

paso "Listo"
echo "Bucket: s3://${BUCKET}  ·  Región: ${REGION}  ·  Flujo: ${WF} (día 10 de cada mes)"
echo "Lanzar ahora:  aws glue start-workflow-run --name ${WF}"
