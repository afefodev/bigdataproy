#!/usr/bin/env bash
# Despliegue de PrecioJusto en AWS (Ruta B, producción). Idempotente: se puede
# relanzar; crea lo que falta y actualiza el código y los jobs.
#
#   AWS_PROFILE=bigdata ./aws/desplegar.sh
#
# Crea: bucket S3 del data lake (privado, cifrado), secreto con la sal de
# seudonimización, roles IAM, 4 jobs de Glue (Spark 3.5), base de datos y crawler
# del Glue Data Catalog, grupo de Athena con tope de escaneo, imagen del
# contenedor (construida en CodeBuild) para ECS Fargate (PDF, OCR, analítica y
# tablero), orquestación con Step Functions programada con EventBridge Scheduler
# y el tablero web en S3 detrás de CloudFront.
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

paso "5. Datos: carga inicial del data lake (lo ya descargado; luego el pipeline lo mantiene)"
# Los PDF tienen nombres, DNI y teléfonos: quedan en la zona cruda privada y cifrada;
# solo el rol del pipeline los lee y ninguno llega a la zona de consumo.
for z in raw/ordenes_compra raw/ordenes_pdf raw/ordenes_pdf_muestra_nacional raw/resoluciones_mpt; do
  [ -d "datalake/$z" ] && aws s3 sync "datalake/$z" "s3://${BUCKET}/datalake/$z" --only-show-errors
done
for t in items_orden_mpt ordenes_pdf_cabecera resoluciones_mpt resoluciones_mpt_paginas resoluciones_mpt_resumen \
         ordenes_mpt_integradas; do
  [ -d "datalake/processed/$t" ] && aws s3 sync "datalake/processed/$t" "s3://${BUCKET}/datalake/processed/$t" \
    --only-show-errors --exclude "*.crc"
done
[ -d datalake/consumo/items_muestra_nacional ] && aws s3 sync datalake/consumo/items_muestra_nacional \
  "s3://${BUCKET}/datalake/consumo/items_muestra_nacional" --only-show-errors --exclude "*.crc"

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

paso "9. Se retira el flujo de Glue anterior (lo reemplaza Step Functions)"
for t in pj-01-mensual pj-02-limpieza pj-03-consumo pj-04-catalogo pj-05-modelo; do
  aws glue delete-trigger --name "$t" >/dev/null 2>&1 || true
done
aws glue delete-workflow --name preciojusto-mensual >/dev/null 2>&1 || true

confianza() { echo "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"Service\":\"$1\"},\"Action\":\"sts:AssumeRole\"}]}"; }
rol() {  # nombre servicio [politica-administrada]
  aws iam get-role --role-name "$1" >/dev/null 2>&1 || \
    aws iam create-role --role-name "$1" --tags "$ETIQUETAS" --assume-role-policy-document "$(confianza "$2")" >/dev/null
  [ -n "${3:-}" ] && aws iam attach-role-policy --role-name "$1" --policy-arn "$3"
  aws iam get-role --role-name "$1" --query Role.Arn --output text
}

paso "10. Imagen del contenedor: ECR y CodeBuild (se construye en la nube)"
aws ecr describe-repositories --repository-names preciojusto-pipeline >/dev/null 2>&1 || \
  aws ecr create-repository --repository-name preciojusto-pipeline --tags "$ETIQUETAS" \
    --image-scanning-configuration scanOnPush=true >/dev/null
aws ecr put-lifecycle-policy --repository-name preciojusto-pipeline --lifecycle-policy-text \
  '{"rules":[{"rulePriority":1,"description":"conservar 3 imagenes","selection":{"tagStatus":"any","countType":"imageCountMoreThan","countNumber":3},"action":{"type":"expire"}}]}' >/dev/null
CB_ROL=$(rol PreciojustoCodeBuildRole codebuild.amazonaws.com)
aws iam put-role-policy --role-name PreciojustoCodeBuildRole --policy-name preciojusto-build --policy-document "{
  \"Version\":\"2012-10-17\",\"Statement\":[
   {\"Effect\":\"Allow\",\"Action\":[\"logs:CreateLogGroup\",\"logs:CreateLogStream\",\"logs:PutLogEvents\"],\"Resource\":\"*\"},
   {\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\",\"s3:GetObjectVersion\"],\"Resource\":\"arn:aws:s3:::${BUCKET}/codigo/*\"},
   {\"Effect\":\"Allow\",\"Action\":\"ecr:GetAuthorizationToken\",\"Resource\":\"*\"},
   {\"Effect\":\"Allow\",\"Action\":[\"ecr:BatchCheckLayerAvailability\",\"ecr:InitiateLayerUpload\",\"ecr:UploadLayerPart\",
     \"ecr:CompleteLayerUpload\",\"ecr:PutImage\",\"ecr:BatchGetImage\",\"ecr:GetDownloadUrlForLayer\"],
    \"Resource\":\"arn:aws:ecr:${REGION}:${CUENTA}:repository/preciojusto-pipeline\"}]}"
FUENTE_TMP=$(mktemp -d)/fuente.zip
zip -qr "$FUENTE_TMP" requirements.txt src analisis scripts config aws tablero docs/evidencias \
  -x '*__pycache__*' 'config/config.yaml' 'docs/evidencias/aws/*'
aws s3 cp "$FUENTE_TMP" "s3://${BUCKET}/codigo/fuente.zip" --only-show-errors
sleep 8   # el rol recién creado tarda unos segundos en propagarse
CB_DEF="{\"name\":\"preciojusto-imagen\",\"serviceRole\":\"${CB_ROL}\",
  \"source\":{\"type\":\"S3\",\"location\":\"${BUCKET}/codigo/fuente.zip\",\"buildspec\":\"aws/buildspec.yml\"},
  \"artifacts\":{\"type\":\"NO_ARTIFACTS\"},
  \"environment\":{\"type\":\"LINUX_CONTAINER\",\"image\":\"aws/codebuild/standard:7.0\",\"computeType\":\"BUILD_GENERAL1_MEDIUM\",
    \"privilegedMode\":true,\"environmentVariables\":[{\"name\":\"AWS_ACCOUNT_ID\",\"value\":\"${CUENTA}\"}]},
  \"timeoutInMinutes\":30,\"tags\":[{\"key\":\"Proyecto\",\"value\":\"PrecioJusto\"}]}"
if aws codebuild batch-get-projects --names preciojusto-imagen --query 'projects[0].name' --output text | grep -q preciojusto; then
  aws codebuild update-project --cli-input-json "$CB_DEF" >/dev/null
else
  aws codebuild create-project --cli-input-json "$CB_DEF" >/dev/null
fi
if [ "${SALTAR_IMAGEN:-0}" != 1 ]; then   # SALTAR_IMAGEN=1 reutiliza la imagen ya publicada
  BID=$(aws codebuild start-build --project-name preciojusto-imagen --query build.id --output text)
  echo "   construyendo imagen ($BID)..."
  while :; do
    EST=$(aws codebuild batch-get-builds --ids "$BID" --query 'builds[0].buildStatus' --output text)
    [ "$EST" != "IN_PROGRESS" ] && break; sleep 15
  done
  echo "   imagen: $EST"; [ "$EST" = "SUCCEEDED" ] || exit 1
fi
IMAGEN="${CUENTA}.dkr.ecr.${REGION}.amazonaws.com/preciojusto-pipeline:latest"

paso "11. ECS Fargate: clúster, roles y definición de tarea"
aws ecs create-cluster --cluster-name preciojusto --tags key=Proyecto,value=PrecioJusto >/dev/null
aws logs create-log-group --log-group-name /ecs/preciojusto >/dev/null 2>&1 || true
aws logs put-retention-policy --log-group-name /ecs/preciojusto --retention-in-days 90
EJEC_ROL=$(rol PreciojustoEcsEjecucionRole ecs-tasks.amazonaws.com arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy)
TAREA_ROL=$(rol PreciojustoEcsTareaRole ecs-tasks.amazonaws.com)
aws iam put-role-policy --role-name PreciojustoEcsTareaRole --policy-name preciojusto-datos --policy-document "{
  \"Version\":\"2012-10-17\",\"Statement\":[
   {\"Effect\":\"Allow\",\"Action\":[\"s3:ListBucket\",\"s3:GetBucketLocation\"],\"Resource\":\"arn:aws:s3:::${BUCKET}\"},
   {\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\",\"s3:PutObject\",\"s3:DeleteObject\"],\"Resource\":\"arn:aws:s3:::${BUCKET}/*\"}]}"
sleep 8
aws ecs register-task-definition --family preciojusto-pipeline --requires-compatibilities FARGATE \
  --network-mode awsvpc --cpu 2048 --memory 12288 --runtime-platform cpuArchitecture=X86_64,operatingSystemFamily=LINUX \
  --ephemeral-storage sizeInGiB=40 --execution-role-arn "$EJEC_ROL" --task-role-arn "$TAREA_ROL" \
  --tags key=Proyecto,value=PrecioJusto --container-definitions "[{\"name\":\"pipeline\",\"image\":\"${IMAGEN}\",
    \"essential\":true,\"environment\":[{\"name\":\"BUCKET\",\"value\":\"${BUCKET}\"},{\"name\":\"AWS_DEFAULT_REGION\",\"value\":\"${REGION}\"}],
    \"logConfiguration\":{\"logDriver\":\"awslogs\",\"options\":{\"awslogs-group\":\"/ecs/preciojusto\",
      \"awslogs-region\":\"${REGION}\",\"awslogs-stream-prefix\":\"pipeline\"}}}]" >/dev/null

paso "12. Step Functions: orquestación completa"
VPC=$(aws ec2 describe-vpcs --filters Name=isDefault,Values=true --query 'Vpcs[0].VpcId' --output text)
SUBNETS=$(aws ec2 describe-subnets --filters Name=vpc-id,Values="$VPC" Name=default-for-az,Values=true \
  --query 'Subnets[?AvailabilityZone!=`us-east-1e`].SubnetId' --output json | tr -d ' \n')
SFN_ROL=$(rol PreciojustoStepFunctionsRole states.amazonaws.com)
aws iam put-role-policy --role-name PreciojustoStepFunctionsRole --policy-name preciojusto-orquestacion --policy-document "{
  \"Version\":\"2012-10-17\",\"Statement\":[
   {\"Effect\":\"Allow\",\"Action\":[\"glue:StartJobRun\",\"glue:GetJobRun\",\"glue:GetJobRuns\",\"glue:BatchStopJobRun\",
     \"glue:StartCrawler\",\"glue:GetCrawler\"],\"Resource\":\"*\"},
   {\"Effect\":\"Allow\",\"Action\":[\"ecs:RunTask\",\"ecs:StopTask\",\"ecs:DescribeTasks\"],\"Resource\":\"*\"},
   {\"Effect\":\"Allow\",\"Action\":\"iam:PassRole\",\"Resource\":[\"${EJEC_ROL}\",\"${TAREA_ROL}\"]},
   {\"Effect\":\"Allow\",\"Action\":[\"events:PutTargets\",\"events:PutRule\",\"events:DescribeRule\"],
    \"Resource\":\"arn:aws:events:${REGION}:${CUENTA}:rule/StepFunctionsGetEventsForECSTaskRule\"}]}"
DEF=$(sed -e "s|__CLUSTER__|preciojusto|g" -e "s|__SUBNETS__|${SUBNETS}|g" aws/orquestacion.asl.json)
sleep 8
SM_ARN="arn:aws:states:${REGION}:${CUENTA}:stateMachine:preciojusto-pipeline"
if aws stepfunctions describe-state-machine --state-machine-arn "$SM_ARN" >/dev/null 2>&1; then
  aws stepfunctions update-state-machine --state-machine-arn "$SM_ARN" --definition "$DEF" --role-arn "$SFN_ROL" >/dev/null
else
  aws stepfunctions create-state-machine --name preciojusto-pipeline --definition "$DEF" --role-arn "$SFN_ROL" \
    --tags key=Proyecto,value=PrecioJusto >/dev/null
fi

paso "13. EventBridge Scheduler: día 10 de cada mes, 06:00 de Lima"
SCH_ROL=$(rol PreciojustoSchedulerRole scheduler.amazonaws.com)
aws iam put-role-policy --role-name PreciojustoSchedulerRole --policy-name preciojusto-arranque --policy-document \
  "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"states:StartExecution\",\"Resource\":\"${SM_ARN}\"}]}"
sleep 8
PROG=(--schedule-expression "cron(0 6 10 * ? *)" --schedule-expression-timezone America/Lima --flexible-time-window Mode=OFF)
OBJ="{\"Arn\":\"${SM_ARN}\",\"RoleArn\":\"${SCH_ROL}\",\"Input\":\"{}\"}"
if aws scheduler get-schedule --name preciojusto-mensual >/dev/null 2>&1; then
  aws scheduler update-schedule --name preciojusto-mensual "${PROG[@]}" --target "$OBJ" >/dev/null
else
  aws scheduler create-schedule --name preciojusto-mensual "${PROG[@]}" --target "$OBJ" >/dev/null
fi

paso "14. Tablero web: CloudFront delante de s3://${BUCKET}/web/ (el bucket sigue privado)"
OAC=$(aws cloudfront list-origin-access-controls --query "OriginAccessControlList.Items[?Name=='preciojusto-oac'].Id" --output text)
if [ -z "$OAC" ] || [ "$OAC" = "None" ]; then
  OAC=$(aws cloudfront create-origin-access-control --origin-access-control-config \
    "Name=preciojusto-oac,SigningProtocol=sigv4,SigningBehavior=always,OriginAccessControlOriginType=s3" \
    --query OriginAccessControl.Id --output text)
fi
DIST=$(aws cloudfront list-distributions --query "DistributionList.Items[?Comment=='PrecioJusto tablero'].Id | [0]" --output text)
if [ -z "$DIST" ] || [ "$DIST" = "None" ]; then
  DIST=$(aws cloudfront create-distribution-with-tags --distribution-config-with-tags "{
   \"DistributionConfig\":{\"CallerReference\":\"preciojusto-$(date +%s)\",\"Comment\":\"PrecioJusto tablero\",\"Enabled\":true,
    \"DefaultRootObject\":\"index.html\",\"PriceClass\":\"PriceClass_100\",\"HttpVersion\":\"http2and3\",
    \"Origins\":{\"Quantity\":1,\"Items\":[{\"Id\":\"s3-web\",\"DomainName\":\"${BUCKET}.s3.${REGION}.amazonaws.com\",
      \"OriginPath\":\"/web\",\"S3OriginConfig\":{\"OriginAccessIdentity\":\"\"},\"OriginAccessControlId\":\"${OAC}\"}]},
    \"DefaultCacheBehavior\":{\"TargetOriginId\":\"s3-web\",\"ViewerProtocolPolicy\":\"redirect-to-https\",\"Compress\":true,
      \"CachePolicyId\":\"658327ea-f89d-4fab-a63d-7e88639e58f6\",\"AllowedMethods\":{\"Quantity\":2,\"Items\":[\"GET\",\"HEAD\"]}}},
   \"Tags\":{\"Items\":[{\"Key\":\"Proyecto\",\"Value\":\"PrecioJusto\"}]}}" --query Distribution.Id --output text)
fi
aws s3api put-bucket-policy --bucket "$BUCKET" --policy "{\"Version\":\"2012-10-17\",\"Statement\":[{
  \"Sid\":\"TableroPorCloudFront\",\"Effect\":\"Allow\",\"Principal\":{\"Service\":\"cloudfront.amazonaws.com\"},
  \"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::${BUCKET}/web/*\",
  \"Condition\":{\"StringEquals\":{\"AWS:SourceArn\":\"arn:aws:cloudfront::${CUENTA}:distribution/${DIST}\"}}}]}"
DOMINIO=$(aws cloudfront get-distribution --id "$DIST" --query Distribution.DomainName --output text)

paso "Listo"
echo "Bucket:        s3://${BUCKET}  ·  Región: ${REGION}"
echo "Orquestación:  ${SM_ARN} (día 10 de cada mes)"
echo "Tablero:       https://${DOMINIO}"
echo "Lanzar ahora:  aws stepfunctions start-execution --state-machine-arn ${SM_ARN}"
