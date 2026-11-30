# PrecioJusto — Pipeline de datos (Sección 3)

Alerta temprana de órdenes de compra atípicas por Acuerdos Marco para la
**Municipalidad Provincial de Trujillo (MPT)**, Subgerencia de Abastecimiento.
Curso Big Data y Analítica de Datos — UPAO, 2026-20. Desarrollo en la Ruta A (Spark local) y
producción en AWS (Ruta B: S3, Glue, Fargate, Step Functions, Athena y CloudFront), con el mismo
código (sección 8).

Este repositorio contiene el pipeline completo: ingesta, limpieza, calidad,
extracción de PDF (con OCR), integración de fuentes, capa de consumo con
seudonimización, medición de optimizaciones y prueba de escalabilidad.
**Todos los datos son reales** (sin datos sintéticos); la única excepción es la
réplica de la prueba de escalabilidad, que vive en una zona separada y se borra.

## 1. Fuentes

| Fuente | Qué es | Formato | Acceso |
|---|---|---|---|
| 1 | Órdenes de compra por Catálogos Electrónicos (PERÚ COMPRAS), bienes, 2022-01 a 2026-09 | CSV mensual (57 archivos) | datosabiertos.gob.pe, dataset `30932ab9-2ee8-44d6-98c3-64628397ebc9` (ODC-BY) |
| 2a | Resoluciones de la MPT vinculadas a abastecimiento | PDF escaneado (OCR) | gob.pe/munitrujillo (buscador `busquedas.json`) |
| 2b | PDF de cada orden de compra de la MPT (detalle por ítem y precio unitario) | PDF con texto | enlaces `ORDEN_ELECTRÓNICA_GENERADA` del CSV |

## 2. Requisitos

* macOS o Linux, 8 GB de RAM como mínimo (probado con 16 GB en Apple Silicon); unos 2 GB libres
  (60 GB si se ejecuta la prueba x100).
* Python 3.12
* Java 17 (Spark 3.5 **no** funciona con Java ≥ 24). macOS: `brew install openjdk@17`
* Tesseract OCR con idioma español (solo para la Fuente 2a):
  `brew install tesseract` y luego
  `curl -L -o "$(brew --prefix)/share/tessdata/spa.traineddata" https://github.com/tesseract-ocr/tessdata_fast/raw/main/spa.traineddata`
  (Linux: `apt install tesseract-ocr tesseract-ocr-spa`)
* Conexión a internet (la ingesta descarga de los portales oficiales)

## 3. Instalación

```bash
git clone https://github.com/afefodev/bigdataproy.git && cd bigdataproy
python3.12 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp config/config.example.yaml config/config.yaml   # rutas, Spark y fuentes
cp .env.example .env                                # JAVA_HOME y la sal secreta
# Generar la sal y pegarla en .env como PRECIOJUSTO_SALT=...
python3 -c "import secrets; print(secrets.token_hex(32))"
.venv/bin/python -m scripts.check_env               # prueba de humo de Spark
```

## 4. Ejecución

```bash
# Pipeline completo (≈ 30-40 min la primera vez; la mayor parte es descargar 1 271 PDF)
.venv/bin/python -m scripts.run_pipeline

# Solo lo necesario para el EDA y el modelo (sección 4): ≈ 4 min
.venv/bin/python -m scripts.run_pipeline --solo fuente1

# Relanzar desde una etapa (todas son idempotentes)
.venv/bin/python -m scripts.run_pipeline --desde integracion

# Mediciones del informe
.venv/bin/python -m scripts.benchmark_optimizacion --repeticiones 7   # 3.6
.venv/bin/python -m scripts.escalabilidad --factores 1 10 100        # 3.7
```

### Sección 4 y línea base (análisis y modelo)

Leen solo la capa de consumo (`datalake/consumo/`) y escriben sus evidencias en
`docs/evidencias/seccion4_*.csv|json` y `docs/evidencias/linea_base_indicadores.csv`.

```bash
.venv/bin/python -m analisis.eda              # 4.1: recalcula cada cifra del texto (seccion4_cifras_informe.csv)
.venv/bin/python -m analisis.modelo_base      # 4.2: puntaje z robusto por familia, evaluación y alertas MPT
.venv/bin/python -m analisis.linea_base       # 1.4: indicadores de la situación actual de la MPT
.venv/bin/python -m analisis.precio_nacional  # 4.3: muestra nacional de PDF (≈ 10 min, descarga 500 PDF)
.venv/bin/python -m analisis.revision_modelo  # 4.3: precio vs. cantidad, reglas simples, sobrecostos inyectados
.venv/bin/python -m analisis.figuras_revision # figura 4.8
```

Orden de las etapas (`scripts/run_pipeline.py`):

| # | Etapa | Módulo | Salida |
|---|---|---|---|
| 1 | ingesta_f1 | `src/ingesta/fuente1_ordenes.py` | `raw/ordenes_compra/anio=/mes=/` + `_manifiesto.csv` |
| 2 | limpieza_f1 | `src/limpieza/fuente1_limpieza.py` | `processed/ordenes_compra/v1/`, `cuarentena/ordenes_compra/` |
| 3 | ingesta_f2_resoluciones | `src/ingesta/fuente2_resoluciones.py` | `raw/resoluciones_mpt/` |
| 4 | ingesta_f2_ordenes_pdf | `src/ingesta/fuente2_ordenes_pdf.py` | `raw/ordenes_pdf/` |
| 5 | extraccion_ordenes_pdf | `src/pdf/extraer_ordenes.py` | `processed/items_orden_mpt/`, `processed/ordenes_pdf_cabecera/` |
| 6 | extraccion_resoluciones | `src/pdf/extraer_resoluciones.py` | `processed/resoluciones_mpt/` |
| 6b | verificacion_digitalizadas | `src/pdf/verificar_digitalizadas.py` | `docs/evidencias/verificacion_digitalizadas.csv` |
| 7 | integracion | `src/integracion/integrar_fuentes.py` | `processed/ordenes_mpt_integradas/` |
| 8 | consumo | `src/consumo/construir_consumo.py` | `consumo/*` (sin datos personales) |

Cada ejecución deja su log en `logs/pipeline_<fecha>.log`. La evidencia de la
corrida completa está en `docs/evidencias/corrida_completa.log`.

## 5. Estructura

```
config/
  config.example.yaml           rutas (base_path local | hdfs:// | s3a://), Spark, fuentes
  config.aws.yaml               la misma configuración para AWS Glue (base_path en S3)
  reglas_calidad_ordenes.yaml   reglas de calidad declarativas (3.4)
  integracion.yaml              ventana de días y familias para la integración
  schemas/ordenes_compra.v1.json  contrato de esquema versionado de la zona procesada
src/
  ingesta/  limpieza/  calidad/  pdf/  integracion/  seguridad/  consumo/  common/
aws/
  desplegar.sh  glue_job.py  contenedor.py  orquestacion.asl.json  Dockerfile.pipeline  buildspec.yml
  validar_produccion.py                               despliegue y evidencias en AWS (sección 8)
tablero/
  generar.py  plantilla.html                          tablero web (capa de visualización)
scripts/
  run_pipeline.py  benchmark_optimizacion.py  escalabilidad.py  check_env.py
analisis/
  eda.py  modelo_base.py  linea_base.py  precio_nacional.py  revision_modelo.py  figuras_revision.py
docs/
  columnas_para_hugo.md   diccionario de las tablas para la sección 4
  inspeccion_fuente1.md   hallazgos de la inspección de los datos reales
  seccion3_borrador.md    borrador de las subsecciones 3.1 a 3.8
  evidencias/             métricas reales (CSV/JSON/log) citadas en el informe
datalake/                 (no versionado) raw / cuarentena / processed / consumo / escalabilidad
```

## 6. Cambiar de almacenamiento o de clúster

* **HDFS:** en `config/config.yaml`, `base_path: "hdfs://namenode:9000/datalake"`. Los jobs de
  Spark escriben con la API FileSystem de Hadoop, así que no cambian. La ingesta (Python) escribe
  en disco local; en HDFS se agrega un `hdfs dfs -put` de la zona cruda (no probado en este equipo).
* **YARN:** `spark.master: "yarn"`.

## 7. Datos personales

Los proveedores persona natural (RUC 10/15/17) se seudonimizan con HMAC-SHA256 en la
capa de consumo; la clave está en `.env` (nunca en el repositorio). Los PDF de órdenes
contienen nombres, DNI, correos y teléfonos: permanecen solo en la zona cruda y no se
extraen. No subir `datalake/` ni `.env` a ningún repositorio.

### Verificación

```bash
.venv/bin/python -m tests.prueba_reglas_calidad   # 18 registros defectuosos: cada regla debe atraparlo (3.9)
.venv/bin/python -m scripts.figura_arquitectura    # Figura 2.1
```

Para comparar una reproducción desde un clon limpio con las evidencias versionadas:
`.venv/bin/python -m tests.comparar_reproduccion`.

## 8. Producción en AWS (Ruta B)

Todo el pipeline corre en la nube, sin pasos locales. El mismo código del repositorio se ejecuta en:

* **AWS Glue 5.0 (Spark 3.5)**: ingesta y limpieza de la Fuente 1, capa de consumo y modelo Spark MLlib.
  Solo cambian `base_path` (`s3://...`) y `spark.master` (vacío) en `config/config.aws.yaml`;
  `aws/glue_job.py` es su punto de entrada.
* **ECS Fargate** (imagen con Python 3.12, Java 17 y Tesseract, construida en CodeBuild): la Fuente 2
  (PDF, OCR e integración), la muestra nacional de precios, la analítica de la sección 4 y el tablero web.
  `aws/contenedor.py` baja de S3 las zonas que la etapa lee, corre los módulos y sube lo que escribieron.
* **Step Functions** encadena las etapas y **EventBridge Scheduler** la lanza el día 10 de cada mes.
* **Tablero web**: `tablero/generar.py` lo regenera desde la zona de consumo en cada corrida y se publica
  en S3 detrás de **CloudFront** (HTTPS); el bucket sigue privado.

```bash
# Requisitos: AWS CLI v2 con un perfil configurado (aquí "bigdata") y .env con PRECIOJUSTO_SALT
AWS_PROFILE=bigdata ./aws/desplegar.sh                 # crea o actualiza todo (idempotente) e imprime el link del tablero
AWS_PROFILE=bigdata aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:us-east-1:<cuenta>:stateMachine:preciojusto-pipeline   # corrida completa
AWS_PROFILE=bigdata .venv/bin/python -m aws.validar_produccion   # evidencias docs/evidencias/aws_*
```

| Recurso | Nombre | Para qué |
|---|---|---|
| S3 | `preciojusto-datalake-<cuenta>` | Zonas raw, cuarentena, processed y consumo, y el tablero (`web/`); privado, cifrado SSE-S3 |
| Secrets Manager | `preciojusto/sal-seudonimizacion` | Sal HMAC de la seudonimización (sale de `.env`, nunca se imprime) |
| Glue (4 jobs) | `preciojusto-ingesta-f1`, `-limpieza-f1`, `-consumo`, `-modelo-mllib` | Etapas Spark y modelo MLlib |
| ECR + CodeBuild | `preciojusto-pipeline`, proyecto `preciojusto-imagen` | Imagen del contenedor, construida en la nube |
| ECS Fargate | clúster `preciojusto`, tarea `preciojusto-pipeline` | Fuente 2 (PDF y OCR), analítica y tablero |
| Step Functions | `preciojusto-pipeline` | Orquestación; cada etapa arranca si la anterior terminó bien |
| EventBridge Scheduler | `preciojusto-mensual` | Día 10 de cada mes, 06:00 de Lima |
| Glue Data Catalog + Athena | base `preciojusto`, crawler `preciojusto-consumo`, grupo `preciojusto` | SQL sobre consumo; tope de 1 GB por consulta |
| CloudFront | comentario `PrecioJusto tablero` | Tablero web por HTTPS |
| IAM | `PreciojustoGlueRole`, `PreciojustoEcsTareaRole`, … | Cada rol solo accede a su bucket (y el de Glue, a su secreto) |

Los PDF (con nombres, DNI y teléfonos) viven solo en la zona cruda, privada y cifrada; ninguna tabla de
consumo ni el tablero contienen datos personales.

Para pausar la ejecución mensual: `aws scheduler update-schedule --name preciojusto-mensual --state DISABLED ...`
(o desde la consola de EventBridge Scheduler).
