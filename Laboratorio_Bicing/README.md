# Laboratorio Bicing — Kafka + Spark Structured Streaming (Near Real-Time)

**Autor:** Pablo Gatica (GitHub: [@Blopa-imtho](https://github.com/Blopa-imtho))
**Fecha de ejecución:** 03-12-2026 (UTC)

**Dashboard público (Looker Studio / Data Studio):** https://datastudio.google.com/reporting/252cc49c-7c4a-4379-adcb-f452ec4446c8

## Qué hace

Detecta la **saturación** de las estaciones Bicing de Barcelona: cuántas estaciones no tienen espacios libres (`num_docks_available = 0`) y qué porcentaje representan.

```
API Citybikes ──► productor_citybikes.py ──► Kafka: bicing_saturacion_blopa-imtho (3 particiones, RF 1)
                                                  │
                                                  ▼
                       procesamiento_spark.py (readStream + deduplicación con estado + foreachBatch)
                                                  │
                                                  ▼
                 resultados/indicadores.json ──► Google Sheets ──► Looker Studio
```

## Archivos

| Archivo | Contenido |
|---|---|
| `productor_citybikes.py` | Consulta la API cada `INTERVALO` segundos y publica cada estación como JSON con clave `station_id`. Imprime la partición y el offset de cada mensaje. |
| `procesamiento_spark.py` | Spark Structured Streaming: lee el tópico con `readStream`, usa un esquema explícito y deduplica por estación. Calcula los indicadores en cada micro-lote y escribe el JSON. |
| `resultados/indicadores.json` | Archivo original generado por Spark (`part-00000-*.json` del último micro-lote). |
| `resultados/*_sheets.csv` | Los mismos valores del JSON en CSV, para importarlos en Google Sheets. |
| `evidencias/kafka.png` | Productor con particiones y offsets, `--describe` (3 particiones, RF 1), offsets y consumidor. |
| `evidencias/spark.png` | Comando de Spark, micro-lotes del streaming con sus indicadores y el JSON del corte publicado. |

## Cómo ejecutar

Infraestructura: repositorio `juliopez/Hadoop` (`docker compose up -d`), con los contenedores `kafka` y `spark-master` en ejecución.

```bash
# 1) Crear el tópico
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create \
  --topic bicing_saturacion_blopa-imtho --partitions 3 --replication-factor 1
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic bicing_saturacion_blopa-imtho

# 2) Streaming de Spark (se detiene solo tras 90 s sin eventos nuevos)
docker cp procesamiento_spark.py spark-master:/tmp/bicing/
docker exec -e PYSPARK_PYTHON=python3 -e PYSPARK_DRIVER_PYTHON=python3 -e TIEMPO_INACTIVO=90 spark-master \
  /spark/bin/spark-submit --master local[2] \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/bicing/procesamiento_spark.py

# 3) Productor (en otra terminal de la EC2; entorno virtual con requests y kafka-python)
python3 -m venv .venv && . .venv/bin/activate && pip install requests kafka-python
export KAFKA_ADV_NAME=$(sudo docker exec kafka hostname)   # el broker anuncia el hostname de su contenedor
export KAFKA_IP=$(sudo docker inspect kafka --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
RONDAS=3 INTERVALO=60 KAFKA_BOOTSTRAP_HOST=$KAFKA_IP:9092 python productor_citybikes.py

# 4) Recuperar el JSON generado por Spark
docker cp spark-master:/tmp/bicing_saturacion_blopa-imtho/indicadores_json ./
cp indicadores_json/part-00000-*.json resultados/indicadores.json
```

## Dashboard (Looker Studio / Data Studio)

- **URL pública:** https://datastudio.google.com/reporting/252cc49c-7c4a-4379-adcb-f452ec4446c8 (acceso "cualquier usuario con el enlace", sin iniciar sesión).
- **Fuente:** Google Sheets `Bicing_Saturacion_blopa-imtho`, cargada con los valores de `resultados/indicadores.json`.
- **Contenido:**
  - tarjeta con las estaciones sin espacios libres (**21**);
  - tarjeta con el porcentaje de estaciones sin espacios libres (**3,84 %**);
  - gráfico de barras que compara estaciones con espacios libres (526) y sin espacios libres (21);
  - título con la fecha del corte (2026-12-03 22:20:20 UTC).
- Los indicadores **no** se calculan en Sheets ni en Looker: el tablero solo muestra los valores de Spark (agregación `Máx.` sobre la misma fila).

## Decisiones de diseño

- **Deduplicación:** agregación con estado `groupBy(station_id).agg(max(struct(last_reported, kafka_ts, partition, offset, …)))`. Para cada estación queda solo la observación con el `last_reported` más reciente. Si hay empate en la marca temporal, gana el último mensaje publicado en Kafka (timestamp, partición y offset), así que el resultado es siempre el mismo.
- **Indicadores** (calculados en Spark, en `foreachBatch` sobre la tabla de observaciones vigentes):
  `porcentaje = estaciones_sin_espacios_libres / total_estaciones × 100`, redondeado a 2 decimales.
  Si `total_estaciones = 0`, el porcentaje queda en `null` y `estado = "sin_estaciones_analizadas"`; no se informa un número.
- **Checkpoint propio:** `/tmp/checkpoint_bicing_saturacion_blopa-imtho`.

## Corte analítico publicado

Corresponde al micro-lote 3: 3 consultas a la API, 1.641 observaciones y 547 estaciones únicas.

| Campo | Valor |
|---|---|
| fecha_calculo | 2026-12-03T22:20:20Z |
| corte_ultimo_reporte | 2026-12-03T22:19:23Z |
| total_estaciones | 547 |
| estaciones_sin_espacios_libres | 21 |
| estaciones_con_espacios_libres | 526 |
| porcentaje_estaciones_sin_espacios_libres | 3.84 % |

La fuente de estos valores es `resultados/indicadores.json`; esta tabla solo los resume.
