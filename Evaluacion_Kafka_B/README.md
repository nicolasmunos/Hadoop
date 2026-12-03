# Evaluación Final Práctica — Apache Kafka y Spark Structured Streaming (Forma B)

- **Estudiante: Nicolas Muñoz Andres Cornejo
- **Usuario GitHub:** nicolasmunos
- **Asignatura:** Big Data 
- **Fuente de datos:** Citybikes Bicing Barcelona (`https://api.citybik.es/gbfs/2/bicing/station_status.json`)
- Tópico Kafka:`bicing_abastecimiento_nicolasmunos` (3 particiones, factor de replicación 1)
- **Dashboard público (Looker Studio):** https://datastudio.google.com/reporting/c56a4a3b-624a-45c1-8798-aeda7895bd70/page/TsvEG

## Estructura del proyecto

- productor_citybikes.py: consulta periódicamente la API de Citybikes y publica cada estación en JSON con `station_id` como clave.
- procesamiento_spark.py: consume el tópico mediante Spark Structured Streaming (`readStream`) con esquema explícito y checkpoint propio, selecciona la última observación por `station_id` según `last_reported`, calcula los indicadores y genera `resultados/indicadores.json`.
- resultados/indicadores.json: resultado JSON generado mediante Spark para el corte analítico (`2026-12-03T18:54:32.165909Z`).
- evidencias/kafka.png: captura de Kafka con tópico de 3 particiones y replicación 1, publicación y offsets.
- evidencias/spark.png: captura de ejecución en Spark (streaming y cálculo/exportación de indicadores).

## Ejecución

1. **Kafka:** crear el tópico `bicing_abastecimiento_nicolasmunos` con 3 particiones y replicación 1, y ejecutar `productor_citybikes.py`.
2. **Spark:** ejecutar `procesamiento_spark.py streaming` y `procesamiento_spark.py batch_json` mediante `spark-submit`, copiando el resultado a `resultados/indicadores.json`.
3. **Google Sheets y Looker Studio:** cargar los valores de `resultados/indicadores.json` en Google Sheets y publicar el dashboard público (corte analítico manual, no tiempo real).
