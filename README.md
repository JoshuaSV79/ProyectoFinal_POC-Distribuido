# PoC Procesamiento Distribuido 2026

## Estructura del proyecto
```
poc-distribuido/
├── jars/                          ← JARs S3A (montados vía volumen en spark-master y workers)
│   ├── hadoop-aws-3.3.4.jar
│   └── aws-java-sdk-bundle-1.12.262.jar       ⚠️ NO incluidos en el repo, ver abajo
├── maquina1/
│   └── docker-compose.yml      ← Levantar en IP 192.168.1.51 (kafka1, spark-master, minio, producer)
├── maquina2/
│   └── docker-compose.yml      ← Levantar en IP 192.168.1.52 (kafka2, spark-worker, consumer)
├── maquina3/
│   └── docker-compose.yml      ← Levantar en IP 192.168.1.53 (kafka3, spark-worker-2)
├── maquina4/
│   └── docker-compose.yml      ← Levantar en IP 192.168.1.54 (kafka4, spark-worker-3)
├── scripts/
│   ├── producer.js             ← Genera 100k registros por tópico → Kafka + MinIO
│   ├── consumer.js             ← Consume Kafka → vuelca a MinIO
│   ├── package.json
│   ├── Dockerfile.producer
│   └── Dockerfile.consumer
├── spark-jobs/
│   └── spark_job.py            ← PySpark: lee MinIO, agrega, guarda resultados
└── GUIA_DESPLIEGUE.md          ← Instrucciones paso a paso
```

## Descargar los JARs S3A (requerido antes de levantar)

`aws-java-sdk-bundle-1.12.262.jar` (~280 MB) y `hadoop-aws-3.3.4.jar` (~1 MB)
**no están en el repositorio** porque GitHub no permite subir archivos
binarios de ese tamaño. Cada laptop debe descargarlos en `poc-distribuido/jars/`:

```powershell
cd poc-distribuido
mkdir jars -ErrorAction SilentlyContinue
cd jars

curl -L -o hadoop-aws-3.3.4.jar `
  "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"

curl -L -o aws-java-sdk-bundle-1.12.262.jar `
  "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"
```

Alternativa: copiar la carpeta `jars/` de una laptop a las demás por red local o USB.
Detalles y verificación: ver GUIA_DESPLIEGUE.md, sección "Descargar los JARs S3A".

## Orden de arranque
1. `cd maquina1 && docker compose up -d` (siempre primero)
2. `cd maquina2 && docker compose up -d`
3. `cd maquina3 && docker compose up -d`
4. `cd maquina4 && docker compose up -d`
5. Verificar clúster Kafka (4 brokers) y clúster Spark (3 workers): ver GUIA_DESPLIEGUE.md pasos 5-6
6. Ejecutar productor: `docker compose run --rm producer` (desde maquina1)
7. Ejecutar job Spark: ver GUIA_DESPLIEGUE.md paso 8

Para troubleshooting (errores de Kafka, JSON corrupto en MinIO, workers no
registrados, etc.), ver la sección final de GUIA_DESPLIEGUE.md.