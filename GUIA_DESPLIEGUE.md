# 🚀 Guía de Despliegue — PoC Procesamiento Distribuido 2026
## Clúster de 4 Laptops — Kafka + Spark en cada nodo

---

## Arquitectura

```
┌─────────────────────────────────────────────────────────────────┐
│                    CLÚSTER KAFKA KRaft (4 brokers)              │
│   kafka1(.51) ◄──► kafka2(.52) ◄──► kafka3(.53) ◄──► kafka4(.54)│
└─────────────────────────────────────────────────────────────────┘

  Máquina 1 (.51)        Máquina 2 (.52)       Máquina 3 (.53)       Máquina 4 (.54)
┌──────────────┐      ┌──────────────┐      ┌──────────────┐      ┌──────────────┐
│ kafka1       │      │ kafka2       │      │ kafka3       │      │ kafka4       │
│ spark-master │      │ spark-worker │      │ spark-worker-2│     │ spark-worker-3│
│ minio        │      │ consumer     │      │              │      │              │
│ producer     │      │              │      │              │      │              │
└──────────────┘      └──────────────┘      └──────────────┘      └──────────────┘
        │─────────────────────┴──────────────────────┴──────────────────┘
                          Spark: 1 Master + 3 Workers
```

| Laptop | IP | Servicios |
|--------|----|-----------|
| 1 (tuya) | 192.168.1.51 | kafka1, spark-master, minio, producer |
| 2 | 192.168.1.52 | kafka2, spark-worker, consumer |
| 3 | 192.168.1.53 | kafka3, spark-worker-2 |
| 4 | 192.168.1.54 | kafka4, spark-worker-3 |

### Imágenes Docker (verificadas junio 2026)

| Servicio | Imagen |
|----------|--------|
| Kafka | `apache/kafka:latest` |
| Spark | `apache/spark-py:latest` |
| MinIO | `minio/minio:latest` |

### Estructura de carpetas

```
poc-distribuido/
├── jars/                          ← JARs S3A (montados vía volumen en todos los workers)
│   ├── hadoop-aws-3.3.4.jar
│   └── aws-java-sdk-bundle-1.12.262.jar
├── spark-jobs/
│   └── spark_job.py               ← Montado vía volumen en spark-master
├── maquina1/docker-compose.yml
├── maquina2/docker-compose.yml
├── maquina3/docker-compose.yml
├── maquina4/docker-compose.yml
└── scripts/
    ├── producer.js
    └── consumer.js
```

> Los JARs y el script PySpark se montan automáticamente vía volúmenes.
> No se necesita `docker cp` en ningún momento.

> ⚠️ **Los archivos `.jar` no están incluidos en el repositorio de GitHub**
> (GitHub bloquea archivos binarios grandes en repos públicos sin Git LFS).
> Cada laptop debe descargarlos manualmente y colocarlos en `poc-distribuido/jars/`.
> Ver instrucciones en la sección **"Descargar los JARs S3A"** más abajo.

---

## Descargar los JARs S3A

Los archivos `hadoop-aws-3.3.4.jar` y `aws-java-sdk-bundle-1.12.262.jar` son
necesarios para que Spark pueda leer/escribir en MinIO (S3A), pero **no se
incluyen en el repositorio** porque GitHub rechaza archivos binarios de ese
tamaño (especialmente `aws-java-sdk-bundle`, que pesa más de 100 MB).

**Cada laptop (1, 2, 3 y 4)** debe tener estos dos archivos dentro de
`poc-distribuido/jars/` antes de levantar los contenedores, ya que se montan
vía volumen en `spark-master` y en los 3 `spark-worker*`.

### Opción A — Descargar desde Maven Central (recomendado)

```powershell
cd poc-distribuido
mkdir jars -ErrorAction SilentlyContinue
cd jars

# hadoop-aws (≈ 1 MB)
curl -L -o hadoop-aws-3.3.4.jar `
  "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"

# aws-java-sdk-bundle (≈ 280 MB — puede tardar varios minutos)
curl -L -o aws-java-sdk-bundle-1.12.262.jar `
  "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"
```

### Opción B — Copiar manualmente entre laptops (USB / red local)

Si una laptop ya los descargó, comparte la carpeta `jars/` por red local
(carpeta compartida de Windows) o USB, y copia los dos archivos a
`poc-distribuido\jars\` en cada una de las otras 3 laptops.

### Verificación

En cada laptop, antes de `docker compose up -d`:
```powershell
dir poc-distribuido\jars
# Debe mostrar:
#   hadoop-aws-3.3.4.jar           (~1 MB)
#   aws-java-sdk-bundle-1.12.262.jar (~280 MB)
```

> Si subiste el proyecto a GitHub, asegúrate de que `jars/*.jar` esté en
> `.gitignore` para que nadie intente subirlos por error.

---

## PRE-REQUISITO: Firewall en CADA laptop (como Administrador)

```powershell
New-NetFirewallRule -DisplayName "PoC-Distribuido" -Direction Inbound -Protocol TCP `
  -LocalPort 9092,9093,7077,7078,7079,7080,8080,8081,8082,8083,9000,9001,4040,4041,4042 -Action Allow
```

Verificar conectividad desde Laptop 1 hacia las demás:
```powershell
Test-NetConnection 192.168.1.52 -Port 9092
Test-NetConnection 192.168.1.53 -Port 9092
Test-NetConnection 192.168.1.54 -Port 9092
```

---

## PASO 1 — Laptop 1 (SIEMPRE PRIMERO)

```powershell
cd poc-distribuido\maquina1
docker compose up -d
```

Verificar que Kafka arrancó:
```powershell
docker compose logs kafka1 --tail=20
# Buscar: "Kafka Server started"
```

Verificar MinIO en **http://192.168.1.51:9001**
- Usuario: `minioadmin` / Contraseña: `minioadmin123`
- El bucket `datos-distribuidos` debe existir (lo crea `minio-init` automáticamente)

Verificar JARs disponibles:
```powershell
docker exec spark-master ls /opt/spark/extra-jars/
# hadoop-aws-3.3.4.jar  aws-java-sdk-bundle-1.12.262.jar
```

---

## PASO 2 — Laptop 2

```powershell
cd poc-distribuido\maquina2
docker compose up -d
```

Verificar que kafka2 se unió al quorum:
```powershell
docker compose logs kafka2 --tail=20
# Buscar: "Registered broker 2"
```

Verificar JARs en el worker:
```powershell
docker exec spark-worker ls /opt/spark/extra-jars/
```

---

## PASO 3 — Laptop 3

```powershell
cd poc-distribuido\maquina3
docker compose up -d
```

Verificar kafka3:
```powershell
docker logs kafka3 --tail=20
# Buscar: "Registered broker 3"
```

Verificar que spark-worker-2 se registró en el Master:
```powershell
docker logs spark-worker-2 --tail=20
# Buscar: "Successfully registered with master spark://spark-master:7077"
```

---

## PASO 4 — Laptop 4

```powershell
cd poc-distribuido\maquina4
docker compose up -d
```

Verificar kafka4:
```powershell
docker logs kafka4 --tail=20
# Buscar: "Registered broker 4"
```

Verificar spark-worker-3:
```powershell
docker logs spark-worker-3 --tail=20
# Buscar: "Successfully registered with master spark://spark-master:7077"
```

---

## PASO 5 — Verificar clúster Kafka (4 brokers)

Desde Laptop 1:
```powershell
docker exec kafka1 /opt/kafka/bin/kafka-metadata-quorum.sh `
  --bootstrap-server 192.168.1.51:9092 describe --status
```

Salida esperada:
```
LeaderId:         1 (o cualquier nodo, el líder se elige automáticamente)
CurrentVoters:    [1, 2, 3, 4]
CurrentObservers: []
```

Ver todos los brokers registrados:
```powershell
docker exec kafka1 /opt/kafka/bin/kafka-broker-api-versions.sh `
  --bootstrap-server 192.168.1.51:9092 | grep "id:"
# Debe mostrar: id: 1, id: 2, id: 3, id: 4
```

Ver el estado de replicación (ISR) de un tópico específico:
```powershell
docker exec kafka1 /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server 192.168.1.51:9092 --describe --topic personas
```

Salida esperada (ejemplo): cada partición debe mostrar `Isr` con la misma
cantidad de réplicas que `Replicas` (factor de replicación 3). Si `Isr` tiene
menos brokers que `Replicas`, significa que alguna réplica está fuera de
sincronía (ISR shrink) — normalmente por un broker lento o caído.
```
Topic: personas TopicId: ... PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=1
        Topic: personas Partition: 0  Leader: 4  Replicas: 2,3,4  Isr: 2,3,4
        Topic: personas Partition: 1  Leader: 4  Replicas: 3,4,1  Isr: 1,3,4
        Topic: personas Partition: 2  Leader: 4  Replicas: 4,1,2  Isr: 1,2,4
```

Para ver el ISR de **todos** los tópicos de un vistazo:
```powershell
docker exec kafka1 /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server 192.168.1.51:9092 --describe | findstr "Isr"
```

---

## PASO 6 — Verificar clúster Spark (3 workers)

Abrir **http://192.168.1.51:8080**

Deben aparecer los 3 workers con estado ALIVE:
```
spark-worker   192.168.1.52:7078   ALIVE
spark-worker-2 192.168.1.53:7079   ALIVE
spark-worker-3 192.168.1.54:7080   ALIVE
```

---

## PASO 7 — Ejecutar el Productor

```powershell
# Desde Laptop 1:
cd poc-distribuido\maquina1
docker compose run --rm producer
```

Produce 100,000 registros JSON (10+ campos) en 5 tópicos:
- `personas` — datos demográficos (12 campos)
- `productos` — catálogo (11 campos)
- `transacciones` — compras (11 campos)
- `eventos` — logs web (11 campos)
- `empleados` — recursos humanos (11 campos)

Cada tópico se sube también como archivo JSON a MinIO en `datos-distribuidos/raw/`.

---

## PASO 8 — Ejecutar Job PySpark (procesamiento distribuido)

```powershell
docker exec spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.driver.host=192.168.1.51 `
  --conf spark.driver.bindAddress=0.0.0.0 `
  --conf spark.driver.port=4041 `
  --conf spark.blockManager.port=4042 `
  --driver-class-path "/opt/spark/extra-jars/hadoop-aws-3.3.4.jar:/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar" `
  --conf "spark.executor.extraClassPath=/opt/spark/extra-jars/hadoop-aws-3.3.4.jar:/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar" `
  --conf spark.hadoop.fs.s3a.endpoint=http://192.168.1.51:9000 `
  --conf spark.hadoop.fs.s3a.access.key=minioadmin `
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 `
  --conf spark.hadoop.fs.s3a.path.style.access=true `
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem `
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false `
  /opt/spark-jobs/spark_job.py
```

El job lee los archivos JSON de MinIO, ejecuta agregaciones distribuidas entre los
3 workers y guarda el reporte final en `datos-distribuidos/resultados/`.

Progreso en tiempo real: **http://192.168.1.51:8080**

> **Por qué estas configuraciones:**
> - `--driver-class-path` — carga los JARs S3A antes de que arranque la JVM del Driver.
>   Es el método confiable para entornos sin acceso a Maven/internet.
> - `spark.executor.extraClassPath` — indica a cada Worker dónde están los JARs en su
>   sistema de archivos local (disponibles gracias al volumen montado).
> - `spark.driver.host` — IP que el Driver anuncia a los Workers para la comunicación de retorno.
> - `spark.driver.bindAddress=0.0.0.0` — el Driver escucha en todas las interfaces del
>   contenedor. Sin esto lanza `BindException` porque la IP física no existe como interfaz Docker.

---

## PASO 9 — Prueba de tolerancia a fallos Kafka

```powershell
# 1. Bajar kafka3 (Laptop 3):
docker compose stop kafka3

# 2. Desde Laptop 1, verificar que el clúster sigue respondiendo:
docker exec kafka1 /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server 192.168.1.51:9092 --list
# Los 5 tópicos deben seguir listándose sin error

# 3. Verificar que hay nuevo líder elegido automáticamente:
docker exec kafka1 /opt/kafka/bin/kafka-metadata-quorum.sh `
  --bootstrap-server 192.168.1.51:9092 describe --status

# 4. Restaurar:
docker compose start kafka3
```

Con factor de replicación 3 y 4 brokers, el clúster tolera la caída de 1 nodo sin
perder datos ni interrumpir la producción/consumo de mensajes.

---

## 🔧 Troubleshooting

### ❌ Worker no aparece en http://192.168.1.51:8080

```powershell
# Ver logs del worker faltante (ej. Laptop 3):
docker logs spark-worker-2 --tail=30
```

Causas comunes:
- Firewall bloqueando puerto 7077 → aplicar regla del Pre-requisito
- Laptop 3 levantada antes que Laptop 1 → `docker restart spark-worker-2`

---

### ❌ "Initial job has not accepted any resources"

Verificar que los JARs existen en los 3 workers:
```powershell
docker exec spark-worker   ls /opt/spark/extra-jars/
docker exec spark-worker-2 ls /opt/spark/extra-jars/
docker exec spark-worker-3 ls /opt/spark/extra-jars/
```

Si alguno no los tiene, verificar que la carpeta `jars/` del proyecto contiene
los dos archivos `.jar` y que el compose se levantó desde la raíz correcta.

---

### ❌ Kafka: "No leader for this topic-partition"

Normal durante los primeros segundos mientras Kafka elige líderes. Esperar 10-15
segundos y el producer reintentará automáticamente (`retry: 10`).

---

### ❌ ClassNotFoundException: org.apache.hadoop.fs.s3a.S3AFileSystem

Usar exactamente el comando del Paso 8 con `--driver-class-path`. No usar `--jars`
ni `SPARK_EXTRA_CLASSPATH` — no funcionan de forma confiable en `apache/spark-py:latest`.

---

### ❌ AnalysisException: queries from raw JSON/CSV files are disallowed when the
### referenced columns only include the internal corrupt record column (_corrupt_record)

Esto significa que Spark no pudo parsear el archivo JSON de ese tópico: el
DataFrame completo quedó como una sola columna `_corrupt_record`, y al hacer
`.count()` sobre eso, Spark lo bloquea con esta excepción.

**Causa más común:** el archivo `raw/<topico>.json` en MinIO quedó truncado o
incompleto (por ejemplo, el producer se interrumpió a mitad de la subida, o el
clúster Kafka tuvo timeouts durante la producción de ese tópico).

**Diagnóstico:**
```python
df = spark.read.option("multiLine", "true").json(f"s3a://{MINIO_BUCKET}/raw/<topico>.json")
df.printSchema()
df.select("_corrupt_record").show(5, truncate=False)
```
Si aparece `_corrupt_record` en el schema con contenido, el archivo está mal formado.

**Solución:**
1. Vuelve a correr el producer para regenerar los archivos en `raw/`:
   ```powershell
   cd poc-distribuido\maquina1
   docker compose run --rm producer
   ```
2. Verifica antes en la consola de MinIO (http://192.168.1.51:9001) que el
   archivo `.json` se vea completo (cierra correctamente con `]`).
3. (Opcional) Agregar una validación temprana en `spark_job.py`:
   ```python
   def leer(nombre):
       df = (spark.read
             .option("multiLine", "true")
             .json(f"s3a://{MINIO_BUCKET}/raw/{nombre}.json"))
       if "_corrupt_record" in df.columns:
           raise ValueError(
               f"❌ raw/{nombre}.json está corrupto o incompleto. "
               f"Vuelve a correr el producer."
           )
       return df
   ```

---

### ❌ Producer: "Request Produce timed out" / "Response without match" /
### se queda muy lento o se traba a mitad de un tópico

Indica que uno o más brokers Kafka no están respondiendo a tiempo (a menudo
visible como timeouts contra un broker específico, ej. `192.168.1.54:9092`).

**Diagnóstico:**
```powershell
# Estado del quorum (los 4 deben aparecer como voters activos)
docker exec kafka1 /opt/kafka/bin/kafka-metadata-quorum.sh `
  --bootstrap-server 192.168.1.51:9092 describe --status

# Logs del broker sospechoso
docker logs kafka4 --tail=50

# Conectividad desde Laptop 1
Test-NetConnection 192.168.1.54 -Port 9092
```

**Solución rápida — reiniciar solo el broker problemático:**
```powershell
# En la laptop correspondiente:
docker compose restart kafka4
# Esperar a ver "Registered broker 4" en los logs antes de reintentar
```

**Solución completa — reconstrucción del clúster (si lo anterior no resuelve):**

Si ya verificaste conectividad entre las 4 laptops y los logs no muestran nada
claro, el `CLUSTER_ID`/metadata de KRaft puede haber quedado en un estado
inconsistente tras reinicios desordenados. La solución confiable es recrear
desde cero, **respetando el orden**:

```powershell
# En las 4 laptops:
docker compose down -v
```

> ⚠️ En Laptop 1, `down -v` también borra el volumen `minio-data` (y por lo
> tanto los datasets ya subidos). Si quieres conservarlos, respáldalos antes:
> ```powershell
> docker run --rm -v poc-distribuido-m1_minio-data:/data -v ${PWD}:/backup alpine tar czf /backup/minio-backup.tar.gz /data
> ```
> En la práctica no suele ser necesario, porque el producer regenera todo.

Luego levantar **secuencialmente**, verificando cada paso antes de continuar
con la siguiente laptop (Pasos 1 → 4 de esta guía). No levantar las 4 en
paralelo — el arranque ordenado evita que el quorum quede inconsistente.

Una vez reconstruido, verifica el quorum (Paso 5) antes de correr el producer
de nuevo. Con un clúster sano, los timeouts y los archivos `_corrupt_record`
generalmente desaparecen al regenerar los datos.

---

## Resumen de URLs y puertos

| URL / Puerto | Servicio |
|---|---|
| http://192.168.1.51:8080 | Spark Master UI (ver workers y jobs aquí) |
| http://192.168.1.52:8081 | Spark Worker UI — Laptop 2 |
| http://192.168.1.53:8082 | Spark Worker UI — Laptop 3 |
| http://192.168.1.54:8083 | Spark Worker UI — Laptop 4 |
| http://192.168.1.51:9001 | MinIO consola web |
| 192.168.1.51:9000 | MinIO API S3 |
| 192.168.1.51:9092 | Kafka broker 1 |
| 192.168.1.52:9092 | Kafka broker 2 |
| 192.168.1.53:9092 | Kafka broker 3 |
| 192.168.1.54:9092 | Kafka broker 4 |

---

## 📎 Apéndice — Archivos de referencia

### Dockerfile.producer (`scripts/Dockerfile.producer`)
```dockerfile
FROM node:20-alpine
WORKDIR /app
COPY package.json .
RUN npm install --omit=dev
COPY producer.js .
CMD ["node", "producer.js"]
```

### Dockerfile.consumer (`scripts/Dockerfile.consumer`)
```dockerfile
FROM node:20-alpine
WORKDIR /app
COPY package.json .
RUN npm install --omit=dev
COPY consumer.js .
CMD ["node", "consumer.js"]
```

### docker-compose.yml — Máquina 1 (192.168.1.51)
```yaml
# ============================================================
#  MÁQUINA 1 — IP: 192.168.1.51
#  Imágenes verificadas junio 2026:
#    Kafka  → apache/kafka:latest   (imagen oficial Apache)
#    Spark  → apache/spark-py:latest (incluye PySpark)
#    MinIO  → minio/minio:latest
# ============================================================
name: poc-distribuido-m1

networks:
  kafka-net:
    driver: bridge

volumes:
  kafka1-data:
  minio-data:

services:

  # ----------------------------------------------------------
  # KAFKA NODE 1  (broker + controller, modo KRaft)
  # ----------------------------------------------------------
  kafka1:
    image: apache/kafka:latest
    container_name: kafka1
    hostname: kafka1
    restart: unless-stopped
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      KAFKA_NODE_ID: 1
      CLUSTER_ID: "NP5lMmfARWy9r-yt8KT3Dg"
      KAFKA_PROCESS_ROLES: broker,controller

      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT"
      KAFKA_LISTENERS: "EXTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,INTERNAL://0.0.0.0:29092"
      KAFKA_ADVERTISED_LISTENERS: "EXTERNAL://192.168.1.51:9092,INTERNAL://192.168.1.51:29092"
      KAFKA_INTER_BROKER_LISTENER_NAME: EXTERNAL
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

      # Quorum con los 4 nodos
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@192.168.1.51:9093,2@192.168.1.52:9093,3@192.168.1.53:9093,4@192.168.1.54:9093"

      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_LOG_DIRS: /var/lib/kafka/data
    volumes:
      - kafka1-data:/var/lib/kafka/data
    networks:
      - kafka-net
    extra_hosts:
      - "kafka2:192.168.1.52"
      - "kafka3:192.168.1.53"
      - "kafka4:192.168.1.54"
      - "spark-worker:192.168.1.52"
      - "spark-worker-2:192.168.1.53"
      - "spark-worker-3:192.168.1.54"

  # ----------------------------------------------------------
  # MINIO — Almacenamiento S3 compatible (solo en Máquina 1)
  # Acceso desde cualquier máquina: http://192.168.1.51:9000
  # Consola web: http://192.168.1.51:9001
  # ----------------------------------------------------------
  minio:
    image: minio/minio:latest
    container_name: minio
    hostname: minio
    restart: unless-stopped
    ports:
      - "9000:9000"
      - "9001:9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin123
    command: server /data --console-address ":9001"
    volumes:
      - minio-data:/data
    networks:
      - kafka-net
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
      interval: 15s
      timeout: 5s
      retries: 5

  # ----------------------------------------------------------
  # MINIO-INIT — Crea el bucket la primera vez
  # ----------------------------------------------------------
  minio-init:
    image: minio/mc:latest
    container_name: minio-init
    depends_on:
      minio:
        condition: service_healthy
    entrypoint: >
      /bin/sh -c "
        mc alias set local http://minio:9000 minioadmin minioadmin123 &&
        mc mb --ignore-existing local/datos-distribuidos &&
        mc anonymous set public local/datos-distribuidos &&
        echo '✅ Bucket datos-distribuidos listo'
      "
    networks:
      - kafka-net

  # ----------------------------------------------------------
  # SPARK MASTER — UI: http://192.168.1.51:8080
  # Los JARs de hadoop-aws se montan desde ../jars/ en
  # /opt/spark/extra-jars/ y se cargan vía SPARK_EXTRA_CLASSPATH.
  # El job de PySpark se monta desde ../spark-jobs/.
  # ----------------------------------------------------------
  spark-master:
    image: apache/spark-py:latest
    container_name: spark-master
    hostname: spark-master
    restart: unless-stopped
    user: root
    ports:
      - "7077:7077"
      - "8080:8080"
      - "4040:4040" #sparkUI
      - "4041:4041" #Driver RPC
      - "4042:4042" #blockManager
    environment:
      SPARK_PUBLIC_DNS: "192.168.1.51"
      SPARK_EXTRA_CLASSPATH: "/opt/spark/extra-jars/hadoop-aws-3.3.4.jar:/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar"
    command: >
      /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master
      --host spark-master
      --port 7077
      --webui-port 8080
    volumes:
      - ../jars:/opt/spark/extra-jars        # JARs hadoop-aws + aws-sdk
      - ../spark-jobs:/opt/spark-jobs        # Script PySpark
    networks:
      - kafka-net
    extra_hosts:
      - "spark-worker:192.168.1.52"
      - "spark-worker-2:192.168.1.53"
      - "spark-worker-3:192.168.1.54"

  # ----------------------------------------------------------
  # PRODUCTOR Node.js — En espera manual
  # ----------------------------------------------------------
  producer:
    build:
      context: ../scripts
      dockerfile: Dockerfile.producer
    container_name: producer
    restart: "no"
    profiles:
      - manual
    depends_on:
      - kafka1
    environment:
      KAFKA_BROKER: "192.168.1.51:9092,192.168.1.52:9092,192.168.1.53:9092,192.168.1.54:9092"
      MINIO_ENDPOINT: "http://192.168.1.51:9000"
    networks:
      - kafka-net
```

### docker-compose.yml — Máquina 2 (192.168.1.52)
```yaml
# ============================================================
#  MÁQUINA 2 — IP: 192.168.1.52
#  Imágenes verificadas junio 2026:
#    Kafka  → apache/kafka:latest
#    Spark  → apache/spark-py:latest
# ============================================================
name: poc-distribuido-m2

networks:
  kafka-net:
    driver: bridge

volumes:
  kafka2-data:

services:

  # ----------------------------------------------------------
  # KAFKA NODE 2  (broker + controller, modo KRaft)
  # ----------------------------------------------------------
  kafka2:
    image: apache/kafka:latest
    container_name: kafka2
    hostname: kafka2
    restart: unless-stopped
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      KAFKA_NODE_ID: 2
      CLUSTER_ID: "NP5lMmfARWy9r-yt8KT3Dg"       # ← MISMO que Máquina 1
      KAFKA_PROCESS_ROLES: broker,controller

      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT"
      KAFKA_LISTENERS: "EXTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,INTERNAL://0.0.0.0:29092"
      KAFKA_ADVERTISED_LISTENERS: "EXTERNAL://192.168.1.52:9092,INTERNAL://192.168.1.52:29092"
      KAFKA_INTER_BROKER_LISTENER_NAME: EXTERNAL
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@192.168.1.51:9093,2@192.168.1.52:9093,3@192.168.1.53:9093,4@192.168.1.54:9093"

      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_LOG_DIRS: /var/lib/kafka/data
    volumes:
      - kafka2-data:/var/lib/kafka/data
    networks:
      - kafka-net
    extra_hosts:
      - "kafka1:192.168.1.51"
      - "kafka3:192.168.1.53"
      - "kafka4:192.168.1.54"
      - "spark-worker-2:192.168.1.53"
      - "spark-worker-3:192.168.1.54"

  # ----------------------------------------------------------
  # SPARK WORKER
  # ⚠️  SPARK_PUBLIC_DNS resuelve el error
  #     "initial job has no accepted any resources"
  # Los JARs de hadoop-aws se montan desde ../jars/ en
  # /opt/spark/extra-jars/ y se cargan vía SPARK_EXTRA_CLASSPATH.
  # CRÍTICO: el Worker también necesita estos JARs porque es donde
  # corre el Executor que lee de MinIO (S3A).
  # ----------------------------------------------------------
  spark-worker:
    image: apache/spark-py:latest
    container_name: spark-worker
    hostname: spark-worker
    user: root
    restart: unless-stopped
    ports:
      - "8081:8081"
      - "7078:7078"
    environment:
      - SPARK_PUBLIC_DNS=192.168.1.52
      - SPARK_EXTRA_CLASSPATH=/opt/spark/extra-jars/hadoop-aws-3.3.4.jar:/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar
    command: "/opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker --host spark-worker --port 7078 --webui-port 8081 --memory 2g --cores 2 spark://spark-master:7077"
    volumes:
      - ../jars:/opt/spark/extra-jars        # JARs hadoop-aws + aws-sdk
    networks:
      - kafka-net
    extra_hosts:
      - "spark-master:192.168.1.51"
      - "kafka1:192.168.1.51"
      - "kafka3:192.168.1.53"
      - "kafka4:192.168.1.54"
      - "spark-worker-2:192.168.1.53"
      - "spark-worker-3:192.168.1.54"

  # ----------------------------------------------------------
  # CONSUMIDOR Node.js — Kafka → MinIO
  # ----------------------------------------------------------
  consumer:
    build:
      context: ../scripts
      dockerfile: Dockerfile.consumer
    container_name: consumer
    restart: unless-stopped
    depends_on:
      - kafka2
    environment:
      KAFKA_BROKER: "192.168.1.51:9092,192.168.1.52:9092,192.168.1.53:9092,192.168.1.54:9092"
      KAFKA_GROUP_ID: "grupo-consumidor-1"
      MINIO_ENDPOINT: "http://192.168.1.51:9000"
      MINIO_ACCESS_KEY: "minioadmin"
      MINIO_SECRET_KEY: "minioadmin123"
      MINIO_BUCKET: "datos-distribuidos"
    networks:
      - kafka-net
    extra_hosts:
      - "kafka1:192.168.1.51"
```

### docker-compose.yml — Máquina 3 (192.168.1.53)
```yaml
# ============================================================
#  MÁQUINA 3 — IP: 192.168.1.53
#  Kafka broker + controller (KRaft) — Node ID: 3
#  Spark Worker 2
# ============================================================
name: poc-distribuido-m3

networks:
  kafka-net:
    driver: bridge

volumes:
  kafka3-data:

services:

  # ----------------------------------------------------------
  # KAFKA NODE 3  (broker + controller, modo KRaft)
  # Mismo CLUSTER_ID que los demás nodos — NUNCA cambiarlo
  # ----------------------------------------------------------
  kafka3:
    image: apache/kafka:latest
    container_name: kafka3
    hostname: kafka3
    restart: unless-stopped
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      KAFKA_NODE_ID: 3
      CLUSTER_ID: "NP5lMmfARWy9r-yt8KT3Dg"
      KAFKA_PROCESS_ROLES: broker,controller

      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT"
      KAFKA_LISTENERS: "EXTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,INTERNAL://0.0.0.0:29092"
      KAFKA_ADVERTISED_LISTENERS: "EXTERNAL://192.168.1.53:9092,INTERNAL://192.168.1.53:29092"
      KAFKA_INTER_BROKER_LISTENER_NAME: EXTERNAL
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@192.168.1.51:9093,2@192.168.1.52:9093,3@192.168.1.53:9093,4@192.168.1.54:9093"

      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_LOG_DIRS: /var/lib/kafka/data
    volumes:
      - kafka3-data:/var/lib/kafka/data
    networks:
      - kafka-net
    extra_hosts:
      - "kafka1:192.168.1.51"
      - "kafka2:192.168.1.52"
      - "kafka4:192.168.1.54"
      - "spark-master:192.168.1.51"
      - "spark-worker:192.168.1.52"
      - "spark-worker-3:192.168.1.54"

  # ----------------------------------------------------------
  # SPARK WORKER 2
  # Se conecta al Master en Máquina 1 (192.168.1.51:7077)
  # Los JARs de hadoop-aws se montan desde ../jars/ en
  # /opt/spark/extra-jars/ para que el Executor lea de MinIO.
  # ----------------------------------------------------------
  spark-worker-2:
    image: apache/spark-py:latest
    container_name: spark-worker-2
    hostname: spark-worker-2
    user: root
    restart: unless-stopped
    ports:
      - "8082:8082"
      - "7079:7079"
    environment:
      - SPARK_PUBLIC_DNS=192.168.1.53
      - SPARK_EXTRA_CLASSPATH=/opt/spark/extra-jars/hadoop-aws-3.3.4.jar:/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar
    command: "/opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker --host spark-worker-2 --port 7079 --webui-port 8082 --memory 2g --cores 2 spark://spark-master:7077"
    volumes:
      - ../jars:/opt/spark/extra-jars
    networks:
      - kafka-net
    extra_hosts:
      - "spark-master:192.168.1.51"
      - "kafka1:192.168.1.51"
      - "kafka2:192.168.1.52"
      - "kafka4:192.168.1.54"
      - "spark-worker:192.168.1.52"
      - "spark-worker-3:192.168.1.54"
```

### docker-compose.yml — Máquina 4 (192.168.1.54)
```yaml
# ============================================================
#  MÁQUINA 4 — IP: 192.168.1.54
#  Kafka broker + controller (KRaft) — Node ID: 4
#  Spark Worker 3
# ============================================================
name: poc-distribuido-m4

networks:
  kafka-net:
    driver: bridge

volumes:
  kafka4-data:

services:

  # ----------------------------------------------------------
  # KAFKA NODE 4  (broker + controller, modo KRaft)
  # Mismo CLUSTER_ID que los demás nodos — NUNCA cambiarlo
  # ----------------------------------------------------------
  kafka4:
    image: apache/kafka:latest
    container_name: kafka4
    hostname: kafka4
    restart: unless-stopped
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      KAFKA_NODE_ID: 4
      CLUSTER_ID: "NP5lMmfARWy9r-yt8KT3Dg"
      KAFKA_PROCESS_ROLES: broker,controller

      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT"
      KAFKA_LISTENERS: "EXTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,INTERNAL://0.0.0.0:29092"
      KAFKA_ADVERTISED_LISTENERS: "EXTERNAL://192.168.1.54:9092,INTERNAL://192.168.1.54:29092"
      KAFKA_INTER_BROKER_LISTENER_NAME: EXTERNAL
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@192.168.1.51:9093,2@192.168.1.52:9093,3@192.168.1.53:9093,4@192.168.1.54:9093"

      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_LOG_DIRS: /var/lib/kafka/data
    volumes:
      - kafka4-data:/var/lib/kafka/data
    networks:
      - kafka-net
    extra_hosts:
      - "kafka1:192.168.1.51"
      - "kafka2:192.168.1.52"
      - "kafka3:192.168.1.53"
      - "spark-master:192.168.1.51"
      - "spark-worker:192.168.1.52"
      - "spark-worker-2:192.168.1.53"

  # ----------------------------------------------------------
  # SPARK WORKER 3
  # Se conecta al Master en Máquina 1 (192.168.1.51:7077)
  # Los JARs de hadoop-aws se montan desde ../jars/ en
  # /opt/spark/extra-jars/ para que el Executor lea de MinIO.
  # ----------------------------------------------------------
  spark-worker-3:
    image: apache/spark-py:latest
    container_name: spark-worker-3
    hostname: spark-worker-3
    user: root
    restart: unless-stopped
    ports:
      - "8083:8083"
      - "7080:7080"
    environment:
      - SPARK_PUBLIC_DNS=192.168.1.54
      - SPARK_EXTRA_CLASSPATH=/opt/spark/extra-jars/hadoop-aws-3.3.4.jar:/opt/spark/extra-jars/aws-java-sdk-bundle-1.12.262.jar
    command: "/opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker --host spark-worker-3 --port 7080 --webui-port 8083 --memory 2g --cores 2 spark://spark-master:7077"
    volumes:
      - ../jars:/opt/spark/extra-jars
    networks:
      - kafka-net
    extra_hosts:
      - "spark-master:192.168.1.51"
      - "kafka1:192.168.1.51"
      - "kafka2:192.168.1.52"
      - "kafka3:192.168.1.53"
      - "spark-worker:192.168.1.52"
      - "spark-worker-2:192.168.1.53"
```