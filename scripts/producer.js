// producer.js — Genera 100,000 registros JSON y los envía a Kafka
// También sube el dataset completo a MinIO como archivo JSON
//
// Tópicos creados automáticamente:
//   personas | productos | transacciones | eventos | empleados

import { Kafka, CompressionTypes } from "kafkajs";
import { faker } from "@faker-js/faker/locale/es_MX";
import { S3Client, PutObjectCommand } from "@aws-sdk/client-s3";
import { createWriteStream } from "fs";
import { pipeline } from "stream/promises";
import { Readable } from "stream";

// ── Configuración ─────────────────────────────────────────
const BROKERS        = (process.env.KAFKA_BROKER || "192.168.1.51:9092").split(",");
const TOTAL_RECORDS  = parseInt(process.env.TOTAL_RECORDS || "100000");
const BATCH_SIZE     = 500;          // mensajes por batch
const MINIO_ENDPOINT = process.env.MINIO_ENDPOINT  || "http://192.168.1.51:9000";
const MINIO_BUCKET   = process.env.MINIO_BUCKET    || "datos-distribuidos";

// ── Kafka Client ──────────────────────────────────────────
const kafka = new Kafka({
  clientId: "producer-poc",
  brokers: BROKERS,
  retry: { retries: 10, initialRetryTime: 1000 },
});

const admin    = kafka.admin();
const producer = kafka.producer({ compression: CompressionTypes.GZIP });

// ── MinIO / S3 Client ─────────────────────────────────────
const s3 = new S3Client({
  endpoint: MINIO_ENDPOINT,
  region: "us-east-1",
  forcePathStyle: true,          // requerido para MinIO
  credentials: {
    accessKeyId:     process.env.MINIO_ACCESS_KEY || "minioadmin",
    secretAccessKey: process.env.MINIO_SECRET_KEY || "minioadmin123",
  },
});

// ── Generadores de datos falsos ───────────────────────────
const OCUPACIONES   = ["Estudiante","Ingeniero","Médico","Docente","Comerciante","Abogado","Enfermero","Contador","Programador","Arquitecto"];
const ESTUDIOS      = ["Primaria","Secundaria","Preparatoria","Licenciatura","Maestría","Doctorado"];
const ESTADOS_MX    = ["Aguascalientes","Jalisco","CDMX","Nuevo León","Veracruz","Oaxaca","Puebla","Guanajuato","Sonora","Chihuahua"];

function generarPersona(id) {
  const estado = faker.helpers.arrayElement(ESTADOS_MX);
  return {
    id_persona:      id,
    nombre:          faker.person.firstName(),
    apellido:        faker.person.lastName(),
    edad:            faker.number.int({ min: 18, max: 75 }),
    genero:          faker.helpers.arrayElement(["M","F","NB"]),
    ciudad:          faker.location.city(),
    estado,
    ocupacion:       faker.helpers.arrayElement(OCUPACIONES),
    nivel_estudios:  faker.helpers.arrayElement(ESTUDIOS),
    ingreso_mensual: parseFloat(faker.finance.amount({ min: 3000, max: 80000, dec: 2 })),
    activo:          faker.datatype.boolean(),
    fecha_registro:  faker.date.between({ from: "2020-01-01", to: "2026-06-01" }).toISOString().split("T")[0],
  };
}

function generarProducto(id) {
  return {
    id_producto:    id,
    nombre:         faker.commerce.productName(),
    categoria:      faker.commerce.department(),
    precio:         parseFloat(faker.commerce.price({ min: 10, max: 50000 })),
    stock:          faker.number.int({ min: 0, max: 10000 }),
    proveedor:      faker.company.name(),
    sku:            faker.string.alphanumeric(10).toUpperCase(),
    peso_kg:        parseFloat(faker.number.float({ min: 0.1, max: 50, fractionDigits: 2 })),
    disponible:     faker.datatype.boolean(),
    rating:         parseFloat(faker.number.float({ min: 1, max: 5, fractionDigits: 1 })),
    fecha_ingreso:  faker.date.past({ years: 3 }).toISOString().split("T")[0],
  };
}

function generarTransaccion(id) {
  return {
    id_transaccion: id,
    id_cliente:     faker.number.int({ min: 1, max: 50000 }),
    id_producto:    faker.number.int({ min: 1, max: 20000 }),
    cantidad:       faker.number.int({ min: 1, max: 100 }),
    monto_total:    parseFloat(faker.finance.amount({ min: 50, max: 200000 })),
    metodo_pago:    faker.helpers.arrayElement(["Efectivo","Tarjeta","Transferencia","Crypto"]),
    estado:         faker.helpers.arrayElement(["completada","pendiente","cancelada","reembolsada"]),
    ciudad_origen:  faker.location.city(),
    impuesto:       parseFloat(faker.finance.amount({ min: 5, max: 5000 })),
    descuento:      parseFloat(faker.number.float({ min: 0, max: 30, fractionDigits: 2 })),
    timestamp:      faker.date.recent({ days: 365 }).toISOString(),
  };
}

function generarEvento(id) {
  return {
    id_evento:      id,
    tipo:           faker.helpers.arrayElement(["click","view","purchase","login","logout","search","error","scroll"]),
    usuario_id:     faker.number.int({ min: 1, max: 100000 }),
    session_id:     faker.string.uuid(),
    url:            faker.internet.url(),
    ip_origen:      faker.internet.ip(),
    dispositivo:    faker.helpers.arrayElement(["mobile","desktop","tablet"]),
    sistema_op:     faker.helpers.arrayElement(["Windows","macOS","Linux","Android","iOS"]),
    navegador:      faker.helpers.arrayElement(["Chrome","Firefox","Safari","Edge"]),
    duracion_ms:    faker.number.int({ min: 10, max: 30000 }),
    timestamp:      faker.date.recent({ days: 30 }).toISOString(),
  };
}

function generarEmpleado(id) {
  return {
    id_empleado:    id,
    nombre:         faker.person.firstName(),
    apellido:       faker.person.lastName(),
    departamento:   faker.helpers.arrayElement(["TI","Ventas","RRHH","Finanzas","Operaciones","Marketing"]),
    cargo:          faker.person.jobTitle(),
    salario:        parseFloat(faker.finance.amount({ min: 5000, max: 120000 })),
    fecha_contrato: faker.date.past({ years: 10 }).toISOString().split("T")[0],
    correo:         faker.internet.email(),
    telefono:       faker.phone.number(),
    activo:         faker.datatype.boolean(),
    evaluacion:     parseFloat(faker.number.float({ min: 1, max: 10, fractionDigits: 1 })),
  };
}

// ── Mapa de tópicos ──────────────────────────────────────
const TOPICS = {
  personas:       generarPersona,
  productos:      generarProducto,
  transacciones:  generarTransaccion,
  eventos:        generarEvento,
  empleados:      generarEmpleado,
};

// ── Crear tópicos si no existen ───────────────────────────
async function crearTopicos() {
  await admin.connect();
  const existentes = (await admin.listTopics());
  const nuevos = Object.keys(TOPICS)
    .filter(t => !existentes.includes(t))
    .map(topic => ({ topic, numPartitions: 3, replicationFactor: 2 }));

  if (nuevos.length > 0) {
    await admin.createTopics({ topics: nuevos });
    console.log(`✅ Tópicos creados: ${nuevos.map(t => t.topic).join(", ")}`);
  } else {
    console.log("ℹ️  Todos los tópicos ya existían.");
  }
  await admin.disconnect();
}

// ── Enviar mensajes en batches ────────────────────────────
async function enviarBatch(topicName, generador, desde, hasta) {
  const messages = [];
  for (let i = desde; i <= hasta; i++) {
    const record = generador(i);
    messages.push({
      key:   String(i),
      value: JSON.stringify(record),
    });
  }
  await producer.send({ topic: topicName, messages });
  return messages.map(m => JSON.parse(m.value));
}

// ── Subir archivo JSON a MinIO ────────────────────────────
async function subirAMinIO(filename, data) {
  const body = JSON.stringify(data, null, 2);
  await s3.send(new PutObjectCommand({
    Bucket:      MINIO_BUCKET,
    Key:         filename,
    Body:        body,
    ContentType: "application/json",
  }));
  console.log(`☁️  Subido a MinIO: s3://${MINIO_BUCKET}/${filename}  (${(body.length/1024/1024).toFixed(2)} MB)`);
}

// ── Main ──────────────────────────────────────────────────
async function main() {
  console.log("🚀 Iniciando productor PoC...");
  console.log(`   Brokers : ${BROKERS.join(", ")}`);
  console.log(`   Registros por tópico : ${TOTAL_RECORDS.toLocaleString()}`);

  await crearTopicos();
  await producer.connect();

  for (const [topicName, generador] of Object.entries(TOPICS)) {
    console.log(`\n📤 Enviando ${TOTAL_RECORDS.toLocaleString()} mensajes → [${topicName}]`);
    const todos = [];
    let enviados = 0;

    while (enviados < TOTAL_RECORDS) {
      const hasta = Math.min(enviados + BATCH_SIZE, TOTAL_RECORDS);
      const lote = await enviarBatch(topicName, generador, enviados + 1, hasta);
      todos.push(...lote);
      enviados = hasta;

      if (enviados % 10000 === 0 || enviados === TOTAL_RECORDS)
        process.stdout.write(`   ✓ ${enviados.toLocaleString()} / ${TOTAL_RECORDS.toLocaleString()}\n`);
    }

    // Guardar dataset completo en MinIO
    await subirAMinIO(`raw/${topicName}.json`, todos);
  }

  await producer.disconnect();
  console.log("\n🎉 Producción completada. Datos disponibles en MinIO.");
}

main().catch(err => { console.error("❌ Error:", err); process.exit(1); });
