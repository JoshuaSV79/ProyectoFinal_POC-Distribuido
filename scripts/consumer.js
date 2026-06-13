// consumer.js — Consume todos los tópicos y consolida en MinIO

import { Kafka } from "kafkajs";
import { S3Client, PutObjectCommand, GetObjectCommand } from "@aws-sdk/client-s3";

const BROKERS     = (process.env.KAFKA_BROKER || "192.168.1.51:9092").split(",");
const GROUP_ID    = process.env.KAFKA_GROUP_ID  || "grupo-consumidor-1";
const MINIO_EP    = process.env.MINIO_ENDPOINT  || "http://192.168.1.51:9000";
const MINIO_BUCKET= process.env.MINIO_BUCKET    || "datos-distribuidos";
const TOPICS      = ["personas","productos","transacciones","eventos","empleados"];

// Buffer en memoria: acumula por tópico hasta volcar a MinIO
const buffer = Object.fromEntries(TOPICS.map(t => [t, []]));
const FLUSH_EVERY = 5000; // registros antes de volcar

const kafka = new Kafka({ clientId:"consumer-poc", brokers:BROKERS });
const consumer = kafka.consumer({ groupId: GROUP_ID });

const s3 = new S3Client({
  endpoint: MINIO_EP,
  region: "us-east-1",
  forcePathStyle: true,
  credentials: {
    accessKeyId:     process.env.MINIO_ACCESS_KEY || "minioadmin",
    secretAccessKey: process.env.MINIO_SECRET_KEY || "minioadmin123",
  },
});

async function flush(topic) {
  if (buffer[topic].length === 0) return;
  const key  = `consumed/${topic}_${Date.now()}.json`;
  const body = JSON.stringify(buffer[topic]);
  await s3.send(new PutObjectCommand({ Bucket:MINIO_BUCKET, Key:key, Body:body, ContentType:"application/json" }));
  console.log(`💾 Volcado a MinIO: ${key}  (${buffer[topic].length} registros)`);
  buffer[topic] = [];
}

async function main() {
  await consumer.connect();
  await consumer.subscribe({ topics: TOPICS, fromBeginning: true });

  const counters = Object.fromEntries(TOPICS.map(t=>[t,0]));

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const record = JSON.parse(message.value.toString());
      buffer[topic].push(record);
      counters[topic]++;

      if (buffer[topic].length >= FLUSH_EVERY) await flush(topic);
    },
  });

  // Flush final al cerrar
  process.on("SIGTERM", async () => {
    for (const t of TOPICS) await flush(t);
    await consumer.disconnect();
    console.log("Totales consumidos:", counters);
    process.exit(0);
  });
}

main().catch(err => { console.error("❌",err); process.exit(1); });
