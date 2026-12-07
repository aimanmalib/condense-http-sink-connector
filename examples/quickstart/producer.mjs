// Quickstart producer: five vehicles writing telematics records to Kafka, one record every 200 ms.
import { Kafka, logLevel, Partitioners } from "kafkajs";

const topic = process.env.TOPIC || "telematics";
const kafka = new Kafka({ clientId: "quickstart-producer", brokers: [process.env.KAFKA_BROKERS || "kafka:9092"], logLevel: logLevel.WARN });
const admin = kafka.admin();
await admin.connect();
await admin.createTopics({ topics: [{ topic, numPartitions: 2 }], waitForLeaders: true });
await admin.disconnect();

const producer = kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner });
await producer.connect();
const vehicles = Array.from({ length: 5 }, (_, i) => ({ id: `TRUCK_00${i + 1}`, lat: 12.97 + i / 100, lon: 77.59 + i / 100, speed: 40 + i * 5 }));
console.log(`writing to ${topic}`);
setInterval(async () => {
  const v = vehicles[Math.floor(Math.random() * vehicles.length)];
  v.lat += 0.0001;
  v.speed = Math.max(0, Math.min(110, v.speed + (Math.random() - 0.5) * 6));
  const record = { vehicleId: v.id, timestamp: new Date().toISOString(), lat: +v.lat.toFixed(5), lon: v.lon, speed_kmh: +v.speed.toFixed(1) };
  await producer.send({ topic, messages: [{ key: v.id, value: JSON.stringify(record) }] });
}, 200);
