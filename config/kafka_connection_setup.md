# Connecting Databricks to Kafka (SASL_SSL) — Setup Guide

This project assumes a managed Kafka cluster (Confluent Cloud is used as the
reference, but any SASL_SSL-secured Kafka works identically — Amazon MSK,
Aiven, Redpanda Cloud, etc.). A local Docker Kafka option is included at the
bottom for fully offline development.

---

## Option A — Confluent Cloud (recommended for realism)

### 1. Create a cluster and topic
1. Sign up at confluent.cloud (free tier is sufficient for this project)
2. Create a **Basic cluster** in any region
3. Create a topic named `sensors.intelliamp` — 6 partitions is a reasonable
   default (gives Spark's consumer parallelism something to work with)

### 2. Create an API key
1. In your cluster, go to **API Keys** then **Create key**, scoped to this cluster
2. Save the **Key** and **Secret** — you will NOT be able to see the secret again

### 3. Get your bootstrap server
Found in cluster **Settings** then **Endpoints**, looks like:
```
pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
```

---

## 2. Store credentials in Databricks Secrets (never hardcode them)

```bash
# From your local machine, using the Databricks CLI
databricks secrets create-scope --scope pulsegrid

databricks secrets put --scope pulsegrid --key kafka-bootstrap-servers
# paste: pkc-xxxxx.us-east-1.aws.confluent.cloud:9092

databricks secrets put --scope pulsegrid --key kafka-api-key
# paste your API Key

databricks secrets put --scope pulsegrid --key kafka-api-secret
# paste your API Secret
```

All notebooks in this project read credentials via:
```python
bootstrap_servers = dbutils.secrets.get(scope="pulsegrid", key="kafka-bootstrap-servers")
api_key            = dbutils.secrets.get(scope="pulsegrid", key="kafka-api-key")
api_secret         = dbutils.secrets.get(scope="pulsegrid", key="kafka-api-secret")
```

---

## 3. The SASL_SSL connection block (used in both producer and consumer notebooks)

```python
kafka_options = {
    "kafka.bootstrap.servers": bootstrap_servers,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        "org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{api_key}" password="{api_secret}";'
    ),
}
```

This dict is merged into every `.format("kafka").options(**kafka_options)` call
across `01_sensor_simulator.py` and `02_bronze_ingestion.py`.

---

## Option B — Local Kafka via Docker (fully offline alternative)

If you don't want to use a cloud Kafka cluster, run this locally instead.
Save as `docker/docker-compose.kafka.yml` (kept separate from the main
Airflow compose file since you may not always need Kafka running):

```yaml
version: "3.8"
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.6.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.6.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

  kafka-init-topics:
    image: confluentinc/cp-kafka:7.6.0
    depends_on:
      - kafka
    entrypoint: ["/bin/sh", "-c"]
    command: |
      "
      sleep 8
      kafka-topics --create --topic sensors.intelliamp --bootstrap-server kafka:9092 --partitions 6 --replication-factor 1
      "
```

Run with:
```bash
docker compose -f docker/docker-compose.kafka.yml up -d
```

**Important caveat:** a local Docker Kafka is only reachable from a local Spark
session — NOT from a cloud Databricks cluster, since `localhost:9092` inside
your laptop isn't routable from Databricks' network. If you're running the
notebooks on actual Databricks (not Databricks Connect locally), use Option A
(Confluent Cloud) or expose your local Kafka via a tunnel (ngrok TCP tunnel).

For local-only Kafka, the connection options simplify to:
```python
kafka_options = {
    "kafka.bootstrap.servers": "localhost:9092",
    "kafka.security.protocol": "PLAINTEXT",
}
```

---

## 4. Quick connectivity test

Run this as a standalone cell before running the full simulator, to confirm
Kafka is reachable from your Databricks cluster:

```python
test_df = (
    spark.read.format("kafka")
    .options(**kafka_options)
    .option("subscribe", "sensors.intelliamp")
    .option("startingOffsets", "earliest")
    .load()
    .limit(5)
)
display(test_df)
# Empty result is fine (topic may have no data yet) -- an ERROR here means
# the connection itself is broken (check bootstrap servers / credentials / firewall).
```
