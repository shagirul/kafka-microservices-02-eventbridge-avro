
# 🧠 Event-Driven Kafka Microservices Demo (Avro + Schema Registry)

This repo is a hands-on **microservices lab** showing an event-driven workflow using **Apache Kafka**, **Spring Boot**, and **Avro** with **Confluent Schema Registry**.

## 🚦 Services & Ports

| Service                 | Port | Role |
|-------------------------|------|------|
| **kafka**               | 9092 | Kafka broker (KRaft mode) |
| **schema-registry**     | 8081 | Confluent Schema Registry |
| **kafka-ui**            | 8080 | Topic & consumer dashboard |
| **order-service**       | 8082 | REST `POST /orders` → publishes **OrderCreated** to `order.v1` |
| **payment-service**     | 8083 | Consumes `order.v1`, publishes **PaymentResult** to `payment.v1` |
| **notification-service**| 8084 | Consumes `payment.v1`, logs SUCCESS/FAILED | 

Data flow:

```

[Order Service] --OrderCreated--> (order.v1) --consumes--> [Payment Service]
[Payment Service] --PaymentResult--> (payment.v1) --consumes--> [Notification Service]

````

---

## 🧬 Avro: What & Why

**Avro** defines a strict schema for messages to prevent producer/consumer drift.

### 1) Create schemas

`order-service/src/main/avro/OrderCreated.avsc` (example)
```json
{
  "type": "record",
  "name": "OrderCreated",
  "namespace": "com.example.avro",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "symbol",  "type": "string"},
    {"name": "qty",     "type": "double"},
    {"name": "price",   "type": "double"}
  ]
}
````

`payment-service/src/main/avro/PaymentResult.avsc` (example)

```json
{
  "type": "record",
  "name": "PaymentResult",
  "namespace": "com.example.avro",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "status",  "type": { "type": "enum", "name": "PaymentStatus", "symbols": ["SUCCESS","FAILED"] }},
    {"name": "reason",  "type": ["null","string"], "default": null}
  ]
}
```

### 2) Generate Java from Avro

Each service’s `pom.xml` includes the **avro-maven-plugin**:

```xml
<plugin>
  <groupId>org.apache.avro</groupId>
  <artifactId>avro-maven-plugin</artifactId>
  <version>${avro.version}</version>
  <executions>
    <execution>
      <phase>generate-sources</phase>
      <goals><goal>schema</goal></goals>
      <configuration>
        <sourceDirectory>${project.basedir}/src/main/avro</sourceDirectory>
        <outputDirectory>${project.basedir}/target/generated-sources/avro</outputDirectory>
      </configuration>
    </execution>
  </executions>
</plugin>
```

Run:

```bash
mvn clean compile
```

This generates classes like `com.example.avro.OrderCreated` and `PaymentResult`.

### 3) Use Confluent serializers

Add dependency (already in `pom.xml`):

```xml
<dependency>
  <groupId>io.confluent</groupId>
  <artifactId>kafka-avro-serializer</artifactId>
  <version>${confluent.version}</version>
</dependency>
```

Configure producer/consumer:

```properties
value.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer
value.deserializer=io.confluent.kafka.serializers.KafkaAvroDeserializer
schema.registry.url=http://schema-registry:8081
specific.avro.reader=true
```

---

## 🐳 Docker Compose (How it connects)

`docker-compose.yml` wires everything on one network:

* **Services** discover each other via names (`kafka`, `schema-registry`).
* **init-topics** creates `order.v1` and `payment.v1`.
* **Kafka UI** connects to `kafka:9092` and `schema-registry:8081`.
* Spring services use **docker** profile to point to internal hosts.

Example app configs (inside containers):

**order-service** `application-docker.yml`

```yaml
spring:
  kafka:
    bootstrap-servers: kafka:9092
    properties:
      schema.registry.url: http://schema-registry:8081
app:
  topic:
    order: order.v1
```

**payment-service** `application-docker.yml`

```yaml
spring:
  kafka:
    bootstrap-servers: kafka:9092
    properties:
      schema.registry.url: http://schema-registry:8081
app:
  topic:
    order: order.v1
    payment: payment.v1
```

**notification-service** `application-docker.yml`

```yaml
spring:
  kafka:
    bootstrap-servers: kafka:9092
    properties:
      schema.registry.url: http://schema-registry:8081
app:
  topic:
    payment: payment.v1
```

> When running **locally** (IDE), the `application.yml` points at `localhost:9092` and `http://localhost:8081`.

---

## 🧰 Build & Run

### 1) Build services (generates Avro classes, builds JARs)

```bash
mvn clean package -DskipTests
```

### 2) Start the stack

```bash
docker compose build --no-cache
docker compose up -d
```

### 3) Verify

```bash
docker ps
open http://localhost:8080   # Kafka UI
```

---

## 📡 Publish an Order (test end-to-end)

```bash
curl -X POST http://localhost:8082/orders \
  -H "Content-Type: application/json" \
  -d '{
        "orderId": "ORD-101",
        "symbol": "AAPL",
        "qty": 10,
        "price": 150.5
      }'
```

Watch services react:

```bash
docker logs -f kafka-avro-lab-payment-service-1
docker logs -f kafka-avro-lab-notification-service-1
```

In **Kafka UI** ([http://localhost:8080](http://localhost:8080)):

* Check topics `order.v1` and `payment.v1`
* Inspect messages & schemas

---

## 🔧 Useful Docker Commands

**Stop & remove everything (incl. volumes):**

```bash
docker compose down -v
```

**Prune unused stuff (⚠️ removes ALL dangling images/containers/cache):**

```bash
docker system prune -a
```

**Check disk usage:**

```bash
docker system df
```

**Tail logs of a service:**

```bash
docker logs -f <container-name>
```

---

## 🪣 Kafka CLI (inside broker container)

Open a shell:

```bash
docker exec -it kafka bash
```

List topics:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Describe a topic:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic order.v1
```

Read messages:

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic payment.v1 --from-beginning
```

Produce messages (manual):

```bash
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic order.v1
```

---

## 🧩 Notes on Profiles

| Mode   | Files                    | Kafka/Registry Host                  |
| ------ | ------------------------ | ------------------------------------ |
| Local  | `application.yml`        | `localhost:9092`, `localhost:8081`   |
| Docker | `application-docker.yml` | `kafka:9092`, `schema-registry:8081` |

Docker Compose sets:

```yaml
environment:
  - SPRING_PROFILES_ACTIVE=docker
```

---

## ✅ Summary

| Component            | Port | Purpose                             |
| -------------------- | ---- | ----------------------------------- |
| Kafka                | 9092 | Message broker                      |
| Schema Registry      | 8081 | Avro schema storage                 |
| Kafka UI             | 8080 | Web dashboard                       |
| Order Service        | 8082 | Produces OrderCreated               |
| Payment Service      | 8083 | Processes + publishes PaymentResult |
| Notification Service | 8084 | Logs payment outcomes               |

---


