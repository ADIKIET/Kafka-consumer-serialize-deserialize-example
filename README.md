# Kafka Consumer Serialize/Deserialize Example

A Spring Boot application that consumes JSON messages from Apache Kafka and deserializes them into a `Customer` object.

## Requirements

- JDK 17 or newer
- Internet access on the first build so Maven can download dependencies

## Build and test

From the project directory, run the Maven Wrapper:

```shell
./mvnw clean verify
```

On Windows, use:

```powershell
.\mvnw.cmd clean verify
```

The executable application JAR is created under `target/`. A Kafka broker is not required to build or test the project.

## Run

Start a Kafka broker reachable at `localhost:9092`, then start the application:

```shell
./mvnw spring-boot:run
```

On Windows:

```powershell
.\mvnw.cmd spring-boot:run
```

The consumer listens on the `customer-topic` topic in consumer group `consumer-group-id-2`. Send a JSON message with `id`, `name`, `email`, and `phone` fields to that topic; the application logs the deserialized customer.
