FROM sbtscala/scala-sbt:eclipse-temurin-jammy-17.0.5_8_1.9.7_2.13.12 AS builder

WORKDIR /app
COPY build.sbt ./
COPY project ./project
RUN sbt update

COPY src ./src
RUN sbt assembly

FROM eclipse-temurin:17-jre-jammy

WORKDIR /app
COPY --from=builder /app/target/scala-2.13/streamsight-processor-assembly-1.0.0.jar app.jar

ENV KAFKA_BROKERS=kafka:9092
ENV ANOMALY_THRESHOLD=100

EXPOSE 8080
CMD ["java", "-Xmx512m", "-jar", "app.jar"]
