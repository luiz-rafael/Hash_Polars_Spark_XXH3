FROM maven:3.9-eclipse-temurin-17 as builder
WORKDIR /app
COPY . .
RUN mvn package -DskipTests

FROM debian:bullseye-slim
COPY --from=builder /app/target/spark-xxh3-1.0-SNAPSHOT.jar /output/spark-xxh3.jar
CMD ["cp", "/output/spark-xxh3.jar", "/dist/"]
