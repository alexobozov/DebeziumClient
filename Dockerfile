# Этап 1: Сборка приложения
FROM dockerhub.timeweb.cloud/library/maven:3.9-eclipse-temurin-25 AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn clean package -DskipTests

# Этап 2: Копирование собранного JAR
FROM dockerhub.timeweb.cloud/library/eclipse-temurin:25-jre
WORKDIR /app
COPY --from=build /app/target/DebeziumClient-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "--sun-misc-unsafe-memory-access=allow", "-Dfile.encoding=UTF-8", "-jar", "app.jar"]
