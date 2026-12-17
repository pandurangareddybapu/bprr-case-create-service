# syntax=docker/dockerfile:1
# Multi-stage build: compile with the Maven wrapper on JDK 25, run on a JRE 25 with Spring Boot layered jars.
FROM eclipse-temurin:25-jdk AS build
WORKDIR /workspace
COPY .mvn .mvn
COPY mvnw pom.xml ./
COPY integration-core/pom.xml integration-core/
COPY integration-mapping/pom.xml integration-mapping/
COPY integration-connector-kafka/pom.xml integration-connector-kafka/
COPY integration-connector-http/pom.xml integration-connector-http/
COPY integration-persistence/pom.xml integration-persistence/
COPY integration-api/pom.xml integration-api/
COPY integration-application/pom.xml integration-application/
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -q dependency:go-offline -DskipTests || true
COPY . .
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -q package -DskipTests \
    && java -Djarmode=tools -jar integration-application/target/inbound-integration-service.jar \
       extract --layers --launcher --destination /workspace/extracted

FROM eclipse-temurin:25-jre
RUN groupadd --system app && useradd --system --gid app --home-dir /app app
WORKDIR /app
COPY --from=build /workspace/extracted/dependencies/ ./
COPY --from=build /workspace/extracted/spring-boot-loader/ ./
COPY --from=build /workspace/extracted/snapshot-dependencies/ ./
COPY --from=build /workspace/extracted/application/ ./
USER app
EXPOSE 8080
# Mount integration definitions here (e.g. a Kubernetes ConfigMap) to add or change integrations without a rebuild.
ENV INTEGRATION_CONFIG_FILE=/app/config/integrations.yml \
    JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
