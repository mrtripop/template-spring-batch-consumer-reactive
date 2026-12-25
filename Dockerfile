ARG BUILDER_IMAGE=dhi.io/eclipse-temurin:21-jdk-debian13-dev
ARG RUNTIME_IMAGE=dhi.io/eclipse-temurin:21-debian13

FROM ${BUILDER_IMAGE} AS builder
WORKDIR /workspace

COPY .mvn .mvn
COPY mvnw pom.xml ./
RUN chmod +x mvnw && ./mvnw -B dependency:go-offline

COPY src src
RUN ./mvnw -B -DskipTests package \
    && set -- target/*.jar \
    && [ "$#" -eq 1 ] \
    && mv "$1" /workspace/target/app.jar

FROM ${RUNTIME_IMAGE}
WORKDIR /app

COPY --from=builder --chown=0:0 --chmod=0444 /workspace/target/app.jar /app/app.jar

USER 65532:65532
EXPOSE 8080 8081

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
