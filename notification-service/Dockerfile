# syntax=docker/dockerfile:1
# Build context is the repository root (the service depends on events-common):
#   docker build -f notification-service/Dockerfile -t notification-service .

FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY . .
# Tests run in CI; the image build only packages. -DskipTests still compiles test sources, which the services
# need because they depend on events-common's test-jar.
RUN --mount=type=cache,target=/root/.m2 \
    mvn --batch-mode --no-transfer-progress -pl notification-service -am -DskipTests package

FROM eclipse-temurin:21-jre-alpine
LABEL org.opencontainers.image.source="https://github.com/kalijauhari/reliable-order-pipeline"
RUN addgroup -S app && adduser -S -G app app
WORKDIR /app
COPY --from=build --chown=app:app /build/notification-service/target/notification-service-*.jar app.jar
USER app

# Heap is capped explicitly so the JVM stays well inside a container memory limit.
ENV JAVA_OPTS="-Xmx384m -XX:+ExitOnOutOfMemoryError" \
    SERVER_PORT=8083
EXPOSE 8083

# /actuator/health includes the database, so an unhealthy container means the service cannot do its work.
HEALTHCHECK --interval=15s --timeout=3s --start-period=60s --retries=3 \
    CMD wget -qO /dev/null "http://localhost:${SERVER_PORT}/actuator/health" || exit 1

# exec: the JVM is PID 1 and receives SIGTERM, so Spring's graceful shutdown runs on `docker stop`.
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar"]