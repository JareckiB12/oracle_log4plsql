FROM maven:3.9.9-eclipse-temurin-21-alpine AS builder

WORKDIR /build
COPY pom.xml .
RUN mvn -B dependency:go-offline

COPY src ./src
RUN mvn -B clean package

FROM eclipse-temurin:21-jre-alpine

RUN apk add --no-cache wget && \
    addgroup -S poller && adduser -S poller -G poller && \
    mkdir -p /app /var/lib/poller /etc/poller && \
    chown -R poller:poller /app /var/lib/poller /etc/poller

WORKDIR /app
COPY --from=builder /build/target/poller.jar /app/poller.jar

USER poller

VOLUME ["/var/lib/poller"]
EXPOSE 8081

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-XX:+ExitOnOutOfMemoryError", "-Dsun.net.inetaddr.ttl=10", "-jar", "/app/poller.jar"]
