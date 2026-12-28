FROM gradle:9.9.3-jdk-25-and-27@sha256:7469d5f71cb113c849d5ba6b5398afb057144e98b603cb6aea57c8ee0bcb5e0f AS builder
USER root
COPY . .
RUN ./gradlew build --no-daemon

FROM ghcr.io/novariiks/java:27@sha256:7d2507ee06239137e3eca7c6ae8061e406ceed3c54fa3460bd161aef9fcf73c5
ENV JAVA_TOOL_OPTIONS='-XX:+ExitOnOutOfMemoryError'
COPY --from=builder /home/gradle/build/libs/fint-kontroll-ms-graph-gateway-*.jar /data/app.jar
ENTRYPOINT ["java", "-jar", "/data/app.jar"]
