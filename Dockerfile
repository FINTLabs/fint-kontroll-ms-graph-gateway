FROM gradle:9.9.3-jdk-25-and-27@sha256:7469d5f71cb113c849d5ba6b5398afb057144e98b603cb6aea57c8ee0bcb5e0f AS builder
USER root
COPY . .
RUN ./gradlew build --no-daemon

FROM ghcr.io/novariiks/java:25@sha256:28dcaa1cbe8b61eef3680cc65b6bb8747390d953b0f5ca665b4aa17353998601
ENV JAVA_TOOL_OPTIONS='-XX:+ExitOnOutOfMemoryError'
COPY --from=builder /home/gradle/build/libs/fint-kontroll-ms-graph-gateway-*.jar /data/app.jar
ENTRYPOINT ["java", "-jar", "/data/app.jar"]
