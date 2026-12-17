FROM gradle:9.9.3-jdk-25-and-27@sha256:7469d5f71cb113c849d5ba6b5398afb057144e98b603cb6aea57c8ee0bcb5e0f AS builder
USER root
COPY . .
RUN ./gradlew build --no-daemon

FROM gcr.io/distroless/java25@sha256:2b69a4e2c905ec18cdf267f4b3821ac9feaf737dae588a190f918079b380e434
ENV JAVA_TOOL_OPTIONS='-XX:+ExitOnOutOfMemoryError'
COPY --from=builder /home/gradle/build/libs/fint-kontroll-ms-graph-gateway-*.jar /data/app.jar
USER 65532:65532
CMD ["/data/app.jar"]
