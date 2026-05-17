FROM maven:3.9.6-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn -q -DskipTests package

FROM flink:1.18.1-java17
COPY --from=build /build/target/feature-pipeline-1.0.0.jar /opt/flink/usrlib/feature-pipeline.jar
USER root
RUN chown flink:flink /opt/flink/usrlib/feature-pipeline.jar
USER flink
ENTRYPOINT ["/bin/bash", "-c", "exec /opt/flink/bin/flink run -m ${FLINK_JOBMANAGER_HOST:-flink-jobmanager}:${FLINK_JOBMANAGER_PORT:-8082} /opt/flink/usrlib/feature-pipeline.jar"]
