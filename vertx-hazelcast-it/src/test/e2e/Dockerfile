# Copyright (c) 2026 Contributors to the Eclipse Foundation
#
# This program and the accompanying materials are made available under the
# terms of the Eclipse Public License 2.0 which is available at
# http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
# which is available at https://www.apache.org/licenses/LICENSE-2.0.
#
# SPDX-License-Identifier: EPL-2.0 OR Apache-2.0

FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /repo
COPY pom.xml .
COPY vertx-hazelcast-it/pom.xml vertx-hazelcast-it/
COPY vertx-hazelcast/pom.xml vertx-hazelcast/
COPY vertx-hazelcast/src/main vertx-hazelcast/src/main
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -ntp -pl vertx-hazelcast -Dmaven.test.skip=true -Dmaven.source.skip=true package \
      dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/app/lib && \
    cp vertx-hazelcast/target/vertx-hazelcast-*.jar /app/lib/
COPY vertx-hazelcast-it/src/test/e2e/src/ src/
RUN javac -proc:none -cp '/app/lib/*' -d /app src/*.java

FROM eclipse-temurin:21-jre-jammy
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /app .
ENTRYPOINT ["java", "-XX:ActiveProcessorCount=2", "-Xmx384m", "-cp", ".:lib/*"]
