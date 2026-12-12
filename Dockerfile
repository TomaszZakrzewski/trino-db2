# syntax=docker/dockerfile:1
ARG BASE=trinodb/trino:484
FROM docker.io/library/maven:3.9-eclipse-temurin-25 AS builder
WORKDIR /root/trino-db2
COPY . /root/trino-db2
ENV MAVEN_FAST_INSTALL="-DskipTests -Dair.check.skip-all=true -Dmaven.javadoc.skip=true -B -q -ntp"
# The cache mount keeps downloaded dependencies between image builds
RUN --mount=type=cache,target=/root/.m2 mvn package $MAVEN_FAST_INSTALL \
    && mkdir /root/plugin \
    && cd /root/plugin \
    && jar xf /root/trino-db2/target/trino-db2-*.zip \
    && mv trino-db2-* db2

FROM $BASE
COPY --from=builder --chown=trino:trino /root/plugin/db2/ /usr/lib/trino/plugin/db2/
