# Build the distribution with sbt (sbt-native-packager "stage"), then run it on a slim JRE.
FROM eclipse-temurin:17-jdk AS build
ARG SBT_VERSION=1.10.11
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && curl -fsSL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" | tar -xz -C /opt \
    && rm -rf /var/lib/apt/lists/*
ENV PATH=/opt/sbt/bin:$PATH
WORKDIR /src
COPY . .
RUN sbt --batch stage && mv target/universal/stage /dist

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /dist/lib /app/lib
# Master by default; compose overrides the entrypoint for the secondaries.
ENTRYPOINT ["java", "-cp", "/app/lib/*", "org.replog.MasterApplication"]
