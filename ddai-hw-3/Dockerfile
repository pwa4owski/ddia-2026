FROM eclipse-temurin:25.0.3_9-jdk-noble AS build
WORKDIR /app
COPY gradlew build.gradle.kts settings.gradle.kts ./
COPY gradle/ gradle/
COPY src/main/ src/main/
RUN sh ./gradlew --no-daemon bootJar

FROM build AS test
COPY src/test/ src/test/
RUN sh ./gradlew --no-daemon test

FROM eclipse-temurin:25.0.3_9-jre-noble
WORKDIR /app
COPY --from=build /app/build/libs/hw3.jar /app/hw3.jar
RUN install -d -o 10001 -g 10001 /app/observability && touch /app/observability/.ready
USER 10001:10001
ENTRYPOINT ["java", "-jar", "/app/hw3.jar"]
