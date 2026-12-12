FROM maven:3.9.12-eclipse-temurin-17-alpine

WORKDIR /app
COPY pom.xml .
COPY src/ src/
RUN mvn -B -ntp package

ENTRYPOINT ["java", "-jar", "/app/target/leaderboard.jar"]
