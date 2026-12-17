# Maven runs inside Docker: the machine needs only Docker. The cache keeps what Maven downloads between builds.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml ./
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -DskipTests package dependency:copy-dependencies -DincludeScope=runtime \
 && mkdir /app && cp target/*.jar /app/app.jar && cp -r target/dependency /app/lib

FROM eclipse-temurin:21-jre
COPY --from=build /app /app
ENTRYPOINT ["java", "-cp", "/app/app.jar:/app/lib/*", "com.acme.tracking.TrackingApplication"]
