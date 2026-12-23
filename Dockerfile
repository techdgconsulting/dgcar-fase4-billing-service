FROM eclipse-temurin:17-jre
WORKDIR /app
COPY target/billing-service-0.1.0-SNAPSHOT.jar /app/billing-service.jar
USER 10001:10001
ENTRYPOINT ["java", "-jar", "/app/billing-service.jar"]
