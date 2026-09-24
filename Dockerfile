FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY squadlink-relay.jar .
# The cloud host sets $PORT; the relay reads it automatically.
CMD ["java", "-Xmx128m", "-jar", "squadlink-relay.jar"]
