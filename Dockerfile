FROM eclipse-temurin:17-jre
WORKDIR /app
COPY target/scala-2.13/telemetry-spark-legacy.jar /app/app.jar
COPY src/main/resources/log4j2.properties /app/log4j2.properties
ENV JAVA_TOOL_OPTIONS="-Xmx1g --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED"
ENTRYPOINT ["java", "-Dlog4j.configurationFile=/app/log4j2.properties", "-jar", "/app/app.jar"]
