# Use a lightweight JDK image
FROM eclipse-temurin:17-jdk-alpine

WORKDIR /app

# Copy the compiled JAR (assuming you ran 'mvn package')
# Replace with your actual jar name from target/
COPY target/benchmarks.jar app.jar

# Run the benchmark
# We add 'allow-stepping' for Unsafe if needed, but usually it works out of box
ENTRYPOINT ["java", \
            "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED", \
            "-jar", "app.jar", \
            "-f", "1", "-wi", "3", "-i", "5"]
