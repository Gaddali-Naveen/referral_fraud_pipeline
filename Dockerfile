# Base image with Java 11 installed
FROM eclipse-temurin:11-jdk

# Install Python, pip, and required tools
RUN apt-get update && \
    apt-get install -y python3 python3-pip python3-venv python3-dev procps && \
    apt-get clean

# Allow pip to install system packages (PEP 668 fix)
ENV PIP_BREAK_SYSTEM_PACKAGES=1

# Set working directory
WORKDIR /app

# Copy all project files
COPY . /app

# Install Python dependencies
RUN pip3 install --no-cache-dir -r requirements.txt

# Set JAVA_HOME environment variable
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="$JAVA_HOME/bin:${PATH}"

# Command to run the pipeline
CMD ["python3", "scripts/main.py", "--input", "data/", "--output", "output/final_report.csv"]
