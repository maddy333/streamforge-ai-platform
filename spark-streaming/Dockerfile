FROM python:3.10-slim

# Install Java (Required for Spark)
RUN apt-get update && \
    apt-get install -y default-jre-headless procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Train dummy model
COPY train_dummy_model.py .
RUN python train_dummy_model.py

# Copy main code
COPY main.py .

CMD ["python", "main.py"]
