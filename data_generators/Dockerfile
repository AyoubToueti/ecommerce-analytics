# data_generators/Dockerfile
FROM python:3.10-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first for better caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy all generator files
COPY . .

# Make the main script executable
RUN chmod +x user_event_producer.py

CMD ["python", "user_event_producer.py"]