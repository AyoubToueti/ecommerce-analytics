FROM python:3.10-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy dashboard files
COPY . .

# Expose Streamlit port
EXPOSE 8501

# Run streamlit
CMD ["streamlit", "run", "app.py", "--server.address", "0.0.0.0"]