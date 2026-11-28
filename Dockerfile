# Use official slim Python 3.12 base image to minimize container size and attack surface.
FROM python:3.12-slim

WORKDIR /app

# Copy and install dependencies first to leverage Docker layer caching when only code changes.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application source code.
COPY producer.py .

# Run Python in unbuffered mode (-u) so print logs stream immediately to Cloud Logging.
CMD ["python", "-u", "producer.py"]
