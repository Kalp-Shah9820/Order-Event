FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8090

# One worker on purpose: the Kafka consumer + in-memory fraud state live in the
# process, and the WebSocket hub broadcasts from that same process.
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8090"]
