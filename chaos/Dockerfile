# Image for the Python client (and, later, the chaos harness). It runs inside
# the Compose network so container names like a1:50051 resolve (D13).
FROM python:3.14-slim
WORKDIR /chaos
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY client.py .
COPY kvpb ./kvpb
ENTRYPOINT ["python", "client.py"]
