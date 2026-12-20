# Image for the Python client and experiments: dependencies only. The code
# (chaos/) is mounted read-only at /chaos by deploy/compose.yml, so editing a
# script never needs a rebuild. Rebuild only when requirements.txt changes.
FROM python:3.14-slim
# Print each line as it happens, so output streams live.
ENV PYTHONUNBUFFERED=1
# /chaos is read-only, so don't try to write __pycache__ there.
ENV PYTHONDONTWRITEBYTECODE=1
# Lets any script under /chaos do `from kvpb import kv_pb2, kv_pb2_grpc`.
ENV PYTHONPATH=/chaos
WORKDIR /chaos
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
ENTRYPOINT ["python", "client.py"]
