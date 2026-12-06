# Sample app: a Python gRPC client of the node. Built from the repository root (see compose.yml).
FROM python:3.12-slim
WORKDIR /app
COPY examples/compose-app/app/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY proto /proto
RUN python -m grpc_tools.protoc -I /proto --python_out=. --grpc_python_out=. tickerall/node/v1/node.proto
COPY examples/compose-app/app/app.py .
USER 10001
CMD ["python", "-u", "app.py"]
