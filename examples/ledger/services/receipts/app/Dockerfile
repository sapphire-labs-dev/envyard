FROM python:3.13-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt grpcio-tools
COPY . ./
RUN python -m grpc_tools.protoc -I. --python_out=. receipts.proto printing.proto acme/common/channel.proto
USER nobody
ENTRYPOINT ["python", "main.py"]
