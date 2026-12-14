FROM python:3.13-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY main.py ./
USER nobody
ENTRYPOINT ["python", "main.py"]
