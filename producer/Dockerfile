FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY replay.py .
# CMD (không phải ENTRYPOINT) để `docker compose run producer python replay.py ...` chạy đúng
CMD ["python", "replay.py"]
