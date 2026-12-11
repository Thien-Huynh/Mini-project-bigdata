FROM python:3.11-slim
WORKDIR /export
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# Mã nguồn được mount từ ./export (xem docker-compose.yml), image chỉ chứa thư viện
CMD ["python", "to_es.py"]
