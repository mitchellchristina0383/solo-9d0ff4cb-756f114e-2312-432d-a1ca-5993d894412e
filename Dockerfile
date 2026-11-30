FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DATA_DIR=/data

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

RUN mkdir -p /data/volumes /data/snapshots
VOLUME ["/data"]

EXPOSE 8000

# 用 flask 自带服务跑演示；生产可换 gunicorn
CMD ["python", "-m", "flask", "--app", "app.web:app", "run", "--host", "0.0.0.0", "--port", "8000"]
