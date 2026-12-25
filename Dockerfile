FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PYTHONDONTWRITEBYTECODE=1
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 relay
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY tg2bale_relay ./tg2bale_relay
COPY config/tenants.example.json ./config/tenants.example.json
USER relay
ENV DATA_DIR=/data
VOLUME ["/data"]
ENTRYPOINT ["python", "-m", "tg2bale_relay"]
CMD ["run"]
