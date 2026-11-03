FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 TZ=America/New_York
RUN apt-get update && apt-get install -y --no-install-recommends tzdata && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY main.py ./
COPY vast_tracker ./vast_tracker
VOLUME /app/data
EXPOSE 8787
HEALTHCHECK --interval=60s --timeout=5s CMD python -c "import urllib.request;urllib.request.urlopen('http://127.0.0.1:8787/healthz')"
CMD ["python", "main.py", "run"]
