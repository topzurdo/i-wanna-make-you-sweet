FROM python:3.11-slim

RUN apt-get update && apt-get install -y \
    build-essential \
    curl \
    git \
    ffmpeg \
    sox \
    libsox-fmt-all \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --upgrade pip setuptools wheel && \
    pip install --no-cache-dir -r requirements.txt

COPY ai_caller.py .
COPY entrypoint.sh .
COPY templates/ ./templates/
COPY static/ ./static/

RUN chmod +x entrypoint.sh && \
    mkdir -p /var/lib/asterisk/sounds/custom && \
    mkdir -p /var/spool/asterisk/outgoing && \
    mkdir -p /var/lib/asterisk/agi-bin

ENV PYTHONUNBUFFERED=1
ENV FLASK_APP=ai_caller.py
ENV FLASK_ENV=production

EXPOSE 5000 4573 4574

HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=5 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:5000/health', timeout=5)" || exit 1

CMD ["./entrypoint.sh"]
