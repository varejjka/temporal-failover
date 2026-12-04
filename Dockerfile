FROM python:3.15-slim-trixie

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

RUN curl -sSfL "https://temporal.download/cli/archive/latest?platform=linux&arch=amd64" -o /tmp/temporal-cli.tar.gz && \
    tar -xzf /tmp/temporal-cli.tar.gz -C /usr/local/bin temporal && \
    chmod +x /usr/local/bin/temporal && \
    rm -f /tmp/temporal-cli.tar.gz

WORKDIR /app
COPY src/ .
RUN pip install --no-cache-dir -r requirements.txt
USER daemon

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]