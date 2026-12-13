FROM python:3.13-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN chmod -R a=rX /app/src \
    && pip install --no-cache-dir "aiodocker>=0.27.0" "redis>=6.0.0" \
    && groupadd --system --gid 10001 interferon \
    && useradd --system --uid 10001 --gid interferon --no-create-home interferon \
    && mkdir -p /data && chown interferon:interferon /data
ENV PYTHONPATH=/app/src PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER interferon
VOLUME ["/data"]
EXPOSE 8765
HEALTHCHECK --interval=5s --timeout=2s --retries=3 --start-period=10s CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8765/health').read()"
CMD ["python", "-m", "interferon.watcher.main"]
