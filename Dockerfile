FROM python:3.13-slim
WORKDIR /app
COPY . .
RUN pip install --no-cache-dir "aiodocker>=0.27.0" "redis>=6.0.0"
ENV PYTHONPATH=/app/src
EXPOSE 8765
HEALTHCHECK --interval=5s --timeout=2s --retries=3 --start-period=10s CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8765/health').read()"
CMD ["python", "-m", "interferon.watcher.main"]
