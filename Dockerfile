FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY relay ./relay
RUN useradd -m relay && mkdir -p /data && chown -R relay:relay /data /app && chmod -R a+rX /app
ENV DATA_DIR=/data PORT=8080
USER relay
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s CMD python -c "import urllib.request,os;urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('PORT','8080')+'/health',timeout=2)"
CMD ["python", "-m", "relay"]
