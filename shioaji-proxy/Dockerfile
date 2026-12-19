FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .

# The commit this image was built from (cloudbuild.shioaji-proxy.yaml passes _SOURCE_SHA);
# authenticated /health reports it as provenance.sourceSha.
ARG STOCKVISION_SOURCE_SHA=
ENV STOCKVISION_SOURCE_SHA=${STOCKVISION_SOURCE_SHA}

# Cloud Run 用 PORT 環境變數
ENV PORT=8080
EXPOSE 8080

CMD ["python", "main.py"]
