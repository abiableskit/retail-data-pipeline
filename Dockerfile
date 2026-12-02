FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pipeline ./pipeline
COPY transform ./transform
ENV PIPELINE_DATA_DIR=/data DBT_SEND_ANONYMOUS_USAGE_STATS=false
VOLUME /data
ENTRYPOINT ["python", "-m", "pipeline.run"]
CMD ["all"]
