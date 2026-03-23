FROM apache/spark:3.5.0

USER root

RUN pip install --no-cache-dir pyspark==3.5.0

COPY streaming_job.py /opt/spark/streaming_job.py

CMD ["/opt/spark/bin/spark-submit", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0", "/opt/spark/streaming_job.py"]
