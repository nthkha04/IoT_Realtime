FROM apache/spark:3.5.0

USER root
RUN mkdir -p /opt/spark-data/analytics /opt/spark-data/checkpoints /opt/spark/jobs /home/spark/.ivy2 && chmod -R 777 /opt/spark-data /opt/spark/jobs /home/spark/.ivy2
COPY jobs /opt/spark/jobs
USER spark

WORKDIR /opt/spark
