FROM spark:3.5.1-scala2.12-java17-python3-ubuntu

USER root
ADD --chmod=644 https://repo.maven.apache.org/maven2/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar /opt/spark/jars/
ADD --chmod=644 https://repo.maven.apache.org/maven2/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar /opt/spark/jars/
COPY src/lakehouse_batch.py /opt/app/lakehouse_batch.py
USER 185
