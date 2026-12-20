FROM apache/spark:3.5.6-python3
USER root
# Iceberg 테이블 포맷 (모듈 05)
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.9.2/iceberg-spark-runtime-3.5_2.12-1.9.2.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/*.jar
ENV PATH=/opt/spark/bin:/opt/spark/sbin:$PATH
USER spark
