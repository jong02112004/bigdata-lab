# Hive 3.1.3: Spark 3.5의 내장 Hive 클라이언트와 호환되는 메타스토어 버전
# (Hive 4.0 메타스토어는 Spark 3.5가 쓰는 옛 API를 지워서 연결이 안 됩니다)
FROM apache/hive:3.1.3
USER root
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/hive/lib/
COPY start.sh /start.sh
RUN chmod 644 /opt/hive/lib/postgresql-42.7.4.jar && chmod 755 /start.sh
USER hive
ENTRYPOINT ["/start.sh"]
