#!/bin/bash
# Hive 컨테이너 시작 스크립트: 설정 연결 -> (metastore만) 스키마가 없을 때만 초기화 -> 서비스 실행
set -e
for f in /hive-conf/*.xml; do ln -sfn "$f" "$HIVE_HOME/conf/"; done
export HIVE_CONF_DIR=$HIVE_HOME/conf HADOOP_CONF_DIR=$HIVE_HOME/conf TEZ_CONF_DIR=$HIVE_HOME/conf
export HADOOP_CLIENT_OPTS="$HADOOP_CLIENT_OPTS -Xmx1G $SERVICE_OPTS"

if [ "$SERVICE_NAME" == "metastore" ]; then
  if ! "$HIVE_HOME/bin/schematool" -dbType postgres -info >/dev/null 2>&1; then
    echo "메타스토어 스키마 초기화"
    "$HIVE_HOME/bin/schematool" -dbType postgres -initSchema
  fi
else
  export HADOOP_CLASSPATH=$TEZ_HOME/*:$TEZ_HOME/lib/*:$HADOOP_CLASSPATH
fi
exec "$HIVE_HOME/bin/hive" --skiphadoopversion --skiphbasecp --service "$SERVICE_NAME"
