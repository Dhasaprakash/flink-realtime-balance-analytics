#!/usr/bin/env bash
# mvn clean package -DskipTests
JAR=$(ls target/*.jar | head -n1)
if [ -z "$JAR" ]; then
  echo "Build jar first (mvn package)"
  exit 1
fi
docker cp "$JAR" flink-avg-balance-project-flink-jobmanager-1:/opt/flink/usrlib/
docker exec -it flink-avg-balance-project-flink-jobmanager-1 flink run -d /opt/flink/usrlib/$(basename "$JAR")
