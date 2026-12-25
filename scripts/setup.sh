#!/usr/bin/env bash
# Downloads Flink 1.20.0, its Kafka connector and Kafka 3.9.0 into ~/flink-project (Ubuntu, Java 17)
set -euo pipefail

mkdir -p ~/flink-project && cd ~/flink-project

if [ ! -d flink-1.20.0 ]; then
  wget https://archive.apache.org/dist/flink/flink-1.20.0/flink-1.20.0-bin-scala_2.12.tgz
  tar -xzf flink-1.20.0-bin-scala_2.12.tgz
  wget -P flink-1.20.0/lib https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar
  sed -i 's/numberOfTaskSlots: 1/numberOfTaskSlots: 4/' flink-1.20.0/conf/config.yaml   # room for both jobs
fi

if [ ! -d kafka_2.13-3.9.0 ]; then
  wget https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz
  tar -xzf kafka_2.13-3.9.0.tgz
  cd kafka_2.13-3.9.0
  bin/kafka-storage.sh format -t "$(bin/kafka-storage.sh random-uuid)" -c config/kraft/server.properties
fi

echo "Setup finished in ~/flink-project"
