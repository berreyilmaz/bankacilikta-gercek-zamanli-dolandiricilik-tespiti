#!/bin/bash
KT="docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"

$KT --create --if-not-exists --topic transactions --partitions 3 --replication-factor 1
$KT --create --if-not-exists --topic transactions-v3 --partitions 3 --replication-factor 1
$KT --create --if-not-exists --topic fraud-alerts --partitions 1 --replication-factor 1

echo "--- Topic listesi ---"
$KT --list
echo "--- transactions detayi ---"
$KT --describe --topic transactions
