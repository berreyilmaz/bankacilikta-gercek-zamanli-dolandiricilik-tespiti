#!/bin/bash
# Kafka topic'leri, Cassandra semasi ve Elasticsearch template'ini kurar.
# Calistirma (proje klasorunde): ./infra/init_schemas.sh
set -e

echo "=== 1/3 Kafka topic'leri ==="
./infra/create_topics.sh

echo "=== 2/3 Cassandra semasi ==="
docker exec -i cassandra cqlsh < infra/cassandra/schema.cql
docker exec cassandra cqlsh -k fraud -e "DESCRIBE TABLES"

echo "=== 3/3 Elasticsearch index template ==="
./infra/elasticsearch/create_template.sh

echo "=== Tum semalar hazir ==="
