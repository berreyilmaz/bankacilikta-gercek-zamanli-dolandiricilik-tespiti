#!/bin/bash
curl -s -X PUT "localhost:9200/_index_template/transactions-template" \
  -H "Content-Type: application/json" \
  -d @infra/elasticsearch/transactions_template.json
echo
