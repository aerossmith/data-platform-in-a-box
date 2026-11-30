#!/bin/sh
set -eu
curl -fsS -X PUT -H 'Content-Type: application/json' --data-binary @/config/ilm-policy.json http://elasticsearch:9200/_ilm/policy/dpib-logs
curl -fsS -X PUT -H 'Content-Type: application/json' --data-binary @/config/index-template.json http://elasticsearch:9200/_index_template/dpib-logs
