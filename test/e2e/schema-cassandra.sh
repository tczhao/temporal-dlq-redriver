#!/bin/sh
set -eu

cql() {
  temporal-cassandra-tool --ep cassandra "$@"
}

cql create -k temporal --rf 1
cql -k temporal setup-schema -v 0.0
cql -k temporal update-schema --schema-name cassandra/temporal
