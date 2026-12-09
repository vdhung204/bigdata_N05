#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
JAR="${AQ_JDBC_JAR:-$HOME/bigdata-install/jdbc/mysql-connector-j-8.0.33.jar}"
test -f "$JAR"
if [[ -z "${AQ_JDBC_PASSWORD:-}" ]]; then
    AQ_JDBC_PASSWORD=$(cat "$HOME/.config/air_quality/jdbc_password")
fi
export AQ_JDBC_PASSWORD
BUILD=$(mktemp -d)
trap 'rm -rf "$BUILD"; unset AQ_JDBC_PASSWORD' EXIT
javac -source 8 -target 8 -d "$BUILD" JdbcToHdfs.java
java -cp "$BUILD:$JAR" JdbcToHdfs
