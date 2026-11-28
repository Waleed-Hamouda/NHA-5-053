#!/usr/bin/env bash
# Writes the git-ignored credential files from the Codespaces secrets.
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p keys
if [ ! -f keys/airflow_passwords.json ]; then
  python3 -c 'import json, secrets; print(json.dumps({"admin": secrets.token_urlsafe(12), "team": secrets.token_urlsafe(12)}))' > keys/airflow_passwords.json
fi
chmod 666 keys/airflow_passwords.json   # the api-server opens it read-write

missing=()
for v in SNOWFLAKE_ACCOUNT SNOWFLAKE_USER SNOWFLAKE_PRIVATE_KEY_B64; do
  [ -n "${!v:-}" ] || missing+=("$v")
done
if [ ${#missing[@]} -gt 0 ]; then
  echo "Missing Codespaces secrets: ${missing[*]}"
  exit 0
fi

echo "$SNOWFLAKE_PRIVATE_KEY_B64" | base64 -d > keys/rsa_key.p8
chmod 644 keys/rsa_key.p8   # readable by the astro user inside the Airflow containers

cat > .env <<ENV
SNOWFLAKE_ACCOUNT=$SNOWFLAKE_ACCOUNT
SNOWFLAKE_USER=$SNOWFLAKE_USER
SNOWFLAKE_ROLE=ACCOUNTADMIN
SNOWFLAKE_WAREHOUSE=IOT_WH
SNOWFLAKE_DATABASE=IOT_DB
SNOWFLAKE_SCHEMA=RAW
SNOWFLAKE_PRIVATE_KEY_FILE=keys/rsa_key.p8

KAFKA_SERVERS=localhost:19092
KAFKA_TOPIC=sensor-readings
KAFKA_GROUP_ID=snowflake-consumer-group

TELEGRAM_BOT_TOKEN=${TELEGRAM_BOT_TOKEN:-}
TELEGRAM_CHAT_ID=${TELEGRAM_CHAT_ID:-}
ENV

cat > airflow/.env <<ENV
AIRFLOW_CONN_SNOWFLAKE_DEFAULT='{"conn_type": "snowflake", "login": "$SNOWFLAKE_USER", "schema": "RAW", "extra": {"account": "$SNOWFLAKE_ACCOUNT", "warehouse": "IOT_WH", "database": "IOT_DB", "role": "ACCOUNTADMIN", "authenticator": "SNOWFLAKE_JWT", "private_key_file": "/usr/local/airflow/keys/rsa_key.p8"}}'
TELEGRAM_BOT_TOKEN=${TELEGRAM_BOT_TOKEN:-}
TELEGRAM_CHAT_ID=${TELEGRAM_CHAT_ID:-}
ENV

echo "Wrote keys/rsa_key.p8, .env, airflow/.env"
