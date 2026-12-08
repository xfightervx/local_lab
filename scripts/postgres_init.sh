#!/bin/bash

set -euo pipefail

# This was removed since there is no .env inside the contianer which stop
# the script because we have set -u , uncomment if exectuted in the host machine
# set -a
# source .env
# set +a


psql -v ON_ERROR_STOP=1 \
    --username "$POSTGRES_USER" \
    -v analytics_db="$ANALYTICS_DB" \
    -v warehouse_db="$WAREHOUSE_DB" \
    -v dev_user="$DEV_USER" \
    -v dev_password="$DEV_PASSWORD" <<-'EOSQL'
    CREATE USER :"dev_user" WITH ENCRYPTED PASSWORD :'dev_password';
    CREATE DATABASE :"warehouse_db";
    CREATE DATABASE :"analytics_db";
    GRANT ALL PRIVILEGES ON DATABASE :"warehouse_db" TO :"dev_user";
    GRANT ALL PRIVILEGES ON DATABASE :"analytics_db" TO :"dev_user";
EOSQL

psql -d "$ANALYTICS_DB"\
    -v ON_ERROR_STOP=1\
    -f /docker-entrypoint-initdb.d/init/00_schema.sql\
    -U "$POSTGRES_USER"

# Database-level GRANT ALL doesn't cover schemas/tables, so give dev_user
# access to stg (existing tables + anything created later by POSTGRES_USER)
psql -d "$ANALYTICS_DB" \
    -v ON_ERROR_STOP=1 \
    --username "$POSTGRES_USER" \
    -v dev_user="$DEV_USER" <<-'EOSQL'
    GRANT USAGE, CREATE ON SCHEMA stg TO :"dev_user";
    GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA stg TO :"dev_user";
    ALTER DEFAULT PRIVILEGES IN SCHEMA stg GRANT ALL PRIVILEGES ON TABLES TO :"dev_user";
EOSQL
