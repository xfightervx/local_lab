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
