#!/bin/sh
# Run once, by the official image's entrypoint, when it makes the cluster: kyber in the database POSTGRES_DB names.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -c "CREATE EXTENSION IF NOT EXISTS kyber"
