#!/bin/bash
# Runs once, on first start of the postgres container.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -c "CREATE DATABASE deptrack;"
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname deptrack -f /schema/schema.sql
