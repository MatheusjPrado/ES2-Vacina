#!/bin/bash
# Aplica a senha do usuário analítico definida em POWERBI_PASSWORD (.env),
# substituindo a senha padrão criada em 04_access.sql.
set -e

if [ -n "${POWERBI_PASSWORD}" ]; then
    psql -v ON_ERROR_STOP=1 -v pw="${POWERBI_PASSWORD}" \
        --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" <<'EOSQL'
ALTER ROLE powerbi_vacinas WITH LOGIN PASSWORD :'pw';
EOSQL
fi
