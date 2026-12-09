#!/bin/sh
set -eu

: "${PGHOST:?Set the PostgreSQL host}"
: "${PGPASSWORD:?Set the PostgreSQL bootstrap credential}"
: "${ORDERS_DB_RUNTIME_PASSWORD:?Set the orders runtime credential}"
: "${ORDERS_DB_MIGRATOR_PASSWORD:?Set the orders migrator credential}"
: "${INVENTORY_DB_RUNTIME_PASSWORD:?Set the inventory runtime credential}"
: "${INVENTORY_DB_MIGRATOR_PASSWORD:?Set the inventory migrator credential}"

# Do not reuse credentials across trust boundaries.
for credential in "$ORDERS_DB_RUNTIME_PASSWORD" "$ORDERS_DB_MIGRATOR_PASSWORD" \
    "$INVENTORY_DB_RUNTIME_PASSWORD" "$INVENTORY_DB_MIGRATOR_PASSWORD"; do
    if [ "$credential" = "$PGPASSWORD" ]; then
        echo "Application credentials must differ from the bootstrap credential." >&2
        exit 1
    fi
done
if [ "$ORDERS_DB_RUNTIME_PASSWORD" = "$ORDERS_DB_MIGRATOR_PASSWORD" ] ||
   [ "$ORDERS_DB_RUNTIME_PASSWORD" = "$INVENTORY_DB_RUNTIME_PASSWORD" ] ||
   [ "$ORDERS_DB_RUNTIME_PASSWORD" = "$INVENTORY_DB_MIGRATOR_PASSWORD" ] ||
   [ "$ORDERS_DB_MIGRATOR_PASSWORD" = "$INVENTORY_DB_RUNTIME_PASSWORD" ] ||
   [ "$ORDERS_DB_MIGRATOR_PASSWORD" = "$INVENTORY_DB_MIGRATOR_PASSWORD" ] ||
   [ "$INVENTORY_DB_RUNTIME_PASSWORD" = "$INVENTORY_DB_MIGRATOR_PASSWORD" ]; then
    echo "Application credentials must be distinct." >&2
    exit 1
fi

export PGCONNECT_TIMEOUT=5
script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
psql -X -q --set=ON_ERROR_STOP=1 --dbname=postgres --file="$script_dir/provision.sql"

verify_login() {
    role=$1
    password=$2
    own_database=$3
    other_database=$4

    if ! PGPASSWORD=$password psql -X -qAt --no-password --username="$role" \
        --dbname="$own_database" --command='SELECT 1' >/dev/null 2>&1; then
        echo "Could not authenticate $role on $own_database. Check credentials and existing cluster configuration." >&2
        exit 1
    fi
    for denied_database in "$other_database" postgres template1 template0; do
        if PGPASSWORD=$password psql -X -qAt --no-password --username="$role" \
            --dbname="$denied_database" --command='SELECT 1' >/dev/null 2>&1; then
            echo "Unexpected access for $role on $denied_database." >&2
            exit 1
        fi
    done
}

verify_login orders_runtime "$ORDERS_DB_RUNTIME_PASSWORD" orders_db inventory_db
verify_login orders_migrator "$ORDERS_DB_MIGRATOR_PASSWORD" orders_db inventory_db
verify_login inventory_runtime "$INVENTORY_DB_RUNTIME_PASSWORD" inventory_db orders_db
verify_login inventory_migrator "$INVENTORY_DB_MIGRATOR_PASSWORD" inventory_db orders_db
echo "PostgreSQL databases and login isolation verified."