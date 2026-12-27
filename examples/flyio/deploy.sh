#!/bin/bash
set -e

# Nextmini Fly.io Deployment Script
# This script automates the deployment of Nextmini to Fly.io

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

echo "==================================="
echo "Nextmini Fly.io Deployment"
echo "==================================="
echo ""

# Check if flyctl is installed
if ! command -v flyctl &> /dev/null; then
    echo "❌ Error: flyctl is not installed"
    echo "Install: https://fly.io/docs/hands-on/install-flyctl/"
    exit 1
fi

# Check if logged in
if ! flyctl auth whoami &> /dev/null; then
    echo "❌ Error: Not logged in to Fly.io"
    echo "Run: flyctl auth login"
    exit 1
fi

echo "✅ flyctl installed and authenticated"
echo ""

# Configuration
read -p "Database app name [nextmini-db]: " DB_APP_NAME
DB_APP_NAME=${DB_APP_NAME:-nextmini-db}

read -p "Controller app name [nextmini-controller]: " CONTROLLER_APP_NAME
CONTROLLER_APP_NAME=${CONTROLLER_APP_NAME:-nextmini-controller}

read -p "Region [iad]: " REGION
REGION=${REGION:-iad}

NUM_NODES=2  # Matches the explicit routes in controller-config.toml.
if [[ ! $DB_APP_NAME =~ ^[a-z0-9][a-z0-9-]*$ || ! $CONTROLLER_APP_NAME =~ ^[a-z0-9][a-z0-9-]*$ ]]; then
    echo "Provide valid app names." >&2
    exit 1
fi
echo "The controller and nodes need IPv4 connectivity. IPv6-only private DNS will not work."

echo ""
echo "Configuration:"
echo "  Database:   $DB_APP_NAME"
echo "  Controller: $CONTROLLER_APP_NAME"
echo "  Region:     $REGION"
echo "  Nodes:      $NUM_NODES"
echo ""
read -p "Continue? (y/n): " -n 1 -r
echo
[[ ! $REPLY =~ ^[Yy]$ ]] && exit 0

# ============================================================
# Step 1: PostgreSQL Database
# ============================================================
echo ""
echo "Step 1: PostgreSQL Database"
echo "----------------------------"

# Never delete or reuse an existing app. Creation must succeed for this run.
create_database() {
    echo "Creating PostgreSQL database..."
    flyctl postgres create \
        --name "$DB_APP_NAME" \
        --region "$REGION" \
        --initial-cluster-size 1 \
        --vm-size shared-cpu-2x \
        --volume-size 1

    echo "⏳ Waiting for database to be ready..."
    sleep 10

    echo "Creating user 'pgusr' and database 'nextmini'..."
    echo -e "CREATE USER pgusr WITH PASSWORD 'pgpwrd' SUPERUSER;\nCREATE DATABASE nextmini OWNER pgusr;\n\\q" | \
        flyctl postgres connect -a "$DB_APP_NAME"
}
create_database

# ============================================================
# Step 2: Controller
# ============================================================
echo ""
echo "Step 2: Controller"
echo "------------------"

flyctl apps create "$CONTROLLER_APP_NAME"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$REPO_ROOT"

# Keep the checked-in templates unchanged, including on a failed deployment.
sed "s/nextmini-db.internal/$DB_APP_NAME.internal/" \
    "$SCRIPT_DIR/controller-config.toml" > "$tmp/controller-config.toml"

deploy() {
    local app=$1 role=$2 config=$3
    sed -e '/^\[build\]/,/^$/d' \
        -e "s|^app = .*|app = \"$app\"|" \
        -e "s|^primary_region = .*|primary_region = \"$REGION\"|" \
        -e "s|local_path = .*|local_path = \"$config\"|" \
        "$SCRIPT_DIR/fly.$role.toml" > "$tmp/fly.toml"
    flyctl deploy --app "$app" --config "$tmp/fly.toml" \
        --dockerfile "$SCRIPT_DIR/Dockerfile.$role" --ha=false --no-public-ips
}

deploy "$CONTROLLER_APP_NAME" controller "$tmp/controller-config.toml"

for ((i=1; i<=NUM_NODES; i++)); do
    app="$CONTROLLER_APP_NAME-node-$i"
    flyctl apps create "$app"
    sed -e "s/^node_id = .*/node_id = $i/" \
        -e "s/nextmini-controller.internal/$CONTROLLER_APP_NAME.internal/" \
        "$SCRIPT_DIR/node-config.toml" > "$tmp/node-config.toml"
    deploy "$app" dataplane "$tmp/node-config.toml"
done
