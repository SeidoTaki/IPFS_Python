#!/usr/bin/env bash
set -euo pipefail

# Usage:
#   ./scripts/add_node.sh <node-id> <host-port> [bootstrap-url]
#
# Example:
#   ./scripts/add_node.sh node-3 8004 http://ipfs-python-node-1:8000
#   ./scripts/add_node.sh node-4 8005 http://ipfs-python-node-2:8000

if [[ $# -lt 2 || $# -gt 3 ]]; then
  echo "Usage: $0 <node-id> <host-port> [bootstrap-url]"
  exit 1
fi

NODE_ID="$1"
HOST_PORT="$2"
BOOTSTRAP_URL="${3:-http://ipfs-python-node-1:8000}"

if [[ ! "$NODE_ID" =~ ^[a-zA-Z0-9][a-zA-Z0-9_-]*$ ]]; then
  echo "Error: node-id may contain only letters, digits, '_' and '-'."
  exit 1
fi

if [[ ! "$HOST_PORT" =~ ^[0-9]+$ ]] || (( HOST_PORT < 1 || HOST_PORT > 65535 )); then
  echo "Error: host-port must be an integer from 1 to 65535."
  exit 1
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

CONTAINER_NAME="ipfs-python-${NODE_ID}"
NODE_URL="http://${CONTAINER_NAME}:8000"

if docker container inspect "$CONTAINER_NAME" >/dev/null 2>&1; then
  echo "Error: container ${CONTAINER_NAME} already exists."
  exit 1
fi

echo "Building the node image if necessary..."
docker compose build ipfs-node-1

echo "Starting ${NODE_ID} on host port ${HOST_PORT}..."
docker compose run -d \
  --no-deps \
  --name "$CONTAINER_NAME" \
  --publish "${HOST_PORT}:8000" \
  --env "NODE_ID=${NODE_ID}" \
  --env "NODE_URL=${NODE_URL}" \
  --env "IPFS_PEER=${BOOTSTRAP_URL}" \
  ipfs-node-1

echo
echo "Node container: ${CONTAINER_NAME}"
echo "Node API:       http://localhost:${HOST_PORT}"
echo "Bootstrap:      ${BOOTSTRAP_URL}"
echo
echo "Check discovery with:"
echo "  curl http://localhost:${HOST_PORT}/health"
