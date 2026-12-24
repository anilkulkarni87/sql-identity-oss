#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
APP_DIR="${REPO_ROOT}/deployment/snowflake/native_app"
PYTHON_DIR="${APP_DIR}/python"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

echo "1. Checking required Native App artifacts..."
for required in manifest.yml snowflake.yml setup_script.sql spcs_spec.yaml README.md; do
  if [ ! -f "${APP_DIR}/${required}" ]; then
    echo "Error: missing required artifact ${APP_DIR}/${required}" >&2
    exit 1
  fi
done

echo "2. Building sql-identity-resolution wheel..."
if python3 -m build --version >/dev/null 2>&1; then
  python3 -m build --wheel --outdir "${TMP_DIR}" "${REPO_ROOT}"
else
  python3 -m pip wheel --no-deps --wheel-dir "${TMP_DIR}" "${REPO_ROOT}"
fi

WHEEL_PATH="$(find "${TMP_DIR}" -maxdepth 1 -name 'sql_identity_resolution-*.whl' | head -n 1)"
if [ -z "${WHEEL_PATH}" ]; then
  echo "Error: built wheel not found in ${TMP_DIR}" >&2
  exit 1
fi

echo "3. Staging wheel to ${PYTHON_DIR}/sql_identity_resolution.whl..."
mkdir -p "${PYTHON_DIR}"
cp "${WHEEL_PATH}" "${PYTHON_DIR}/sql_identity_resolution.whl"

echo "Done! Next step:"
echo "  cd deployment/snowflake/native_app && snow app run"
