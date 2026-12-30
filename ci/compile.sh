#!/usr/bin/env bash
# Regenerate ci/requirements-ci-<python>.txt from ci/requirements-ci.in, one
# file per Python version tested in CI, using the official Airflow
# constraints. Requires uv and curl.
set -euo pipefail
cd "$(dirname "$0")"

AIRFLOW_VERSION=3.4.1
PYTHON_VERSIONS=(3.11 3.12 3.13 3.14)

# Lowest patch release to resolve for: the project requires 3.11.5+ (soupsieve,
# which the Amazon provider brings in, needs it); the others start at x.0.
declare -A MIN_PATCH=([3.11]=3.11.5 [3.12]=3.12.0 [3.13]=3.13.0 [3.14]=3.14.0)

constraints="$(mktemp)"
trap 'rm -f "$constraints"' EXIT

for python_version in "${PYTHON_VERSIONS[@]}"; do
  # The constraints of Airflow 3.4.1 pin pyarrow 25.0.1, which has a known
  # vulnerability (CVE-2026-111497). Without that line, requirements-ci.in sets the
  # version. Remove the filter when Airflow's constraints have pyarrow 26.0.1 or later.
  curl -fsSL "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${python_version}.txt" |
    grep -v '^pyarrow==' >"$constraints"
  uv pip compile requirements-ci.in \
    --python-version "${MIN_PATCH[$python_version]}" \
    --constraint "$constraints" \
    --no-header --no-annotate \
    --output-file "requirements-ci-${python_version}.txt"
done
