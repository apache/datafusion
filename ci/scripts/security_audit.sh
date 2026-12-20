#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

# With `AUDIT_BASE_REF` set to a git revision, a PR fails only if it adds a
# vulnerable dependency: the script fails only on vulnerabilities that the base
# `Cargo.lock` does not already have. Without it, the script audits the whole
# root `Cargo.lock` with `cargo audit`. Pushes to `main` run without
# `AUDIT_BASE_REF`, so `main` keeps failing until someone fixes the lockfile.
# The "Security audit" GitHub workflow runs this script the same way.

set -euo pipefail

SCRIPT_NAME="$(basename "${BASH_SOURCE[0]}")"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"

if ! command -v cargo-audit &> /dev/null; then
  echo "[${SCRIPT_NAME}] cargo-audit is required. Install it with: cargo install cargo-audit --locked" >&2
  exit 1
fi

cd "${ROOT_DIR}"

if [[ -z "${AUDIT_BASE_REF:-}" ]]; then
  echo "[${SCRIPT_NAME}] \`cargo audit\`"
  cargo audit
  exit 0
fi

if ! command -v jq &> /dev/null; then
  echo "[${SCRIPT_NAME}] jq is required when AUDIT_BASE_REF is set" >&2
  exit 1
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

git show "${AUDIT_BASE_REF}:Cargo.lock" > "${TMP_DIR}/Cargo.lock"

# `cargo audit` exits non-zero when it finds vulnerabilities, so its exit
# status is ignored. A report without a vulnerabilities list means the audit
# itself failed (for example, the advisory database fetch failed).
vulnerability_ids() {
  local report
  report="$(cargo audit --json --file "$1" "${@:2}" || true)"
  if ! jq -e '.vulnerabilities.list | type == "array"' <<< "${report}" > /dev/null 2>&1; then
    echo "[${SCRIPT_NAME}] cargo audit produced no valid report for $1" >&2
    exit 1
  fi
  jq -r '.vulnerabilities.list[].advisory.id' <<< "${report}" | sort -u
}

base_ids="$(vulnerability_ids "${TMP_DIR}/Cargo.lock")"
# `--no-fetch` makes the head audit use the same advisory database as the base audit.
head_ids="$(vulnerability_ids Cargo.lock --no-fetch)"
new_ids="$(comm -13 <(echo "${base_ids}") <(echo "${head_ids}") | sed '/^$/d')"

if [[ -n "${base_ids}" ]]; then
  echo "[${SCRIPT_NAME}] Vulnerabilities already present in ${AUDIT_BASE_REF} (not failing this check):"
  echo "${base_ids}"
fi

if [[ -n "${new_ids}" ]]; then
  echo "[${SCRIPT_NAME}] New vulnerabilities compared with ${AUDIT_BASE_REF}:" >&2
  echo "${new_ids}" >&2
  cargo audit --no-fetch || true
  exit 1
fi

echo "[${SCRIPT_NAME}] No new vulnerabilities compared with ${AUDIT_BASE_REF}"
