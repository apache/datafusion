#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

# Audits the root `Cargo.lock` with `cargo audit`, the same way the
# "Security audit" GitHub workflow does.
#
# With `AUDIT_BASE_REF` set to a git revision, the script fails only on
# vulnerabilities that the base `Cargo.lock` does not already have. A PR then
# fails only if it adds a vulnerable dependency. Pushes to `main` run without
# `AUDIT_BASE_REF`, so `main` keeps failing until someone fixes the lockfile.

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

# `cargo audit` exits non-zero when it finds vulnerabilities, so the exit
# status is ignored and the JSON report decides the result.
vulnerability_ids() {
  cargo audit --json --file "$1" | jq -r '.vulnerabilities.list[].advisory.id' | sort -u
}

base_ids="$(vulnerability_ids "${TMP_DIR}/Cargo.lock" || true)"
head_ids="$(vulnerability_ids Cargo.lock || true)"
new_ids="$(comm -13 <(echo "${base_ids}") <(echo "${head_ids}") | sed '/^$/d')"

if [[ -n "${base_ids}" ]]; then
  echo "[${SCRIPT_NAME}] Vulnerabilities already present in ${AUDIT_BASE_REF} (not failing this check):"
  echo "${base_ids}"
fi

if [[ -n "${new_ids}" ]]; then
  echo "[${SCRIPT_NAME}] New vulnerabilities compared with ${AUDIT_BASE_REF}:" >&2
  echo "${new_ids}" >&2
  cargo audit || true
  exit 1
fi

echo "[${SCRIPT_NAME}] No new vulnerabilities compared with ${AUDIT_BASE_REF}"
