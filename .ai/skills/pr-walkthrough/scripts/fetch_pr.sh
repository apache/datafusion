#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

# Downloads everything a PR walkthrough is built from into <workdir>:
#   pr.json, pr.diff, the PR's comments, reviews and line comments, the issues
#   it closes, and every changed file at the merge base (base/) and at the
#   PR head (head/). Rerun it after the PR is updated.

set -euo pipefail

usage() {
  echo "Usage: $(basename "$0") <PR number> <workdir> [owner/repo, default apache/datafusion]" >&2
  exit 1
}
[[ $# -ge 2 ]] || usage
PR="$1"
WORK="$2"
REPO="${3:-apache/datafusion}"

mkdir -p "$WORK"
cd "$WORK"

gh pr view "$PR" -R "$REPO" \
  --json number,title,url,author,body,state,createdAt,baseRefName,baseRefOid,headRefOid,files,commits,additions,deletions,closingIssuesReferences \
  > pr.json
gh pr diff "$PR" -R "$REPO" > pr.diff
gh api "repos/$REPO/issues/$PR/comments" --paginate --slurp | jq 'add // []' > issue_comments.json
gh api "repos/$REPO/pulls/$PR/comments" --paginate --slurp | jq 'add // []' > review_comments.json
gh api "repos/$REPO/pulls/$PR/reviews" --paginate --slurp | jq 'add // []' > reviews.json

HEAD_SHA=$(jq -r .headRefOid pr.json)
# The diff is against the merge base, not the base branch's current tip.
BASE_SHA=$(gh api "repos/$REPO/compare/$(jq -r .baseRefOid pr.json)...$HEAD_SHA" --jq .merge_base_commit.sha)
jq --arg b "$BASE_SHA" '. + {mergeBaseOid: $b}' pr.json > pr.json.tmp && mv pr.json.tmp pr.json

for n in $(jq -r '.closingIssuesReferences[]?.number' pr.json); do
  gh issue view "$n" -R "$REPO" --json number,title,body,url,author,createdAt,comments > "issue-$n.json"
done

fetch_file() { # <sha> <path> <out>
  mkdir -p "$(dirname "$3")"
  if ! gh api -H 'Accept: application/vnd.github.raw' "repos/$REPO/contents/$2?ref=$1" > "$3" 2>/dev/null; then
    rm -f "$3"
  fi
}

# For a renamed file, `gh pr diff` gives the old name in its `diff --git a/<old> b/<new>` line.
jq -r '.files[].path' pr.json | while read -r path; do
  old=$(awk -v p="b/$path" '/^diff --git / && $4 == p { sub(/^a\//, "", $3); print $3; exit }' pr.diff)
  fetch_file "$BASE_SHA" "${old:-$path}" "base/$path"
  fetch_file "$HEAD_SHA" "$path" "head/$path"
done

echo "PR #$PR: $(jq '.files | length' pr.json) files, $(jq length issue_comments.json) comments," \
  "$(jq length review_comments.json) line comments, $(jq length reviews.json) reviews -> $WORK" >&2
