#!/usr/bin/env bash
# Pre-flight checks of .github/workflows/release.yml (job `verify`).
#
# These catch MISTAKES (wrong tag, unreviewed commit, red CI, stale audit). They are not an
# authorization boundary: whoever can push a tag can also edit the workflow that runs. The boundary
# is the repository rulesets and the approval of the `pypi` environment (docs/SUPPLY-CHAIN.md, 8).
#
# Inputs (environment): EVENT (push | workflow_dispatch), TAG (ref name), SHA (commit), REPO
# (owner/name), GH_TOKEN, and the repository variables RELEASE_TAGGER_EMAILS (comma separated),
# ALLOW_UNSIGNED_TAG, ALLOW_STALE_AUDIT. On workflow_dispatch (a rehearsal) tag-only checks are
# skipped and the audit freshness check only warns.
set -euo pipefail

: "${EVENT:?}" "${SHA:?}" "${REPO:?}"
TAG="${TAG:-}"
ALLOW_UNSIGNED_TAG="${ALLOW_UNSIGNED_TAG:-}"
ALLOW_STALE_AUDIT="${ALLOW_STALE_AUDIT:-}"
RELEASE_TAGGER_EMAILS="${RELEASE_TAGGER_EMAILS:-}"
MAX_AUDIT_AGE_DAYS=8

fail() { echo "::error::$*"; exit 1; }
warn() { echo "::warning::$*"; }

declared="$(python3 -c 'import tomllib; print(tomllib.load(open("pgflowrs/pyproject.toml", "rb"))["project"]["version"])')"
echo "pyproject.toml version: $declared"
echo "commit: $SHA"

if [ "$EVENT" = "push" ]; then
  [ -n "$TAG" ] || fail "no tag name"
  [ "${TAG#v}" = "$declared" ] || fail "tag $TAG does not match pyproject.toml version $declared"

  git merge-base --is-ancestor "$SHA" origin/main \
    || fail "$SHA is not an ancestor of origin/main: release only commits that went through main"

  ref="$(gh api "repos/$REPO/git/ref/tags/$TAG" --jq '.object.type + " " + .object.sha')"
  object_type="${ref% *}"
  object_sha="${ref#* }"
  if [ "$object_type" = "tag" ]; then
    tag_json="$(gh api "repos/$REPO/git/tags/$object_sha")"
    target_type="$(jq -r '.object.type' <<<"$tag_json")"
    target_sha="$(jq -r '.object.sha' <<<"$tag_json")"
    [ "$target_type" = "commit" ] && [ "$target_sha" = "$SHA" ] \
      || fail "annotated tag $TAG targets $target_type $target_sha, not the triggering commit $SHA"
    verified="$(jq -r '.verification.verified' <<<"$tag_json")"
    reason="$(jq -r '.verification.reason' <<<"$tag_json")"
    email="$(jq -r '.tagger.email' <<<"$tag_json")"
    signature_ok=false
    if [ "$verified" = "true" ] && [ "$reason" = "valid" ]; then
      IFS=',' read -r -a allowed <<<"$RELEASE_TAGGER_EMAILS"
      for candidate in "${allowed[@]}"; do
        candidate="${candidate//[[:space:]]/}"
        if [ -n "$candidate" ] && [ "${candidate,,}" = "${email,,}" ]; then signature_ok=true; fi
      done
    fi
    echo "tag $TAG: verified=$verified reason=$reason tagger=$email signature_ok=$signature_ok"
  else
    [ "$object_sha" = "$SHA" ] || fail "tag $TAG points at $object_sha, not the triggering commit $SHA"
    signature_ok=false
    echo "tag $TAG is a lightweight tag (no signature possible)"
  fi
  if [ "$signature_ok" != "true" ]; then
    if [ "$ALLOW_UNSIGNED_TAG" = "true" ]; then
      warn "ALLOW_UNSIGNED_TAG=true: releasing without a valid signature from an allowlisted tagger. Use this for the first release only, then delete the variable."
    else
      fail "tag $TAG is not a signed annotated tag with verification.reason=valid by a tagger listed in the repository variable RELEASE_TAGGER_EMAILS (see RELEASING.md, 'Signed tags')"
    fi
  fi

  ci_runs="$(gh run list --repo "$REPO" --workflow ci.yml --event push --branch main --commit "$SHA" --status success --json databaseId --jq length)"
  [ "$ci_runs" -ge 1 ] || fail "no successful push CI run on main for $SHA"
else
  echo "rehearsal on $EVENT: version $declared would be released as tag v$declared; tag, ancestry and signature checks skipped"
  ci_runs="$(gh run list --repo "$REPO" --workflow ci.yml --commit "$SHA" --status success --json databaseId --jq length)"
  [ "$ci_runs" -ge 1 ] || fail "no successful CI run for $SHA (push this branch or open a PR first)"
fi

last_audit="$(gh run list --repo "$REPO" --workflow audit.yml --branch main --status success --limit 1 --json createdAt --jq '.[0].createdAt // empty' || true)"
audit_problem=""
if [ -z "$last_audit" ]; then
  audit_problem="no successful audit.yml run on main"
else
  age_days="$(( ( $(date +%s) - $(date -d "$last_audit" +%s) ) / 86400 ))"
  echo "last successful Audit run on main: $last_audit ($age_days days ago)"
  if [ "$age_days" -ge "$MAX_AUDIT_AGE_DAYS" ]; then
    audit_problem="the last successful audit.yml run on main is $age_days days old (limit $MAX_AUDIT_AGE_DAYS); run: gh workflow run audit.yml --ref main"
  fi
fi
if [ -n "$audit_problem" ]; then
  if [ "$EVENT" != "push" ] || [ "$ALLOW_STALE_AUDIT" = "true" ]; then
    warn "$audit_problem"
  else
    fail "$audit_problem (override, with a reason in the release notes: repository variable ALLOW_STALE_AUDIT=true)"
  fi
fi

echo "verify: ok"
