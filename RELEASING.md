# Releasing and patching `pgflowrs`

Why the process looks like this, the threat model and the open findings: `docs/SUPPLY-CHAIN.md`.
The pipeline is `.github/workflows/release.yml`: tag `vX.Y.Z` -> `verify` -> `build` (from source,
`--locked`, pinned compiler and runner image) -> `attest` -> `publish` (waits for approval of the
`pypi` environment, PyPI trusted publishing) -> `github-release`. Started by hand
(`workflow_dispatch`) it is a **rehearsal**: `verify`, `build` and `attest` run, `publish` and
`github-release` never do.

`verify` catches **mistakes** (wrong tag, unreviewed commit, red CI, stale audit, unsigned tag). It is
**not** an authorization boundary: whoever can push a tag can also push a workflow file that has no
`verify`. What stops an attacker is outside the workflow: the tag and branch rulesets and the approval
of the `pypi` environment by a **second account** (`docs/SUPPLY-CHAIN.md` section 8, all REQUIRED).

## The 7-day clock

The consumer (a downstream application) quarantines every `pgflowrs` upload for 7 days and has **no standing
exemption**. The clock starts at the **PyPI upload time** of a release; it becomes adoptable 7 days
later, and every further upload restarts the clock for whoever wants "the latest".

* **Batch changes.** Do not ship a series of tiny releases: three releases in four days leave the
  consumer on the old version for 11 days. Collect fixes on `main`, release when there is a reason.
* A release made only to repair the previous one (bad wheel, missing file) is the expensive case:
  run the rehearsal below so it never happens.
* **CHANGELOG states the adoption date.** Under the version heading write one line:
  `Adoptable by quarantined consumers from 2026-12-17 (7 days after the PyPI upload).` Fill the date
  in right after the upload (`curl -s https://pypi.org/pypi/pgflowrs/X.Y.Z/json | jq -r '.urls[0].upload_time_iso_8601'`).
  Treat the first 7 days as the canary period: nobody quarantined adopts it, so a defect found in that
  window costs a yank (below) and a fixed release, not a production incident.
* A security fix is the one exception: see "Emergency path" below.

## One-time setup (owner, once)

REQUIRED before the first tag of the new pipeline, in this order; the exact clicks are in
`docs/SUPPLY-CHAIN.md` section 8: (1) tag rulesets for `v*` (immutable, and creation restricted to the maintainer), (2) branch ruleset for `main`, (3) a second
GitHub account on a hardware key as required reviewer of environment `pypi` (prevent self-review on,
admin bypass off), (4) deployment rule `v*` on that environment, (5) "require actions pinned to a full
SHA", (6) no PyPI API token anywhere (none in repository or environment secrets; revoke old ones on
pypi.org), (7) the PyPI trusted publisher
(owner `tuan3w`, repo `pgflowrs`, workflow `release.yml`, **environment `pypi`**; open the page again
and confirm the "Environment name" column shows `pypi`), (8) signing key and the
repository variable `RELEASE_TAGGER_EMAILS`, (9) private vulnerability reporting, (10) 2FA with hardware keys.

Until the trusted publisher exists, `publish` fails with an OIDC error before any upload (fail closed).
There is no token fallback.

### Signed tags, and the one documented escape

`verify` requires an annotated tag whose GitHub verification reason is `valid`, whose tagger e-mail is
in the repository variable `RELEASE_TAGGER_EMAILS` (comma separated) and whose target is the commit
that triggered the run. Set up: signing key (`git config gpg.format ssh; git config user.signingkey
~/.ssh/id_ed25519.pub; git config tag.gpgsign true`), the same public key uploaded to GitHub as a
*Signing key*, `user.email` equal to a verified e-mail of that account and listed in the variable.

The only override is the repository variable `ALLOW_UNSIGNED_TAG=true`. **Use it only for the very first
release, before keys exist, and delete it right after.** While it is set, anyone who can push a tag (or
steals a token that can) passes this check; the remaining defences are the tag ruleset and the second
reviewer. It does not relax the tag-equals-version, on-`main` and CI checks. Likewise
`ALLOW_STALE_AUDIT=true` waives the "last successful Audit run on main is younger than 8 days" check
(use it with a reason in the release notes; normally run `gh workflow run audit.yml --ref main`).

### Publishing is OIDC only

The `publish` job has one credential path: the trusted publisher with PEP 740 attestations. The earlier
stop-gap (`PYPI_PUBLISH_METHOD=token` and the `PYPI_API_TOKEN` secret) was removed once the publisher
was registered; v0.7.0 and v0.7.1 were uploaded that way and therefore carry no PyPI-side attestations
(their GitHub build provenance exists). Releases from 0.7.2 on carry both. If the publisher is ever
lost (project transferred, repository renamed), re-register it on pypi.org; do not reintroduce a token.

## Checklist

### Before the tag (on `main`, through a PR)

1. **Decide the release** (see "The 7-day clock"). Everything intended is merged; nothing half-done.
2. **Version**: `pgflowrs/pyproject.toml` `version` **and** `__version__` in
   `pgflowrs/src/pgflowrs/__init__.py` (a test fails when they differ), then `cd pgflowrs && uv lock` (the
   editable `pgflowrs` entry in `uv.lock` carries the version) and commit all three. The tag must equal
   this version; `release.yml` fails otherwise.
3. **CHANGELOG.md**: new section with the date, the changes, and the adoption-date line above.
4. **Lock files and generated files agree**: `cd pgflowrs && uv lock --check`; `cd engine && cargo metadata --locked --format-version 1 >/dev/null && (cd fuzz && cargo metadata --locked --format-version 1 >/dev/null) && (cd pyext && cargo metadata --locked --format-version 1 >/dev/null)`;
   `python tools/gen_notices.py` (rewrites `pgflowrs/THIRD-PARTY-NOTICES.txt` after any Cargo.lock change;
   CI and the release fail on a stale file) and `cmp LICENSE pgflowrs/LICENSE`.
5. **Audit green**: the `Audit` workflow on `main` (weekly run, or a push touching a lock file); `verify`
   fails when the last successful run on `main` is 8 or more days old. Refresh it:
   `gh workflow run audit.yml --ref main`. A `deny.toml` exception needs a reason, an advisory id and an
   expiry date (see "Patching"); do not release with an expired one.
6. **CI green on the exact commit that will be tagged**, as a push run on `main`:
   `gh run list --workflow ci.yml --event push --branch main --commit "$(git rev-parse HEAD)" --json conclusion,status`.
   `verify` re-checks exactly this, and that the commit is an ancestor of `origin/main`.
7. **Rehearse the pipeline** whenever `release.yml`, `tools/`, a lock file or a tool version changed, and
   always before the first release of a new pipeline:
   `gh workflow run release.yml --ref <branch> -f rehearsal=true`, then watch it. It runs `verify` (tag
   checks skipped, it prints the version it would release, CI of that commit must be green; a stale Audit
   only warns), `build` (the real build: pinned compiler, `--locked`, notices check, `check_dist.py`,
   `twine check`, SBOMs, checksums) and `attest` (it writes a real provenance attestation for the
   rehearsal files; its identity names the branch, never a tag, so it can never satisfy a release check),
   and uploads the `dist` and `release-meta` artifacts. `publish` and `github-release` are skipped,
   nothing reaches PyPI or the releases page. Download `dist` and run the checks of "After the upload"
   (3 and 4) on it. If GitHub refuses to dispatch a branch version of the workflow, merge to `main`
   first and dispatch from there (still publishes nothing).
   Optional, for a full publish rehearsal: a `testpypi` environment, a trusted publisher on
   test.pypi.org and a copy of the `publish` job with `repository-url: https://test.pypi.org/legacy/`
   (a user step; not required, not in the workflow).

### Tag and publish

8. **Signed, annotated tag on the merged `main` commit**:
   `git switch main && git pull --ff-only && git tag -s vX.Y.Z -m "pgflowrs X.Y.Z" && git push origin vX.Y.Z`
   (`git tag -v vX.Y.Z` must say `Good signature`). Never tag a commit that is not on `main`; never
   move or delete a pushed release tag (the tag ruleset forbids it).
9. **Approval of the `pypi` environment, by the second account.** The required reviewer is the second
   account (a stolen token of the first cannot approve its own deployment, which is the point of
   "prevent self-review"; with a single reviewer a stolen `repo`-scope token could approve through the API).
   Before approving, open the `build` job and read: `check_dist.py` (exactly one wheel and one sdist,
   only `libsqlahydrate.so` and optionally `pgflowrs_native.abi3.so`, no runtime dependency, platform tag
   exactly `manylinux_2_34_x86_64`), the `auditwheel show` output, `SHA256SUMS`, and that `attest` is
   green. Approve only a run of a tag **you** just pushed; an approval request you did not expect is the
   symptom of a compromised token or workflow: **reject** it and investigate. Remember `verify` passing
   proves nothing about who pushed the tag.
10. `publish` re-checks the digests the `build` job reported, re-runs `check_dist.py`, verifies the
    provenance attestations (`gh attestation verify --signer-workflow ... --source-ref refs/tags/vX.Y.Z`)
    and only then uploads. `github-release` creates the GitHub release with the wheel, the sdist,
    `SHA256SUMS` and the two CycloneDX SBOMs (`sqlahydrate.cdx.json`, `pgflowrs_native.cdx.json`).

### After the upload

11. **Smoke install from PyPI in a clean environment, no cache** (the file consumers get, not the CI artifact):
    ```sh
    V=X.Y.Z; rm -rf /tmp/smoke /tmp/smoke-dl
    python3 -m venv /tmp/smoke
    /tmp/smoke/bin/pip install --no-cache-dir --only-binary=:all: "pgflowrs==$V"   # "No matching distribution" in the first minute: the index lags the upload, retry
    env -u PGFLOWRS_LIB /tmp/smoke/bin/python -c "import importlib, pgflowrs, pgflowrs.dbapi; m = importlib.import_module('pgflowrs._lib'); m._lib(); print('ok', m._LIB_PATH)"
    ```
    With a database at hand also run one statement through `pgflowrs.dbapi.connect(...)`.
12. **The bytes match the build**:
    ```sh
    /tmp/smoke/bin/pip download --no-cache-dir --no-deps --only-binary=:all: "pgflowrs==$V" -d /tmp/smoke-dl
    gh release download "v$V" -R tuan3w/pgflowrs -p SHA256SUMS -D /tmp/smoke-dl
    (cd /tmp/smoke-dl && sha256sum --ignore-missing -c SHA256SUMS)
    ```
13. **Verify the attestations** (both must pass; the workflow and ref pins are what make a forged
    attestation from another workflow or branch fail):
    ```sh
    gh attestation verify /tmp/smoke-dl/pgflowrs-$V-*.whl --repo tuan3w/pgflowrs \
      --signer-workflow tuan3w/pgflowrs/.github/workflows/release.yml \
      --source-ref "refs/tags/v$V"                                                       # GitHub build provenance
    pip install pypi-attestations   # in a throwaway venv
    pypi-attestations verify pypi --repository https://github.com/tuan3w/pgflowrs \
      "pypi:pgflowrs-$V-py3-none-manylinux_2_34_x86_64.whl"                              # PEP 740, published to PyPI
    ```
    The first release made with trusted publishing is the first one that has a PEP 740 attestation;
    v0.7.0 and earlier have none.
14. **Write the adoption date** into the CHANGELOG (step "The 7-day clock") and tell the consumer's
    owner which version will be adoptable on which day.

### If something is wrong

* **Yank a bad release**: pypi.org -> project -> *Manage* -> release -> *Options* -> *Yank*, with a
  reason (there is no API for yanking). A yanked release is skipped by every resolver unless the
  requirement is an exact `==X.Y.Z` pin, so downstream **with `~=` ranges stops receiving it on the
  next resolve, but a lock file that already pins it keeps it**: the consumer must be told. Then:
  mark the GitHub release as a pre-release with a note, fix on `main`, release `X.Y.Z+1` (quarantine
  applies to the fix too; use the emergency path only for a security problem). Yank, do not delete:
  deleting breaks consumers' hash-pinned lock files and a file name can never be reused.
* **How downstream notices a yank**: PyPI marks it in the JSON/simple API (`yanked` with the reason);
  `uv lock --upgrade-package pgflowrs` and `pip install` stop selecting it, but an already-locked pin keeps
  working silently. So the owner **posts** it: a GitHub Security Advisory when it is a security problem, plus a
  direct message to the consumer's owner with version, reason, and the fixed version.
* **Publish an advisory** (a vulnerability in a released version): GitHub -> Security -> Advisories ->
  *New draft security advisory* (ecosystem `pip`, package `pgflowrs`, affected `>=A,<B`, patched `B`),
  request a CVE if warranted, publish it together with (or right after) the fixed release; add the
  CHANGELOG entry under "Security". For the Python ecosystem also open a PR to
  [`pypa/advisory-database`](https://github.com/pypa/advisory-database) so `pip-audit` and Dependabot see it.
* **Partial publish** (the wheel is on PyPI, the sdist is not, or the job died between the two uploads):
  never `skip-existing` (it would also hide an already-uploaded file that differs from what was built)
  and never re-tag. Re-running the failed `publish` job is only right when it failed *before* any
  upload (OIDC exchange, digest or attestation check). Otherwise: download the `dist` artifact of the
  run, check it against the digests in the `build` job outputs (`sha256sum -c`), and upload **only the
  missing file** by hand with `twine upload` and a project-scoped token created for this one upload
  (revoke it afterwards). That file has no PEP 740 attestation, only the GitHub one: say so in the
  release notes. Then do checklist steps 11-14 and run the `github-release` job if it did not run.
  A file already on PyPI can never be replaced: if it is wrong, yank the release and issue the next one.
* **A compromised release or token**: yank, revoke the PyPI token/publisher, rotate, publish the
  advisory, check `gh api repos/tuan3w/pgflowrs/actions/runs` for runs you did not start, and read the
  PyPI project's *Security history*.

## Patching: from advisory to released fix

Sources watched: the weekly `Audit` workflow (cargo-deny/RustSec, pip-audit), Dependabot security
alerts and updates (GitHub-side, already on), private vulnerability reports. Triage within one
business day: which crate, which lock file, is the vulnerable code compiled in (feature flags:
`cargo tree -e features -i <crate>`), is it reachable from our code (`grep`, `cargo tree -i`), is the
bytes-on-the-wire path attacker-controlled (a hostile server or a stored JSON value).

| Severity (after the reachability call) | Target: advisory published -> fixed version on PyPI | Quarantine |
|---|---|---|
| Critical, or high and reachable (memory safety on server-controlled data, code execution, credential leak) | **48 hours** | Emergency path below |
| High, not reachable; medium and reachable | **7 days** | Normal path (the consumer waits out its 7 days; the fix is *available* for adoption at day 7+7) |
| Medium not reachable, low | next planned release, at most **30 days** | Normal |
| Yanked dependency | next planned release, at most **14 days** | Normal |

Rules: the clock starts at the advisory's publication or our discovery, whichever is first; an
unreachable advisory that waits is recorded in `engine/deny.toml` `[advisories] ignore` with the id,
the reason (the reachability analysis in one sentence) and the fix; an exception is never open-ended
(remove it with the fix; the weekly run warns `advisory-not-detected` when it is stale). A
dependency bump is a Rust change: it needs `engine/check.py`, the Rust tests and the pytest suite like
any engine change, then the normal release checklist (the 48-hour target includes the pipeline's
approval step, so keep the owner reachable).

**How a patch release reaches the consumer.** The consumer pins with a compatible-release range
(`~=0.7.0`, i.e. `>=0.7.0,<0.8`): a patch release `0.7.1` is picked up by the next `uv lock --upgrade-package pgflowrs`
**once it is older than the quarantine** (7 days after the upload). An exact pin (`==0.7.0`) never moves by itself.
Patch releases therefore must not contain features: keep `0.7.x` to fixes so that the range is safe.

### Emergency path (security fix, consumer must not wait 7 days)

1. Release as above, but mark it in the CHANGELOG `Security` with the advisory id and "emergency
   exemption requested".
2. **Announce**: to the consumer's owner/approver (the person who may waive the quarantine), with the
   advisory, the affected versions, the fixed version, whether it is reachable in their usage, and the
   upload time.
3. **The exemption is explicit, dated and commented in the consumer's repository**, approved by a
   named person there (not by the author of the pgflowrs change alone), e.g. in the consumer's
   `pyproject.toml`:
   ```toml
   [tool.uv]
   # QUARANTINE EXEMPTION 2026-12-12, approved by <name>: pgflowrs 0.7.1 fixes <advisory id>.
   # Remove this line on or after 2026-12-19 (the 7 days have passed) or at the next lock refresh.
   exclude-newer-package = { pgflowrs = "2026-12-12T12:00:00Z" }
   ```
   (the `--exclude-newer-package` flag exists in uv 0.12.3; use the equivalent of the consumer's own
   quarantine mechanism). The timestamp is the pgflowrs upload time, so the exemption admits that
   file and nothing newer. Verify the artifact before adopting it: steps 12-13 of the checklist
   (sha256 against `SHA256SUMS`, `gh attestation verify`, `pypi-attestations verify`); an emergency is
   exactly when an attacker would like the quarantine skipped.
4. The consumer removes the exemption when its date passes; the owner of pgflowrs checks the advisory
   is published and closes the loop in the CHANGELOG.

## Maintenance calendar

* **Weekly**: merge the grouped Dependabot PRs after they pass CI and `Audit` (the 7-day cooldown is already applied); read the `Audit` result.
* **Quarterly**: review **GitHub Actions major bumps by hand** (Dependabot's `cooldown` cannot delay majors for this ecosystem; its weekly PR still waits the 7-day default) and bump what Dependabot cannot see: `RUST_TOOLCHAIN` in `ci.yml` and `release.yml` (check the release notes, release a patch version built with the new compiler only through the normal checklist), `CARGO_DENY_*`, `ACTIONLINT_*`, `ZIZMOR_*` (download, compare with the upstream checksum/attestation, update the sha256 in `audit.yml`), `CARGO_CYCLONEDX_*` in `release.yml`, the digest of the `ghcr.io/pypa/gh-action-pypi-publish` image that the pinned action runs (`docs/SUPPLY-CHAIN.md` section 10; compare it with the previous one), the `dtolnay/rust-toolchain` commit SHA (take a `master` commit older than 7 days), and `tools/ci/*.txt` when Dependabot has not (`uv pip compile tools/ci/X.in --universal --python-version 3.12 --generate-hashes --no-header --no-annotate --exclude-newer <today-7d> -o tools/ci/X.txt`; installs use `--only-binary=:all:`, so a pin without a wheel fails loudly; whether Dependabot rewrites the hashes is UNVERIFIED, a red PR there means regenerate).
* **Per release**: checklist above.
