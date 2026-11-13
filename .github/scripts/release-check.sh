#!/usr/bin/env bash
# What a release of this commit must satisfy, checked before anything is built: release.yml's first job.
#
#   .github/scripts/release-check.sh publish|dry-run
#
# Prints the version on stdout's last line. With publish, any failed check fails the script; with dry-run, each is reported as a warning and the dry run goes on, since a dry run is meant to prove the rest of the workflow from a branch, a private repository or a release candidate.
# Needs GH_TOKEN with actions: read, and GITHUB_REPOSITORY, GITHUB_REF and GITHUB_SHA, as on a runner.
set -euo pipefail
mode="${1:?publish or dry-run}"
root="$(cd "$(dirname "$0")/../.." && pwd)"
failed=0
refuse() {
  if [ "$mode" = publish ]; then echo "::error::$1"; failed=1; else echo "::warning::(a release would refuse this) $1"; fi
}

control="$(sed -n "s/^default_version = '\(.*\)'/\1/p" "$root/extension/kyber.control")"
meta="$(jq -r .version "$root/extension/META.json")"
provides="$(jq -r .provides.kyber.version "$root/extension/META.json")"
npm="$(jq -r .version "$root/kybersql/package.json")"
echo "kyber.control $control, META.json $meta (provides $provides), kybersql $npm"
# The version has to agree everywhere, and a version is never published twice: these refuse in a dry run too.
[ "$control" = "$meta" ] && [ "$meta" = "$provides" ] && [ "$provides" = "$npm" ] || { echo "::error::the versions disagree"; exit 1; }
version="$control"
[ -f "$root/extension/sql/kyber--$version.sql" ] || { echo "::error::no extension/sql/kyber--$version.sql"; exit 1; }
[ "$(jq -r .private "$root/kybersql/package.json")" != true ] || { echo "::error::kybersql/package.json is private"; exit 1; }

[ "$GITHUB_REF" = refs/heads/main ] || refuse "a release runs from main, and this is $GITHUB_REF"
[ "$(gh api "repos/$GITHUB_REPOSITORY" --jq .private)" = false ] || refuse "$GITHUB_REPOSITORY is private: npm's provenance needs a public repository, and so do the release's links"
if git ls-remote --exit-code --tags "https://github.com/$GITHUB_REPOSITORY" "refs/tags/v$version" > /dev/null 2>&1 \
  || gh api "repos/$GITHUB_REPOSITORY/git/ref/tags/v$version" > /dev/null 2>&1; then
  refuse "v$version is already tagged"
fi
# The 22-job gate passed on this very commit: a push to integration-* or a dispatch on main or next.
passed="$(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/matrix.yml/runs?head_sha=$GITHUB_SHA&status=success&per_page=1" --jq .total_count)"
if [ "$passed" -gt 0 ]; then echo "the gate passed on $GITHUB_SHA"; else refuse "the gate (matrix.yml) has no successful run on $GITHUB_SHA"; fi
# Images and .deb files are built on Postgres 19's release, not a candidate.
pg19="$(sed -n 's/^  PG19_TAG: //p' "$root/.github/workflows/packages.yml")"
case "$pg19" in *rc* | *beta*) refuse "the images' Postgres 19 is still $pg19 (PG19_TAG in packages.yml)" ;; esac
grep -q '~rc\|~beta' "$root/.github/scripts/install-postgres.sh" && refuse "CI's Postgres 19 is still a candidate (.github/scripts/install-postgres.sh)"

[ "$failed" = 0 ] || exit 1
echo "$version"
