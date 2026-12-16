#!/usr/bin/env bash
# What a release of this commit must satisfy, checked before anything is built: release.yml's first job.
#
#   .github/scripts/release-check.sh publish|dry-run
#
# Prints the version on stdout's last line. With publish, any failed check fails the script; with dry-run, each is reported as a warning and the dry run goes on, since a dry run is meant to prove the rest of the workflow from a branch, a private repository or a release candidate.
# Needs the dispatch commit's history, GH_TOKEN with actions: read, GITHUB_REPOSITORY, GITHUB_REF and GITHUB_SHA.
set -euo pipefail
mode="${1:?publish or dry-run}"
root="$(cd "$(dirname "$0")/../.." && pwd)"
failed=0
refuse() {
  if [ "$mode" = publish ]; then echo "::error::$1"; failed=1; else echo "::warning::(a release would refuse this) $1"; fi
}

# The workflow and publishing scripts come from the dispatch. Read the package files at the same commit the builders will check out.
sha="${RELEASE_SHA:-$GITHUB_SHA}"
if ! [[ "$sha" =~ ^[0-9a-f]{40}$ ]] || [ "$(git -C "$root" cat-file -t "$sha")" != commit ] || ! git -C "$root" merge-base --is-ancestor "$sha" "$GITHUB_SHA"; then
  echo "::error::expected the full SHA of a commit in the history of $GITHUB_SHA"
  exit 1
fi
source_file() { git -C "$root" show "$sha:$1"; }
control="$(source_file extension/kyber.control | sed -n "s/^default_version = '\(.*\)'/\1/p")"
meta="$(source_file extension/META.json | jq -r .version)"
provides="$(source_file extension/META.json | jq -r .provides.kyber.version)"
npm="$(source_file kybersql/package.json | jq -r .version)"
deb_ver="$(source_file packaging/pgdg/debian/changelog | sed -n '1s/^kyber (\([^)-]*\)-[^)]*).*/\1/p')"
proxy="$(source_file proxy/Cargo.toml | sed -n 's/^version = "\(.*\)"/\1/p')"
echo "kyber.control $control, META.json $meta (provides $provides), kybersql $npm, debian/changelog $deb_ver, kyber-proxy $proxy"
# The version has to agree everywhere, and a version is never published twice: these refuse in a dry run too.
[ "$control" = "$meta" ] && [ "$meta" = "$provides" ] && [ "$provides" = "$npm" ] && [ "$npm" = "$deb_ver" ] && [ "$deb_ver" = "$proxy" ] || { echo "::error::the versions disagree"; exit 1; }
version="$control"
git -C "$root" cat-file -e "$sha:extension/sql/kyber--$version.sql" || { echo "::error::no extension/sql/kyber--$version.sql"; exit 1; }
[ "$(source_file kybersql/package.json | jq -r .private)" != true ] || { echo "::error::kybersql/package.json is private"; exit 1; }

[ "$GITHUB_REF" = refs/heads/main ] || refuse "a release runs from main, and this is $GITHUB_REF"
[ "$(gh api "repos/$GITHUB_REPOSITORY" --jq .private)" = false ] || refuse "$GITHUB_REPOSITORY is private: npm's provenance needs a public repository, and so do the release's links"
if git ls-remote --exit-code --tags "https://github.com/$GITHUB_REPOSITORY" "refs/tags/v$version" > /dev/null 2>&1 \
  || gh api "repos/$GITHUB_REPOSITORY/git/ref/tags/v$version" > /dev/null 2>&1; then
  refuse "v$version is already tagged"
fi
# A green matrix on the dispatch commit does not qualify a different release commit.
passed="$(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/matrix.yml/runs?head_sha=$sha&status=success&per_page=1" --jq .total_count)"
if [ "$passed" -gt 0 ]; then echo "the gate passed on $sha"; else refuse "the gate (matrix.yml) has no successful run on $sha"; fi
# A release may go out while Postgres 19 is a candidate: its image is then tagged by that candidate (19rc2), not 19.
pg19="$(sed -n 's/^  PG19_TAG: //p' "$root/.github/workflows/packages.yml")"
case "$pg19" in *rc* | *beta*) echo "::notice::Postgres 19 is $pg19: its image is tagged $pg19, not 19" ;; esac

[ "$failed" = 0 ] || exit 1
echo "$version"
