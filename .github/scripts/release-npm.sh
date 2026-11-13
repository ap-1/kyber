#!/usr/bin/env bash
# Stages the packed kybersql on npm through OIDC trusted publishing, for a maintainer to approve with two-factor authentication: nothing is installable until then. Modelled on colinhacks/reylo's npm-stage-publish.sh.
#
#   .github/scripts/release-npm.sh publish|dry-run <kybersql .tgz> <version>
#
# The trusted publisher on kybersql is stage-only, so this job's credential can put a version in npm's staged queue and nothing else. Idempotent: a version npm already serves is skipped, and one already staged makes `npm stage publish` refuse, which counts as success. The dry run runs `npm publish --dry-run` on the same tarball, which contacts nothing.
set -euo pipefail
mode="${1:?publish or dry-run}"
tgz="${2:?the packed kybersql}"
version="${3:?the version}"

packed="$(tar -xOzf "$tgz" package/package.json | jq -r '"\(.name)@\(.version) private=\(.private // false)"')"
[ "$packed" = "kybersql@$version private=false" ] || { echo "::error::$tgz holds $packed, not kybersql@$version"; exit 1; }

if curl -sf "https://registry.npmjs.org/kybersql/$version" > /dev/null; then
  echo "kybersql@$version is already on the registry"
  exit 0
fi
echo "dist-tags now: $(curl -sf https://registry.npmjs.org/-/package/kybersql/dist-tags || echo none)"

if [ "$mode" = dry-run ]; then
  npm publish --dry-run --access public --tag latest "$tgz"
  echo "a release would run: npm stage publish --provenance --access public --tag latest $(basename "$tgz")"
  exit 0
fi

out="$(mktemp)"
trap 'rm -f "$out"' EXIT
# verbose, because npm reports a failed OIDC token exchange only at that level and otherwise falls through to a bare E401
if npm stage publish --loglevel verbose --provenance --access public --tag latest "$tgz" > "$out" 2>&1; then
  cat "$out"
  exit 0
fi
cat "$out"
if grep -qiE 'already (been )?staged|staged version|E409|EPUBLISHCONFLICT|previously published' "$out"; then
  echo "kybersql@$version is already staged"
  exit 0
fi
echo "::error::staging kybersql@$version failed"
exit 1
