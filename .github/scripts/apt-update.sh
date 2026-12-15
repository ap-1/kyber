#!/usr/bin/env bash
# apt-get update on a GitHub-hosted Ubuntu runner, for the packages a job installs.
#
#   .github/scripts/apt-update.sh
#
# The runner's image brings Microsoft's repository, which no package a job installs comes from. When it answers 403, as it did on
# 2026-12-15, the update fails for every other repository too, and the job with it: its sources go first.
set -euo pipefail
for source in /etc/apt/sources.list.d/*; do
  [ -f "$source" ] && grep -q "packages.microsoft.com" "$source" && sudo rm -f "$source"
done
sudo apt-get update -qq -o Acquire::Retries=5
