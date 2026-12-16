#!/usr/bin/env bash
# Fails when an example requires a version of laravel-nats other than the
# latest release tag on origin. An example that uses the code in this
# repository through a replace directive must require the latest release
# too, so that it is ready to drop the replace when a release has its
# features.
set -euo pipefail

cd "$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
module=github.com/danielmichaels/laravel-nats

latest=$(git ls-remote --tags --refs origin 'v*' | sed 's|.*refs/tags/||' |
	grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | sort -V | tail -n 1)
if [[ -z $latest ]]; then
	echo "::error::origin has no release tag"
	exit 1
fi
echo "The latest release is $latest."

failed=0
for mod in examples/*/go.mod; do
	dir=$(dirname "$mod")
	json=$(go mod edit -json "$mod")
	required=$(jq -r --arg m "$module" '.Require[]? | select(.Path == $m) | .Version' <<<"$json")
	replaced=$(jq -r --arg m "$module" '.Replace[]? | select(.Old.Path == $m) | .New.Path' <<<"$json")
	if [[ $required == "$latest" ]]; then
		continue
	fi
	failed=1
	if [[ -n $replaced ]]; then
		echo "::error file=$mod::$dir requires $module ${required:-at no version}, not $latest. Change its require to $latest in go.mod, and drop its replace directive if $latest has the features it uses."
	else
		echo "::error file=$mod::$dir requires $module ${required:-at no version}, not $latest. Run go get $module@$latest and go mod tidy in $dir."
	fi
done
exit "$failed"
