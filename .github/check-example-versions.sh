#!/usr/bin/env bash
# Fails when an example requires a version of laravel-nats other than the
# latest release tag on origin, or replaces it with the code in this
# repository, or when it fails go vet. The examples show what users install,
# so an example of a new feature waits for the release that has it.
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
	if [[ -n $replaced ]]; then
		failed=1
		echo "::error file=$mod::$dir replaces $module with the code at $replaced, but examples use a release, so drop the replace directive, and show a new feature after the release that has it."
	fi
	if [[ $required != "$latest" ]]; then
		failed=1
		echo "::error file=$mod::$dir requires $module ${required:-at no version}, not $latest. Run .github/bump-examples.sh $latest."
	fi
	if ! (cd "$dir" && go vet ./...); then
		failed=1
		echo "::error file=$mod::go vet failed in $dir."
	fi
done
exit "$failed"
