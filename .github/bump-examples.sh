#!/usr/bin/env bash
# Moves every example, and the install lines of the README, to the release
# VERSION, such as v0.3.1. It drops the replace directives of the examples,
# because the release has the code of the repository.
#
#   bump-examples.sh VERSION
set -euo pipefail

version=${1:?usage: bump-examples.sh VERSION}
module=github.com/danielmichaels/laravel-nats
cd "$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"

for mod in examples/*/go.mod; do
	dir=$(dirname "$mod")
	echo "==> $dir"
	(
		cd "$dir"
		go mod edit -dropreplace "$module"
		go get "$module@$version"
		go mod tidy
		go vet ./...
	)
done

framework=$(go mod edit -json | jq -r '.Require[] | select(.Path == "go.laravel.com") | .Version')
sed -i -E \
	-e "s|($module@)v[0-9]+\.[0-9]+\.[0-9]+|\1$version|g" \
	-e "s|^laravel-nats v[0-9.]+ works with Laravel for Go .* and includes |laravel-nats $version works with Laravel for Go $framework and includes |" \
	README.md
