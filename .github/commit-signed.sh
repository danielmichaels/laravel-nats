#!/usr/bin/env bash
# Commits the staged changes to BRANCH on GitHub with the createCommitOnBranch
# mutation, so GitHub signs the commit and the signature rule of the default
# branch accepts it. A git push from a workflow makes an unsigned commit.
# BRANCH must exist on GitHub at the commit that HEAD is at.
#
#   commit-signed.sh BRANCH MESSAGE
set -euo pipefail

branch=${1:?usage: commit-signed.sh BRANCH MESSAGE}
message=${2:?usage: commit-signed.sh BRANCH MESSAGE}
repo=${GITHUB_REPOSITORY:?set GITHUB_REPOSITORY to owner/name}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

: >"$work/additions"
git diff --cached --name-only --diff-filter=d | while read -r path; do
	base64 -w0 "$path" >"$work/contents"
	jq -nc --arg path "$path" --rawfile contents "$work/contents" \
		'{path: $path, contents: $contents}' >>"$work/additions"
done
git diff --cached --name-only --diff-filter=D | jq -Rc '{path: .}' >"$work/deletions"

jq -n \
	--slurpfile additions "$work/additions" \
	--slurpfile deletions "$work/deletions" \
	--arg branch "$branch" --arg repo "$repo" \
	--arg head "$(git rev-parse HEAD)" --arg message "$message" '{
	query: "mutation($input: CreateCommitOnBranchInput!) { createCommitOnBranch(input: $input) { commit { oid url } } }",
	variables: {input: {
		branch: {repositoryNameWithOwner: $repo, branchName: $branch},
		expectedHeadOid: $head,
		message: {headline: $message},
		fileChanges: {additions: $additions, deletions: $deletions}
	}}
}' >"$work/request.json"

gh api graphql --input "$work/request.json" --jq '.data.createCommitOnBranch.commit.url'
