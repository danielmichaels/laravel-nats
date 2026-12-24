# Contributing

## Example recordings

When the code of an example changes, CI records its demo again and commits it to the pull request. A new version in `go.mod` doesn't start a recording. If a release changes what an example prints, record it yourself with `.github/demos/demos.sh record <example>`. Examples use the latest release, never the code on `main`. CI fails when an example requires another version, has a `replace` directive, or doesn't build, so show a new feature in an example after the release that has it. When you push a release tag, a workflow opens a pull request that moves the examples to it, runs CI on it, and merges it. If the release changed the API, that workflow fails and the pull request stays open: push the fix to its branch and merge it.
