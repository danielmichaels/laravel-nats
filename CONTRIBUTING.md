# Contributing

## Example recordings

When an example changes, CI records its demo again and commits it to the pull request. To record one yourself, run `.github/demos/demos.sh record <example>`. Examples use the latest release, never the code on `main`. CI fails when an example requires another version or has a `replace` directive, so show a new feature in an example after the release that has it. When you push a release tag, a workflow opens a pull request that moves the examples to it.
