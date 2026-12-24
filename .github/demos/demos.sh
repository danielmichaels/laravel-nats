#!/usr/bin/env bash
# Records the terminal demo of each example, in examples/NAME/demo.
#
#   demos.sh stale           Print the examples whose demo is stale.
#   demos.sh record [NAME]…  Record the demos of the examples named, or of
#                            every stale one.
#
# A demo is stale when the hash of its inputs is not the one that
# demo/inputs.hash keeps from its last recording. The inputs are the files
# of the example, except its README, its recording, go.mod, and go.sum. When
# a new version of a dependency, or a change in this directory, should show
# in a demo, name the example to record it.
#
# To record, demos.sh sources demo/setup.sh, which lays out the processes of
# the example in a tmux session, one pane each, and starts them. Then vhs
# runs demo/demo.tape, which attaches to the session and types in its
# panes. Recording needs go, tmux, vhs 2, and ffmpeg, and uv for the events
# example. Every example serves on port 8000, so it records one at a time.
set -euo pipefail

root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
cd "$root"
unset TMUX

inputs_hash() {
	local files
	files=$(git ls-files --cached --others --exclude-standard -- "examples/$1" |
		grep -vxE "examples/$1/(README\.md|go\.mod|go\.sum|demo/demo\.gif|demo/inputs\.hash)" | LC_ALL=C sort)
	paste -d ' ' <(git hash-object --stdin-paths <<<"$files") <(echo "$files") | git hash-object --stdin
}

stale() {
	local mod name
	for mod in examples/*/go.mod; do
		name=$(basename "$(dirname "$mod")")
		if [[ "$(cat "examples/$name/demo/inputs.hash" 2>/dev/null)" != "$(inputs_hash "$name")" ]]; then
			echo "$name"
		fi
	done
}

tmux() { command tmux -L demo "$@"; }

ports_in_use() {
	local port
	for port in 8000 8001 4222; do
		if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
			echo "$port"
		fi
	done
}

# The functions below are for demo/setup.sh. Panes count from 0, top down.

heights=()

# pane TITLE [PERCENT] adds a pane below the others.
pane() {
	if ((${#heights[@]})); then
		tmux split-window -v -t demo -c "$PWD"
	fi
	tmux select-pane -t demo -T "$1"
	heights+=("${2:-}")
}

# run PANE COMMAND types the command in the pane and presses Enter.
run() { tmux send-keys -t "demo:0.$1" -l "$2" && tmux send-keys -t "demo:0.$1" Enter; }

# prefill PANE COMMAND types the command in the pane, for the tape to press
# Enter.
prefill() { tmux send-keys -t "demo:0.$1" -l "$2"; }

# wait_for PANE REGEX [SECONDS] waits until the pane shows a line that
# matches the extended regex.
wait_for() {
	local deadline=$((SECONDS + ${3:-180}))
	until tmux capture-pane -p -J -S - -t "demo:0.$1" | grep -qE -- "$2"; do
		if ((SECONDS > deadline)); then
			echo "pane $1 did not show /$2/ in ${3:-180}s:" >&2
			tmux capture-pane -p -J -S - -t "demo:0.$1" >&2
			return 1
		fi
		sleep 0.5
	done
}

record() {
	local name=$1 dir=$root/examples/$1 hash busy i layout=()
	if [[ ! -f $dir/demo/setup.sh || ! -f $dir/demo/demo.tape ]]; then
		echo "examples/$name has no demo/setup.sh and demo/demo.tape" >&2
		return 1
	fi
	busy=$(ports_in_use)
	if [[ -n $busy ]]; then
		echo "ports in use: $busy. Stop what uses them, and record again." >&2
		return 1
	fi
	hash=$(inputs_hash "$name")
	git clean -fdqX -- "$dir"

	echo "==> recording examples/$name"
	trap 'tmux kill-server 2>/dev/null || true' EXIT
	tmux kill-server 2>/dev/null || true
	tmux -f "$root/.github/demos/tmux.conf" new-session -d -s demo -x 160 -y 48 -c "$dir"
	heights=()
	pushd "$dir" >/dev/null
	# shellcheck source=/dev/null
	source demo/setup.sh
	popd >/dev/null

	# The window takes the size of the vhs terminal when the tape attaches,
	# so the panes take their heights then.
	for i in "${!heights[@]}"; do
		if [[ -n ${heights[$i]} ]]; then
			layout+=("resize-pane -t demo:0.$i -y ${heights[$i]}%")
		fi
	done
	if ((${#layout[@]})); then
		tmux set-hook -t demo client-attached "$(printf '%s ; ' "${layout[@]}")"
	fi
	tmux select-pane -t "demo:0.$((${#heights[@]} - 1))"

	(cd "$dir/demo" && rm -f demo.gif && vhs -q demo.tape)
	[[ -s $dir/demo/demo.gif ]]
	echo "$hash" >"$dir/demo/inputs.hash"

	tmux kill-server
	trap - EXIT
	for i in $(seq 60); do
		[[ -z $(ports_in_use) ]] && break
		sleep 0.5
	done
	git clean -fdqX -- "$dir"
	echo "<== recorded examples/$name/demo/demo.gif"
}

case ${1:-} in
stale)
	stale
	;;
record)
	shift
	if (($# == 0)); then
		set -- $(stale)
	fi
	for name; do
		record "$name"
	done
	;;
*)
	sed -n '2,6p' "$0" >&2
	exit 2
	;;
esac
