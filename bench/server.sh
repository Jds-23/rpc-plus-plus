#!/usr/bin/env bash
# Runs the rpc-plus-plus load tests on a fresh Ubuntu 24.04 server and packs the results.
#
#   scp -r bench ubuntu@<server-ip>:
#   ssh ubuntu@<server-ip>
#   tmux new -s bench          # keeps the run alive if SSH drops
#   bash bench/server.sh
#
# Environment:
#   REF=main          git ref of rpc-plus-plus to build
#   PROXY_CPUS=0-3    CPUs the proxy may use; the load generator gets the others
#   QUICK=1           2 s per run, to check the setup
set -euo pipefail

REF=${REF:-main}
REPO=${REPO:-https://github.com/Jds-23/rpc-plus-plus.git}
export PROXY_CPUS=${PROXY_CPUS:-0-3}
WORK=${WORK:-$HOME/rpcpp-bench}
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
export OUT_DIR=$WORK/results-$STAMP
SUDO=""
[ "$(id -u)" -ne 0 ] && SUDO=sudo

mkdir -p "$WORK/bin" "$OUT_DIR"
exec > >(tee -a "$OUT_DIR/server.log") 2>&1

FREE_KB=$(df -Pk "$WORK" | awk 'NR == 2 {print $4}')
if [ "$FREE_KB" -lt $((5 * 1024 * 1024)) ]; then
	echo "only $((FREE_KB / 1024 / 1024)) GB free under $WORK, and the builds need about 5 GB. Give the server a disk of 20 GB or more." >&2
	exit 1
fi

echo "== packages"
$SUDO apt-get update -qq
DEBIAN_FRONTEND=noninteractive $SUDO apt-get install -y -qq build-essential pkg-config curl git jq procps iproute2 util-linux tmux >/dev/null

echo "== rust"
if ! command -v cargo >/dev/null 2>&1; then
	[ -x "$HOME/.cargo/bin/cargo" ] || curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal >/dev/null
	# shellcheck disable=SC1091
	. "$HOME/.cargo/env"
fi
cargo --version

echo "== rpc-plus-plus $REF"
if [ ! -d "$WORK/src/.git" ]; then
	git clone -q "$REPO" "$WORK/src"
fi
git -C "$WORK/src" fetch -q origin
git -C "$WORK/src" checkout -q --detach "origin/$REF" 2>/dev/null || git -C "$WORK/src" checkout -q --detach "$REF"
COMMIT=$(git -C "$WORK/src" rev-parse --short HEAD)
echo "commit $COMMIT"
(cd "$WORK/src" && cargo build --release -q -p rpc-plus-plus -p xtask)
cp "$WORK/src/target/release/rpc-plus-plus" "$WORK/bin/rpc-plus-plus"
XTASK=$WORK/src/target/release/xtask

echo "== pool-256 variant"
POOL_LINE='const POOL_MAX_IDLE_PER_HOST: usize = 32;'
if grep -qF "$POOL_LINE" "$WORK/src/src/upstream/mod.rs"; then
	rm -rf "$WORK/src-pool256"
	git -C "$WORK/src" worktree prune
	git -C "$WORK/src" worktree add -q --detach "$WORK/src-pool256" HEAD
	sed -i "s/$POOL_LINE/const POOL_MAX_IDLE_PER_HOST: usize = 256;/" "$WORK/src-pool256/src/upstream/mod.rs"
	(cd "$WORK/src-pool256" && CARGO_TARGET_DIR="$WORK/target-pool256" cargo build --release -q -p rpc-plus-plus)
	cp "$WORK/target-pool256/release/rpc-plus-plus" "$WORK/bin/rpc-plus-plus-pool256"
else
	echo "POOL_MAX_IDLE_PER_HOST is no longer 32 at $COMMIT, skipping the variant"
fi

echo "== kernel settings"
# Linux reuses TIME_WAIT ports for loopback only (tcp_tw_reuse=2). Production traffic to a
# remote upstream gets no reuse, so turn it off to match.
$SUDO sysctl -qw net.ipv4.tcp_tw_reuse=0 || echo "could not set tcp_tw_reuse, keeping $(cat /proc/sys/net/ipv4/tcp_tw_reuse)"
ulimit -n 65535 2>/dev/null || ulimit -n "$(ulimit -Hn)"
echo "tcp_tw_reuse=$(cat /proc/sys/net/ipv4/tcp_tw_reuse) port_range=$(tr '\t' '-' < /proc/sys/net/ipv4/ip_local_port_range) nofile=$(ulimit -n) proxy_cpus=$PROXY_CPUS"

echo "== runs"
export BENCH_SHA=$COMMIT
export PROXY_BIN=$WORK/bin/rpc-plus-plus
"$XTASK" bench --group core --tag core
"$XTASK" bench --group fleet --tag fleet
if [ -x "$WORK/bin/rpc-plus-plus-pool256" ]; then
	PROXY_BIN=$WORK/bin/rpc-plus-plus-pool256 "$XTASK" bench --group core --tag pool256 --only B256,B,C
fi

echo "== results"
ls -l "$OUT_DIR"/results-*.json
{
	echo "commit=$COMMIT"
	uname -a
	lscpu | grep -E 'Model name|^CPU\(s\)|Thread|Core|Socket|MHz' || true
	free -g | head -2
} > "$OUT_DIR/machine.txt"
TARBALL=$HOME/rpcpp-results-$(hostname)-$STAMP.tar.gz
tar -czf "$TARBALL" -C "$WORK" "$(basename "$OUT_DIR")"
echo
echo "results: $TARBALL"
echo "copy them to your laptop with:  scp ubuntu@<server-ip>:$TARBALL ."
