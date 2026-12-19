#!/usr/bin/env bash
set -euo pipefail

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
export HOME="$work" IETS_CACHE_DIR="$work/iets" DISTRIBUTED_NIX_CAPACITY_DIR="$work/leases"
export DISTRIBUTED_NIX_CI_CONFIG='{"workers":2,"evalMemoryMiB":128}'
export NIX_REMOTE=daemon
export PATH="/opt/distributed-nix/bin:$PATH"

test "$(readlink -f "$(command -v nix)")" = "$(readlink -f "$(command -v distributed-nix)")"
test "$(readlink -f "$(command -v nix-fast-build)")" = "$(readlink -f "$(command -v distributed-nix)")"
test "$(nix --max-jobs 1 eval --raw --expr '"ok"')" = ok

mkdir src
cat >src/flake.nix <<'NIX'
{
  outputs = { self }: {
    checks.x86_64-linux.sample = derivation {
      name = "arc-sample";
      system = "x86_64-linux";
      builder = "/bin/sh";
      args = ["-ec" "echo ready > $out"];
    };
  };
}
NIX

src=$(nix store add-path --name source src)
flake="path:$src#checks.x86_64-linux"
check() {
  "$@" 2>&1 | tee log
  test "$(cat result-sample)" = ready
  rm result-sample
}
check nix-fast-build --no-nom --flake "$flake"
grep -q 'capacity iets:' log
grep -q 'capacity result-sample:' log
check distributed-nix ci --plan plan.json --flake "$flake"
check distributed-nix ci --plan plan.json --flake "$flake"
grep -q 'Reusing 1 checks' log
grep -q 'capacity result-sample: local hit' log
