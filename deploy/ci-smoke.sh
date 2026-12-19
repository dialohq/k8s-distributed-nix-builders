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
jq -erj '.bash' /etc/distributed-nix/runtime.json >src/bash-path
cat >src/flake.nix <<'NIX'
{
  outputs = { self }: let
    bash = builtins.readFile ./bash-path;
    sample = name: derivation {
      inherit name;
      system = "x86_64-linux";
      builder = "/bin/sh";
      args = ["-ec" "echo ready > $out"];
    };
  in {
    devShells.x86_64-linux.sample = derivation {
      name = "arc-shell";
      system = "x86_64-linux";
      builder = builtins.appendContext "${bash}/bin/bash" { ${bash}.path = true; };
      outputs = [ "out" ];
      TEST_MARKER = "from devShell";
    };
    checks.x86_64-linux = {
      sample = sample "arc-sample";
      other = sample "arc-other";
    };
  };
}
NIX

src=$(nix store add-path --name source src)
distributed-nix develop "path:$src#sample" --command bash -ec \
  'test "$TEST_MARKER" = "from devShell" && test "$1" = "two words"' _ 'two words'
if distributed-nix develop "path:$src#sample" --command bash -c 'exit 42'; then
  exit 1
else
  test "$?" -eq 42
fi
flake="path:$src#checks.x86_64-linux"
check() {
  "$@" 2>&1 | tee log
  test "$(cat result-sample)" = ready
  test "$(cat result-other)" = ready
  rm result-sample result-other
}
check nix-fast-build --no-nom --flake "$flake"
grep -q 'capacity iets:' log
grep -q 'capacity result-sample:' log
export DISTRIBUTED_NIX_CI_CONFIG='{"workers":4,"evalMemoryMiB":128,"baseMemoryMiB":128,"selectedChecks":["sample"],"requiredChecks":["other"]}'
check distributed-nix ci --plan plan.json --flake "$flake" --base-flake "$flake"
grep -q 'capacity iets-selected:' log
grep -q 'capacity iets-base:' log
check distributed-nix ci --plan plan.json --flake "$flake" --base-flake "$flake"
grep -q 'Reusing 2 checks' log
grep -q 'capacity result-sample: local hit' log
grep -q 'capacity result-other: local hit' log
