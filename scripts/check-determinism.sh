#!/usr/bin/env bash
# Same seed, same run: native and WebAssembly builds must produce byte-identical event streams,
# and both must match the committed golden fingerprints. `--bless` rewrites the golden file.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release -q -p faultline-cli
cargo build --release -q --target wasm32-unknown-unknown -p faultline-wasm
native=$(./target/release/faultline fingerprints --seeds 0..40)
wasm=$(node scripts/wasm-fingerprints.mjs target/wasm32-unknown-unknown/release/faultline_wasm.wasm 0 40)
if [[ "${1:-}" == "--bless" ]]; then
  echo "$native" > docs/results/fingerprints.txt
  echo "blessed $(wc -l < docs/results/fingerprints.txt) fingerprints"
fi
diff <(echo "$native") <(echo "$wasm") && echo "native == wasm"
diff <(echo "$native") docs/results/fingerprints.txt && echo "native == golden ($(uname -s) $(uname -m))"
