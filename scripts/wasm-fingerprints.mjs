// Prints the same lines as `faultline fingerprints`, computed by the WebAssembly build.
// Usage: node scripts/wasm-fingerprints.mjs path/to/faultline_wasm.wasm [lo] [hi]
import { readFile } from 'node:fs/promises';

const [wasmPath, lo = '0', hi = '40'] = process.argv.slice(2);
const { instance } = await WebAssembly.instantiate(await readFile(wasmPath), {});
const x = instance.exports;
const enc = new TextEncoder();
const dec = new TextDecoder();

function call(cmd, obj) {
  const bytes = enc.encode(typeof obj === 'string' ? obj : JSON.stringify(obj));
  const ptr = x.fl_alloc(bytes.length);
  new Uint8Array(x.memory.buffer, ptr, bytes.length).set(bytes);
  const n = x.fl_call(cmd, ptr, bytes.length);
  x.fl_free(ptr, bytes.length);
  const out = dec.decode(new Uint8Array(x.memory.buffer, x.fl_out_ptr(), n));
  const v = JSON.parse(out);
  if (v.error) throw new Error(v.error);
  return v;
}

// Same profiles as golden_profile in crates/faultline-cli/src/main.rs.
const golden = (seed) => (seed < 24 ? ['mixed', 'membership', 'lease'][seed % 3] : ['txn', 'vr'][seed % 2]);
for (let seed = Number(lo); seed < Number(hi); seed++) {
  const name = golden(seed);
  const scenario = call(3, { seed, profile: name });
  const r = call(4, scenario);
  console.log(`${seed} ${name} ${r.fingerprint} ${r.events}`);
}
