// Load the Faultline WASM core in Node with the same JSON protocol the lab's worker uses.
import { readFile } from 'node:fs/promises';

export async function core(path = new URL('../web/faultline.wasm', import.meta.url)) {
  const { instance } = await WebAssembly.instantiate(await readFile(path), {});
  const x = instance.exports;
  const enc = new TextEncoder();
  const dec = new TextDecoder();
  const CMD = { run: 0, stateAt: 1, shrink: 2, random: 3, fingerprint: 4, meta: 5, judge: 6, mc: 7, explain: 8 };
  return function call(cmd, body) {
    const bytes = enc.encode(typeof body === 'string' ? body : JSON.stringify(body));
    const ptr = x.fl_alloc(bytes.length);
    new Uint8Array(x.memory.buffer, ptr, bytes.length).set(bytes);
    const n = x.fl_call(CMD[cmd], ptr, bytes.length);
    x.fl_free(ptr, bytes.length);
    const v = JSON.parse(dec.decode(new Uint8Array(x.memory.buffer, x.fl_out_ptr(), n)));
    if (v && v.error) throw new Error(v.error);
    return v;
  };
}
