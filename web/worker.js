// Runs the Faultline core (Rust compiled to WebAssembly) off the main thread.
// Protocol: postMessage({id, cmd, body}) -> {id, ok, value} or {id, ok:false, error}.

const CMD = { run: 0, stateAt: 1, shrink: 2, random: 3, fingerprint: 4, meta: 5, judge: 6, mc: 7, explain: 8, check: 9 };
let x = null;
const enc = new TextEncoder();
const dec = new TextDecoder();

const ready = (async () => {
  const res = await fetch(new URL('./faultline.wasm?v=51', import.meta.url));
  const { instance } = await WebAssembly.instantiateStreaming(res, {});
  x = instance.exports;
})();

function call(cmd, body) {
  const bytes = enc.encode(typeof body === 'string' ? body : JSON.stringify(body));
  const ptr = x.fl_alloc(bytes.length);
  new Uint8Array(x.memory.buffer, ptr, bytes.length).set(bytes);
  const n = x.fl_call(cmd, ptr, bytes.length);
  x.fl_free(ptr, bytes.length);
  const v = JSON.parse(dec.decode(new Uint8Array(x.memory.buffer, x.fl_out_ptr(), n)));
  if (v && v.error) throw new Error(v.error);
  return v;
}

// Bug hunt: try seeds until one fails, reporting progress.
function hunt(id, { from, count, bug, profile, protocol }) {
  for (let seed = from; seed < from + count; seed++) {
    const scenario = call(CMD.random, { seed, bug, profile });
    if (protocol === 'vr') scenario.protocol = 'vr';
    else if (protocol === 'raft') delete scenario.protocol;
    const r = call(CMD.judge, scenario);
    self.postMessage({ id, progress: { seed, events: r.events, verdict: r.verdict } });
    if (r.verdict === 'fail') return { seed, scenario, judged: r };
  }
  return null;
}

self.onmessage = async (e) => {
  const { id, cmd, body } = e.data;
  try {
    await ready;
    let value;
    if (cmd === 'hunt') value = hunt(id, body);
    else value = call(CMD[cmd], body);
    self.postMessage({ id, ok: true, value });
  } catch (err) {
    self.postMessage({ id, ok: false, error: String(err && err.message || err) });
  }
};
