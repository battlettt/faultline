// The lab's three example histories, run through the WebAssembly build: each must get its answer.
import { readFileSync } from 'node:fs';

const js = readFileSync('web/app.js', 'utf8');
const src = js.match(/const SAMPLES = (\{[\s\S]*?\n\});/)[1];
const samples = new Function(`return ${src}`)();
const { instance } = await WebAssembly.instantiate(readFileSync('web/faultline.wasm'), {});
const x = instance.exports;
const check = (text) => {
  const b = new TextEncoder().encode(JSON.stringify({ text }));
  const p = x.fl_alloc(b.length);
  new Uint8Array(x.memory.buffer, p, b.length).set(b);
  const n = x.fl_call(9, p, b.length);
  x.fl_free(p, b.length);
  return JSON.parse(new TextDecoder().decode(new Uint8Array(x.memory.buffer, x.fl_out_ptr(), n)));
};
const casFail = `{:process 0, :type :invoke, :f :write, :value 1}
{:process 0, :type :ok, :f :write, :value 1}
{:process 1, :type :invoke, :f :cas, :value [1 2]}
{:process 1, :type :fail, :f :cas, :value [1 2]}`;
const got = {
  stale: check(samples.stale).found?.answer,
  good: check(samples.good).verdict,
  txn: check(samples.txn).verdict,
  casFail: check(casFail).found?.answer,
  error: check('hello').error,
};
const want = { stale: 6, good: 'ok', txn: 'wrong', casFail: 4, error: 'line 1: not a Jepsen log line, EDN or JSON' };
for (const k of Object.keys(want)) {
  if (got[k] !== want[k]) { console.error(k, 'gave', got[k], 'instead of', want[k]); process.exitCode = 1; }
}
console.log('lab history examples', JSON.stringify(got));
