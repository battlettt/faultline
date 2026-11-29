// Shareable runs: a scenario as JSON, deflate-raw compressed, base64url-encoded, in `#s=`.
// The whole run follows from the scenario, so the link replays it exactly.

async function pipe(bytes, stream) {
  const out = new Response(new Blob([bytes]).stream().pipeThrough(stream));
  return new Uint8Array(await out.arrayBuffer());
}

function toB64url(bytes) {
  let s = '';
  for (let i = 0; i < bytes.length; i += 0x8000) s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(s).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

function fromB64url(s) {
  const b = atob(s.replace(/-/g, '+').replace(/_/g, '/'));
  const out = new Uint8Array(b.length);
  for (let i = 0; i < b.length; i++) out[i] = b.charCodeAt(i);
  return out;
}

export async function encode(scenario) {
  const json = new TextEncoder().encode(JSON.stringify(scenario));
  return toB64url(await pipe(json, new CompressionStream('deflate-raw')));
}

export async function decode(s) {
  const bytes = await pipe(fromB64url(s), new DecompressionStream('deflate-raw'));
  return JSON.parse(new TextDecoder().decode(bytes));
}
