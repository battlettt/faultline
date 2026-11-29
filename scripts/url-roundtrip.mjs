// Every share link must replay the same run and fit in a URL: round-trip 50 random scenarios
// with many faults through the #s= encoding and compare fingerprints.
import { encode, decode } from '../web/share.js';
import { core } from './wasm-node.mjs';

const call = await core();
const profiles = [null, 'mixed', 'membership', 'lease', 'txn', 'vr'];
let worst = 0;
for (let i = 0; i < 50; i++) {
  const sc = call('random', { seed: 9000 + i, profile: profiles[i % profiles.length] });
  while (sc.faults.length < 60) sc.faults.push(...sc.faults.slice(0, 60 - sc.faults.length));
  sc.faults.sort((a, b) => a.at_us - b.at_us);
  const s = await encode(sc);
  worst = Math.max(worst, s.length);
  if (s.length > 2000) throw new Error(`seed ${9000 + i}: ${s.length} characters`);
  const back = await decode(s);
  const a = call('fingerprint', sc).fingerprint;
  const b = call('fingerprint', back).fingerprint;
  if (a !== b) throw new Error(`seed ${9000 + i}: fingerprint ${a} became ${b}`);
}
console.log(`50 scenarios round-trip; longest link payload ${worst} characters`);
