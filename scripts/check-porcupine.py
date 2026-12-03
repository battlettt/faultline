#!/usr/bin/env python3
"""Compare `faultline check` with Porcupine's published answers for its etcd histories.

Usage: check-porcupine.py PORCUPINE_CHECKOUT [out.json]   (needs target/release/faultline)
"""
import glob, json, os, re, subprocess, sys, time

root = sys.argv[1]
answers = {}
for f in glob.glob(os.path.join(root, "*_test.go")):
    for n, ok in re.findall(r"checkJepsen\(t, (\d+), (true|false)\)", open(f).read()):
        answers[int(n)] = ok == "true"
assert len(answers) > 90, f"found only {len(answers)} answers"
wrong, counts, cores, start = [], {}, [], time.time()
for n, ok in sorted(answers.items()):
    log = os.path.join(root, "test_data", "jepsen", f"etcd_{n:03d}.log")
    r = subprocess.run(["./target/release/faultline", "check", log], capture_output=True, text=True, timeout=600)
    got = {0: True, 1: False}.get(r.returncode)
    counts[got] = counts.get(got, 0) + 1
    m = re.search(r"these (\d+) answers", r.stdout)
    if m:
        n_ops = int(re.match(r"(\d+) operations", r.stdout)[1])
        cores.append((int(m[1]), n_ops))
    if got != ok:
        wrong.append((n, ok, r.stdout + r.stderr))
for n, ok, text in wrong:
    print(f"etcd_{n:03d}: expected {'linearizable' if ok else 'not linearizable'}\n{text}")
out = dict(histories=len(answers), agree=len(answers) - len(wrong), linearizable=counts.get(True, 0),
           not_linearizable=counts.get(False, 0), undecided=counts.get(None, 0), seconds=round(time.time() - start, 2))
core = sorted(c for c, _ in cores)
out["cut"] = len(core)
if core:
    out["core_median"], out["core_max"] = core[len(core) // 2], core[-1]
    out["ops_median"] = sorted(n for _, n in cores)[len(cores) // 2]
print(json.dumps(out))
if len(sys.argv) > 2:
    json.dump(out, open(sys.argv[2], "w"), indent=1)
sys.exit(bool(wrong))
