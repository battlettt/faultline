#!/usr/bin/env python3
"""Break the Multi-Paxos code one line at a time and see which checker notices.

Works in a copy of HEAD, never in the checkout. Usage: scripts/mutants.py [seeds] [out.json]
A mutant is caught by the sweep (any failing run), or by the model checker (any violation).
"""
import json, os, shutil, subprocess, sys, tempfile

SEEDS = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
OUT = sys.argv[2] if len(sys.argv) > 2 else None
ROOT = subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip()
FILE = "crates/faultline/src/paxos/mod.rs"
M = [
    ("quorum one short", "let q = self.f() + 1;", "let q = self.f().max(1);"),
    ("phase 1 one promise short", "self.promises.len() < self.f() + 1", "self.promises.len() < self.f()"),
    ("accepts any ballot", "if ballot < self.promised {\n            let promised", "if false {\n            let promised"),
    ("promises any ballot", "if ballot < self.promised\n", "if false && ballot < self.promised\n"),
    ("counts acks of other ballots", "self.status != Status::Leader || ballot != self.promised {\n            return;\n        }\n        self.heard", "self.status != Status::Leader {\n            return;\n        }\n        self.heard"),
    ("counts promises of other ballots", "self.status != Status::Candidate || ballot != self.promised || from != self.from", "self.status != Status::Candidate"),
    ("acks its whole log", "let upto = self.upto(ballot);", "let upto = self.last();"),
    ("keeps the lowest ballot", "at(s).max_by_key(|x| x.ballot)", "at(s).min_by_key(|x| x.ballot)"),
    ("drops merged values", "log.extend(merged);", "let _ = merged;"),
    ("keeps old ballots on merge", "merged.push(Slot { ballot: b, entry });", "merged.push(Slot { ballot: pick.unwrap().ballot, entry });"),
    ("overwrites only new slots", "log[i] = slot;", "let _ = slot;"),
    ("writes past a gap", "if start <= self.last() + 1 && !entries.is_empty()", "if !entries.is_empty()"),
    ("installs older snapshots", "if index <= self.commit {\n            return;", "if index + 1000000 <= self.commit {\n            return;"),
    ("snapshot without the state", "self.kv = (*kv).clone();", ""),
    ("snapshot keeps covered slots", "Arc::make_mut(&mut self.log).drain(..drop);", "let _ = drop;"),
    ("compacts one slot too many", "let k = (self.applied - self.snap) as usize;", "let k = ((self.applied - self.snap) as usize + 1).min(self.log.len());"),
    ("snapshot not on disk", "snap_kv: self.snap_kv,\n            log: self.log", "snap_kv: Arc::new(Kv::default()),\n            log: self.log"),
    ("log not on disk", "log: self.log,\n            syncs: self.syncs,\n        }\n    }", "log: Arc::new(Vec::new()),\n            syncs: self.syncs,\n        }\n    }"),
    ("restart believes the whole log", "commit: disk.snap,", "commit: disk.snap + 1,"),
    ("no dedup", "self.kv.apply(c, dedup)", "self.kv.apply(c, false && dedup)"),
    ("candidate skips a slot", "self.from = self.commit + 1;", "self.from = self.commit + 2;"),
    ("ballots not owned", "while self.owner(b) != Some(self.id)", "while false && self.owner(b) != Some(self.id)"),
    ("leader ignores Nacks", "if ballot == self.promised && promised > self.promised", "if false && ballot == self.promised && promised > self.promised"),
    ("no resend", "self.broadcast_accept(true);", "self.heartbeat = now + self.cfg.heartbeat_us;"),
    ("never sends snapshots", "if start <= self.snap {", "if start <= self.snap && false {"),
]
MC = [
    "--max-term 2 --proposals 1 --crashes 1 --drops 0 --max-msgs 5",
    "--max-term 3 --proposals 2 --crashes 0 --drops 0 --max-msgs 4",
    "--max-term 3 --proposals 3 --crashes 0 --drops 0 --max-msgs 3",
    "--max-term 2 --proposals 3 --crashes 0 --drops 2 --max-msgs 5",
]

def sh(args, cwd, timeout=600):
    try:
        return subprocess.run(args, cwd=cwd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return None

def sweep(d, profile):
    r = sh(["./target/release/faultline", "sweep", "--seeds", f"0..{SEEDS}", "--profile", profile, "--protocol", "paxos"], d)
    if r is None: return "hang"
    if r.returncode not in (0, 1) or "[" not in r.stdout: return "panic"
    j = json.loads(r.stdout[r.stdout.index("[\n"):])[0]
    return j["failed"]

def mc(d):
    for c in MC:
        f = os.path.join(d, "mc-out.json")
        if os.path.exists(f): os.remove(f)
        r = sh(["./target/release/faultline", "mc", "--protocol", "paxos", "--bug", "none", "--dups", "0", "--max-states", "2500000", "--out", f] + c.split(), d)
        if r is None: return "hang"
        if not os.path.exists(f): return "panic"
        v = json.load(open(f))[0]["report"]["violation"]
        if v: return f'{v["kind"]}, {len(v["trace"])} steps'
    return None

d = tempfile.mkdtemp(prefix="faultline-mutants-")
try:
    subprocess.run(f"git -C '{ROOT}' archive HEAD | tar -x -C '{d}'", shell=True, check=True)
    path = os.path.join(d, FILE)
    src = open(path).read()
    for name, a, _ in M:
        assert src.count(a) >= 1, f"pattern gone: {name}"
    rows = []
    for name, a, b in [("unchanged", "", "")] + M:
        open(path, "w").write(src.replace(a, b, 1) if a else src)
        r = sh(["cargo", "build", "--release", "-q", "-p", "faultline-cli"], d)
        if r is None or r.returncode:
            rows.append(dict(mutant=name, build="failed")); print(name, "| does not build", flush=True); continue
        s, l, m = sweep(d, "paxos"), sweep(d, "liveness"), mc(d)
        rows.append(dict(mutant=name, sweep=s, liveness=l, mc=m))
        print(f"{name} | sweep {s} | liveness {l} | mc {m}", flush=True)
    if OUT: json.dump(dict(seeds=SEEDS, rows=rows), open(OUT, "w"), indent=1)
finally:
    shutil.rmtree(d, ignore_errors=True)
