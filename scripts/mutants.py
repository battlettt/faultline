#!/usr/bin/env python3
"""Break one protocol's code one line at a time and see which checker notices.

Works in a copy of HEAD, never in the checkout.
Usage: scripts/mutants.py [paxos|raft|vr] [seeds] [out.json] [earlier.json]
A mutant is caught by the sweep (any failing run), or by the model checker (any violation).
"""
import json, os, shutil, subprocess, sys, tempfile

PROTO = sys.argv[1] if len(sys.argv) > 1 else "paxos"
SEEDS = int(sys.argv[2]) if len(sys.argv) > 2 else 1000
OUT = sys.argv[3] if len(sys.argv) > 3 else None
# Only the mistakes that FILE (an earlier result) shows no check caught, on the churn profile.
MISSED = sys.argv[4] if len(sys.argv) > 4 else None
# A fifth argument: "cost" measures what those mistakes cost; "deep" model-checks them with five
# servers, repeated messages, more terms, and a probe for clusters that can no longer progress.
MODE = sys.argv[5] if len(sys.argv) > 5 else None
COST, DEEP = MODE == "cost", MODE == "deep"
DEEP_MC = {
    "five": "--nodes 5 --max-term 2 --proposals 1 --crashes 0 --drops 0 --dups 0 --max-msgs 4",
    "dups": "--max-term 2 --proposals 2 --crashes 0 --drops 0 --dups 2 --max-msgs 4",
    "terms": "--max-term 6 --proposals 1 --crashes 0 --drops 255 --dups 0 --max-msgs 3",
    "crashes": "--max-term 2 --proposals 1 --crashes 2 --drops 0 --dups 1 --max-msgs 4",
    "stuck": "--max-term 2 --proposals 1 --crashes 1 --drops 0 --dups 0 --max-msgs 4 --progress 200 --max-states 300000",
}
ROOT = subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip()
FILE = f"crates/faultline/src/{PROTO}/mod.rs"
PAXOS = [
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
RAFT = [
    ("votes twice in a term", "let free = self.st.cur.voted_for.is_none() || self.st.cur.voted_for == Some(from);", "let free = true;"),
    ("votes without the log check", "let granted = free && up_to_date && !self.repairing();", "let granted = free && !self.repairing();"),
    ("log check ignores terms", "|| last_term > my_last_term\n            || (last_term == my_last_term && last_index >= my_last_index);", "|| last_index >= my_last_index;"),
    ("log check ignores length", "|| (last_term == my_last_term && last_index >= my_last_index);\n        let free", "|| last_term == my_last_term;\n        let free"),
    ("grants votes for old terms", "if term < cur {\n            self.send(\n                from,\n                Msg::VoteResp {", "if false {\n            self.send(\n                from,\n                Msg::VoteResp {"),
    ("counts votes of other terms", "if self.role != Role::Candidate || term != self.st.cur.term || !granted {", "if self.role != Role::Candidate || !granted {"),
    ("counts refused votes", "if self.role != Role::Candidate || term != self.st.cur.term || !granted {", "if self.role != Role::Candidate || term != self.st.cur.term {"),
    ("votes are not kept on a new candidacy", "self.votes = vec![self.id];", "self.votes.push(self.id);"),
    ("votes for itself without recording it", "self.st.cur.voted_for = Some(self.id);\n        self.role", "self.role"),
    ("accepts appends of old terms", "if term < cur {\n            // The reply tells", "if false {\n            // The reply tells"),
    ("skips the previous-entry check", "Some(t) if t != prev_term => {", "Some(t) if false && t != prev_term => {"),
    ("appends past a gap", "None => {\n                let conflict_index = log.last_index() + 1;", "None if false => {\n                let conflict_index = log.last_index() + 1;"),
    ("keeps conflicting entries", "Some(t) if t == e.term => continue,", "Some(_) => continue,"),
    ("truncates on every append", "Some(t) if t == e.term => continue,", "Some(t) if t == e.term && idx <= self.commit => continue,"),
    ("believes the leader's commit point", "self.commit = leader_commit.min(last_new).max(self.commit);", "self.commit = leader_commit.min(self.st.cur.log.last_index()).max(self.commit);"),
    ("acks its whole log", "self.ack(from, last_new, round);\n        self.apply();", "let l = self.st.cur.log.last_index();\n        self.ack(from, l, round);\n        self.apply();"),
    ("counts acks of other terms", "if self.role != Role::Leader || term != self.st.cur.term {\n            return;\n        }\n        let last = self.st.cur.log.last_index();\n        let log", "if self.role != Role::Leader {\n            return;\n        }\n        let last = self.st.cur.log.last_index();\n        let log"),
    ("matched may go back", "p.matched = p.matched.max(match_index.min(last));", "p.matched = match_index.min(last);"),
    ("commits entries of old terms", "if ok_term || self.bug(Bug::CommitPriorTerm) {", "if ok_term || true {"),
    ("snapshot without the state", "self.kv = snap.kv.clone();", ""),
    ("snapshot always replaces the log", "if !self.cfg.bugs.has(Bug::StaleSnapshot) && log.term_at(index) == Some(snap.term) {", "if false {"),
    ("new leader adds no empty entry", "self.term_start = if self.bug(Bug::CommitPriorTerm) {", "self.term_start = if false { 0 } else if true {"),
]
VR = [
    ("quorum one short", "let q = self.f() + 1;", "let q = self.f().max(1);"),
    ("view change one short", "self.f() + 1\n        };\n        if self.dvc.len() < need", "self.f()\n        };\n        if self.dvc.len() < need"),
    ("sends its log one vote short", "self.svc.len() < self.f() + 1", "self.svc.len() < self.f()"),
    ("new primary need not be in the quorum", "|| !self.dvc.contains_key(&self.id)", ""),
    ("picks the longest log", "max_by_key(|(ln, l, _)| (*ln, l.len()))", "max_by_key(|(ln, l, _)| (l.len(), *ln))"),
    ("picks the newest view only", "max_by_key(|(ln, l, _)| (*ln, l.len()))", "min_by_key(|(ln, l, _)| (std::cmp::Reverse(*ln), l.len()))"),
    ("lowest commit in the view change", "self.dvc.values().map(|(_, _, c)| *c).max()", "self.dvc.values().map(|(_, _, c)| *c).min()"),
    ("mixes view changes", "self.dvc.clear();\n        self.sent_dvc = false;\n        self.pending.clear();", "self.sent_dvc = false;\n        self.pending.clear();"),
    ("mixes view-change votes", "self.svc = vec![self.id];", "self.svc.push(self.id);"),
    ("accepts prepares of old views", "if self.status == Status::Recovering || view < self.view {\n            return;\n        }\n        if Some(from)", "if self.status == Status::Recovering {\n            return;\n        }\n        if Some(from)"),
    ("prepares from anyone", "if Some(from) != self.primary_of(view) {\n            return;\n        }", ""),
    ("counts acks of other views", "if view != self.view || self.status != Status::Normal || !self.is_primary() {\n            return;\n        }\n        self.heard", "if self.status != Status::Normal || !self.is_primary() {\n            return;\n        }\n        self.heard"),
    ("writes past a gap", "if start <= op + 1 {\n            let skip = (op + 1 - start) as usize;", "{\n            let skip = (op + 1).saturating_sub(start) as usize;"),
    ("believes the primary's commit point", "self.commit = self.commit.max(commit.min(op));", "self.commit = self.commit.max(commit);"),
    ("forgets it is behind", "self.behind = true;", ""),
    ("old log counts as the new view's", "self.behind = false;\n            self.last_normal = view;", "self.behind = false;"),
    ("takes part while recovering", "if self.status == Status::Recovering || view < self.view {\n            return;\n        }\n        if view > self.view {\n            self.start_view_change(view);\n        }\n        if self.status == Status::ViewChange", "if view < self.view {\n            return;\n        }\n        if view > self.view {\n            self.start_view_change(view);\n        }\n        if self.status == Status::ViewChange"),
    ("answers recovery outside normal status", "if self.status != Status::Normal {\n            return;\n        }\n        let state", "let state"),
    ("ignores the nonce", "|| nonce != self.nonce", ""),
    ("recovers from one answer", "self.responses.len() < self.f() + 1", "self.responses.len() < 1"),
    ("recovers from an older primary", "let latest = self.responses.values().map(|(v, _)| *v).max()", "let latest = self.responses.values().map(|(v, _)| *v).min()"),
    ("no resend", "self.broadcast_prepare(true);", "self.heartbeat = now + self.cfg.heartbeat_us;"),
]
M = dict(paxos=PAXOS, raft=RAFT, vr=VR)[PROTO]
MC = dict(
    paxos=[
        "--max-term 2 --proposals 1 --crashes 1 --drops 0 --max-msgs 5",
        "--max-term 3 --proposals 2 --crashes 0 --drops 0 --max-msgs 4",
        "--max-term 3 --proposals 3 --crashes 0 --drops 0 --max-msgs 3",
        "--max-term 2 --proposals 3 --crashes 0 --drops 2 --max-msgs 5",
        # Not cut off at 2.5 million states: the correct build needs 3.8 million.
        "--max-term 5 --proposals 2 --crashes 0 --drops 0 --max-msgs 3 --max-states 5000000",
    ],
    raft=[
        "--max-term 2 --proposals 1 --crashes 1 --drops 0 --max-msgs 4",
        "--max-term 4 --proposals 2 --crashes 0 --drops 0 --max-msgs 3",
        "--max-term 3 --proposals 3 --crashes 1 --drops 1 --max-msgs 3",
        "--max-term 3 --proposals 2 --crashes 1 --drops 0 --max-msgs 4",
    ],
    vr=[
        "--max-term 1 --proposals 2 --crashes 1 --drops 0 --max-msgs 4",
        "--max-term 2 --proposals 2 --crashes 0 --drops 255 --max-msgs 3",
        "--max-term 2 --proposals 1 --crashes 1 --drops 0 --max-msgs 4",
    ],
)[PROTO]

def sh(args, cwd, timeout=600):
    try:
        return subprocess.run(args, cwd=cwd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return None

def sweep(d, profile):
    r = sh(["./target/release/faultline", "sweep", "--seeds", f"0..{SEEDS}", "--profile", profile, "--protocol", PROTO], d, max(600, int(SEEDS) * 3 // 100))
    if r is None: return "hang"
    if r.returncode not in (0, 1) or "[" not in r.stdout: return "panic"
    j = json.loads(r.stdout[r.stdout.index("[\n"):])[0]
    if COST:
        keep = ("failed", "unknown", "ops", "ops_completed", "events", "leaders_elected")
        return {k: j[k] for k in keep}
    return j["failed"]

def mc(d):
    for c in MC:
        f = os.path.join(d, "mc-out.json")
        if os.path.exists(f): os.remove(f)
        r = sh(["./target/release/faultline", "mc", "--protocol", PROTO, "--bug", "none", "--dups", "0", "--out", f] + (c if "--max-states" in c else c + " --max-states 2500000").split(), d)
        if r is None: return "hang"
        if not os.path.exists(f): return "panic"
        v = json.load(open(f))[0]["report"]["violation"]
        if v: return f'{v["kind"]}, {len(v["trace"])} steps'
    return None

def deep(d):
    out = {}
    for k, c in DEEP_MC.items():
        f = os.path.join(d, "mc-out.json")
        if os.path.exists(f): os.remove(f)
        limit = [] if "--max-states" in c else ["--max-states", "2000000"]
        r = sh(["./target/release/faultline", "mc", "--protocol", PROTO, "--bug", "none", "--out", f] + c.split() + limit, d, 1500)
        if r is None: out[k] = "timeout"; continue
        if not os.path.exists(f): out[k] = "panic " + r.stderr[-200:]; continue
        rep = json.load(open(f))[0]["report"]
        v = rep["violation"]
        out[k] = f'{v["kind"]}, {len(v["trace"])} steps' if v else {x: rep[x] for x in ("states", "complete") if x in rep}
    return out

if MISSED:
    old = {r["mutant"]: r for r in json.load(open(MISSED))["rows"]}
    M = [x for x in M if not any(old[x[0]].get(k) for k in ("sweep", "liveness", "mc"))]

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
        if DEEP:
            row = deep(d)
            rows.append(dict(mutant=name, **row))
            print(name, "|", json.dumps(row), flush=True); continue
        if COST:
            ps = ["mixed", "churn", "liveness", "liveness_one_way"] + (["old_entries"] if PROTO == "raft" else [])
            row = {p: sweep(d, p) for p in ps}
            rows.append(dict(mutant=name, **row))
            print(name, "|", json.dumps(row), flush=True); continue
        if MISSED:
            x, c, t = sweep(d, "mixed"), sweep(d, "churn"), sweep(d, "late")
            w, e = sweep(d, "leads_twice"), sweep(d, "echo")
            a, o = sweep(d, "echo_lead"), sweep(d, "old_entries")
            g = sweep(d, "leftovers")
            rows.append(dict(mutant=name, sweep=x, churn=c, late=t, leads_twice=w, echo=e, echo_lead=a, old_entries=o, leftovers=g))
            print(f"{name} | sweep {x} | churn {c} | late {t} | twice {w} | echo {e} | lead {a} | old {o} | leftovers {g}", flush=True); continue
        s, l, m = sweep(d, "mixed"), sweep(d, "liveness"), mc(d)
        rows.append(dict(mutant=name, sweep=s, liveness=l, mc=m))
        print(f"{name} | sweep {s} | liveness {l} | mc {m}", flush=True)
    if OUT: json.dump(dict(protocol=PROTO, seeds=SEEDS, rows=rows), open(OUT, "w"), indent=1)
finally:
    shutil.rmtree(d, ignore_errors=True)
