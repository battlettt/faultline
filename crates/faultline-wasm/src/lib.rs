//! WebAssembly entry points for the lab. No wasm-bindgen: the page writes a JSON request into
//! memory it got from `fl_alloc`, calls `fl_call`, and reads the JSON reply from `fl_out_ptr`.
//! The same functions are plain Rust underneath, so the native tests call [`call`] directly.

use faultline::bugs::{Bug, BugSet};
use faultline::raft::log::EntryData;
use faultline::raft::storage::Storage;
use faultline::raft::Node;
use faultline::raft::Role;
use faultline::replica::Replica;
use faultline::scenario::Protocol;
use faultline::scenario::{FaultProfile, Scenario};
use faultline::shrink::shrink;
use faultline::sim::{describe_op, Sim, World};
use faultline::vr::{Status as VrStatus, VrDisk, VrReplica};
use serde::Deserialize;
use serde_json::{json, Value};
use std::cell::RefCell;

thread_local! {
    static OUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

#[no_mangle]
pub extern "C" fn fl_alloc(len: usize) -> *mut u8 {
    let mut v = Vec::<u8>::with_capacity(len.max(1));
    let p = v.as_mut_ptr();
    std::mem::forget(v);
    p
}

/// # Safety
/// `ptr` must come from `fl_alloc(len)` and not be freed twice.
#[no_mangle]
pub unsafe extern "C" fn fl_free(ptr: *mut u8, len: usize) {
    drop(Vec::from_raw_parts(ptr, 0, len.max(1)));
}

#[no_mangle]
pub extern "C" fn fl_out_ptr() -> *const u8 {
    OUT.with(|o| o.borrow().as_ptr())
}

/// # Safety
/// `ptr..ptr+len` must be a valid UTF-8 JSON request written by the caller.
#[no_mangle]
pub unsafe extern "C" fn fl_call(cmd: u32, ptr: *const u8, len: usize) -> usize {
    let input = std::slice::from_raw_parts(ptr, len);
    let reply = call(cmd, std::str::from_utf8(input).unwrap_or("{}"));
    OUT.with(|o| {
        let mut o = o.borrow_mut();
        *o = reply.into_bytes();
        o.len()
    })
}

pub const CMD_RUN: u32 = 0;
pub const CMD_STATE_AT: u32 = 1;
pub const CMD_SHRINK: u32 = 2;
pub const CMD_RANDOM: u32 = 3;
pub const CMD_FINGERPRINT: u32 = 4;
pub const CMD_META: u32 = 5;
pub const CMD_JUDGE: u32 = 6;
pub const CMD_MC: u32 = 7;
pub const CMD_EXPLAIN: u32 = 8;
pub const CMD_CHECK: u32 = 9;

/// Search steps the browser may spend on a pasted history.
const CHECK_BUDGET: u64 = 5_000_000;

#[derive(Deserialize)]
struct StateAt {
    scenario: Scenario,
    events: u64,
}

#[derive(Deserialize)]
struct ShrinkReq {
    scenario: Scenario,
    #[serde(default = "default_runs")]
    max_runs: u32,
}

fn default_runs() -> u32 {
    250
}

#[derive(Deserialize)]
struct RandomReq {
    seed: u64,
    #[serde(default)]
    profile: Option<String>,
    #[serde(default)]
    bug: Option<String>,
}

#[derive(Deserialize)]
struct CheckReq {
    text: String,
    #[serde(default)]
    keyed: bool,
    #[serde(default)]
    initial: Option<String>,
}

#[derive(Deserialize)]
struct McReq {
    #[serde(default)]
    bug: Option<String>,
    #[serde(default)]
    config: faultline::mc::McConfig,
}

/// Judge a pasted history. Ops and transactions are named by the line they were called on.
fn check(req: &CheckReq) -> Result<Value, String> {
    use faultline::check::{core, elle, import, lin};
    let h = import::parse(&req.text, req.keyed, req.initial.as_deref())?;
    let line = |id: u32| h.lines[id as usize];
    let end = |id: u32| h.ends[id as usize];
    if !h.history.txns.is_empty() {
        let r = elle::check(&h.history);
        let anomalies: Vec<Value> = r
            .anomalies
            .iter()
            .map(|a| {
                json!({
                    "name": a.kind.name(),
                    "count": r.counts[&a.kind],
                    "detail": a.detail,
                    "lines": a.cycle.iter().map(|(t, _)| json!([t, line(*t), end(*t)])).collect::<Vec<_>>(),
                })
            })
            .collect();
        return Ok(json!({
            "verdict": if r.ok() { "ok" } else { "wrong" },
            "txns": r.txns,
            "edges": r.edges,
            "anomalies": anomalies,
        }));
    }
    let r = lin::check(&h.history, CHECK_BUDGET);
    let (verdict, more) = match &r.result {
        lin::LinResult::Ok => ("ok", json!({})),
        lin::LinResult::Unknown { key } => ("unknown", json!({ "key": key })),
        lin::LinResult::Violation(v) => (
            "wrong",
            json!({
                "key": v.key,
                "stuck": line(v.stuck),
                "answer": end(v.stuck),
                "core": core::core(&h.history, &v.key, CHECK_BUDGET).map(|c| {
                    c.iter()
                        .filter(|o| o.ret.is_some())
                        .map(|o| json!([line(o.id), end(o.id)]))
                        .collect::<Vec<_>>()
                }),
                "order": v.partial.iter().map(|(id, s)| json!([line(*id), s])).collect::<Vec<_>>(),
            }),
        ),
    };
    Ok(json!({
        "verdict": verdict,
        "ops": r.ops,
        "keys": r.keys,
        "failed": h.failed,
        "steps": r.steps,
        "found": more,
    }))
}

/// Dispatch one request. Errors come back as `{"error": "..."}`.
pub fn call(cmd: u32, input: &str) -> String {
    let r: Result<Value, String> = (|| match cmd {
        CMD_RUN => {
            let sc: Scenario = serde_json::from_str(input).map_err(|e| e.to_string())?;
            let (report, recording) =
                faultline::sim::run_recorded(&sc, faultline::sim::LIN_BUDGET / 4);
            Ok(json!({ "scenario": sc, "report": report, "recording": recording }))
        }
        CMD_STATE_AT => {
            let req: StateAt = serde_json::from_str(input).map_err(|e| e.to_string())?;
            Ok(match req.scenario.protocol {
                Protocol::Raft => {
                    let mut w = World::new(&req.scenario);
                    w.run_until(req.events);
                    state(&w)
                }
                Protocol::Vr => {
                    let mut w = Sim::<VrReplica>::new(&req.scenario);
                    w.run_until(req.events);
                    state(&w)
                }
                Protocol::Paxos => {
                    let mut w = Sim::<faultline::paxos::PaxosReplica>::new(&req.scenario);
                    w.run_until(req.events);
                    state(&w)
                }
            })
        }
        CMD_SHRINK => {
            let req: ShrinkReq = serde_json::from_str(input).map_err(|e| e.to_string())?;
            match shrink(&req.scenario, req.max_runs) {
                Some(r) => Ok(serde_json::to_value(r).map_err(|e| e.to_string())?),
                None => Err("this scenario does not fail".into()),
            }
        }
        CMD_RANDOM => {
            let req: RandomReq = serde_json::from_str(input).map_err(|e| e.to_string())?;
            let bug = req.bug.as_deref().and_then(Bug::from_name);
            let mut p = match req.profile.as_deref() {
                Some(name) => FaultProfile::named(name).ok_or("unknown profile")?,
                None => FaultProfile::for_bug(bug),
            };
            if let Some(b) = bug {
                p.bugs = faultline::bugs::BugSet::only(b);
            }
            Ok(serde_json::to_value(Scenario::random(req.seed, &p)).map_err(|e| e.to_string())?)
        }
        CMD_FINGERPRINT => {
            let sc: Scenario = serde_json::from_str(input).map_err(|e| e.to_string())?;
            let r = faultline::sim::run(&sc);
            Ok(json!({ "fingerprint": r.fingerprint, "events": r.events }))
        }
        CMD_JUDGE => {
            let sc: Scenario = serde_json::from_str(input).map_err(|e| e.to_string())?;
            let r = faultline::sim::run(&sc);
            Ok(json!({
                "verdict": r.verdict,
                "fingerprint": r.fingerprint,
                "events": r.events,
                "ops_completed": r.ops_completed,
                "ops_unknown": r.ops_unknown,
                "leaders": r.stats.leaders_elected,
                "violation": r.violation,
                "out_of_model": r.out_of_model,
            }))
        }
        CMD_MC => {
            let req: McReq = serde_json::from_str(input).map_err(|e| e.to_string())?;
            let mut cfg = req.config;
            if let Some(b) = req.bug.as_deref() {
                cfg.bugs = BugSet::only(Bug::from_name(b).ok_or("unknown bug")?);
            }
            // The browser gets a smaller ceiling than the CLI: about 650 bytes per state.
            cfg.max_states = cfg.max_states.min(400_000);
            let r = faultline::mc::check(&cfg);
            Ok(json!({ "config": cfg, "report": r }))
        }
        CMD_EXPLAIN => {
            let sc: Scenario = serde_json::from_str(input).map_err(|e| e.to_string())?;
            Ok(
                serde_json::to_value(faultline::explain::explain(&sc))
                    .map_err(|e| e.to_string())?,
            )
        }
        CMD_CHECK => check(&serde_json::from_str(input).map_err(|e| e.to_string())?),
        CMD_META => Ok(json!({
            "bugs": Bug::ALL.iter().map(|b| b.name()).collect::<Vec<_>>(),
            "version": env!("CARGO_PKG_VERSION"),
        })),
        _ => Err(format!("unknown command {cmd}")),
    })();
    match r {
        Ok(v) => v.to_string(),
        Err(e) => json!({ "error": e }).to_string(),
    }
}

/// What the lab's inspector shows for one server.
trait Inspect: Replica {
    fn inspect(&self) -> Value;
    fn inspect_down(d: &Self::Disk) -> Value;
}

fn role_name(r: Role) -> &'static str {
    match r {
        Role::Follower => "follower",
        Role::Candidate => "candidate",
        Role::Leader => "leader",
    }
}

fn entry_text(e: &faultline::raft::log::Entry) -> String {
    match &e.data {
        EntryData::Noop => "no-op".to_string(),
        EntryData::Cmd(c) => describe_op(&c.op),
        EntryData::Config(v) => format!("config {}", ids(v)),
        EntryData::Joint(old, new) => format!("joint config {} and {}", ids(old), ids(new)),
    }
}

fn ids(v: &[u8]) -> String {
    format!(
        "{{{}}}",
        v.iter()
            .map(|m| format!("n{m}"))
            .collect::<Vec<_>>()
            .join(",")
    )
}

impl Inspect for Node {
    fn inspect(&self) -> Value {
        let n = self;
        let log = n.log();
        let first = log.last_index().saturating_sub(40).max(log.snap_index + 1);
        let entries: Vec<Value> = (first..=log.last_index())
            .filter_map(|idx| log.entry(idx).map(|e| json!([idx, e.term, entry_text(e)])))
            .collect();
        let kv: Vec<Value> = n.kv.entries().map(|(k, v)| json!([k, v])).collect();
        json!({
            "up": true,
            "role": role_name(n.role),
            "term": n.term(),
            "voted_for": n.voted_for(),
            "leader": n.leader,
            "commit": n.commit,
            "applied": n.applied,
            "config": n.config,
            "snapshot": log.snap_index,
            "durable_last": n.st.durable().log.last_index(),
            "durable_term": n.st.durable().term,
            "log": entries,
            "kv": kv,
            "lease_reads": n.lease_reads,
        })
    }
    fn inspect_down(st: &Storage) -> Value {
        json!({
            "up": false,
            "term": st.cur.term,
            "voted_for": st.cur.voted_for,
            "durable_last": st.cur.log.last_index(),
        })
    }
}

impl Inspect for VrReplica {
    fn inspect(&self) -> Value {
        let n = self;
        let first = n.log.len().saturating_sub(40);
        let entries: Vec<Value> = n.log[first..]
            .iter()
            .enumerate()
            .map(|(i, e)| json!([n.snap as usize + first + i + 1, e.term, entry_text(e)]))
            .collect();
        let kv: Vec<Value> = n.kv.entries().map(|(k, v)| json!([k, v])).collect();
        json!({
            "up": true,
            "protocol": "vr",
            "role": role_name(n.role()),
            "status": match n.status { VrStatus::Normal => "normal", VrStatus::ViewChange => "view change", VrStatus::Recovering => "recovering" },
            "term": n.view,
            "last_normal": n.last_normal,
            "leader": n.leader(),
            "commit": n.commit,
            "applied": n.applied,
            "config": n.members,
            "snapshot": n.snap,
            "log": entries,
            "kv": kv,
        })
    }
    fn inspect_down(d: &VrDisk) -> Value {
        json!({ "up": false, "protocol": "vr", "term": VrReplica::disk_summary(d).0 })
    }
}

impl Inspect for faultline::paxos::PaxosReplica {
    fn inspect(&self) -> Value {
        use faultline::paxos::Status;
        let n = self;
        let first = n.log.len().saturating_sub(40);
        // The second field is the ballot the slot was last accepted in.
        let entries: Vec<Value> = n.log[first..]
            .iter()
            .enumerate()
            .map(|(i, s)| {
                json!([
                    n.snap as usize + first + i + 1,
                    s.ballot,
                    entry_text(&s.entry)
                ])
            })
            .collect();
        let kv: Vec<Value> = n.kv.entries().map(|(k, v)| json!([k, v])).collect();
        json!({
            "up": true,
            "protocol": "paxos",
            "role": role_name(n.role()),
            "status": match n.status { Status::Leader => "leader", Status::Candidate => "phase 1", Status::Follower => "acceptor" },
            "term": n.promised,
            "leader": n.leader(),
            "commit": n.commit,
            "applied": n.applied,
            "config": n.members,
            "snapshot": n.snap,
            "log": entries,
            "kv": kv,
        })
    }
    fn inspect_down(d: &Self::Disk) -> Value {
        let (promised, last, _, _) = faultline::paxos::PaxosReplica::disk_summary(d);
        json!({ "up": false, "protocol": "paxos", "term": promised, "durable_last": last })
    }
}

/// Full inspectable state of every node at the world's current point in time.
fn state<R: Inspect>(w: &Sim<R>) -> Value {
    let nodes: Vec<Value> = (0..w.node_count())
        .map(|i| {
            let mut v = match w.node(i) {
                Some(n) => n.inspect(),
                None => w
                    .down_storage(i)
                    .map_or_else(|| json!({ "up": false }), R::inspect_down),
            };
            v["clock_ppm"] = json!(w.clock_ppm(i));
            v
        })
        .collect();
    let cuts: Vec<Vec<bool>> = (0..w.node_count())
        .map(|a| {
            (0..w.node_count())
                .map(|b| w.is_partitioned(a, b))
                .collect()
        })
        .collect();
    json!({ "t": w.now(), "events": w.events(), "nodes": nodes, "cut": cuts })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_and_state_round_trip() {
        let sc = Scenario {
            horizon_us: 2_000_000,
            max_ops: 50,
            ..Scenario::default()
        };
        let s = serde_json::to_string(&sc).unwrap();
        let out: Value = serde_json::from_str(&call(CMD_RUN, &s)).unwrap();
        assert_eq!(out["report"]["verdict"], "pass");
        // Packed recording: `e` is a column of deltas.
        let de = out["recording"]["steps"]["e"].as_array().unwrap();
        let e: u64 = de[..de.len() / 2].iter().map(|x| x.as_u64().unwrap()).sum();
        let req = json!({ "scenario": sc, "events": e }).to_string();
        let st: Value = serde_json::from_str(&call(CMD_STATE_AT, &req)).unwrap();
        assert_eq!(st["events"].as_u64().unwrap(), e);
        assert_eq!(st["nodes"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn recording_does_not_change_the_run() {
        let sc = Scenario::random(5, &FaultProfile::default());
        let s = serde_json::to_string(&sc).unwrap();
        let a: Value = serde_json::from_str(&call(CMD_RUN, &s)).unwrap();
        let b: Value = serde_json::from_str(&call(CMD_FINGERPRINT, &s)).unwrap();
        assert_eq!(a["report"]["fingerprint"], b["fingerprint"]);
    }

    #[test]
    fn model_checker_finds_vote_not_persisted() {
        let req = json!({ "bug": "vote_not_persisted",
            "config": { "max_term": 2, "proposals": 0, "crashes": 1, "drops": 0, "duplicates": 0 } });
        let out: Value = serde_json::from_str(&call(CMD_MC, &req.to_string())).unwrap();
        let v = &out["report"]["violation"];
        assert_eq!(v["kind"], "election_safety", "{out}");
        assert!(!v["trace"].as_array().unwrap().is_empty());
    }
}
