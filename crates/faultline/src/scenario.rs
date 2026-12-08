//! A scenario is everything that determines a run: seed, cluster shape, planted bugs, workload,
//! network defaults and an explicit fault schedule. It is plain JSON so the browser, the CLI and
//! CI all speak it, and the shrinker edits it.

use crate::bugs::{Bug, BugSet};
use crate::config::{RaftConfig, ReadMode};
use crate::raft::storage::DiskMode;
use crate::rng::Rng;
use crate::NodeId;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Fault {
    /// Split the servers into groups that cannot talk to each other. Unlisted nodes share a group.
    Partition {
        groups: Vec<Vec<NodeId>>,
    },
    Isolate {
        node: NodeId,
    },
    /// Like `Partition`, but `node` can still talk to every group.
    Bridge {
        node: NodeId,
        groups: Vec<Vec<NodeId>>,
    },
    Heal,
    Crash {
        node: NodeId,
        disk: DiskMode,
    },
    Restart {
        node: NodeId,
    },
    /// Message loss on every link, parts per million.
    Drop {
        ppm: u32,
    },
    Duplicate {
        ppm: u32,
    },
    Delay {
        min_us: u64,
        max_us: u64,
    },
    /// Clock drift for one node, parts per million (positive runs fast).
    Drift {
        node: NodeId,
        ppm: i64,
    },
    AddServer {
        node: NodeId,
    },
    RemoveServer {
        node: NodeId,
    },
    /// Replace the voter set in one change (joint consensus).
    Reconfigure {
        members: Vec<NodeId>,
    },
    /// Partition the network the moment `node` next becomes leader, before its first message
    /// leaves. The next `Partition` or `Heal` calls it off.
    PartitionOnLead {
        node: NodeId,
        groups: Vec<Vec<NodeId>>,
    },
    /// Cut off whichever node is leader with the highest term when this fires.
    IsolateLeader,
    /// The leader proposes a configuration without itself: with joint consensus the other
    /// voters plus a spare in its place, otherwise a single-server removal
    /// (only from four or more voters). The nemesis that aims at membership follows it with
    /// `IsolateLeader` a few milliseconds later, inside the window where only the old leader
    /// holds C(new).
    RemoveLeader,
    /// Whichever node is leader with the highest term hands leadership to another voter: the
    /// `pick`-th of the others, counting round.
    TransferLeader {
        pick: u8,
    },
    /// Cut off the leader that the last `TransferLeader` asked to hand over, whether or not it
    /// still leads.
    IsolateHandedOver,
    /// Crash whichever node is leader with the highest term when this fires.
    CrashLeader {
        disk: DiskMode,
    },
    /// Restart every crashed node.
    RestartAll,
    /// The end of the trouble: heal the network, reset loss, duplication, delay, stalls and drift,
    /// restart every crashed node except those in `down`, and crash (cleanly) those in `down`.
    /// From here on the cluster must make progress: the liveness check starts a grace period later.
    Settle {
        down: Vec<NodeId>,
    },
    /// Step one node's wall clock by `us` (an NTP correction; negative goes back). Monotonic
    /// time, which drift affects, does not move.
    ClockStep {
        node: NodeId,
        us: i64,
    },
    /// Step the wall clock of whichever node is leader with the highest term.
    ClockStepLeader {
        us: i64,
    },
    /// `node` stops hearing: every message to it is lost, while its own still go out (a
    /// one-way partition). `Heal` ends it.
    Deafen {
        node: NodeId,
    },
    /// `node` stops being heard: every message from it is lost, while it still hears the others.
    Mute {
        node: NodeId,
    },
    /// Deafen whichever node is leader with the highest term.
    DeafenLeader,
    /// Mute whichever node is leader with the highest term.
    MuteLeader,
    /// Every message `node` sends to another server before `until_us` arrives `extra_us` later.
    /// A PCT-style priority change: one node's view of the world falls behind everyone else's.
    Stall {
        node: NodeId,
        extra_us: u64,
        until_us: u64,
    },
}

impl Fault {
    pub fn describe(&self) -> String {
        match self {
            Fault::Partition { groups } => {
                let g: Vec<String> = groups
                    .iter()
                    .map(|g| {
                        g.iter()
                            .map(|n| format!("n{n}"))
                            .collect::<Vec<_>>()
                            .join(",")
                    })
                    .collect();
                format!("partition {}", g.join(" | "))
            }
            Fault::PartitionOnLead { node, groups } => {
                format!("when n{node} next leads, partition {groups:?}")
            }
            Fault::Isolate { node } => format!("isolate n{node}"),
            Fault::Deafen { node } => format!("n{node} stops hearing the others (it still sends)"),
            Fault::Mute { node } => format!("n{node} stops being heard (it still hears)"),
            Fault::DeafenLeader => "the leader stops hearing the others (it still sends)".into(),
            Fault::MuteLeader => "the leader stops being heard (it still hears)".into(),
            Fault::Bridge { node, groups } => {
                let g: Vec<String> = groups
                    .iter()
                    .map(|g| {
                        g.iter()
                            .map(|n| format!("n{n}"))
                            .collect::<Vec<_>>()
                            .join(",")
                    })
                    .collect();
                format!("partition {} bridged by n{node}", g.join(" | "))
            }
            Fault::Heal => "heal network".into(),
            Fault::Crash { node, disk } => format!("crash n{node} ({disk:?})"),
            Fault::Restart { node } => format!("restart n{node}"),
            Fault::Drop { ppm } => format!("drop {}%", ppm / 10_000),
            Fault::Duplicate { ppm } => format!("duplicate {}%", ppm / 10_000),
            Fault::Delay { min_us, max_us } => {
                format!("delay {}-{} ms", min_us / 1000, max_us / 1000)
            }
            Fault::Drift { node, ppm } => format!("n{node} clock drift {ppm} ppm"),
            Fault::ClockStep { node, us } => {
                format!("step n{node}'s wall clock {}", step_text(*us))
            }
            Fault::ClockStepLeader { us } => {
                format!("step the wall clock of the leader {}", step_text(*us))
            }
            Fault::AddServer { node } => format!("add server n{node}"),
            Fault::RemoveServer { node } => format!("remove server n{node}"),
            Fault::Reconfigure { members } => format!(
                "reconfigure to {{{}}}",
                members
                    .iter()
                    .map(|m| format!("n{m}"))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Fault::IsolateLeader => "isolate the leader".into(),
            Fault::RemoveLeader => "the leader proposes a config without itself".into(),
            Fault::TransferLeader { .. } => "the leader hands over to another voter".into(),
            Fault::IsolateHandedOver => "isolate the leader that handed over".into(),
            Fault::CrashLeader { disk } => format!("crash the leader ({disk:?})"),
            Fault::RestartAll => "restart crashed nodes".into(),
            Fault::Settle { down } => {
                if down.is_empty() {
                    "settle: heal everything".into()
                } else {
                    format!(
                        "settle: heal everything, keep {} down",
                        down.iter()
                            .map(|m| format!("n{m}"))
                            .collect::<Vec<_>>()
                            .join(",")
                    )
                }
            }
            Fault::Stall {
                node,
                extra_us,
                until_us,
            } => format!(
                "stall n{node} +{} ms until {} ms",
                extra_us / 1000,
                until_us / 1000
            ),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimedFault {
    pub at_us: u64,
    #[serde(flatten)]
    pub fault: Fault,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NetConfig {
    pub min_delay_us: u64,
    pub max_delay_us: u64,
    pub drop_ppm: u32,
    pub dup_ppm: u32,
    /// Chance that a message between servers is held for up to `LATE_US`, longer than it takes
    /// to elect a few leaders.
    #[serde(skip_serializing_if = "is_zero")]
    pub late_ppm: u32,
    /// Chance that a second copy of a message between servers arrives up to `ECHO_US` later.
    #[serde(skip_serializing_if = "is_zero")]
    pub echo_ppm: u32,
}

/// The longest an echo is held: enough for five servers to each lead in turn.
pub const ECHO_US: u64 = 6_000_000;

fn is_zero(x: &u32) -> bool {
    *x == 0
}

/// The longest a late message is held.
pub const LATE_US: u64 = 3_000_000;

impl Default for NetConfig {
    fn default() -> Self {
        NetConfig {
            min_delay_us: 1_000,
            max_delay_us: 10_000,
            drop_ppm: 0,
            dup_ppm: 0,
            late_ppm: 0,
            echo_ppm: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Scenario {
    pub seed: u64,
    /// Server slots. Slots beyond `voters` start empty and can be added later.
    pub nodes: u8,
    pub voters: u8,
    pub bugs: BugSet,
    pub read_mode: ReadMode,
    pub clients: u8,
    pub keys: u8,
    /// Total client operations to issue.
    pub max_ops: u32,
    pub horizon_us: u64,
    pub net: NetConfig,
    pub faults: Vec<TimedFault>,
    /// What clients do. Left out of the JSON when it is the default, so v1 scenarios and their
    /// fingerprints are unchanged.
    #[serde(skip_serializing_if = "Workload::is_register")]
    pub workload: Workload,
    /// Which replication protocol the servers run. Left out of the JSON for Raft.
    #[serde(skip_serializing_if = "Protocol::is_raft")]
    pub protocol: Protocol,
    /// Raft runs PreVote before elections. Left out of the JSON when off.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub prevote: bool,
    /// Raft changes membership through joint consensus. Left out of the JSON when off.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub joint: bool,
    /// Raft followers answer reads, and clients send each read to a random server. Left out of
    /// the JSON when off.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub follower_reads: bool,
    /// Raft adds servers as learners first. Left out of the JSON when off.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub learners: bool,
    /// Client sessions expire after this long without a command (Raft only; 0: never). Left out
    /// of the JSON when 0.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub session_ttl_us: u64,
    /// Raft sends snapshots in this many parts (0: whole). Left out of the JSON when 0.
    #[serde(default, skip_serializing_if = "is_zero_u8")]
    pub snapshot_parts: u8,
    /// Raft sends at most this many entries in one message (0: the usual 32). Left out of the
    /// JSON when 0.
    #[serde(default, skip_serializing_if = "is_zero_u8")]
    pub append_max: u8,
    /// VR primaries step aside when no majority answers them. Left out of the JSON when off.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub vr_check_quorum: bool,
    /// VR replicas compact applied ops into snapshots. Left out of the JSON when off.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub vr_snapshots: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    #[default]
    Raft,
    /// Viewstamped Replication (Revisited).
    Vr,
    /// Multi-Paxos with a stable leader.
    Paxos,
}

impl Protocol {
    pub fn is_raft(&self) -> bool {
        *self == Protocol::Raft
    }

    pub fn from_name(s: &str) -> Option<Protocol> {
        match s {
            "raft" => Some(Protocol::Raft),
            "vr" => Some(Protocol::Vr),
            "paxos" => Some(Protocol::Paxos),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Protocol::Raft => "raft",
            Protocol::Vr => "vr",
            Protocol::Paxos => "paxos",
        }
    }
}

/// Client workload.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Workload {
    /// Single-key gets, puts and appends, checked for linearizability.
    #[default]
    Register,
    /// Multi-key list-append transactions, checked for isolation anomalies.
    ListAppend,
}

impl Workload {
    pub fn is_register(&self) -> bool {
        *self == Workload::Register
    }

    pub fn from_name(s: &str) -> Option<Workload> {
        match s {
            "register" => Some(Workload::Register),
            "list_append" => Some(Workload::ListAppend),
            _ => None,
        }
    }
}

impl Default for Scenario {
    fn default() -> Self {
        Scenario {
            seed: 1,
            nodes: 3,
            voters: 3,
            bugs: BugSet::NONE,
            read_mode: ReadMode::ReadIndex,
            clients: 3,
            keys: 3,
            max_ops: 1_500,
            horizon_us: 10_000_000,
            net: NetConfig::default(),
            faults: Vec::new(),
            workload: Workload::Register,
            protocol: Protocol::Raft,
            prevote: false,
            joint: false,
            follower_reads: false,
            learners: false,
            session_ttl_us: 0,
            snapshot_parts: 0,
            append_max: 0,
            vr_check_quorum: false,
            vr_snapshots: false,
        }
    }
}

/// The window of the Paxos membership profiles.
const PAXOS_ALPHA: u64 = 4;

impl Scenario {
    pub fn raft_config(&self) -> RaftConfig {
        RaftConfig {
            read_mode: self.read_mode,
            bugs: self.bugs,
            prevote: self.prevote,
            joint: self.joint,
            follower_reads: self.follower_reads,
            learners: self.learners,
            session_ttl_us: self.session_ttl_us,
            snapshot_parts: self.snapshot_parts,
            vr_check_quorum: self.vr_check_quorum,
            vr_snapshots: self.vr_snapshots,
            paxos_alpha: if self.protocol == Protocol::Paxos && self.joint {
                PAXOS_ALPHA
            } else {
                0
            },
            paxos_owners: self.nodes,
            vr_nodes: if self.protocol == Protocol::Vr && self.joint {
                self.nodes
            } else {
                0
            },
            vr_voters: if self.protocol == Protocol::Vr && self.joint {
                self.voters
            } else {
                0
            },
            // Snapshots in parts and VR snapshots use frequent snapshots so transfers often race
            // with view changes and compaction.
            max_entries_per_append: match self.append_max {
                0 => RaftConfig::default().max_entries_per_append,
                n => n as usize,
            },
            snapshot_threshold: if self.snapshot_parts > 1 || self.vr_snapshots {
                8
            } else {
                64
            },
            ..RaftConfig::default()
        }
    }

    /// Faults that Raft (or the chosen read mode) is not designed to survive. A violation in a
    /// scenario like this is the expected outcome, not a bug.
    pub fn out_of_model(&self) -> Option<String> {
        let bound = self.raft_config().drift_bound_ppm as i64;
        for f in &self.faults {
            match &f.fault {
                Fault::Crash {
                    node,
                    disk: DiskMode::Wipe,
                } => return Some(format!("n{node} lost its whole disk")),
                Fault::Drift { node, ppm }
                    if self.read_mode == ReadMode::Lease && ppm.abs() * 2 > bound =>
                {
                    return Some(format!(
                        "n{node} drifts {ppm} ppm, beyond the lease's {bound} ppm bound"
                    ))
                }
                _ => {}
            }
        }
        None
    }

    /// A random scenario. Every fault that breaks something is paired with its repair.
    pub fn random(seed: u64, profile: &FaultProfile) -> Scenario {
        let mut rng = Rng::new(seed).fork(0xFA17);
        let voters: u8 = if rng.chance_ppm(500_000) { 3 } else { 5 };
        let spares: u8 = if profile.membership { 2 } else { 0 };
        let nodes = voters + spares;
        let mut s = Scenario {
            seed,
            nodes,
            voters,
            bugs: profile.bugs,
            read_mode: profile.read_mode,
            horizon_us: profile.horizon_us,
            max_ops: profile.max_ops,
            workload: profile.workload,
            protocol: profile.protocol,
            prevote: profile.prevote,
            joint: profile.joint,
            follower_reads: profile.follower_reads,
            learners: profile.learners,
            session_ttl_us: profile.session_ttl_us,
            snapshot_parts: profile.snapshot_parts,
            append_max: profile.append_max,
            vr_check_quorum: profile.vr_check_quorum,
            vr_snapshots: profile.vr_snapshots,
            ..Scenario::default()
        };
        s.net.late_ppm = profile.late_ppm;
        s.net.echo_ppm = profile.echo_ppm;
        let horizon = s.horizon_us;
        let mut faults = Vec::new();
        let mut down_until = vec![0u64; nodes as usize];
        let mut members: Vec<NodeId> = (0..voters).collect();
        let mut t = rng.range(200_000, 800_000);
        let mut kinds = profile.kinds();
        // VR keeps nothing on disk, so its model allows at most f replicas without state at a
        // time. For VR liveness runs the nemesis respects that: no leader crashes or rolling
        // restarts, and a crash only while fewer than f others are down or still recovering.
        let vr_model = profile.settle_us > 0 && profile.protocol == Protocol::Vr;
        let f_vr = (voters as usize - 1) / 2;
        let mut stateless_until = vec![0u64; nodes as usize];
        if vr_model {
            kinds.retain(|k| !matches!(k, Kind::LeaderCrash | Kind::Rolling));
        }
        while t < horizon.saturating_sub(500_000) && !kinds.is_empty() {
            let kind = *rng.pick(&kinds).unwrap();
            match kind {
                Kind::Partition => {
                    let mut all: Vec<NodeId> = (0..nodes).collect();
                    rng.shuffle(&mut all);
                    let cut = rng.range(1, (nodes as u64).div_ceil(2) + 1) as usize;
                    let (a, b) = all.split_at(cut);
                    let (mut a, mut b) = (a.to_vec(), b.to_vec());
                    a.sort_unstable();
                    b.sort_unstable();
                    let fault = if a.len() == 1 && rng.chance_ppm(500_000) {
                        Fault::Isolate { node: a[0] }
                    } else if nodes >= 3 && rng.chance_ppm(250_000) {
                        let node = *rng.pick(&all).unwrap();
                        a.retain(|&n| n != node);
                        b.retain(|&n| n != node);
                        Fault::Bridge {
                            node,
                            groups: vec![a, b],
                        }
                    } else {
                        Fault::Partition { groups: vec![a, b] }
                    };
                    faults.push(TimedFault { at_us: t, fault });
                    let heal = t + rng.range(100_000, 2_500_000);
                    faults.push(TimedFault {
                        at_us: heal,
                        fault: Fault::Heal,
                    });
                }
                Kind::Crash => {
                    let node = rng.below(nodes as u64) as NodeId;
                    let others = stateless_until
                        .iter()
                        .enumerate()
                        .filter(|&(j, &u)| j != node as usize && u > t)
                        .count();
                    let allowed =
                        !vr_model || (stateless_until[node as usize] < t && others < f_vr);
                    if down_until[node as usize] < t && allowed {
                        let disk = *rng.pick(&profile.disk_modes).unwrap_or(&DiskMode::Clean);
                        let back = t + if rng.chance_ppm(500_000) {
                            rng.range(5_000, 80_000)
                        } else {
                            rng.range(80_000, 1_500_000)
                        };
                        down_until[node as usize] = back;
                        stateless_until[node as usize] = back + VR_RECOVERY_US;
                        faults.push(TimedFault {
                            at_us: t,
                            fault: Fault::Crash { node, disk },
                        });
                        faults.push(TimedFault {
                            at_us: back,
                            fault: Fault::Restart { node },
                        });
                    }
                }
                Kind::Lossy => {
                    let ppm = rng.range(20_000, 300_000) as u32;
                    faults.push(TimedFault {
                        at_us: t,
                        fault: Fault::Drop { ppm },
                    });
                    faults.push(TimedFault {
                        at_us: t + rng.range(200_000, 2_000_000),
                        fault: Fault::Drop { ppm: 0 },
                    });
                }
                Kind::Duplicate => {
                    let ppm = rng.range(50_000, 400_000) as u32;
                    faults.push(TimedFault {
                        at_us: t,
                        fault: Fault::Duplicate { ppm },
                    });
                    faults.push(TimedFault {
                        at_us: t + rng.range(200_000, 3_000_000),
                        fault: Fault::Duplicate { ppm: 0 },
                    });
                }
                Kind::Slow => {
                    let max_us = rng.range(30_000, 250_000);
                    faults.push(TimedFault {
                        at_us: t,
                        fault: Fault::Delay {
                            min_us: 1_000,
                            max_us,
                        },
                    });
                    faults.push(TimedFault {
                        at_us: t + rng.range(200_000, 2_000_000),
                        fault: Fault::Delay {
                            min_us: 1_000,
                            max_us: 10_000,
                        },
                    });
                }
                Kind::Drift => {
                    let node = rng.below(nodes as u64) as NodeId;
                    let lim = if profile.extreme_drift { 300_000 } else { 400 };
                    let ppm = rng.range(0, 2 * lim + 1) as i64 - lim as i64;
                    faults.push(TimedFault {
                        at_us: t,
                        fault: Fault::Drift { node, ppm },
                    });
                }
                Kind::ClockStep => {
                    // Mostly the leader, mostly back by 100 ms to 2 s; then, half the time,
                    // cut the leader off while its lease would still look long.
                    let size = rng.range(100_000, 2_000_001) as i64;
                    let us = if rng.chance_ppm(750_000) { -size } else { size };
                    let fault = if rng.chance_ppm(750_000) {
                        Fault::ClockStepLeader { us }
                    } else {
                        Fault::ClockStep {
                            node: rng.below(nodes as u64) as NodeId,
                            us,
                        }
                    };
                    faults.push(TimedFault { at_us: t, fault });
                    if rng.chance_ppm(500_000) {
                        let cut = t + rng.range(1_000, 200_001);
                        faults.push(TimedFault {
                            at_us: cut,
                            fault: Fault::IsolateLeader,
                        });
                        faults.push(TimedFault {
                            at_us: cut + rng.range(300_000, 1_500_001),
                            fault: Fault::Heal,
                        });
                    }
                }
                Kind::OneWay => {
                    // Half the time the leader. Deaf: it keeps sending but hears nothing. Mute:
                    // it hears everything but nothing it sends arrives.
                    let deaf = rng.chance_ppm(500_000);
                    let fault = match (rng.chance_ppm(500_000), deaf) {
                        (true, true) => Fault::DeafenLeader,
                        (true, false) => Fault::MuteLeader,
                        (false, true) => Fault::Deafen {
                            node: rng.below(nodes as u64) as NodeId,
                        },
                        (false, false) => Fault::Mute {
                            node: rng.below(nodes as u64) as NodeId,
                        },
                    };
                    faults.push(TimedFault { at_us: t, fault });
                    faults.push(TimedFault {
                        at_us: t + rng.range(200_000, 2_500_001),
                        fault: Fault::Heal,
                    });
                }
                Kind::LeaderIsolate => {
                    faults.push(TimedFault {
                        at_us: t,
                        fault: Fault::IsolateLeader,
                    });
                    faults.push(TimedFault {
                        at_us: t + rng.range(100_000, 2_000_000),
                        fault: Fault::Heal,
                    });
                }
                // Drawn only when aiming, so other profiles draw exactly what they always drew.
                Kind::LeaderCrash if profile.aim_restart && rng.chance_ppm(500_000) => {
                    // A leader bounces while its last heartbeats are still in the network: a
                    // delay spike just before the crash holds them up, the leader is back within
                    // 5 to 60 ms (and may win the next term), and later whoever leads is cut off.
                    let disk = *rng.pick(&profile.disk_modes).unwrap_or(&DiskMode::Clean);
                    let spike = t.saturating_sub(rng.range(60_000, 150_000));
                    faults.push(TimedFault {
                        at_us: spike,
                        fault: Fault::Delay {
                            min_us: 1_000,
                            max_us: rng.range(400_000, 900_000),
                        },
                    });
                    faults.push(TimedFault {
                        at_us: t,
                        fault: Fault::CrashLeader { disk },
                    });
                    faults.push(TimedFault {
                        at_us: t + rng.range(5_000, 60_000),
                        fault: Fault::RestartAll,
                    });
                    let calm = t + rng.range(50_000, 200_000);
                    faults.push(TimedFault {
                        at_us: calm,
                        fault: Fault::Delay {
                            min_us: 1_000,
                            max_us: 10_000,
                        },
                    });
                    let cut = t + rng.range(500_000, 1_500_000);
                    faults.push(TimedFault {
                        at_us: cut,
                        fault: Fault::IsolateLeader,
                    });
                    faults.push(TimedFault {
                        at_us: cut + rng.range(300_000, 1_500_000),
                        fault: Fault::Heal,
                    });
                }
                Kind::LeaderCrash => {
                    let disk = *rng.pick(&profile.disk_modes).unwrap_or(&DiskMode::Clean);
                    faults.push(TimedFault {
                        at_us: t,
                        fault: Fault::CrashLeader { disk },
                    });
                    let back = t + if rng.chance_ppm(500_000) {
                        rng.range(5_000, 120_000)
                    } else {
                        rng.range(120_000, 1_500_000)
                    };
                    faults.push(TimedFault {
                        at_us: back,
                        fault: Fault::RestartAll,
                    });
                }
                Kind::Rolling => {
                    // An operator restarting every server in turn, a little too quickly.
                    let gap = rng.range(0, 60_000);
                    let mut order: Vec<NodeId> = (0..nodes).collect();
                    rng.shuffle(&mut order);
                    let mut at = t;
                    for node in order {
                        if down_until[node as usize] >= at {
                            continue;
                        }
                        let disk = *rng.pick(&profile.disk_modes).unwrap_or(&DiskMode::Clean);
                        let back = at + rng.range(5_000, 100_000);
                        down_until[node as usize] = back;
                        faults.push(TimedFault {
                            at_us: at,
                            fault: Fault::Crash { node, disk },
                        });
                        faults.push(TimedFault {
                            at_us: back,
                            fault: Fault::Restart { node },
                        });
                        at += gap;
                    }
                }
                Kind::Gauntlet if voters >= 5 && !profile.aim_lead && rng.chance_ppm(500_000) => {
                    // A leader with one follower, a rival with none, the first leader again with
                    // the rival, then a majority that never heard of the second reign.
                    let mut p: Vec<NodeId> = (0..voters).collect();
                    rng.shuffle(&mut p);
                    let (l, a, c, d, e) = (p[0], p[1], p[2], p[3], p[4]);
                    let mut at = t;
                    for (groups, min_us, max_us) in [
                        (vec![vec![l, a], vec![c, d, e]], 300_000, 900_000),
                        (vec![vec![c], vec![l, a], vec![d, e]], 50_000, 300_000),
                        (vec![vec![l, c, d], vec![a, e]], 300_000, 900_000),
                        (vec![vec![l, c], vec![a, d, e]], 800_000, 2_000_000),
                    ] {
                        faults.push(TimedFault {
                            at_us: at,
                            fault: Fault::Partition { groups },
                        });
                        at += rng.range(min_us, max_us);
                    }
                    faults.push(TimedFault {
                        at_us: at,
                        fault: Fault::Heal,
                    });
                    // The next fault waits for this one.
                    t = at;
                }
                Kind::Gauntlet if voters >= 5 && profile.figure8 => {
                    let mut p: Vec<NodeId> = (0..voters).collect();
                    rng.shuffle(&mut p);
                    let (l, a, c, d, e) = (p[0], p[1], p[2], p[3], p[4]);
                    let alone = vec![vec![c], vec![l, a], vec![d, e]];
                    let t2 = t + rng.range(300_000, 1_200_000);
                    let t3 = t2 + rng.range(100_000, 500_000);
                    // Long enough to win, and on some runs just long enough to send old entries.
                    let t4 = t3 + rng.range(150_000, 600_000);
                    let end = t4 + rng.range(800_000, 2_000_000);
                    let first = vec![vec![l, a], vec![c, d, e]];
                    let again = vec![vec![l, a, d], vec![c, e]];
                    let last = vec![vec![l, a], vec![c, d, e]];
                    for (at_us, fault) in [
                        (t, Fault::Partition { groups: first }),
                        (
                            t + 1,
                            Fault::PartitionOnLead {
                                node: c,
                                groups: alone.clone(),
                            },
                        ),
                        (t2, Fault::Partition { groups: alone }),
                        (t3, Fault::Partition { groups: again }),
                        (t4, Fault::Partition { groups: last }),
                        (end, Fault::Heal),
                    ] {
                        faults.push(TimedFault { at_us, fault });
                    }
                    t = end;
                }
                Kind::Gauntlet if voters >= 5 && profile.aim_lead => {
                    // As above, but the old answers can reach the first leader. The rival is cut
                    // off the moment it leads, so what it writes stays with it. The follower whose
                    // old answers matter (a) stays linked to the first leader, but hears nothing
                    // and what it sends now comes too late: only its old messages arrive.
                    let mut p: Vec<NodeId> = (0..voters).collect();
                    rng.shuffle(&mut p);
                    let (l, a, c, d, e) = (p[0], p[1], p[2], p[3], p[4]);
                    let alone = vec![vec![c], vec![l, a], vec![d, e]];
                    let second = vec![vec![l, a, c], vec![d, e]];
                    let t2 = t + rng.range(300_000, 1_200_000);
                    let t3 = t2 + rng.range(100_000, 500_000);
                    // VR must pass other servers' views before the first one's turn.
                    let t4 = t3 + rng.range(300_000, 2_500_000);
                    let t5 = t4 + rng.range(50_000, 300_000);
                    let end = t5 + rng.range(800_000, 2_000_000);
                    let last = vec![vec![l, c], vec![a, d, e]];
                    for (at_us, fault) in [
                        (
                            t,
                            Fault::Partition {
                                groups: vec![vec![l, a], vec![c, d, e]],
                            },
                        ),
                        (
                            t + 1,
                            Fault::PartitionOnLead {
                                node: c,
                                groups: alone.clone(),
                            },
                        ),
                        (t2, Fault::Partition { groups: alone }),
                        (t3, Fault::Deafen { node: a }),
                        (
                            t3,
                            Fault::Stall {
                                node: a,
                                extra_us: 10_000_000,
                                until_us: t5,
                            },
                        ),
                        (
                            t3 + 1,
                            Fault::Partition {
                                groups: vec![vec![l, a, c, d], vec![e]],
                            },
                        ),
                        (
                            t3 + 2,
                            Fault::PartitionOnLead {
                                node: l,
                                groups: second.clone(),
                            },
                        ),
                        (t4, Fault::Partition { groups: second }),
                        (t5, Fault::Heal),
                        (t5 + 1, Fault::Partition { groups: last }),
                        (end, Fault::Heal),
                    ] {
                        faults.push(TimedFault { at_us, fault });
                    }
                    t = end;
                }
                Kind::Gauntlet => {
                    // One server crashes twice, so answers to its first restart can reach the
                    // second; then another server is cut off.
                    let mut p: Vec<NodeId> = (0..voters).collect();
                    rng.shuffle(&mut p);
                    let (x, y) = (p[0], p[1]);
                    let mut at = t;
                    for _ in 0..2 {
                        faults.push(TimedFault {
                            at_us: at,
                            fault: Fault::Crash {
                                node: x,
                                disk: DiskMode::Clean,
                            },
                        });
                        at += rng.range(5_000, 30_000);
                        faults.push(TimedFault {
                            at_us: at,
                            fault: Fault::Restart { node: x },
                        });
                        at += rng.range(100_000, 900_000);
                    }
                    let cut = at - rng.range(0, 100_000);
                    faults.push(TimedFault {
                        at_us: cut,
                        fault: Fault::Isolate { node: y },
                    });
                    let heal = cut + rng.range(800_000, 2_000_000);
                    faults.push(TimedFault {
                        at_us: heal,
                        fault: Fault::Heal,
                    });
                    down_until[x as usize] = at;
                    t = heal;
                }
                Kind::Transfer => {
                    faults.push(TimedFault {
                        at_us: t,
                        fault: Fault::TransferLeader {
                            pick: rng.below(256) as u8,
                        },
                    });
                    if profile.aim_transfer && rng.chance_ppm(500_000) {
                        faults.push(TimedFault {
                            at_us: t + rng.range(1_000, 40_001),
                            fault: Fault::IsolateHandedOver,
                        });
                        faults.push(TimedFault {
                            at_us: t + rng.range(100_000, 2_000_000),
                            fault: Fault::Heal,
                        });
                    }
                }
                // Drawn only when aiming, so other profiles draw exactly what they always drew.
                Kind::Membership if profile.aim_membership && rng.chance_ppm(500_000) => {
                    faults.push(TimedFault {
                        at_us: t,
                        fault: Fault::RemoveLeader,
                    });
                    faults.push(TimedFault {
                        at_us: t + rng.range(1_000, 40_001),
                        fault: Fault::IsolateLeader,
                    });
                }
                Kind::Membership if profile.joint => {
                    // Joint consensus: swap up to two voters for spares in one change, which a
                    // single-server change cannot do safely.
                    let spare: Vec<NodeId> = (0..nodes).filter(|n| !members.contains(n)).collect();
                    let k = rng.range(1, spare.len().min(2) as u64 + 1) as usize;
                    let mut next = members.clone();
                    for s in spare.iter().take(k) {
                        let out = *rng.pick(&next).unwrap();
                        next.retain(|&m| m != out);
                        next.push(*s);
                    }
                    next.sort_unstable();
                    members = next.clone();
                    faults.push(TimedFault {
                        at_us: t,
                        fault: Fault::Reconfigure { members: next },
                    });
                }
                Kind::Membership => {
                    let spare: Vec<NodeId> = (0..nodes).filter(|n| !members.contains(n)).collect();
                    let add = !spare.is_empty() && (members.len() <= 3 || rng.chance_ppm(500_000));
                    if !spare.is_empty() && members.len() > 3 && rng.chance_ppm(400_000) {
                        // Replace a server: add the new one and remove the old one back to back.
                        let new = *rng.pick(&spare).unwrap();
                        let old = *rng.pick(&members).unwrap();
                        members.push(new);
                        members.retain(|&m| m != old);
                        faults.push(TimedFault {
                            at_us: t,
                            fault: Fault::AddServer { node: new },
                        });
                        faults.push(TimedFault {
                            at_us: t,
                            fault: Fault::RemoveServer { node: old },
                        });
                    } else if add {
                        let node = *rng.pick(&spare).unwrap();
                        members.push(node);
                        faults.push(TimedFault {
                            at_us: t,
                            fault: Fault::AddServer { node },
                        });
                    } else if members.len() > 3 {
                        let node = *rng.pick(&members).unwrap();
                        members.retain(|&m| m != node);
                        faults.push(TimedFault {
                            at_us: t,
                            fault: Fault::RemoveServer { node },
                        });
                    }
                }
            }
            t += rng.range(profile.gap_min_us, profile.gap_max_us);
        }
        if profile.pct {
            // A separate stream, so profiles without PCT draw exactly what they always drew.
            let mut prng = Rng::new(seed).fork(0x9C7);
            for _ in 0..prng.range(1, 4) {
                let at = prng.range(200_000, horizon.saturating_sub(500_000).max(200_001));
                faults.push(TimedFault {
                    at_us: at,
                    fault: Fault::Stall {
                        node: prng.below(nodes as u64) as NodeId,
                        extra_us: prng.range(50_000, 600_001),
                        until_us: at + prng.range(100_000, 2_000_001),
                    },
                });
            }
        }
        faults.sort_by_key(|f| f.at_us);
        faults.retain(|f| f.at_us < horizon);
        if profile.settle_us > 0 {
            // A separate stream, so profiles without a settle draw exactly what they always drew.
            let mut srng = Rng::new(seed).fork(0x5E77);
            let f = (voters as u64 - 1) / 2;
            let mut all: Vec<NodeId> = (0..voters).collect();
            srng.shuffle(&mut all);
            all.truncate(srng.below(f + 1) as usize);
            all.sort_unstable();
            if profile.settle_deaf_leader {
                all.clear();
            }
            faults.push(TimedFault {
                at_us: horizon,
                fault: Fault::Settle { down: all },
            });
            if profile.settle_deaf_leader {
                faults.push(TimedFault {
                    at_us: horizon + 1_000_000,
                    fault: Fault::DeafenLeader,
                });
            }
            s.horizon_us = horizon + profile.settle_us;
        }
        s.faults = faults;
        s
    }
}

/// How long the VR-model nemesis assumes a restarted VR replica needs to recover.
const VR_RECOVERY_US: u64 = 2_000_000;

/// Quiet time after a `Settle` in the liveness profile.
pub const LIVENESS_TAIL_US: u64 = 8_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Partition,
    Crash,
    Lossy,
    Duplicate,
    Slow,
    Drift,
    Membership,
    LeaderIsolate,
    LeaderCrash,
    Rolling,
    Transfer,
    /// See `FaultProfile::gauntlet`.
    Gauntlet,
    ClockStep,
    OneWay,
}

/// Which faults a random scenario may contain.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FaultProfile {
    pub partitions: bool,
    pub crashes: bool,
    pub disk_modes: Vec<DiskMode>,
    pub lossy: bool,
    pub duplicates: bool,
    pub slow: bool,
    pub drift: bool,
    pub extreme_drift: bool,
    pub membership: bool,
    pub gap_min_us: u64,
    pub gap_max_us: u64,
    pub horizon_us: u64,
    pub max_ops: u32,
    pub bugs: BugSet,
    pub read_mode: ReadMode,
    /// Add 1 to 3 `Stall` faults (PCT-style schedule perturbation).
    pub pct: bool,
    pub workload: Workload,
    pub protocol: Protocol,
    pub prevote: bool,
    /// Membership changes through joint consensus, several servers at a time.
    pub joint: bool,
    /// After the horizon, a `Settle` fault keeps up to a minority down, then this much quiet time
    /// in which the cluster must make progress. Zero: no settle, no liveness check.
    pub settle_us: u64,
    /// The settle leaves nobody down, but a second later the leader goes deaf for good: it still
    /// sends heartbeats and hears nothing. The others are a healthy majority and must go on.
    pub settle_deaf_leader: bool,
    /// Half of the membership faults remove the current leader and isolate it a few
    /// milliseconds later (`RemoveLeader`, then `IsolateLeader`).
    pub aim_membership: bool,
    /// Leaders hand leadership to another voter (Raft and Paxos).
    pub transfers: bool,
    /// Half of the transfers are followed 1 to 40 ms later by cutting off the old leader
    /// (`IsolateHandedOver`), while it may still think it leads.
    pub aim_transfer: bool,
    /// Followers answer reads (Raft only).
    pub follower_reads: bool,
    /// Half of the leader crashes are bounces: a delay spike holds the leader's last heartbeats
    /// in the network, the leader is back within 60 ms, and later whoever leads is cut off.
    pub aim_restart: bool,
    /// New servers catch up as learners before they join (Raft only).
    pub learners: bool,
    /// Client sessions expire after this long without a command (Raft only; 0: never).
    pub session_ttl_us: u64,
    /// Wall clocks are stepped, mostly the leader's and mostly backwards, and the leader is
    /// sometimes cut off soon after.
    pub clock_steps: bool,
    /// Raft sends snapshots in this many parts (0: whole).
    pub snapshot_parts: u8,
    /// See `NetConfig::late_ppm`.
    pub late_ppm: u32,
    /// See `NetConfig::echo_ppm`.
    pub echo_ppm: u32,
    /// Partitions and crashes in the order that old answers need to do harm (`Kind::Gauntlet`).
    pub gauntlet: bool,
    /// The gauntlet cuts the network the moment the first leader leads again.
    pub aim_lead: bool,
    /// The gauntlet follows Figure 8 of the Raft paper: a leader finishes an old entry that a
    /// later leader, cut off as it won, can still overwrite.
    pub figure8: bool,
    /// See `Scenario::append_max`.
    pub append_max: u8,
    /// One-way link faults: a node that cannot hear, or cannot be heard.
    pub one_way: bool,
    /// VR primaries step aside when no majority answers them.
    pub vr_check_quorum: bool,
    /// VR replicas compact applied ops into snapshots.
    pub vr_snapshots: bool,
}

/// Session lifetime in the `sessions` profile: shorter than a client's 1.5 s deadline, so a
/// client that keeps retrying through an outage can outlive its session.
pub const SESSION_TTL_US: u64 = 400_000;

impl Default for FaultProfile {
    fn default() -> Self {
        FaultProfile {
            partitions: true,
            crashes: true,
            disk_modes: vec![
                DiskMode::Clean,
                DiskMode::LoseUnsynced,
                DiskMode::TornUnsynced,
            ],
            lossy: true,
            duplicates: true,
            slow: true,
            drift: true,
            extreme_drift: false,
            membership: false,
            gap_min_us: 150_000,
            gap_max_us: 900_000,
            horizon_us: 10_000_000,
            max_ops: 1_500,
            bugs: BugSet::NONE,
            read_mode: ReadMode::ReadIndex,
            pct: false,
            workload: Workload::Register,
            protocol: Protocol::Raft,
            prevote: false,
            joint: false,
            settle_us: 0,
            aim_membership: false,
            transfers: false,
            aim_transfer: false,
            follower_reads: false,
            aim_restart: false,
            learners: false,
            session_ttl_us: 0,
            clock_steps: false,
            snapshot_parts: 0,
            late_ppm: 0,
            echo_ppm: 0,
            gauntlet: false,
            aim_lead: false,
            figure8: false,
            append_max: 0,
            one_way: false,
            settle_deaf_leader: false,
            vr_check_quorum: false,
            vr_snapshots: false,
        }
    }
}

impl FaultProfile {
    /// Swarm testing: a random subset of fault kinds and a random fault density, so some runs
    /// see one kind of trouble in depth instead of a little of everything. Keeps the bug, read
    /// mode, horizon and workload of `base`, and keeps membership changes if `base` needs them.
    pub fn swarm(seed: u64, base: &FaultProfile) -> FaultProfile {
        let mut r = Rng::new(seed).fork(0x5A4D);
        let mut p = base.clone();
        loop {
            p.partitions = r.chance_ppm(500_000);
            p.crashes = r.chance_ppm(500_000);
            p.lossy = r.chance_ppm(500_000);
            p.duplicates = r.chance_ppm(500_000);
            p.slow = r.chance_ppm(500_000);
            p.drift = r.chance_ppm(500_000);
            if p.partitions || p.crashes || p.lossy || p.duplicates || p.slow || p.drift {
                break;
            }
        }
        let modes: Vec<DiskMode> = base
            .disk_modes
            .iter()
            .copied()
            .filter(|_| r.chance_ppm(600_000))
            .collect();
        if !modes.is_empty() {
            p.disk_modes = modes;
        }
        p.gap_min_us = r.range(20_000, 300_001);
        p.gap_max_us = r.range(p.gap_min_us + 50_000, 900_001);
        p.pct = r.chance_ppm(500_000);
        p
    }

    pub(crate) fn kinds(&self) -> Vec<Kind> {
        let mut k = Vec::new();
        let mut add = |on: bool, kind: Kind, weight: usize| {
            if on {
                k.extend(std::iter::repeat_n(kind, weight));
            }
        };
        add(self.partitions, Kind::Partition, 3);
        add(self.crashes, Kind::Crash, 3);
        add(self.lossy, Kind::Lossy, 1);
        add(self.duplicates, Kind::Duplicate, 1);
        add(self.slow, Kind::Slow, 1);
        add(self.drift, Kind::Drift, 1);
        add(self.membership, Kind::Membership, 3);
        add(self.partitions, Kind::LeaderIsolate, 2);
        add(self.crashes, Kind::LeaderCrash, 2);
        add(self.crashes, Kind::Rolling, 1);
        add(self.transfers, Kind::Transfer, 3);
        add(self.clock_steps, Kind::ClockStep, 3);
        add(self.one_way, Kind::OneWay, 3);
        add(self.gauntlet, Kind::Gauntlet, 12);
        k
    }

    /// Multi-Paxos that swaps up to two servers at a time, half of the changes aimed at the
    /// leader.
    fn paxos_membership(&mut self) {
        self.protocol = Protocol::Paxos;
        self.membership = true;
        self.joint = true;
        self.aim_membership = true;
        self.prevote = true;
        self.vr_check_quorum = true;
    }

    fn vr_membership(&mut self) {
        self.protocol = Protocol::Vr;
        self.membership = true;
        self.joint = true;
        self.aim_membership = true;
        self.vr_check_quorum = true;
    }

    /// The profile a sweep uses to hunt one planted bug: every in-model fault, plus whatever
    /// that bug needs to be reachable at all (lease reads, membership changes).
    pub fn for_bug(bug: Option<Bug>) -> FaultProfile {
        let mut p = FaultProfile::default();
        if let Some(b) = bug {
            p.bugs = BugSet::only(b);
            match b {
                Bug::LeaseFromAck => p.read_mode = ReadMode::Lease,
                Bug::EagerConfig => p.membership = true,
                Bug::TxnReadAtReceipt | Bug::TxnSplitApply | Bug::TxnFollowerRead => {
                    p.workload = Workload::ListAppend
                }
                Bug::VrSkipRecovery | Bug::VrTruncateOnPrepare => p.protocol = Protocol::Vr,
                Bug::PaxosDamagedPromises => {
                    p.protocol = Protocol::Paxos;
                    p.disk_modes.push(DiskMode::Corrupt);
                }
                Bug::PaxosConfigSkipsPhase1 => p.paxos_membership(),
                Bug::VrEpochBeforeCommit => p.vr_membership(),
                Bug::VrDvcLogLen => {
                    p.protocol = Protocol::Vr;
                    p.vr_snapshots = true;
                }
                Bug::PaxosForgetPromise
                | Bug::PaxosFirstValue
                | Bug::PaxosStaleLearn
                | Bug::PaxosPromiseOffset => p.protocol = Protocol::Paxos,
                Bug::PaxosTransferSkipsPhase1 => {
                    p.protocol = Protocol::Paxos;
                    p.transfers = true;
                }
                Bug::PrevoteAsVote => p.prevote = true,
                Bug::CommitNeedsAll | Bug::FixedElectionTimeout => p.settle_us = LIVENESS_TAIL_US,
                Bug::NoCheckQuorum => {
                    p.one_way = true;
                    p.prevote = true;
                    p.vr_check_quorum = true;
                    p.settle_us = LIVENESS_TAIL_US;
                    p.settle_deaf_leader = true;
                }
                Bug::VrViewChangeNeedsAll => {
                    p.settle_us = LIVENESS_TAIL_US;
                    p.protocol = Protocol::Vr;
                }
                Bug::JointSingleMajority => {
                    p.membership = true;
                    p.joint = true;
                }
                Bug::TransferForcesVote => p.transfers = true,
                Bug::FollowerReadNoWait => p.follower_reads = true,
                // Needs a leader that restarts while its old heartbeats are still in flight.
                Bug::StaleRoundEcho => p.aim_restart = true,
                Bug::LearnerCounts => {
                    p.membership = true;
                    p.learners = true;
                }
                Bug::CorruptTruncates => p.disk_modes.push(DiskMode::Corrupt),
                Bug::SessionExpiryLocalClock => p.session_ttl_us = SESSION_TTL_US,
                Bug::SnapshotChunksMixed => p.snapshot_parts = 3,
                Bug::LeaseWallClock => {
                    p.clock_steps = true;
                    p.read_mode = ReadMode::Lease;
                }
                Bug::TransferKeepsLease => {
                    p.transfers = true;
                    p.aim_transfer = true;
                    p.read_mode = ReadMode::Lease;
                }
                Bug::RemovedNeverCampaigns => {
                    p.membership = true;
                    p.joint = true;
                    p.settle_us = LIVENESS_TAIL_US;
                    p.aim_membership = true;
                }
                _ => {}
            }
        }
        p
    }

    /// Named profiles for the CLI and the lab.
    pub fn named(name: &str) -> Option<FaultProfile> {
        let mut p = FaultProfile::default();
        match name {
            "mixed" => {}
            "membership" => p.membership = true,
            "txn" => p.workload = Workload::ListAppend,
            "vr" => p.protocol = Protocol::Vr,
            "paxos_corruption" => {
                p.protocol = Protocol::Paxos;
                p.disk_modes.push(DiskMode::Corrupt);
            }
            "paxos_corruption_liveness" => {
                p.protocol = Protocol::Paxos;
                p.disk_modes.push(DiskMode::Corrupt);
                p.settle_us = LIVENESS_TAIL_US;
            }
            "paxos_membership" => p.paxos_membership(),
            "vr_membership" => p.vr_membership(),
            "vr_membership_liveness" => {
                p.vr_membership();
                p.settle_us = LIVENESS_TAIL_US;
            }
            "paxos_membership_liveness" => {
                p.paxos_membership();
                p.settle_us = LIVENESS_TAIL_US;
            }
            "vr_snapshots" => {
                p.protocol = Protocol::Vr;
                p.vr_snapshots = true;
            }
            "paxos" => p.protocol = Protocol::Paxos,
            "prevote" => p.prevote = true,
            "joint" => {
                p.membership = true;
                p.joint = true;
            }
            "lease" => p.read_mode = ReadMode::Lease,
            "transfer" => p.transfers = true,
            "follower_reads" => p.follower_reads = true,
            "leader_restart" => p.aim_restart = true,
            "learners" => {
                p.membership = true;
                p.learners = true;
            }
            "lease_transfer" => {
                p.transfers = true;
                p.aim_transfer = true;
                p.read_mode = ReadMode::Lease;
            }
            "liveness" => p.settle_us = LIVENESS_TAIL_US,
            // Without PreVote a deaf node with an up-to-date log stalls the cluster for good
            // (see `deaf_node_without_prevote_stalls_the_cluster`), so this profile runs with it.
            "liveness_one_way" => {
                p.one_way = true;
                p.prevote = true;
                p.settle_us = LIVENESS_TAIL_US;
                p.settle_deaf_leader = true;
                p.vr_check_quorum = true;
            }
            "joint_liveness" => {
                p.membership = true;
                p.joint = true;
                p.settle_us = LIVENESS_TAIL_US;
                p.aim_membership = true;
            }
            "joint_liveness_prevote" => {
                p.membership = true;
                p.joint = true;
                p.settle_us = LIVENESS_TAIL_US;
                p.aim_membership = true;
                p.prevote = true;
            }
            "liveness_prevote" => {
                p.settle_us = LIVENESS_TAIL_US;
                p.prevote = true;
            }
            // Faults 20 to 120 ms apart, so leaders change often and a server may lead again while
            // replies from its first time are still on their way.
            "churn" => {
                p.gap_min_us = 20_000;
                p.gap_max_us = 120_000;
            }
            // Churn, and one message in twenty arrives up to three seconds late.
            "late" => {
                p.gap_min_us = 20_000;
                p.gap_max_us = 120_000;
                p.late_ppm = 50_000;
            }
            // Old answers come back, and the faults come in the order that makes them matter.
            "echo" => {
                p.gap_min_us = 100_000;
                p.gap_max_us = 400_000;
                p.echo_ppm = 300_000;
                p.gauntlet = true;
            }
            // The same, with the cut made the moment the first leader leads again.
            "echo_lead" => {
                p.gap_min_us = 100_000;
                p.gap_max_us = 400_000;
                p.echo_ppm = 300_000;
                p.gauntlet = true;
                p.aim_lead = true;
            }
            // One entry at a time, and second copies of old messages, which make a new leader start
            // again from its snapshot while a follower still holds leftovers.
            "leftovers" => {
                p.gap_min_us = 100_000;
                p.gap_max_us = 400_000;
                p.echo_ppm = 600_000;
                p.append_max = 1;
            }
            // Leaders send one entry at a time, and the cuts follow Figure 8 of the Raft paper.
            "old_entries" => {
                p.gap_min_us = 100_000;
                p.gap_max_us = 400_000;
                p.gauntlet = true;
                p.figure8 = true;
                p.append_max = 1;
            }
            // Leaders hand over, restart and come back, while some old messages are held.
            "leads_twice" => {
                p.gap_min_us = 50_000;
                p.gap_max_us = 300_000;
                p.late_ppm = 50_000;
                p.transfers = true;
                p.aim_transfer = true;
                p.aim_restart = true;
            }
            "calm" => {
                p.partitions = false;
                p.crashes = false;
                p.lossy = false;
                p.duplicates = false;
                p.slow = false;
                p.drift = false;
            }
            "corruption" => p.disk_modes.push(DiskMode::Corrupt),
            "sessions" => p.session_ttl_us = SESSION_TTL_US,
            // Every Raft feature at once, for the faults where they meet.
            "combined" => {
                p.membership = true;
                p.joint = true;
                p.prevote = true;
                p.transfers = true;
                p.follower_reads = true;
                p.disk_modes.push(DiskMode::Corrupt);
                p.session_ttl_us = SESSION_TTL_US;
                p.clock_steps = true;
                p.snapshot_parts = 3;
                p.one_way = true;
            }
            // The other half: learners instead of joint consensus, lease reads instead of
            // follower reads.
            "combined_lease" => {
                p.membership = true;
                p.learners = true;
                p.prevote = true;
                p.transfers = true;
                p.aim_transfer = true;
                p.read_mode = ReadMode::Lease;
                p.disk_modes.push(DiskMode::Corrupt);
                p.session_ttl_us = SESSION_TTL_US;
                p.clock_steps = true;
                p.snapshot_parts = 3;
                p.one_way = true;
            }
            "snapshot_parts" => p.snapshot_parts = 3,
            "one_way" => p.one_way = true,
            "clock_steps" => {
                p.clock_steps = true;
                p.read_mode = ReadMode::Lease;
            }
            "out_of_model" => {
                p.disk_modes = vec![DiskMode::Wipe];
                p.read_mode = ReadMode::Lease;
                p.extreme_drift = true;
            }
            _ => return None,
        }
        Some(p)
    }
}

fn is_zero_u64(x: &u64) -> bool {
    *x == 0
}

fn step_text(us: i64) -> String {
    let ms = us.unsigned_abs() / 1_000;
    if us < 0 {
        format!("back {ms} ms")
    } else {
        format!("forward {ms} ms")
    }
}

fn is_zero_u8(x: &u8) -> bool {
    *x == 0
}
