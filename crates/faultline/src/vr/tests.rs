use super::*;
use crate::kv::{Op, Response};
use crate::replica::Replica;
use crate::scenario::{FaultProfile, Protocol, Scenario};
use crate::sim::{self, Verdict};

/// Three replicas wired by hand: messages are delivered in FIFO order, and down replicas drop
/// what is sent to them.
struct Net {
    r: Vec<Option<VrReplica>>,
    disks: Vec<Option<VrDisk>>,
    q: std::collections::VecDeque<Envelope<Msg>>,
    replies: Vec<ClientReply>,
    applied: BTreeMap<(NodeId, u64), u64>,
    now: u64,
}

impl Net {
    fn new(bug: Option<Bug>) -> Net {
        let mut cfg = RaftConfig::default();
        if let Some(b) = bug {
            cfg.bugs = crate::bugs::BugSet::only(b);
        }
        let members = [0, 1, 2];
        let r = (0..3)
            .map(|i| {
                Some(VrReplica::boot(
                    i,
                    &cfg,
                    VrReplica::fresh_disk(i, &members),
                    Rng::new(i as u64),
                    0,
                ))
            })
            .collect();
        Net {
            r,
            disks: vec![None, None, None],
            q: Default::default(),
            replies: Vec::new(),
            applied: BTreeMap::new(),
            now: 0,
        }
    }

    fn cfg(&self) -> RaftConfig {
        self.r.iter().flatten().next().unwrap().cfg.clone()
    }

    fn drain(&mut self, i: usize) {
        if let Some(r) = self.r[i].as_mut() {
            for o in r.take_outbox() {
                match o {
                    Output::Send(e) => self.q.push_back(e),
                    Output::Reply(c) => self.replies.push(c),
                    Output::Snapshot { .. } => {}
                    Output::Applied { index, digest, .. } => {
                        let prev = self.applied.insert((i as NodeId, index), digest);
                        assert!(prev.is_none() || prev == Some(digest));
                    }
                }
            }
        }
    }

    fn settle(&mut self) {
        for i in 0..3 {
            self.drain(i);
        }
        while let Some(e) = self.q.pop_front() {
            let to = e.to as usize;
            if let Some(r) = self.r[to].as_mut() {
                r.handle_message(self.now, e);
                self.drain(to);
            }
        }
    }

    fn put(&mut self, at: usize, seq: u64, v: &str) {
        let req = ClientRequest {
            client: 0,
            seq,
            op: Op::Put {
                key: "k".into(),
                value: v.into(),
            },
        };
        self.r[at].as_mut().unwrap().handle_client(self.now, req);
        self.settle();
    }

    fn tick(&mut self, i: usize, dt: u64) {
        self.now += dt;
        if let Some(r) = self.r[i].as_mut() {
            r.tick(self.now);
        }
        self.settle();
    }

    fn crash(&mut self, i: usize) {
        let r = self.r[i].take().unwrap();
        self.disks[i] = Some(r.crash(DiskMode::Clean, &mut Rng::new(0)));
    }

    fn restart(&mut self, i: usize) {
        let d = self.disks[i].take().unwrap();
        let cfg = self.cfg();
        self.r[i] = Some(VrReplica::boot(
            i as NodeId,
            &cfg,
            d,
            Rng::new(100 + i as u64),
            self.now,
        ));
        self.settle();
    }

    fn get(&self, i: usize) -> &VrReplica {
        self.r[i].as_ref().unwrap()
    }
}

#[test]
fn primary_of_view_zero_commits() {
    let mut n = Net::new(None);
    n.put(0, 1, "a");
    assert_eq!(n.get(0).commit, 1);
    assert_eq!(n.replies.len(), 1);
    assert_eq!(n.replies[0].reply, Reply::Ok(Response::Done));
    // A backup learns the commit with the next heartbeat.
    n.tick(0, 60_000);
    assert_eq!(n.get(1).commit, 1);
    assert_eq!(n.get(1).kv.read("k").as_deref(), Some("a"));
}

#[test]
fn backup_redirects_clients_to_the_primary() {
    let mut n = Net::new(None);
    n.put(1, 1, "a");
    assert_eq!(n.replies[0].reply, Reply::NotLeader(Some(0)));
}

#[test]
fn view_change_preserves_committed_ops() {
    let mut n = Net::new(None);
    n.put(0, 1, "a");
    n.put(0, 2, "b");
    n.crash(0);
    // n1's timer fires: view 1, whose primary is n1.
    n.tick(1, 1_000_000);
    assert_eq!(n.get(1).view, 1);
    assert_eq!(n.get(1).status, Status::Normal);
    assert_eq!(n.get(1).role(), Role::Leader);
    assert_eq!(n.get(1).op(), 2);
    n.put(1, 3, "c");
    assert_eq!(n.get(1).commit, 3);
    assert_eq!(n.get(1).kv.read("k").as_deref(), Some("c"));
}

#[test]
fn recovery_waits_for_the_primary() {
    let mut n = Net::new(None);
    n.put(0, 1, "a");
    n.crash(1);
    n.crash(0);
    n.restart(1);
    // Only n2 is normal, and it is not the primary: n1 cannot recover yet.
    assert_eq!(n.get(1).status, Status::Recovering);
    assert_eq!(n.get(1).op(), 0);
    n.restart(0);
    // n0 also recovers; no primary is normal, so both wait.
    assert_eq!(n.get(0).status, Status::Recovering);
    assert!(n.replies.iter().all(|r| r.seq == 1));
}

#[test]
fn recovered_replica_adopts_the_primarys_log() {
    let mut n = Net::new(None);
    n.put(0, 1, "a");
    n.put(0, 2, "b");
    n.crash(2);
    n.restart(2);
    assert_eq!(n.get(2).status, Status::Normal);
    assert_eq!(n.get(2).op(), 2);
    assert_eq!(n.get(2).kv.read("k").as_deref(), Some("b"));
}

#[test]
fn skipping_recovery_rejoins_empty() {
    let mut n = Net::new(Some(Bug::VrSkipRecovery));
    n.put(0, 1, "a");
    n.crash(1);
    n.restart(1);
    assert_eq!(n.get(1).status, Status::Normal);
    assert_eq!(n.get(1).op(), 0);
}

#[test]
fn vr_majority_down_is_safe() {
    let p = FaultProfile {
        protocol: Protocol::Vr,
        ..FaultProfile::default()
    };
    for seed in 0..40 {
        let mut s = Scenario::random(seed, &p);
        // Crash two of three (or three of five) replicas together, then restart them.
        let k = s.voters as usize / 2 + 1;
        for i in 0..k {
            s.faults.push(crate::scenario::TimedFault {
                at_us: 3_000_000,
                fault: crate::scenario::Fault::Crash {
                    node: i as NodeId,
                    disk: DiskMode::Clean,
                },
            });
            s.faults.push(crate::scenario::TimedFault {
                at_us: 3_500_000,
                fault: crate::scenario::Fault::Restart { node: i as NodeId },
            });
        }
        s.faults.sort_by_key(|f| f.at_us);
        let r = sim::run(&s);
        assert_ne!(r.verdict, Verdict::Fail, "seed {seed}: {:?}", r.violation);
    }
}

#[test]
fn vr_correct_build_passes_random_runs() {
    let p = FaultProfile::named("vr").unwrap();
    for seed in 0..60 {
        let r = sim::run(&Scenario::random(seed, &p));
        assert_eq!(r.verdict, Verdict::Pass, "seed {seed}: {:?}", r.violation);
    }
}

/// Found by the 20,000-seed sweep. n3 missed StartView for view 4, learned of the view from a
/// Prepare, cut its log back to its commit number and called itself normal in view 4. In the
/// view-5 change that short log beat longer view-3 logs and dropped op 78, which the view-2
/// primary had committed and applied before it crashed.
#[test]
fn a_replica_that_missed_start_view_does_not_shorten_the_chosen_log() {
    let p = FaultProfile::named("vr").unwrap();
    let r = sim::run(&Scenario::random(9112, &p));
    assert_eq!(r.verdict, Verdict::Pass, "{:?}", r.violation);
}

fn alone(size: u8) -> VrReplica {
    let members: Vec<NodeId> = (0..size).collect();
    let disk = VrReplica::fresh_disk(0, &members);
    VrReplica::boot(0, &RaftConfig::default(), disk, Rng::new(1), 0)
}

fn tell(r: &mut VrReplica, from: NodeId, msg: Msg) {
    r.handle_message(1_000, Envelope { from, to: 0, msg });
}

/// A log sent for view 3 must not count toward view 6, which has the same primary: ops may have
/// been chosen in between. The model checker stops before any server is primary twice.
#[test]
fn a_view_change_ignores_logs_sent_for_an_earlier_view() {
    let mut r = alone(3);
    let dvc = |view| Msg::DoViewChange {
        view,
        snap: None,
        log: Arc::new(Vec::new()),
        last_normal: 0,
        commit: 0,
    };
    tell(&mut r, 2, dvc(3));
    tell(&mut r, 1, Msg::StartViewChange { view: 4 });
    tell(&mut r, 1, Msg::StartViewChange { view: 6 });
    assert_eq!(r.status, Status::ViewChange, "no log for view 6 came in");
    tell(&mut r, 1, dvc(6));
    assert_eq!(r.status, Status::Normal);
}

/// A primary that leads again must not count an answer from its first time. This needs five
/// servers to do harm, as in Multi-Paxos.
#[test]
fn a_primary_ignores_acks_from_its_earlier_view() {
    let mut r = alone(5);
    for from in [1, 2] {
        tell(&mut r, from, Msg::StartViewChange { view: 5 });
    }
    for from in [1, 2] {
        tell(
            &mut r,
            from,
            Msg::DoViewChange {
                view: 5,
                snap: None,
                log: Arc::new(Vec::new()),
                last_normal: 4,
                commit: 0,
            },
        );
    }
    assert_eq!(r.role(), Role::Leader);
    r.handle_client(
        1_000,
        ClientRequest {
            client: 1,
            seq: 1,
            op: Op::Put {
                key: "k".into(),
                value: "v".into(),
            },
        },
    );
    tell(&mut r, 1, Msg::PrepareOk { view: 5, op: 1 });
    tell(&mut r, 2, Msg::PrepareOk { view: 0, op: 1 });
    assert_eq!(r.commit(), 0, "two of five hold it in view 5");
    tell(&mut r, 2, Msg::PrepareOk { view: 5, op: 1 });
    assert_eq!(r.commit(), 1);
}

/// A restarted server must not use answers meant for its previous life: they may be out of date.
#[test]
fn recovery_ignores_answers_to_an_earlier_restart() {
    let disk = VrDisk {
        initial: vec![0, 1, 2],
        members: vec![0, 1, 2],
        restarted: true,
        view: 0,
    };
    let mut r = VrReplica::boot(0, &RaftConfig::default(), disk, Rng::new(1), 0);
    let answer = |nonce, state| Msg::RecoveryResponse {
        view: 1,
        nonce,
        state,
    };
    let state = || Some((None, Arc::new(Vec::new()), 0));
    let nonce = r.nonce;
    let old = nonce ^ 1;
    tell(&mut r, 1, answer(old, state()));
    tell(&mut r, 2, answer(old, None));
    assert_eq!(r.status, Status::Recovering);
    tell(&mut r, 1, answer(nonce, state()));
    tell(&mut r, 2, answer(nonce, None));
    assert_eq!(r.status, Status::Normal);
}

/// An operation lost on the way goes out again with the next heartbeat. Without that nothing
/// breaks, but the operation waits for the next write or the next view.
#[test]
fn a_primary_sends_a_lost_operation_again() {
    let mut r = alone(3);
    assert_eq!(r.role(), Role::Leader);
    r.handle_client(
        1_000,
        ClientRequest {
            client: 1,
            seq: 1,
            op: Op::Put {
                key: "k".into(),
                value: "v".into(),
            },
        },
    );
    r.take_outbox();
    let later = 1_000 + r.cfg.heartbeat_us;
    r.tick(later);
    let again = r.take_outbox().into_iter().any(|o| {
        matches!(
            o,
            Output::Send(Envelope {
                msg: Msg::Prepare { entries, .. },
                ..
            }) if !entries.is_empty()
        )
    });
    assert!(again, "the first copy was lost");
}

#[test]
fn snapshots_compact_recover_and_catch_up_a_lagging_backup() {
    let cfg = RaftConfig {
        vr_snapshots: true,
        snapshot_threshold: 3,
        ..RaftConfig::default()
    };
    let members = [0, 1, 2];
    let mut r: Vec<Option<VrReplica>> = (0..3)
        .map(|i| {
            Some(VrReplica::boot(
                i,
                &cfg,
                VrReplica::fresh_disk(i, &members),
                Rng::new(i as u64),
                0,
            ))
        })
        .collect();
    let mut net = Net {
        r: std::mem::take(&mut r),
        disks: vec![None, None, None],
        q: Default::default(),
        replies: Vec::new(),
        applied: BTreeMap::new(),
        now: 0,
    };
    // Take backup 2 offline while primary 0 and backup 1 commit and compact 4 ops.
    net.crash(2);
    for seq in 1..=4 {
        net.put(0, seq, &format!("v{seq}"));
    }
    assert!(net.get(0).snap >= 3, "primary compacted");
    assert_eq!(net.get(0).kv.read("k").as_deref(), Some("v4"));
    // Backup 2 restarts and recovers directly from the primary's snapshot.
    net.restart(2);
    assert_eq!(net.get(2).status, Status::Normal);
    assert_eq!(net.get(2).snap, net.get(0).snap);
    assert_eq!(net.get(2).kv.read("k").as_deref(), Some("v4"));
    // Now isolate backup 1 while 0 and 2 advance past another snapshot; when 1 hears a heartbeat
    // it catches up via Msg::Snap.
    let saved_1 = net.r[1].take();
    for seq in 5..=8 {
        net.put(0, seq, &format!("v{seq}"));
    }
    assert!(net.get(0).snap >= 6);
    net.r[1] = saved_1;
    let hb = net.get(0).cfg.heartbeat_us;
    net.tick(0, hb);
    assert_eq!(net.get(1).snap, net.get(0).snap);
    assert_eq!(net.get(1).kv.read("k").as_deref(), Some("v8"));
}

#[test]
fn stale_snap_in_same_view_does_not_roll_back_or_truncate() {
    let cfg = RaftConfig {
        vr_snapshots: true,
        snapshot_threshold: 2,
        ..RaftConfig::default()
    };
    let members = [0, 1, 2];
    let mut r = VrReplica::boot(1, &cfg, VrReplica::fresh_disk(1, &members), Rng::new(1), 0);
    // Catch backup 1 up to snap=2, op=4, applied=3.
    let mut kv2 = Kv::default();
    kv2.apply(
        &Command {
            client: 1,
            seq: 1,
            op: Op::Put {
                key: "k".into(),
                value: "v2".into(),
            },
            at: 0,
        },
        true,
    );
    let e3 = Arc::new(Entry::new(
        0,
        EntryData::Cmd(Command {
            client: 1,
            seq: 3,
            op: Op::Put {
                key: "k".into(),
                value: "v3".into(),
            },
            at: 0,
        }),
    ));
    let e4 = Arc::new(Entry::new(
        0,
        EntryData::Cmd(Command {
            client: 1,
            seq: 4,
            op: Op::Put {
                key: "k".into(),
                value: "v4".into(),
            },
            at: 0,
        }),
    ));
    r.handle_message(
        10,
        Envelope {
            from: 0,
            to: 1,
            msg: Msg::Snap {
                view: 0,
                snap: 2,
                kv: Arc::new(kv2.clone()),
                entries: Arc::new(vec![e3.clone(), e4]),
                commit: 3,
            },
        },
    );
    assert_eq!(r.applied, 3);
    assert_eq!(r.op(), 4);
    assert_eq!(r.kv.read("k").as_deref(), Some("v3"));
    // A delayed older Msg::Snap in the same view (snap=1, empty tail) must not roll back or drop op 4.
    r.handle_message(
        20,
        Envelope {
            from: 0,
            to: 1,
            msg: Msg::Snap {
                view: 0,
                snap: 1,
                kv: Arc::new(Kv::default()),
                entries: Arc::new(vec![]),
                commit: 1,
            },
        },
    );
    assert_eq!(r.snap, 2);
    assert_eq!(r.applied, 3);
    assert_eq!(r.op(), 4);
    assert_eq!(r.kv.read("k").as_deref(), Some("v3"));
}

#[test]
fn view_change_keeps_compacted_ops_and_dvc_log_len_bug_drops_them() {
    let run_case = |bug: Option<Bug>| -> Option<String> {
        let mut cfg = RaftConfig {
            vr_snapshots: true,
            snapshot_threshold: 2,
            ..RaftConfig::default()
        };
        if let Some(b) = bug {
            cfg.bugs = crate::bugs::BugSet::only(b);
        }
        let members = [0, 1, 2];
        let mut r = VrReplica::boot(1, &cfg, VrReplica::fresh_disk(1, &members), Rng::new(1), 0);
        // Replica 1 starts a view change to view 1 (where 1 is primary).
        // Replica 1 holds 1 uncompacted op; replica 0 compacted 2 ops (snap=2, log=[]).
        let e1 = Arc::new(Entry::new(
            0,
            EntryData::Cmd(Command {
                client: 1,
                seq: 1,
                op: Op::Put {
                    key: "k".into(),
                    value: "v1".into(),
                },
                at: 0,
            }),
        ));
        let mut kv2 = Kv::default();
        kv2.apply(
            &Command {
                client: 1,
                seq: 2,
                op: Op::Put {
                    key: "k".into(),
                    value: "v2".into(),
                },
                at: 0,
            },
            true,
        );
        r.handle_message(
            10,
            Envelope {
                from: 0,
                to: 1,
                msg: Msg::Prepare {
                    view: 0,
                    start: 1,
                    entries: vec![e1],
                    commit: 1,
                },
            },
        );
        r.handle_message(
            20,
            Envelope {
                from: 0,
                to: 1,
                msg: Msg::StartViewChange { view: 1 },
            },
        );
        r.handle_message(
            21,
            Envelope {
                from: 0,
                to: 1,
                msg: Msg::DoViewChange {
                    view: 1,
                    snap: Some((2, Arc::new(kv2))),
                    log: Arc::new(vec![]),
                    last_normal: 0,
                    commit: 2,
                },
            },
        );
        r.kv.read("k")
    };
    assert_eq!(run_case(None).as_deref(), Some("v2"));
    assert_eq!(run_case(Some(Bug::VrDvcLogLen)).as_deref(), Some("v1"));
}

#[test]
fn vr_snapshots_correct_build_passes_random_runs() {
    let profile = FaultProfile::named("vr_snapshots").unwrap();
    for seed in 0..200 {
        let sc = Scenario::random(seed, &profile);
        let r = sim::run(&sc);
        assert_eq!(r.verdict, Verdict::Pass, "seed {seed}: {r:?}");
    }
}

#[test]
fn correct_vr_membership_passes_a_small_sweep() {
    for name in ["vr_membership", "vr_membership_liveness"] {
        let profile = FaultProfile::named(name).unwrap();
        for seed in 0..60 {
            let r = sim::run(&Scenario::random(seed, &profile));
            assert_ne!(r.verdict, Verdict::Fail, "{name} seed {seed}: {r:?}");
        }
    }
}

/// The nemesis really does change the membership, and new epochs start.
#[test]
fn vr_membership_changes_happen() {
    let p = FaultProfile::named("vr_membership").unwrap();
    let changes: u64 = (0..20)
        .map(|seed| sim::run(&Scenario::random(seed, &p)).stats.config_changes)
        .sum();
    assert!(changes > 20, "only {changes} changes in 20 runs");
}

fn epoch_cfg() -> RaftConfig {
    RaftConfig {
        vr_nodes: 4,
        vr_voters: 3,
        ..RaftConfig::default()
    }
}

/// VR counts on `2f + 1` replicas. A membership change can leave four, and then a quorum must
/// still be three, a majority, not `f + 1 = 2`.
#[test]
fn a_four_member_epoch_needs_a_majority() {
    let disk = VrDisk {
        initial: vec![0, 1, 2],
        members: vec![0, 1, 2, 3],
        restarted: false,
        view: 0,
    };
    let r = VrReplica::boot(0, &epoch_cfg(), disk, Rng::new(1), 0);
    assert_eq!(r.f() + 1, 3);
}

/// A server that lost its state in a restart may have been in an epoch it no longer knows of.
/// Even outside the configuration it remembers, it recovers first, and ignores StartEpoch
/// until then: joining at the epoch's first view would undo what it did in later ones.
#[test]
fn a_restarted_non_member_recovers_before_it_joins_an_epoch() {
    let disk = VrDisk {
        initial: vec![0, 1, 2],
        members: vec![0, 1, 2],
        restarted: true,
        view: 0,
    };
    let mut r = VrReplica::boot(3, &epoch_cfg(), disk, Rng::new(1), 0);
    assert_eq!(r.status, Status::Recovering);
    let asked: Vec<NodeId> = r
        .take_outbox()
        .into_iter()
        .filter_map(|o| match o {
            Output::Send(e) if matches!(e.msg, Msg::Recovery { .. }) => Some(e.to),
            _ => None,
        })
        .collect();
    assert_eq!(
        asked,
        vec![0, 1, 2],
        "asks every server, not only the members it remembers"
    );
    let log = Arc::new(vec![Arc::new(Entry::new(
        0,
        EntryData::Config(vec![1, 2, 3]),
    ))]);
    r.handle_message(
        1,
        Envelope {
            from: 1,
            to: 3,
            msg: Msg::StartEpoch {
                view: EPOCH,
                log,
                commit: 1,
            },
        },
    );
    assert_eq!(r.status, Status::Recovering);
    assert_eq!(epoch_of(r.view), 0);
}

/// The old group must commit the reconfiguration before the new group starts. With the bug a
/// replica that holds it uncommitted starts the new epoch and leads it without a committed op.
#[test]
fn a_replica_enters_an_epoch_only_once_its_reconfiguration_commits() {
    for (bug, entered) in [(None, false), (Some(Bug::VrEpochBeforeCommit), true)] {
        let mut cfg = epoch_cfg();
        if let Some(b) = bug {
            cfg.bugs = crate::bugs::BugSet::only(b);
        }
        let disk = VrReplica::fresh_disk(0, &[0, 1, 2]);
        let mut r = VrReplica::boot(0, &cfg, disk, Rng::new(1), 0);
        assert_eq!(r.role(), Role::Leader);
        r.propose_config(1, ConfigChange::Replace(0b1)).unwrap();
        assert_eq!(epoch_of(r.view) == 1, entered, "{bug:?}");
    }
}
