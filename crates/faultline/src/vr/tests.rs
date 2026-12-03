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
    let state = || Some((Arc::new(Vec::new()), 0));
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
