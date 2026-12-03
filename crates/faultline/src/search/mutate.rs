//! Small, always-valid edits to a scenario's fault schedule.

use crate::rng::Rng;
use crate::scenario::{Fault, FaultProfile, Scenario, TimedFault};

/// One random edit of `sc`. `other` (another corpus entry) is used for splicing. The result is
/// sorted by time, stays inside the horizon and only names nodes that exist.
pub fn mutate(
    sc: &Scenario,
    other: Option<&Scenario>,
    profile: &FaultProfile,
    rng: &mut Rng,
) -> Scenario {
    let mut s = sc.clone();
    let horizon = s.horizon_us.max(2);
    match rng.below(6) {
        // Insert a burst of faults (with their repairs) drawn from the profile.
        0 | 1 => {
            let donor = Scenario::random(rng.next_u64(), profile);
            let t0 = rng.range(1, horizon);
            let t1 = t0 + rng.range(200_000, 1_500_000);
            s.faults.extend(
                donor
                    .faults
                    .into_iter()
                    .filter(|f| f.at_us >= t0 && f.at_us < t1),
            );
        }
        // Remove one fault.
        2 if !s.faults.is_empty() => {
            let i = rng.below(s.faults.len() as u64) as usize;
            s.faults.remove(i);
        }
        // Move one fault in time.
        3 if !s.faults.is_empty() => {
            let i = rng.below(s.faults.len() as u64) as usize;
            let at = s.faults[i].at_us as i64 + rng.range(0, 600_001) as i64 - 300_000;
            s.faults[i].at_us = at.clamp(1, horizon as i64 - 1) as u64;
        }
        // Same faults, different message timings and client behaviour.
        4 => s.seed = rng.next_u64(),
        // Splice: this schedule up to t, the other one after it.
        _ => {
            if let Some(o) = other {
                let t = rng.range(1, horizon);
                s.faults.retain(|f| f.at_us < t);
                s.faults
                    .extend(o.faults.iter().filter(|f| f.at_us >= t).cloned());
            } else {
                s.seed = rng.next_u64();
            }
        }
    }
    normalize(&mut s);
    s
}

/// Drop faults that name missing nodes or fall outside the horizon, then sort by time.
pub fn normalize(s: &mut Scenario) {
    let n = s.nodes;
    let h = s.horizon_us;
    s.faults
        .retain(|f| f.at_us < h && fault_nodes_ok(&f.fault, n));
    s.faults.sort_by_key(|f| f.at_us);
}

fn fault_nodes_ok(f: &Fault, n: u8) -> bool {
    match f {
        Fault::Partition { groups } => groups.iter().flatten().all(|&x| x < n),
        Fault::Bridge { node, groups } | Fault::PartitionOnLead { node, groups } => {
            *node < n && groups.iter().flatten().all(|&x| x < n)
        }
        Fault::Reconfigure { members } | Fault::Settle { down: members } => {
            members.iter().all(|&x| x < n)
        }
        Fault::Isolate { node }
        | Fault::Deafen { node }
        | Fault::Mute { node }
        | Fault::Crash { node, .. }
        | Fault::Restart { node }
        | Fault::Drift { node, .. }
        | Fault::AddServer { node }
        | Fault::RemoveServer { node }
        | Fault::Stall { node, .. } => *node < n,
        _ => true,
    }
}

/// Faults sorted by time and inside the horizon (used by tests).
pub fn is_valid(s: &Scenario) -> bool {
    s.faults.windows(2).all(|w| w[0].at_us <= w[1].at_us)
        && s.faults
            .iter()
            .all(|f: &TimedFault| f.at_us < s.horizon_us && fault_nodes_ok(&f.fault, s.nodes))
}
