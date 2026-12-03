use super::*;
use crate::check::elle::{self, AnomalyKind};
use crate::check::lin::{self, LinResult};

fn judge(text: &str) -> LinResult {
    lin::check(&parse(text, false, None).unwrap().history, 1_000_000).result
}

fn wrong(text: &str) -> bool {
    matches!(judge(text), LinResult::Violation(_))
}

const STALE: &str = "\
{:process 0, :type :invoke, :f :write, :value 1}
{:process 0, :type :ok, :f :write, :value 1}
{:process :nemesis, :type :info, :f :start, :value nil}
{:process 1, :type :invoke, :f :read, :value nil}
{:process 1, :type :ok, :f :read, :value nil}
";

#[test]
fn a_stale_read_is_found_in_every_format() {
    assert!(wrong(STALE));
    assert!(!wrong(&STALE.replace(
        ":f :read, :value nil}\n{:process 1, :type :ok, :f :read, :value nil}",
        ":f :read, :value nil}\n{:process 1, :type :ok, :f :read, :value 1}"
    )));
    assert!(wrong(&format!("[{STALE}]")));
    let json = r#"{"process": 0, "type": "invoke", "f": "write", "value": 1}
{"process": 0, "type": "ok", "f": "write", "value": 1}
{"process": 1, "type": "invoke", "f": "read", "value": null}
{"process": 1, "type": "ok", "f": "read", "value": null}"#;
    assert!(wrong(json));
    let log = "INFO  jepsen.util - 0\t:invoke\t:write\t1
INFO  jepsen.util - 0\t:ok\t:write\t1
INFO  jepsen.util - :nemesis\t:info\t:start\tnil
INFO  jepsen.util - 1\t:invoke\t:read\tnil
INFO  jepsen.util - 1\t:ok\t:read\tnil";
    assert!(wrong(log));
}

#[test]
fn a_failed_write_never_happened_and_an_unknown_one_may_have() {
    let h = |end: &str| {
        format!(
            "{{:process 0, :type :invoke, :f :write, :value 1}}
{end}
{{:process 1, :type :invoke, :f :read, :value nil}}
{{:process 1, :type :ok, :f :read, :value 1}}"
        )
    };
    assert!(wrong(&h("{:process 0, :type :fail, :f :write, :value 1}")));
    assert!(!wrong(&h("{:process 0, :type :info, :f :write, :value 1}")));
    assert!(!wrong(&h("")), "never completed");
}

#[test]
fn a_cas_needs_the_old_value() {
    let h = |old: u32| {
        format!(
            "{{:process 0, :type :invoke, :f :write, :value 1}}
{{:process 0, :type :ok, :f :write, :value 1}}
{{:process 0, :type :invoke, :f :cas, :value [{old} 5]}}
{{:process 0, :type :ok, :f :cas, :value [{old} 5]}}
{{:process 0, :type :invoke, :f :read, :value nil}}
{{:process 0, :type :ok, :f :read, :value 5}}"
        )
    };
    assert!(!wrong(&h(1)));
    assert!(wrong(&h(2)));
}

/// The unknown write is what lets the cas succeed, though no read ever returns its value.
#[test]
fn an_unknown_write_that_only_a_cas_saw_counts() {
    assert!(!wrong(
        "{:process 0, :type :invoke, :f :write, :value 1}
{:process 1, :type :invoke, :f :cas, :value [1 2]}
{:process 1, :type :ok, :f :cas, :value [1 2]}"
    ));
}

/// It must not be forced to succeed: the key never holds 7.
#[test]
fn an_unknown_cas_may_never_take_effect() {
    assert!(!wrong(
        "{:process 0, :type :invoke, :f :cas, :value [7 1]}
{:process 0, :type :info, :f :cas, :value [7 1]}
{:process 1, :type :invoke, :f :write, :value 1}
{:process 1, :type :ok, :f :write, :value 1}
{:process 1, :type :invoke, :f :read, :value nil}
{:process 1, :type :ok, :f :read, :value 1}"
    ));
}

#[test]
fn a_failed_cas_proves_the_key_held_another_value() {
    assert!(wrong(
        "{:process 0, :type :invoke, :f :write, :value 1}
{:process 0, :type :ok, :f :write, :value 1}
{:process 1, :type :invoke, :f :cas, :value [1 2]}
{:process 1, :type :fail, :f :cas, :value [1 2]}"
    ));
    assert!(!wrong(
        "{:process 0, :type :invoke, :f :write, :value 1}
{:process 0, :type :ok, :f :write, :value 1}
{:process 1, :type :invoke, :f :cas, :value [2 3]}
{:process 1, :type :fail, :f :cas, :value [2 3]}"
    ));
    // Empty register holds nil, so cas [nil 1] cannot fail.
    assert!(wrong(
        "{:process 0, :type :invoke, :f :cas, :value [nil 1]}
{:process 0, :type :fail, :f :cas, :value [nil 1]}"
    ));
    // Keyed JSONL as real-etcd.py writes it.
    let keyed = r#"{"process": 0, "type": "invoke", "f": "write", "value": ["k", 1]}
{"process": 0, "type": "ok", "f": "write", "value": ["k", 1]}
{"process": 1, "type": "invoke", "f": "cas", "value": ["k", [1, 2]]}
{"process": 1, "type": "fail", "f": "cas", "value": ["k", [1, 2]]}"#;
    let r = lin::check(&parse(keyed, true, None).unwrap().history, 1_000).result;
    assert!(matches!(r, LinResult::Violation(v) if v.key == "k"));
}

#[test]
fn an_unknown_write_can_explain_a_failed_cas() {
    // Nobody reads 99, yet the unknown write of 99 is what lets cas [1 2] fail.
    assert!(!wrong(
        "{:process 0, :type :invoke, :f :write, :value 1}
{:process 0, :type :ok, :f :write, :value 1}
{:process 1, :type :invoke, :f :write, :value 99}
{:process 1, :type :info, :f :write, :value 99}
{:process 2, :type :invoke, :f :cas, :value [1 2]}
{:process 2, :type :fail, :f :cas, :value [1 2]}
{:process 3, :type :invoke, :f :write, :value 3}
{:process 3, :type :ok, :f :write, :value 3}
{:process 3, :type :invoke, :f :read, :value nil}
{:process 3, :type :ok, :f :read, :value 3}"
    ));
}

#[test]
fn a_failed_cas_with_error_or_timeout_is_not_evidence() {
    let edn = "{:process 0, :type :invoke, :f :write, :value 1}
{:process 0, :type :ok, :f :write, :value 1}
{:process 1, :type :invoke, :f :cas, :value [1 2]}
{:process 1, :type :fail, :f :cas, :value [1 2], :error :connection-refused}";
    assert!(!wrong(edn));
    assert_eq!(parse(edn, false, None).unwrap().failed, 1);
    let log = "INFO  jepsen.util - 0\t:invoke\t:write\t1
INFO  jepsen.util - 0\t:ok\t:write\t1
INFO  jepsen.util - 1\t:invoke\t:cas\t[1 2]
INFO  jepsen.util - 1\t:fail\t:cas\t:timed-out";
    assert!(!wrong(log));
    assert_eq!(parse(log, false, None).unwrap().failed, 1);
}

/// A value with a space in it is one value, not a list of appended parts.
#[test]
fn an_unknown_write_of_a_value_with_a_space_counts() {
    assert!(!wrong(
        r#"{"process": 0, "type": "invoke", "f": "write", "value": "a b"}
{"process": 1, "type": "invoke", "f": "read", "value": null}
{"process": 1, "type": "ok", "f": "read", "value": "a b"}"#
    ));
}

#[test]
fn keys_are_checked_apart_and_may_start_with_a_value() {
    let h = "{:process 0, :type :invoke, :f :write, :value [x 1]}
{:process 0, :type :ok, :f :write, :value [x 1]}
{:process 0, :type :invoke, :f :read, :value [y nil]}
{:process 0, :type :ok, :f :read, :value [y 0]}";
    let check = |init| lin::check(&parse(h, true, init).unwrap().history, 1_000).result;
    assert!(matches!(check(None), LinResult::Violation(v) if v.key == "y"));
    assert_eq!(check(Some("0")), LinResult::Ok);
}

#[test]
fn a_lost_append_is_found_in_transactions() {
    let h = "{:process 0, :type :invoke, :f :txn, :value [[:r x nil] [:append x 1]]}
{:process 1, :type :invoke, :f :txn, :value [[:r x nil] [:append x 2]]}
{:process 0, :type :ok, :f :txn, :value [[:r x []] [:append x 1]]}
{:process 1, :type :ok, :f :txn, :value [[:r x nil] [:append x 2]]}
{:process 2, :type :invoke, :f :txn, :value [[:r x nil]]}
{:process 2, :type :ok, :f :txn, :value [[:r x [1 2]]]}";
    let r = elle::check(&parse(h, false, None).unwrap().history);
    assert!(r.counts.contains_key(&AnomalyKind::LostUpdate), "{r:?}");
}

#[test]
fn what_is_not_understood_is_an_error_with_its_line() {
    let ok = "{:process 0, :type :invoke, :f :read, :value nil}\n";
    for (text, says) in [
        ("", "no events"),
        ("hello", "line 1"),
        ("{:process 0, :type :invoke", "ends inside"),
        ("{:process 0, :type :odd, :f :read}", "unknown type odd"),
        ("{:process 0, :type :ok, :f :read}", "completes no call"),
        ("{:type :ok, :f :read}", "without process"),
        (&format!("{ok}{ok}"), "line 2: process 0 calls again"),
        (
            &format!("{ok}{{:process 0, :type :ok, :f :write, :value 1}}"),
            "line 2: write completes a call of read",
        ),
        (
            "{:process 0, :type :invoke, :f :dequeue, :value nil}",
            "line 1: dequeue is not supported",
        ),
        (
            "{:process 0, :type :invoke, :f :txn, :value [[:w x 1]]}",
            "step w is not supported",
        ),
        (&"[".repeat(100_000), "nested too deeply"),
    ] {
        let e = parse(text, false, None).unwrap_err();
        assert!(e.contains(says), "{e} should say {says}");
    }
}
