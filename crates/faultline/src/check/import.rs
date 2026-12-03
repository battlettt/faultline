//! Histories recorded from other systems, in the formats Jepsen writes.
//!
//! Three kinds of file, told apart by their first character:
//!
//! - EDN (`history.edn`): one `{:process 0, :type :invoke, :f :read, :value nil}` per line, or one
//!   vector of them;
//! - JSON: the same maps as JSON, one per line or in one array;
//! - Jepsen's log lines, as in Porcupine's etcd tests:
//!   `INFO  jepsen.util - 0    :invoke    :write    3`.
//!
//! Register histories use `read`, `write` and `cas` (its value is `[old new]`); with several keys
//! the value is `[key value]`, as `jepsen.independent` writes it. Transactions use `txn` with
//! `["r" k list]` and `["append" k v]`. The order of the file is taken as real time, as Jepsen does.
//!
//! `ok` took effect, `fail` did not (a failed `cas` without an error also proves the key held
//! another value), and `info`, or no completion at all, may have. Events whose process is not a
//! number (the nemesis) are skipped. Anything else the parser does not understand is an error,
//! never skipped: a dropped line could turn a wrong history into a right one.

use super::history::{HOp, HTxn, History, OpKind};
use crate::kv::Mop;
use std::collections::{HashMap, HashSet};

/// A parsed value. Keywords, symbols and strings are all `Str`.
#[derive(Clone, Debug, PartialEq)]
enum Val {
    Nil,
    Str(String),
    List(Vec<Val>),
    Map(Vec<(Val, Val)>),
}

impl Val {
    fn get(&self, key: &str) -> Option<&Val> {
        match self {
            Val::Map(m) => m
                .iter()
                .find(|(k, _)| matches!(k, Val::Str(s) if s == key))
                .map(|(_, v)| v),
            _ => None,
        }
    }

    fn str(&self) -> Option<&str> {
        match self {
            Val::Str(s) => Some(s),
            _ => None,
        }
    }

    fn list(&self) -> Option<&[Val]> {
        match self {
            Val::List(l) => Some(l),
            _ => None,
        }
    }

    /// A scalar as text; `None` for nil.
    fn scalar(&self) -> Result<Option<String>, String> {
        match self {
            Val::Nil => Ok(None),
            Val::Str(s) => Ok(Some(s.clone())),
            v => Err(format!("expected a single value, found {v:?}")),
        }
    }
}

/// Reads both EDN and JSON: commas are space, and a colon after a map's key is skipped.
struct Reader<'a> {
    s: &'a [u8],
    at: usize,
    line: usize,
}

/// Nested deeper than any history; keeps a hostile file from overflowing the stack.
const MAX_DEPTH: usize = 32;

impl Reader<'_> {
    fn space(&mut self) {
        while let Some(&c) = self.s.get(self.at) {
            match c {
                b'\n' => self.line += 1,
                b';' => {
                    while self.s.get(self.at).is_some_and(|&c| c != b'\n') {
                        self.at += 1;
                    }
                    continue;
                }
                b',' => {}
                c if c.is_ascii_whitespace() => {}
                _ => return,
            }
            self.at += 1;
        }
    }

    fn value(&mut self, depth: usize) -> Result<Val, String> {
        if depth > MAX_DEPTH {
            return Err("nested too deeply".into());
        }
        self.space();
        match self.s.get(self.at) {
            None => Err("the file ends inside a value".into()),
            Some(b'[' | b'(') => {
                let close = if self.s[self.at] == b'[' { b']' } else { b')' };
                self.at += 1;
                let mut out = Vec::new();
                loop {
                    self.space();
                    if self.s.get(self.at) == Some(&close) {
                        self.at += 1;
                        return Ok(Val::List(out));
                    }
                    out.push(self.value(depth + 1)?);
                }
            }
            Some(b'{') => {
                self.at += 1;
                let mut out = Vec::new();
                loop {
                    self.space();
                    if self.s.get(self.at) == Some(&b'}') {
                        self.at += 1;
                        return Ok(Val::Map(out));
                    }
                    let quoted = self.s.get(self.at) == Some(&b'"');
                    let k = self.value(depth + 1)?;
                    if quoted {
                        self.space();
                        if self.s.get(self.at) == Some(&b':') {
                            self.at += 1;
                        }
                    }
                    let v = self.value(depth + 1)?;
                    out.push((k, v));
                }
            }
            Some(b'"') => self.string(),
            Some(_) => {
                let start = self.at;
                while self
                    .s
                    .get(self.at)
                    .is_some_and(|&c| !c.is_ascii_whitespace() && !b",[](){}\";".contains(&c))
                {
                    self.at += 1;
                }
                let t = String::from_utf8_lossy(&self.s[start..self.at]);
                match t.as_ref() {
                    "" => Err(format!("unexpected {:?}", self.s[start] as char)),
                    "nil" | "null" => Ok(Val::Nil),
                    t if t.starts_with('#') => {
                        // A tagged value, such as `#jepsen.history.Op{...}`: the tag says nothing
                        // the fields do not.
                        self.value(depth + 1)
                    }
                    t => Ok(Val::Str(t.strip_prefix(':').unwrap_or(t).to_string())),
                }
            }
        }
    }

    fn string(&mut self) -> Result<Val, String> {
        self.at += 1;
        let mut out = Vec::new();
        loop {
            match self.s.get(self.at) {
                None => return Err("the file ends inside a string".into()),
                Some(b'"') => {
                    self.at += 1;
                    let s = String::from_utf8(out).map_err(|e| e.to_string())?;
                    return Ok(Val::Str(s));
                }
                Some(b'\\') => {
                    let c = *self
                        .s
                        .get(self.at + 1)
                        .ok_or("the file ends inside a string")?;
                    out.push(match c {
                        b'n' => b'\n',
                        b't' => b'\t',
                        b'"' | b'\\' | b'/' => c,
                        c => return Err(format!("escape \\{} is not supported", c as char)),
                    });
                    self.at += 2;
                }
                Some(&c) => {
                    self.line += usize::from(c == b'\n');
                    out.push(c);
                    self.at += 1;
                }
            }
        }
    }
}

struct Event {
    line: usize,
    process: String,
    kind: String,
    f: String,
    value: Val,
    has_error: bool,
}

fn event(line: usize, v: &Val) -> Result<Option<Event>, String> {
    let field = |k: &str| v.get(k).ok_or_else(|| format!("an event without {k}"));
    let word = |k: &str| {
        field(k)?
            .str()
            .map(String::from)
            .ok_or_else(|| format!("{k} is not a word"))
    };
    let process = word("process")?;
    if process.parse::<u64>().is_err() {
        return Ok(None);
    }
    let mut value = v.get("value").cloned().unwrap_or(Val::Nil);
    // JSON may give the key as a field of its own.
    if let Some(k) = v.get("key") {
        value = Val::List(vec![k.clone(), value]);
    }
    let has_error = v.get("error").is_some_and(|e| !matches!(e, Val::Nil));
    Ok(Some(Event {
        line,
        process,
        kind: word("type")?,
        f: word("f")?,
        value,
        has_error,
    }))
}

fn events(text: &str) -> Result<Vec<Event>, (usize, String)> {
    let mut r = Reader {
        s: text.as_bytes(),
        at: 0,
        line: 1,
    };
    r.space();
    let mut out = Vec::new();
    if matches!(r.s.get(r.at), Some(b'{' | b'[' | b'(' | b'#')) {
        let one = matches!(r.s[r.at], b'[' | b'(');
        if one {
            r.at += 1;
        }
        loop {
            r.space();
            match r.s.get(r.at) {
                None if one => return Err((r.line, "the list of events never ends".into())),
                None => break,
                Some(b']' | b')') if one => {
                    r.at += 1;
                    r.space();
                    if r.at < r.s.len() {
                        return Err((r.line, "text after the list of events".into()));
                    }
                    break;
                }
                Some(_) => {}
            }
            let line = r.line;
            let v = r.value(0).map_err(|e| (r.line, e))?;
            out.extend(event(line, &v).map_err(|e| (line, e))?);
        }
        return Ok(out);
    }
    for (i, l) in text.lines().enumerate() {
        let line = i + 1;
        let Some((_, rest)) = l.split_once(" - ") else {
            if l.trim().is_empty() {
                continue;
            }
            return Err((line, "not a Jepsen log line, EDN or JSON".into()));
        };
        let mut r = Reader {
            s: rest.as_bytes(),
            at: 0,
            line,
        };
        let mut vals = Vec::new();
        r.space();
        while r.at < r.s.len() {
            vals.push(r.value(0).map_err(|e| (line, e))?);
            r.space();
        }
        let words: Vec<&str> = vals.iter().take(3).filter_map(Val::str).collect();
        let [p, kind, f] = words[..] else {
            return Err((line, "expected a process, a type and a function".into()));
        };
        if p.parse::<u64>().is_err() {
            continue;
        }
        out.push(Event {
            line,
            process: p.into(),
            kind: kind.into(),
            f: f.into(),
            value: vals.get(3).cloned().unwrap_or(Val::Nil),
            has_error: false,
        });
    }
    Ok(out)
}

#[derive(Clone, Debug, Default)]
pub struct Imported {
    pub history: History,
    /// For each op or transaction id, the line it was called on.
    pub lines: Vec<usize>,
    /// The line it was answered on, 0 if it never was.
    pub ends: Vec<usize>,
    /// Ops dropped because the client knows they failed (failed compare-and-sets and transactions
    /// stay in).
    pub failed: usize,
}

struct Pending {
    line: usize,
    at: u64,
    f: String,
    value: Val,
    /// Where it belongs among the calls.
    id: u32,
}

/// Parse a history. The error names the line.
///
/// `keyed`: register values are `[key value]`. `initial`: what every key holds at first.
pub fn parse(text: &str, keyed: bool, initial: Option<&str>) -> Result<Imported, String> {
    let evs = events(text).map_err(|(l, e)| format!("line {l}: {e}"))?;
    if evs.is_empty() {
        return Err("no events".into());
    }
    let mut out = Imported::default();
    let mut open: HashMap<String, Pending> = HashMap::new();
    for (i, e) in evs.into_iter().enumerate() {
        let at = i as u64 + 1;
        let err = |m: String| format!("line {}: {m}", e.line);
        match e.kind.as_str() {
            "invoke" => {
                let id = out.lines.len() as u32;
                out.lines.push(e.line);
                out.ends.push(0);
                let p = Pending {
                    line: e.line,
                    at,
                    f: e.f,
                    value: e.value,
                    id,
                };
                if open.insert(e.process.clone(), p).is_some() {
                    return Err(format!(
                        "line {}: process {} calls again before its last call completed",
                        out.lines[id as usize], e.process
                    ));
                }
            }
            "ok" | "fail" | "info" => {
                let p = open
                    .remove(&e.process)
                    .ok_or_else(|| err(format!("process {} completes no call", e.process)))?;
                out.ends[p.id as usize] = e.line;
                if p.f != e.f {
                    return Err(err(format!("{} completes a call of {}", e.f, p.f)));
                }
                let outcome = match e.kind.as_str() {
                    "ok" => Outcome::Ok(at, &e.value),
                    "info" => Outcome::Info,
                    _ => Outcome::Fail(at, &e.value, e.has_error),
                };
                record(&mut out, &e.process, &p, outcome, keyed).map_err(err)?;
            }
            k => return Err(err(format!("unknown type {k}"))),
        }
    }
    for (process, p) in open {
        record(&mut out, &process, &p, Outcome::Info, keyed)
            .map_err(|m| format!("line {}: {m}", p.line))?;
    }
    let h = &mut out.history;
    h.ops.sort_by_key(|o| o.id);
    h.txns.sort_by_key(|t| t.id);
    if !h.ops.is_empty() && !h.txns.is_empty() {
        return Err("a history of both registers and transactions".into());
    }
    if let Some(v) = initial {
        if !h.txns.is_empty() {
            return Err("an initial value needs a register history".into());
        }
        for key in h.keys() {
            let id = out.lines.len() as u32;
            out.lines.push(0);
            out.ends.push(0);
            h.ops.push(HOp {
                id,
                client: u32::MAX,
                key,
                kind: OpKind::Put,
                value: Some(v.to_string()),
                output: None,
                call: 0,
                ret: Some(0),
            });
        }
    }
    let mut seen = HashSet::new();
    for t in &h.txns {
        for m in &t.mops {
            if let Mop::Append { key, value } = m {
                if !seen.insert((key.clone(), *value)) {
                    return Err(format!(
                        "line {}: {value} is appended to {key} twice; values must be unique per key",
                        out.lines[t.id as usize]
                    ));
                }
            }
        }
    }
    Ok(out)
}

enum Outcome<'a> {
    Ok(u64, &'a Val),
    Fail(u64, &'a Val, bool),
    Info,
}

fn record(
    out: &mut Imported,
    process: &str,
    p: &Pending,
    outcome: Outcome<'_>,
    keyed: bool,
) -> Result<(), String> {
    let client = process
        .parse::<u32>()
        .map_err(|_| format!("process {process} is too large"))?;
    if p.f == "txn" {
        return txn(out, client, p, outcome);
    }
    if !matches!(p.f.as_str(), "read" | "write" | "cas") {
        return Err(format!(
            "{} is not supported (read, write, cas and txn are)",
            p.f
        ));
    }
    let split = |v: &Val| -> Result<(String, Val), String> {
        if !keyed {
            return Ok(("register".into(), v.clone()));
        }
        match v.list() {
            Some([k, v]) => Ok((k.scalar()?.unwrap_or("nil".into()), v.clone())),
            _ => Err(format!("expected [key value], found {v:?}")),
        }
    };
    if let Outcome::Fail(at, v, has_error) = outcome {
        if p.f != "cas" || has_error {
            out.failed += 1;
            return Ok(());
        }
        let (key, called) = split(&p.value)?;
        let Some([old, new]) = called.list() else {
            return Err(format!("expected [old new], found {called:?}"));
        };
        let _ = new.scalar()?.ok_or("writing nil is not supported")?;
        // A failed cas is only evidence of a value mismatch when the return event carries
        // [old new] (not e.g. `:timed-out`) and no error field.
        let is_mismatch = split(v)
            .ok()
            .is_some_and(|(k, rv)| k == key && rv.list().is_some_and(|l| l.len() == 2));
        if !is_mismatch {
            out.failed += 1;
            return Ok(());
        }
        out.history.ops.push(HOp {
            id: p.id,
            client,
            key,
            kind: OpKind::CasFail,
            value: None,
            output: Some(old.scalar()?),
            call: p.at,
            ret: Some(at),
        });
        return Ok(());
    }
    let done = match outcome {
        Outcome::Ok(at, v) => Some((at, v)),
        Outcome::Info => None,
        Outcome::Fail(..) => unreachable!(),
    };
    let (key, called) = split(&p.value)?;
    let (kind, value, output) = match p.f.as_str() {
        "read" => {
            let output = match done {
                Some((_, v)) => {
                    let (k, v) = split(v)?;
                    if k != key {
                        return Err(format!("a read of {key} returned {k}"));
                    }
                    Some(v.scalar()?)
                }
                None => None,
            };
            (OpKind::Get, None, output)
        }
        "write" => {
            let v = called.scalar()?;
            (
                OpKind::Put,
                Some(v.ok_or("writing nil is not supported")?),
                None,
            )
        }
        _ => {
            let Some([old, new]) = called.list() else {
                return Err(format!("expected [old new], found {called:?}"));
            };
            let new = new.scalar()?.ok_or("writing nil is not supported")?;
            (OpKind::Cas, Some(new), Some(old.scalar()?))
        }
    };
    out.history.ops.push(HOp {
        id: p.id,
        client,
        key,
        kind,
        value,
        output,
        call: p.at,
        ret: done.map(|(at, _)| at),
    });
    Ok(())
}

fn number(v: &Val) -> Result<u32, String> {
    v.str()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("list values must be whole numbers below 2^32, found {v:?}"))
}

fn txn(out: &mut Imported, client: u32, p: &Pending, outcome: Outcome<'_>) -> Result<(), String> {
    let steps = |v: &Val| -> Result<Vec<(String, String, Val)>, String> {
        v.list()
            .ok_or("a transaction is a list of steps")?
            .iter()
            .map(|s| match s.list() {
                Some([f, k, v]) => Ok((
                    f.str().ok_or("a step starts with r or append")?.to_string(),
                    k.scalar()?.unwrap_or("nil".into()),
                    v.clone(),
                )),
                _ => Err("a step is [r key list] or [append key value]".to_string()),
            })
            .collect()
    };
    let called = steps(&p.value)?;
    let mops = called
        .iter()
        .map(|(f, key, v)| match f.as_str() {
            "r" => Ok(Mop::Read { key: key.clone() }),
            "append" => Ok(Mop::Append {
                key: key.clone(),
                value: number(v)?,
            }),
            f => Err(format!("step {f} is not supported (r and append are)")),
        })
        .collect::<Result<Vec<_>, String>>()?;
    let mut results = None;
    if let Outcome::Ok(_, v) = outcome {
        let ended = steps(v)?;
        if ended.len() != called.len()
            || ended
                .iter()
                .zip(&called)
                .any(|(e, c)| e.0 != c.0 || e.1 != c.1 || (c.0 == "append" && e.2 != c.2))
        {
            return Err("the transaction that returned is not the one that was called".into());
        }
        let mut lists = Vec::new();
        for (_, _, v) in ended.iter().filter(|s| s.0 == "r") {
            lists.push(match v {
                Val::Nil => Vec::new(),
                v => v
                    .list()
                    .ok_or("a read returns a list")?
                    .iter()
                    .map(number)
                    .collect::<Result<_, _>>()?,
            });
        }
        results = Some(lists);
    }
    let (ret, failed) = match outcome {
        Outcome::Ok(at, _) => (Some(at), false),
        Outcome::Info => (None, false),
        Outcome::Fail(..) => (None, true),
    };
    out.history.txns.push(HTxn {
        id: p.id,
        client,
        mops,
        results,
        call: p.at,
        ret,
        failed,
    });
    Ok(())
}

#[cfg(test)]
mod tests;
