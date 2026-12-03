#!/usr/bin/env python3
"""Run three real etcd servers under faults and judge what clients saw with `faultline check`.

Usage: real-etcd.py ETCD_BINARY linearizable|serializable ROUNDS SECONDS OUT.json
Needs target/release/faultline. Meant for a throwaway CI machine: it starts and kills servers.

Each server gets its own Linux network namespace, so this needs root. Faults hit up to two of the three
servers at once:
frozen (SIGSTOP), killed (SIGKILL) and restarted, cut off from the other servers in both directions,
cut off so that it can send but not hear, cut off from one peer while the third bridges them, or given
slow links. Clients can always reach every server. Low snapshot thresholds force etcd to compact its Raft
log and ship snapshots to lagging followers. Reads are etcd's default, or `serializable`, which etcd
documents as possibly stale: that mode is the control, and has to be caught.
"""
import base64, http.client, json, os, random, shutil, signal, subprocess, sys, tempfile, threading, time

binary, mode, rounds, seconds, out_path = sys.argv[1], sys.argv[2], int(sys.argv[3]), float(sys.argv[4]), sys.argv[5]
assert mode in ("linearizable", "serializable")
N, WORKERS, TIMEOUT = 3, 9, 1.5
MAX_FAULTY = 2  # servers faulted at once; the nemesis may take down two of three
b64 = lambda s: base64.b64encode(str(s).encode()).decode()
unb64 = lambda s: base64.b64decode(s).decode()
ip = lambda i: f"10.77.0.{i + 1}"
KINDS = ("freeze", "kill", "cut", "deaf", "bridge", "slow")


def sh(cmd, check=True):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    assert not check or r.returncode == 0, f"{cmd}: {r.stderr}"


def network():
    sh("ip link del flbr", check=False)
    sh("sysctl -w net.bridge.bridge-nf-call-iptables=0", check=False)
    sh("ip link add flbr type bridge && ip addr add 10.77.0.254/24 dev flbr && ip link set flbr up")
    for i in range(N):
        sh(f"ip netns del fl{i}", check=False)
        sh(f"ip netns add fl{i} && ip link add flv{i} type veth peer name eth0 netns fl{i} && ip link set flv{i} master flbr up")
        sh(f"ip netns exec fl{i} ip addr add {ip(i)}/24 dev eth0 && ip netns exec fl{i} ip link set eth0 up && ip netns exec fl{i} ip link set lo up")


def cut(i, both):
    for j in range(N):
        if j != i:
            sh(f"ip netns exec fl{i} iptables -A INPUT -s {ip(j)} -j DROP")
            if both:
                sh(f"ip netns exec fl{i} iptables -A OUTPUT -d {ip(j)} -j DROP")


def bridge(i, peer):
    """Cut traffic in both directions between server i and peer, leaving the third server as a bridge."""
    sh(f"ip netns exec fl{i} iptables -A INPUT -s {ip(peer)} -j DROP")
    sh(f"ip netns exec fl{i} iptables -A OUTPUT -d {ip(peer)} -j DROP")


def heal(i):
    """Undo a cut or slow link. Returns how many packets a cut dropped."""
    r = subprocess.run(f"ip netns exec fl{i} iptables -L -v -x -n", shell=True, capture_output=True, text=True)
    dropped = sum(int(l.split()[0]) for l in r.stdout.splitlines() if " DROP " in l and l.split()[0].isdigit())
    sh(f"ip netns exec fl{i} iptables -F")
    sh(f"ip netns exec fl{i} tc qdisc del dev eth0 root", check=False)
    return dropped



class Cluster:
    def __init__(self, root):
        self.root, self.procs = root, [None] * N
        for i in range(N):
            self.start(i)

    def start(self, i):
        peers = ",".join(f"n{j}=http://{ip(j)}:2380" for j in range(N))
        log = open(os.path.join(self.root, f"n{i}.log"), "ab")
        self.procs[i] = subprocess.Popen(
            ["ip", "netns", "exec", f"fl{i}", binary, "--name", f"n{i}", "--data-dir", os.path.join(self.root, f"n{i}"),
             "--listen-client-urls", f"http://{ip(i)}:2379", "--advertise-client-urls", f"http://{ip(i)}:2379",
             "--listen-peer-urls", f"http://{ip(i)}:2380", "--initial-advertise-peer-urls", f"http://{ip(i)}:2380",
             "--initial-cluster", peers, "--heartbeat-interval", "50", "--election-timeout", "500",
             "--snapshot-count", "200", "--experimental-snapshot-catchup-entries", "50"],
            stdout=log, stderr=log)

    def stop(self):
        for p in self.procs:
            p.send_signal(signal.SIGCONT)
            p.kill()
            p.wait()


def post(i, path, body):
    c = http.client.HTTPConnection(ip(i), 2379, timeout=TIMEOUT)
    try:
        c.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
        r = c.getresponse()
        data = json.loads(r.read())
        if r.status != 200:
            raise IOError(f"{r.status} {data}")
        return data
    finally:
        c.close()


def call(i, f, key, value):
    """The value a read returned, or whether a cas succeeded."""
    if f == "read":
        kvs = post(i, "/v3/kv/range", {"key": b64(key), "serializable": mode == "serializable"}).get("kvs")
        return unb64(kvs[0]["value"]) if kvs else None
    if f == "write":
        post(i, "/v3/kv/put", {"key": b64(key), "value": b64(value)})
        return True
    old, new = value
    r = post(i, "/v3/kv/txn", {
        "compare": [{"key": b64(key), "target": "VALUE", "result": "EQUAL", "value": b64(old)}],
        "success": [{"requestPut": {"key": b64(key), "value": b64(new)}}]})
    return bool(r.get("succeeded"))


def one_round(n, rng):
    root = tempfile.mkdtemp()
    cluster = Cluster(root)
    log, lock, stop = [], threading.Lock(), threading.Event()
    counter, next_process = [0], [WORKERS]

    def record(process, kind, f, value):
        log.append({"process": process, "type": kind, "f": f, "value": value})

    def worker(w, seed):
        r, process = random.Random(seed), w
        seen = {}
        while not stop.is_set():
            f = r.choices(["read", "write", "cas"], [6, 3, 2])[0]
            with lock:
                counter[0] += 1
                # A new set of three keys every 200 calls keeps each key's history short.
                key = f"r{n}k{counter[0] // 200 * 3 + r.randrange(3)}"
                # Values are never used twice, so the checker cannot mistake one write for another.
                value = None if f == "read" else counter[0] if f == "write" else [seen.get(key, 0), counter[0]]
                record(process, "invoke", f, [key, value])
            try:
                got = call(w % N, f, key, value)
            except Exception:
                with lock:
                    record(process, "info", f, [key, value])
                    process = next_process[0]
                    next_process[0] += 1
                time.sleep(0.05)
                continue
            with lock:
                if f == "cas" and not got:
                    record(process, "fail", f, [key, value])
                else:
                    record(process, "ok", f, [key, got if f == "read" else value])
            if f == "read":
                seen[key] = got if got is not None else 0
            elif got:
                seen[key] = value if f == "write" else value[1]
            time.sleep(r.uniform(0, 0.01))

    faults = dict.fromkeys((*KINDS, "dropped", "snaps_saved", "snaps_sent"), 0)
    active, injectors = set(), []

    def inject(i, kind, r):
        """Apply one fault to server i, hold it, undo it, and release server i."""
        p = cluster.procs[i]
        if kind in ("freeze", "kill"):
            p.send_signal(signal.SIGSTOP if kind == "freeze" else signal.SIGKILL)
        elif kind == "slow":
            sh(f"ip netns exec fl{i} tc qdisc add dev eth0 root netem delay 150ms 100ms loss 5%")
        elif kind == "bridge":
            peer = r.choice([j for j in range(N) if j != i])
            bridge(i, peer)
        else:
            cut(i, kind == "cut")
        stop.wait(r.uniform(0.3, 2.5))
        if kind == "freeze":
            p.send_signal(signal.SIGCONT)
        elif kind == "kill":
            p.wait()
            cluster.start(i)
        else:
            dropped = heal(i)
            with lock:
                faults["dropped"] += dropped
        with lock:
            active.discard(i)

    def nemesis(seed):
        r = random.Random(seed)
        while not stop.wait(r.uniform(0.3, 1.0)):
            with lock:
                free = [i for i in range(N) if i not in active]
                if len(active) >= MAX_FAULTY or not free:
                    continue
                i, kind = r.choice(free), r.choice(KINDS)
                active.add(i)
                faults[kind] += 1
            t = threading.Thread(target=inject, args=(i, kind, random.Random(r.random())))
            injectors.append(t)
            t.start()

    try:
        deadline = time.time() + 30
        while True:
            try:
                for i in range(N):
                    post(i, "/v3/kv/range", {"key": b64("ready")})
                break
            except Exception:
                assert time.time() < deadline, "the cluster never came up"
                time.sleep(0.2)
        threads = [threading.Thread(target=worker, args=(w, rng.random())) for w in range(WORKERS)]
        threads.append(threading.Thread(target=nemesis, args=(rng.random(),)))
        for t in threads:
            t.start()
        time.sleep(seconds)
        stop.set()
        for t in threads:
            t.join()
        for t in list(injectors):
            t.join()
    finally:
        cluster.stop()
        snap_msgs = {}
        for i in range(N):
            try:
                for line in open(os.path.join(root, f"n{i}.log"), errors="replace"):
                    if "snapshot" not in line.lower():
                        continue
                    try:
                        m = json.loads(line).get("msg", "")
                    except Exception:
                        m = line.strip()[:80]
                    snap_msgs[m] = snap_msgs.get(m, 0) + 1
                    ml = m.lower()
                    if "saved snapshot" in ml or "triggered snapshot" in ml:
                        faults["snaps_saved"] += 1
                    elif "sent database snapshot" in ml or "sent raft snapshot" in ml or "merged snapshot" in ml:
                        faults["snaps_sent"] += 1
            except FileNotFoundError:
                pass
        if n == 0 and snap_msgs:
            print(f"round 0 snapshot log messages: {snap_msgs}", flush=True)
        shutil.rmtree(root, ignore_errors=True)

    path = f"{out_path}.round{n}.jsonl"
    with open(path, "w") as fh:
        fh.writelines(json.dumps(e) + "\n" for e in log)
    start = time.time()
    r = subprocess.run(["./target/release/faultline", "check", path, "--keyed"], capture_output=True, text=True, timeout=900)
    verdict = {0: "correct", 1: "wrong"}.get(r.returncode, "undecided")
    kinds = {k: sum(e["type"] == k for e in log) for k in ("ok", "fail", "info")}
    print(f"round {n}: {verdict} {kinds} {faults}\n{r.stdout}{r.stderr}", flush=True)
    res = {"verdict": verdict, "check_seconds": round(time.time() - start, 2), **kinds, **faults}
    if verdict == "wrong":
        lines = [json.dumps(e) for e in log]
        wanted = []
        for l in r.stdout.split("make it wrong:")[-1].splitlines():
            nums = [int(x) for x in l.replace(",", "").split() if x.isdigit()]
            wanted += [f"{x}: {lines[x - 1]}" for x in nums]
        print("\n".join(wanted), flush=True)
        res["proof"] = wanted
    return res


rng = random.Random()
network()
results = [one_round(n, rng) for n in range(rounds)]
tally = {v: sum(r["verdict"] == v for r in results) for v in ("correct", "wrong", "undecided")}
total = {k: sum(r[k] for r in results) for k in ("ok", "fail", "info", *KINDS, "dropped", "snaps_saved", "snaps_sent")}
version = subprocess.run([binary, "--version"], capture_output=True, text=True).stdout.splitlines()[0]
json.dump({"etcd": version, "reads": mode, "seconds": seconds, **tally, "total": total, "rounds": results}, open(out_path, "w"), indent=1)
print(json.dumps({"etcd": version, "reads": mode, **tally, **total}))
