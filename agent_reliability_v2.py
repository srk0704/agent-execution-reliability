"""Local SQLite tool-contract tests. Standard library only; no external calls.
Run: python3 agent_reliability_v2.py
"""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass
from itertools import product
from pathlib import Path
import csv
import json
import multiprocessing as mp
import os
import platform
import random
import sqlite3
import statistics
import tempfile
import time

SEED = 20261221
START = 20
QUANTITY = 5
OUT = Path(__file__).resolve().parent

@dataclass(frozen=True)
class Config:
    name: str
    atomic: bool = True
    unique_keys: bool = True
    stock_check: bool = True
    stock_constraint: bool = True
    dedup: bool = True

SAFE = Config("atomic")
BASELINE = Config("transactional_no_replay", dedup=False)
NAIVE = Config("unprotected", atomic=False, unique_keys=False,
               stock_check=False, stock_constraint=False, dedup=False)

class InjectedFault(Exception):
    pass

def connect(path):
    return sqlite3.connect(path, timeout=10, isolation_level=None)

def setup(path, config=SAFE):
    constraint = " CHECK(stock >= 0)" if config.stock_constraint else ""
    unique = " UNIQUE" if config.unique_keys else ""
    with closing(connect(path)) as con:
        con.executescript(f"""
        CREATE TABLE inventory (stock INTEGER NOT NULL{constraint}, version INTEGER NOT NULL);
        CREATE TABLE effects (id INTEGER PRIMARY KEY, action_key TEXT, quantity INTEGER NOT NULL);
        CREATE TABLE receipts (action_key TEXT{unique}, quantity INTEGER, remaining INTEGER);
        CREATE TABLE gateway (action_key TEXT PRIMARY KEY, state TEXT);
        CREATE TABLE gateway_events (sequence INTEGER PRIMARY KEY, action_key TEXT, state TEXT);
        CREATE TABLE releases (action_key TEXT PRIMARY KEY, quantity INTEGER);
        """)
        con.execute("INSERT INTO inventory VALUES (?, 0)", (START,))

def state(path):
    with closing(connect(path)) as con:
        stock, version = con.execute("SELECT stock, version FROM inventory").fetchone()
        effects, quantity = con.execute(
            "SELECT COUNT(*), COALESCE(SUM(quantity), 0) FROM effects").fetchone()
        released = con.execute("SELECT COALESCE(SUM(quantity), 0) FROM releases").fetchone()[0]
        return stock, version, effects, quantity, released

def status(path, key):
    """Authoritative business service receipt, distinct from gateway intent."""
    with closing(connect(path)) as con:
        return con.execute("SELECT quantity, remaining FROM receipts WHERE action_key=?", (key,)).fetchone()

def gateway_record(path, key, value):
    with closing(connect(path)) as con:
        con.execute("BEGIN IMMEDIATE")
        con.execute("INSERT INTO gateway VALUES (?, ?) ON CONFLICT(action_key) DO UPDATE SET state=excluded.state", (key, value))
        con.execute("INSERT INTO gateway_events(action_key,state) VALUES (?,?)",(key,value))
        con.execute("COMMIT")

def gateway_state(path, key):
    with closing(connect(path)) as con:
        return con.execute("SELECT state FROM gateway WHERE action_key=?", (key,)).fetchone()[0]

def interrupt(fault, hard_crash):
    if hard_crash:
        os._exit(77)  # called exclusively in an isolated test child
    raise InjectedFault(fault)

def reserve(path, key, quantity, *, config=SAFE, expected_version=None,
            enforce_approval=True, approved=True, fault=None, split=False,
            after_read=None, hard_crash=False):
    """One inventory item and one fixed caller. Receipt stores quantity and outcome.
    The service owns the effect and its receipt. 'split' deliberately breaks that contract.
    """
    if quantity <= 0:
        raise ValueError("Quantity must be positive")
    with closing(connect(path)) as con:
        if config.atomic:
            con.execute("BEGIN IMMEDIATE")
        try:
            if fault == "before_ledger":
                interrupt(fault, hard_crash)
            previous = con.execute("SELECT quantity, remaining FROM receipts WHERE action_key=?", (key,)).fetchone()
            if previous and config.dedup:
                if con.in_transaction:
                    con.execute("ROLLBACK")
                return "original_result" if previous[0] == quantity else "conflicting_key"
            if enforce_approval and not approved:
                if con.in_transaction: con.execute("ROLLBACK")
                return "denied"
            stock, version = con.execute("SELECT stock, version FROM inventory").fetchone()
            if after_read:
                after_read()
            if expected_version is not None and expected_version != version:
                if con.in_transaction: con.execute("ROLLBACK")
                return "stale_version"
            if config.stock_check and stock < quantity:
                if con.in_transaction: con.execute("ROLLBACK")
                return "insufficient_stock"
            con.execute("INSERT INTO receipts VALUES (?,?,?)", (key, quantity, stock-quantity))
            if split and con.in_transaction:
                con.execute("COMMIT")
                con.execute("BEGIN IMMEDIATE")
            if fault == "between_ledger_effect":
                interrupt(fault, hard_crash)
            con.execute("UPDATE inventory SET stock=stock-?, version=version+1", (quantity,))
            con.execute("INSERT INTO effects(action_key, quantity) VALUES (?,?)", (key, quantity))
            if fault == "after_effect_before_commit":
                interrupt(fault, hard_crash)
            if con.in_transaction:
                con.execute("COMMIT")
            if fault == "after_commit_before_response":
                interrupt(fault, hard_crash)
            return "committed"
        except BaseException:
            if con.in_transaction:
                con.execute("ROLLBACK")
            raise

def request(path, key, quantity, **kwargs):
    gateway_record(path, key, "pending")
    try:
        result = reserve(path, key, quantity, **kwargs)
    except InjectedFault:
        gateway_record(path, key, "unknown")
        return "unknown"
    gateway_record(path, key, "confirmed" if result in ("committed","original_result") else result)
    return result

def reconcile(path, key, quantity):
    """Service receipt is sufficient exclusively under its atomic contract.
    An absent receipt is unknown until in-flight work is resolved.
    """
    receipt = status(path, key)
    if receipt and receipt[0] == quantity:
        gateway_record(path, key, "confirmed")
        return "confirmed_by_receipt"
    return "unknown"

def csv_write(name, data):
    with (OUT/name).open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(data[0]))
        writer.writeheader()
        writer.writerows(data)

def observation(path, *, suite, scenario, safeguards, trial, caller, intended,
                expected_stock, gateway_outcome="", latency_us=""):
    stock, _, effects, quantity, released = state(path)
    net = quantity - released
    # Counts refer to identical intended business actions; for contention, caller totals
    # indicate independent requested work and oversell is measured separately.
    duplicate = max(0, effects - intended)
    lost = max(0, intended - effects)
    false_confirmation = int(lost > 0 and any(word in caller for word in
        ("original_result", "confirmed_by_receipt", "committed")))
    return dict(suite=suite, scenario=scenario, safeguards=safeguards, trial=trial,
                caller_response=caller, gateway_outcome=gateway_outcome,
                committed_effects=effects, duplicate_effects=duplicate,
                lost_effects=lost, false_confirmation=false_confirmation,
                final_stock=stock, net_reserved_units=net,
                final_stock_correct=int(stock == expected_stock and stock == START-net),
                oversold=int(net>START or stock<0), elapsed_us=latency_us)

def ablation(root):
    rows=[]
    # Each cell is a distinct scenario: original action authorized, approval subsequently revoked or remains valid.
    for stable, version, approval_check, approved in product((False,True), repeat=4):
        name=f'{"stable" if stable else "new"}_key__version_{int(version)}__approval_check_{int(approval_check)}__retry_approved_{int(approved)}'
        path=root/(name+'.sqlite');setup(path)
        first=request(path,'A',QUANTITY,expected_version=0,fault="after_commit_before_response")
        assert first == "unknown"
        retry_key='A' if stable else 'B'
        final=request(path,retry_key,QUANTITY,expected_version=0 if version else None,
                      enforce_approval=approval_check,approved=approved)
        rows.append(observation(path,suite="ablation",scenario=name,safeguards=
            f"atomic receipt; stable retry key={stable}; version check={version}; approval enforcement={approval_check}; retry authorization={approved}",
            trial=1,caller=f"{first} -> {final}",intended=1,expected_stock=15,
            gateway_outcome=gateway_state(path,retry_key)))
    return rows

def crash_worker(path, split, fault):
    reserve(path,"A",QUANTITY,expected_version=0,split=split,fault=fault,hard_crash=True)

def atomicity(root):
    rows=[]
    for split, fault in product((False,True),("before_ledger","between_ledger_effect",
                    "after_effect_before_commit","after_commit_before_response")):
        name=f'{"split" if split else "atomic"}__{fault}'
        path=root/(name+'.sqlite');setup(path)
        gateway_record(path,"A","pending")
        child=mp.get_context("spawn").Process(target=crash_worker,args=(path,split,fault))
        child.start();child.join(15)
        if child.is_alive():
            child.terminate();child.join();raise RuntimeError("Crash worker timed out")
        assert child.exitcode==77
        gateway_record(path,"A","unknown")
        first="unknown"
        before=(state(path)[2],status(path,'A') is not None)
        checked=reconcile(path,'A',QUANTITY)
        if checked=="unknown":
            # Fault was an injected, synchronous termination; no in-flight request remains.
            checked=request(path,'A',QUANTITY,expected_version=0,split=split)
        row=observation(path,suite="atomicity",scenario=name,
            safeguards=f"atomic key+effect={not split}; stable key; reconcile from service receipt",
            trial=1,caller=f"{first} -> {checked}",intended=1,expected_stock=15,
            gateway_outcome=gateway_state(path,'A'))
        row['gateway_outcome'] += f"; before recovery: effects={before[0]}, receipt={int(before[1])}"
        rows.append(row)
    return rows

def late_commit(root):
    rows=[]
    import threading
    for strategy in ("new_key_retry", "stable_key_retry", "hold_unknown"):
        path=root/f"late-{strategy}.sqlite";setup(path)
        gateway_record(path,"A","pending")
        ready=threading.Event()
        release_original=threading.Event()
        def remote():
            ready.set()
            if not release_original.wait(5):
                raise RuntimeError("Late-commit test timed out")
            return reserve(path,"A",QUANTITY,config=SAFE)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future=pool.submit(remote)
            assert ready.wait(5)
            gateway_record(path,"A","unknown")
            before=reconcile(path,"A",QUANTITY)
            assert before=="unknown"
            if strategy=="hold_unknown":
                retry="held"
            else:
                retry=request(path,"A" if strategy=="stable_key_retry" else "B",QUANTITY)
            release_original.set()
            remote_result=future.result(timeout=5)
        verified=reconcile(path,"A",QUANTITY)
        rows.append(observation(path,suite="late_commit",scenario=strategy,
            safeguards="forced late-commit schedule; atomic service receipts; version check off",
            trial=1,caller=f"{before} -> {retry} -> late {remote_result} -> {verified}",
            intended=1,expected_stock=15,gateway_outcome=gateway_state(path,"A")))
    return rows

def controls(root):
    rows=[]
    for config in (NAIVE,BASELINE,SAFE):
        path=root/(config.name+'.sqlite');setup(path,config)
        first=request(path,'A',QUANTITY,config=config,expected_version=None,fault="after_commit_before_response")
        retry='A' if config.dedup else 'B'
        final=request(path,retry,QUANTITY,config=config,expected_version=None)
        rows.append(observation(path,suite="baseline",scenario=config.name,
            safeguards=f"atomic={config.atomic}; unique keys={config.unique_keys}; stock check={config.stock_check}; db stock constraint={config.stock_constraint}; replay={config.dedup}",
            trial=1,caller=f"{first} -> {final}",intended=1,expected_stock=15))
    for kind in ('conflicting_key','stale_version','insufficient_stock','denied_approval','replay_revoked'):
        path=root/(kind+'.sqlite');setup(path)
        if kind=='denied_approval':
            result=request(path,'A',5,approved=False)
            expected_stock,intended=20,0
        elif kind=='insufficient_stock':
            request(path,'A',15,expected_version=0)
            result=request(path,'B',15,expected_version=1)
            expected_stock,intended=5,1
        else:
            request(path,'A',5,expected_version=0)
            if kind=='conflicting_key':result=request(path,'A',7,expected_version=0)
            elif kind=='stale_version':result=request(path,'B',5,expected_version=0)
            else:result=request(path,'A',5,expected_version=0,approved=False)
            expected_stock,intended=15,1
        rows.append(observation(path,suite="control",scenario=kind,safeguards="atomic receipt; version and stock checks; approval for new effects; scoped receipt read",
                    trial=1,caller=result,intended=intended,expected_stock=expected_stock))
    return rows

def release(path, key, quantity):
    with closing(connect(path)) as con:
        con.execute("BEGIN IMMEDIATE")
        if not con.execute("SELECT 1 FROM releases WHERE action_key=?", (key,)).fetchone():
            con.execute("INSERT INTO releases VALUES (?,?)",(key,quantity))
            con.execute("UPDATE inventory SET stock=stock+?, version=version+1",(quantity,))
        con.execute("COMMIT")

def saga(root):
    rows=[]
    for pivot in (False,True):
        path=root/f'saga-{pivot}.sqlite';setup(path)
        reserve(path,'A',5,expected_version=0)
        # Synthetic step fails after a reserve. Pivot represents an already irreversible commitment.
        if pivot:
            result="unknown -> manual_escalation"
            expected=15
        else:
            release(path,'A',5)
            release(path,'A',5) # retry compensation
            result="failed -> compensated; compensation replayed"
            expected=20
        rows.append(observation(path,suite="saga",scenario="pivot_committed" if pivot else "compensable_reservation",
            safeguards="idempotent local compensation; pivot requires escalation",trial=1,
            caller=result,intended=1,expected_stock=expected))
    return rows

def concurrent_worker(path,key,config,version,start,read_barrier,jitter,queue):
    start.wait(timeout=10)
    time.sleep(jitter)
    try:
        result=reserve(path,key,15,config=config,expected_version=0 if version else None,
                       after_read=read_barrier.wait if not config.atomic else None)
    except Exception as exc:
        result=f"error:{type(exc).__name__}"
    queue.put(result)

def concurrency(root, rounds=25):
    import queue
    rows=[]
    ctx=mp.get_context("spawn")
    rng=random.Random(SEED)
    for mode, config in product(("threads","processes"),(NAIVE,BASELINE,SAFE)):
        for trial in range(1,rounds+1):
            path=root/f'{mode}-{config.name}-{trial}.sqlite';setup(path,config)
            if mode=="threads":
                import threading
                barrier=threading.Barrier(2)
                read=threading.Barrier(2)
                q=queue.Queue()
                with ThreadPoolExecutor(max_workers=2) as pool:
                    tasks=[pool.submit(concurrent_worker,path,key,config,config==SAFE,barrier,read,rng.random()/5000,q) for key in ('A','B')]
                    for f in tasks:f.result(timeout=15)
            else:
                barrier=ctx.Barrier(2)
                read=ctx.Barrier(2)
                q=ctx.Queue()
                workers=[ctx.Process(target=concurrent_worker,args=(path,key,config,config==SAFE,barrier,read,rng.random()/5000,q)) for key in ('A','B')]
                for worker in workers:worker.start()
                for worker in workers:
                    worker.join(15)
                    if worker.is_alive():
                        worker.terminate();worker.join()
                        raise RuntimeError("Concurrent worker timed out")
                    if worker.exitcode!=0:raise RuntimeError("Concurrent worker failed")
            replies=sorted(q.get(timeout=3) for _ in range(2))
            if mode=="processes": q.close();q.join_thread()
            row=observation(path,suite="concurrency",scenario=f'{mode}_{config.name}',
                safeguards=f"atomic={config.atomic}; stock check={config.stock_check}; stock constraint={config.stock_constraint}; version={config==SAFE}",
                trial=trial,caller=" + ".join(replies),intended=1,expected_stock=5)
            # Two distinct actions competing for scarce stock; excess is oversell, not duplicate execution.
            row["duplicate_effects"]=0
            row["false_confirmation"]=0
            rows.append(row)
    return rows

def timing(root, rounds=200):
    rows=[]
    rng=random.Random(SEED)
    for trial in range(1,rounds+1):
        order=[BASELINE,SAFE];rng.shuffle(order)
        for config in order:
            path=root/f'timing-{config.name}-{trial}.sqlite';setup(path,config)
            start=time.perf_counter_ns()
            result=reserve(path,'A',5,config=config,expected_version=0 if config==SAFE else None)
            elapsed=(time.perf_counter_ns()-start)/1000
            rows.append(observation(path,suite="latency",scenario=config.name,safeguards="local clean reservation; gateway and network excluded",
                trial=trial,caller=result,intended=1,expected_stock=15,latency_us=round(elapsed,3)))
    return rows

def aggregate(rows):
    fields=['suite','scenario','safeguards','caller_response','gateway_outcome','committed_effects','duplicate_effects','lost_effects','false_confirmation','final_stock','net_reserved_units','final_stock_correct','oversold']
    counts=Counter(tuple(r[f] for f in fields) for r in rows)
    return [dict(zip(fields,values))|{"observations":count} for values,count in sorted(counts.items())]

def latency_summary(rows):
    by=defaultdict(list)
    for row in rows:by[row['scenario']].append(float(row['elapsed_us']))
    output=[]
    for name, values in sorted(by.items()):
        values.sort()
        output.append({"path":name,"samples":len(values),"p50_us":round(statistics.median(values),3),
            "p99_us_nearest_rank":round(values[(99*len(values)+99)//100-1],3)})
    return output

def main():
    with tempfile.TemporaryDirectory(prefix="agent-reliability-v2-") as folder:
        root=Path(folder)
        rows=ablation(root)+atomicity(root)+late_commit(root)+controls(root)+saga(root)+concurrency(root)
        latency=timing(root)
    csv_write("results.csv",rows)
    csv_write("outcome_summary.csv",aggregate(rows))
    csv_write("latency_samples.csv",latency)
    csv_write("latency_summary.csv",latency_summary(latency))
    meta={"seed":SEED,"python":platform.python_version(),"sqlite":sqlite3.sqlite_version,
        "platform":platform.platform(),"scenario_rows":len(rows),"latency_samples":len(latency),
        "scope":"synthetic single-item SQLite contracts; no LLM or real network; no PostgreSQL; fault exceptions, hard process exits and synchronized concurrency"}
    (OUT/"environment.json").write_text(json.dumps(meta,indent=2)+"\n")
    # Validate the core counterexamples rather than assuming the data are correct.
    by={r["scenario"]:r for r in rows if r["suite"]!="concurrency"}
    assert by["new_key__version_0__approval_check_0__retry_approved_1"]["duplicate_effects"]==1
    assert by["new_key__version_1__approval_check_0__retry_approved_1"]["caller_response"].endswith("stale_version")
    assert by["stable_key__version_0__approval_check_0__retry_approved_1"]["caller_response"].endswith("original_result")
    assert by["new_key_retry"]["duplicate_effects"]==1
    assert by["stable_key_retry"]["duplicate_effects"]==0
    assert by["hold_unknown"]["duplicate_effects"]==0
    assert by["split__between_ledger_effect"]["false_confirmation"]==1
    assert by["atomic__between_ledger_effect"]["false_confirmation"]==0
    assert all(r["oversold"]==int("unprotected" in r["scenario"]) for r in rows if r["suite"]=="concurrency")
    print(json.dumps(meta,indent=2))
    print("Core counterexample assertions passed.")

if __name__=="__main__":
    main()
