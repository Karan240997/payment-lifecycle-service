"""Compare an independent HTTP oracle with reordered settlement events from PostgreSQL."""
from collections import defaultdict
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import random
from select import select
import signal
import sqlite3
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

import psycopg

from settlement_projection import FIELDS, accept, connect, currency_totals, project, rows
from two_instance import DEFAULT_MERCHANT, expect, require, send, service

PEER = "settlement-peer"
SEEDS = (17, 43, 101)


def post(port, merchant, count):
    balances, ids = [], set()
    for i in range(count):
        payment, currency = f"p{i:04}", ("USD","EUR")[i%2]
        capture, refund = 401+i, 51+i%23
        for kind, amount in (("authorize",1000+i),("capture",capture),("refund",refund)):
            result = expect(send(port, f"/payments/{payment}/{kind}", "POST",
                                 {"currency":currency,"amountMinor":amount}, key=f"{kind}-{i}",merchant=merchant))
            require(result["state"]=="SUCCEEDED","API failed to commit")
            ids.add(result["operationId"])
        balances.append((payment,currency,capture,refund,capture-refund))
    require(len(ids)==3*count,"Repeated API identifier")
    return balances,ids


def events(pg, merchant, expected_ids):
    records = pg.execute("""SELECT o.merchant,o.id,o.payment,o.currency,o.kind,o.minor
        FROM operations o JOIN outbox b ON b.event_id=o.id
        WHERE o.operation_state='SUCCEEDED' AND o.merchant=%s ORDER BY o.payment,o.kind""",
                         (merchant,)).fetchall()
    require({r[1] for r in records}==expected_ids,"Source event IDs differ from the HTTP responses")
    return [dict(zip(FIELDS,r)) for r in records]


def checked_rows(db, merchant, oracle):
    actual = rows(db,merchant)
    require(actual == oracle, f"Projection differs from the HTTP oracle for {merchant}")
    require({r[0]:list(r[1:]) for r in currency_totals(db,merchant)}==totals(oracle), "Currency totals differ")
    return sha256(json.dumps(actual,separators=(",",":")).encode()).hexdigest()


def totals(oracle):
    out = defaultdict(lambda:[0,0,0])
    for _,currency,capture,refund,net in oracle:
        for index,amount in enumerate((capture,refund,net)):
            out[currency][index] += amount
    return dict(out)


def fault(folder, stream, peer, peer_oracle, oracle):
    path = folder/"crash.sqlite"
    merchant = DEFAULT_MERCHANT
    with closing(connect(path)) as db:
        accept(db,PEER,peer)
        project(db,PEER)
        refund = next(e for e in stream if e["kind"]=="refund")
        accept(db,merchant,[refund])
        project(db,merchant)
        interim = rows(db,merchant)
        require(interim==[(refund["payment"],refund["currency"],0,refund["minor"],-refund["minor"])],"Interim error")
    # Pause in the real apply transaction after its balance writes and before its journal markers commit.
    shim = """
from settlement_projection import accept,connect,project
import json,signal,sys
db=connect(sys.argv[1])
accept(db,sys.argv[2],json.load(sys.stdin))
def stop():
    print('in transaction',flush=True)
    signal.pause()
db.create_function('pause_here',0,stop)
db.execute('CREATE TEMP TRIGGER cut BEFORE UPDATE OF applied ON journal BEGIN SELECT pause_here(); END')
project(db,sys.argv[2])
"""
    with subprocess.Popen([sys.executable,"-c",shim,str(path),merchant], cwd=Path(__file__).parent,
                          stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as proc:
        try:
            proc.stdin.write(json.dumps(stream))
            proc.stdin.close()
            require(select([proc.stdout],[],[],15)[0] and proc.stdout.readline().strip()=="in transaction","Missing cut")
        finally:
            proc.kill()
            proc.wait(timeout=5)
    require(proc.returncode==-signal.SIGKILL,"Unexpected crash status")
    with closing(connect(path)) as db:
        require(rows(db,merchant)==interim,"Uncommitted partial balances survived")
        snapshot = list(db.execute("SELECT * FROM journal ORDER BY merchant,event_id"))
        novel = dict(stream[0],event_id="conflict-probe")
        conflicting = dict(stream[0],minor=stream[0]["minor"]+1)
        try:
            accept(db,merchant,[novel,conflicting])
        except ValueError:
            pass
        else:
            raise AssertionError("Conflicting event accepted")
        require(list(db.execute("SELECT * FROM journal ORDER BY merchant,event_id"))==snapshot,
                "Conflicting batch partially committed")
        duplicate_key_line = json.dumps(novel)[:-1] + ',"minor":1}'
        cli = [sys.executable,str(Path(__file__).with_name("settlement_projection.py")),
               "accept","--db",str(path),"--merchant",merchant]
        invalid = subprocess.run(cli,input=duplicate_key_line,text=True,capture_output=True,timeout=10)
        require(invalid.returncode != 0 and "Duplicate event field" in invalid.stderr, "Ambiguous payload accepted")
        pending=project(db,merchant)
        require(pending==len(stream)-1 and project(db,merchant)==0,"Recovery failed")
        checked_rows(db,merchant,oracle)
        project(db,merchant,rebuild=True)
        checked_rows(db,merchant,oracle)
        checked_rows(db,PEER,peer_oracle)
    return {"exit":proc.returncode,"pending_applied":pending,"interim_net":interim[0][-1],"peer_rows_verified":len(peer_oracle)}


def trial(path, stream, oracle, seed):
    feed = stream + stream[::2]
    random.Random(seed).shuffle(feed)
    merchant = DEFAULT_MERCHANT
    with closing(connect(path)) as db:
        start = perf_counter()
        result = accept(db,merchant,feed)
        require(project(db,merchant)==len(stream),"Wrong apply count")
        replay_ms = (perf_counter()-start)*1000
        digest = checked_rows(db,merchant,oracle)
        require(accept(db,merchant,feed)["accepted"]==0 and project(db,merchant)==0,"Retry changed state")
        start = perf_counter()
        require(project(db,merchant,rebuild=True)==len(stream),"Wrong rebuild count")
        rebuild_ms = (perf_counter()-start)*1000
        require(checked_rows(db,merchant,oracle)==digest,"Rebuild differed")
    return {**result,"seed":seed,"ingest_and_apply_ms":round(replay_ms,3),"rebuild_ms":round(rebuild_ms,3),
            "rows_sha256":digest}


def run():
    require(os.environ.get("PROJECTION_DISPOSABLE")=="1","Use postgres-drill.sh --settlement-projection")
    with TemporaryDirectory() as directory, psycopg.connect(autocommit=True,client_encoding="UTF8") as pg:
        folder=Path(directory)
        with service(folder,"settlement") as (port,_):
            pg.execute("INSERT INTO merchants(id) VALUES (%s)",(PEER,))
            peer_oracle,peer_ids=post(port,PEER,3)
            peer=events(pg,PEER,peer_ids)
            results={}
            for size in (16,128):
                oracle,ids=post(port,DEFAULT_MERCHANT,size)
                stream=events(pg,DEFAULT_MERCHANT,ids)
                trials=[trial(folder/f"{size}-{s}.sqlite",stream,oracle,s) for s in SEEDS]
                results[str(size)]={"trials":trials,"currency_captured_refunded_net":totals(oracle),
                    "median_ingest_and_apply_ms":median(t["ingest_and_apply_ms"] for t in trials),
                    "median_rebuild_ms":median(t["rebuild_ms"] for t in trials)}
            return {"postgres":pg.info.server_version,"sqlite":sqlite3.sqlite_version,
                    "filesystem":subprocess.check_output(["findmnt","-n","-o","FSTYPE","-T",str(folder)],text=True).strip(),
                    "sizes":results,"crash":fault(folder,stream,peer,peer_oracle,oracle)}


if __name__=="__main__":
    print(json.dumps(run(),indent=2))
