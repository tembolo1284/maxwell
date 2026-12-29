"""Linux/WSL public spot soak and slow-reader control. Python 3.10+."""
import fcntl
import hashlib
import json
import resource
import statistics
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

if not __debug__:
    raise RuntimeError("Run without Python optimization")


def fields(line):
    words=line.split()[1:]
    row=dict(x.split("=",1) for x in words)
    assert len(row)==len(words), "duplicate field"
    return row


def check_dist(row,count):
    values=[int(row[k]) for k in ("min","p50_le","p95_le","p99_le","p999_le","max")]
    assert count>0 and int(row["n"])==count and int(row["overflow"])==0, row
    assert values==sorted(values) and values[0]>=0, row
    return dict(n=count,p99_le=values[3],p999_le=values[4],maximum=values[5])


def check_event(line,n):
    r=fields(line)
    assert line.startswith("SPOT1 ") and int(r["n"])==n, "publication gap"
    assert r["price_dp"]==r["size_dp"]=="8"
    assert min(int(r[k]) for k in ("receive_ns","exchange_ns"))>0
    if r["state"]=="quote":
        bid,ask=[int(r[k+"_e8"]) for k in ("bid","ask")]
        assert 0<bid<ask and bid%1000000==ask%1000000==0
        assert min(int(r[k+"_size_e8"]) for k in ("bid","ask"))>0
        assert 0<int(r["ttl_ns"])<=3000000000-int(r["book_age_ns"])<=3000000000
        assert "reason" not in r
    else:
        assert r["state"]=="invalid" and r["reason"] in ("End","Unavailable")
        assert not any(k.endswith("_e8") for k in r)
    return r


def audit(root,first):
    plan={0:("BTC-USD",9),3:("ETH-USD",10),6:("SOL-USD",11),4:("ETH-USD",10)}
    seen={i:Counter() for i in plan}
    ended=set()
    during=Counter()
    with (root/"events.log").open() as stream:
        for n,line in enumerate(stream,1):
            r=check_event(line,n)
            i=int(r["session"])-first
            assert i not in ended and (i!=4 or 3 in ended), "retired or premature session"
            assert (r["product"],int(r["stream"]))==plan[i]
            c=seen[i]
            assert int(r["sequence"])==c["frames"], "session gap"
            c["frames"]+=1
            c[r["frame"]]+=1
            if r["state"]=="quote":
                assert c["Heartbeat"] and c["Update"] and c["Snapshot"]==1
                c["quotes"]+=1
                if 3 in ended and not seen[4]["quotes"] and r["frame"]=="Update":
                    during[i]+=1
            elif r["reason"]=="End":
                ended.add(i)
    assert ended==set(plan) and during[0] and during[6], "incomplete ETH drill or peer silence"
    logs=(root/"stats.log").read_text().splitlines()

    def one(tag,**keys):
        rows=[fields(x) for x in logs if x.startswith(tag+" ")]
        matches=[r for r in rows if all(r[k]==str(v) for k,v in keys.items())]
        assert len(matches)==1,(tag,keys)
        return matches[0]

    gap=int(one("RECOVERY",product="ETH-USD",old=first+3,new=first+4)["gap_ns"])
    assert gap>0
    assert sum(x.startswith("SESSION ") for x in logs)==4
    for product in ("BTC-USD","ETH-USD","SOL-USD"):
        r=one("RUN",product=product)
        extra=int(product=="ETH-USD")
        assert r["ok"]=="true" and r["errors"]=="0" and int(r["attempts"])==1+extra
        assert int(r["reconnects"])==int(r["planned"])==extra
    sessions=[]
    for i,(product,_) in plan.items():
        key=dict(session=first+i,product=product)
        s=one("SESSION",**key)
        q=one("FLOW",**key)
        c=seen[i]
        assert s["status"]==("drill" if i==3 else "complete")
        assert c["Ack"]==int(s["acks"])==2 and c["Snapshot"]==1 and c["quotes"]>0
        assert int(s["snapshot_levels"])>0 and int(s["changes"])>=c["Update"]
        assert c["frames"]==int(s["frames"])==3+c["Update"]+c["Heartbeat"]
        assert c["Update"]==int(s["updates"]) and c["Heartbeat"]==int(s["beats"])
        assert 1<=int(q["peak_queue"])<=int(q["capacity"])==256
        entry=dict(**key,frames=c["frames"],quotes=c["quotes"],changes=int(s["changes"]),
                   elapsed_ns=int(s["elapsed_ns"]),peak_queue=int(q["peak_queue"]),
                   clock_alert=s["clock_alert"],peak_drift_ns=int(s["peak_drift_ns"]))
        for metric,count in (("update_ns",c["Update"]),("submit_ns",c["frames"])):
            entry[metric]=check_dist(one("DIST",metric=metric,**key),count)
        sessions.append(entry)
        print("SESSION",json.dumps(entry,separators=(",",":")))
    print("PASS ETH gap_ns",gap,"BTC updates",during[0],"SOL updates",during[6])
    return dict(sessions=sessions,eth_gap_ns=gap,btc_during=during[0],sol_during=during[6],
                review_stamps=sum("status=review" in x for x in logs if x.startswith("STAMP ")))


def pressure(binary,root):
    dest=root/"pressure.mxg"
    log=root/"pressure.log"
    with log.open("x") as err:
        p=subprocess.Popen([binary,"publish-group",str(time.time_ns()),"45",dest],
                           stdout=subprocess.PIPE,stderr=err)
        try:
            fcntl.fcntl(p.stdout,fcntl.F_SETPIPE_SZ,4096)
            until=time.monotonic()+50
            while p.poll() is None and time.monotonic()<until:
                if "subscriber 1 queue is full" in log.read_text():
                    break
                time.sleep(.25)
            data,_=p.communicate(timeout=20)
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
            p.stdout.close()
    assert p.returncode==1 and "subscriber 1 queue is full" in log.read_text(), log
    rows=data.splitlines()
    assert len(rows)>=256 and not dest.exists()
    assert any("peak_queue=256 capacity=256" in line for line in log.read_text().splitlines())
    for n,line in enumerate(rows,1):
        assert int(fields(line.decode())["n"])==n
    print("PASS stalled reader, contiguous prefix",len(rows),"events, rejected capture, no journal")


def measure(binary,root,first,seconds,limit):
    samples=[]
    before=resource.getrusage(resource.RUSAGE_CHILDREN)
    start=time.monotonic()
    with (root/"events.log").open("x") as out,(root/"stats.log").open("x") as err:
        p=subprocess.Popen([binary,"soak",str(first),str(seconds),"drill"],stdout=out,stderr=err)
        try:
            proc=Path(f"/proc/{p.pid}")
            while p.poll() is None:
                dt=time.monotonic()-start
                if dt>seconds+45:
                    raise TimeoutError("feed shutdown")
                try:
                    status={l.split(":")[0]:int(l.split()[1]) for l in
                            (proc/"status").read_text().splitlines() if l.startswith(("VmRSS:","VmHWM:"))}
                    fds=len(list((proc/"fd").iterdir()))
                except (FileNotFoundError,ProcessLookupError):
                    break
                if "VmRSS" in status and "VmHWM" in status and fds:
                    samples.append((round(dt,3),status["VmRSS"],status["VmHWM"],fds))
                    if status["VmHWM"]>limit*1024:
                        raise RuntimeError("RSS budget exceeded")
                    if len(samples)%30==0:
                        print(f"SOAK elapsed_s={dt:.1f} rss_kib={status['VmRSS']} fds={fds}",flush=True)
                try:
                    p.wait(timeout=1)
                    break
                except subprocess.TimeoutExpired:
                    pass
            assert p.wait(timeout=5)==0, root/"stats.log"
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
            (root/"samples.json").write_text(json.dumps(samples))
    elapsed=time.monotonic()-start
    after=resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu=after.ru_utime+after.ru_stime-before.ru_utime-before.ru_stime
    assert elapsed>=seconds and len(samples)>=seconds//2, "insufficient process samples"
    warm=[s[1] for s in samples if 20<=s[0]<40]
    late=[s[1] for s in samples if seconds-20<=s[0]<seconds]
    assert warm and late
    return dict(elapsed_s=round(elapsed,3),cpu_s=round(cpu,3),samples=len(samples),peak_kib=max(s[2] for s in samples),
                peak_fds=max(s[3] for s in samples),budget_mib=limit,
                rss_delta_kib=statistics.median(late)-statistics.median(warm))


def main(binary,directory,duration,budget):
    seconds,limit=int(duration),int(budget)
    assert 60<=seconds<=1800 and limit>0
    root=Path(directory)
    root.mkdir()
    pressure(binary,root)
    first=time.time_ns()
    memory=measure(binary,root,first,seconds,limit)
    result=audit(root,first)
    sessions=result["sessions"]
    totals={k:sum(s[k] for s in sessions) for k in ("frames","quotes","changes")}
    totals["frames_s"]=round(totals["frames"]/memory["elapsed_s"],2)
    totals["changes_s"]=round(totals["changes"]/memory["elapsed_s"],2)
    result.update(memory=memory,totals=totals,requested_s=seconds,first=first,
                  binary_sha256=hashlib.sha256(Path(binary).read_bytes()).hexdigest())
    (root/"report.json").write_text(json.dumps(result,indent=2)+"\n")
    print("MEMORY",json.dumps(memory))
    print("PASS sustained SPOT1",json.dumps(totals))


if __name__=="__main__":
    main(*sys.argv[1:])
