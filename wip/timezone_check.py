import sys, datetime as d
import pyarrow as pa
from hudi import HudiReadOptions, HudiTable
U=d.timezone.utc
want=lambda op,x:sorted(i for i,t in T if {"=":t==x,">=":t>=x,"<=":t<=x,"<":t<x}[op])
def rd(p,f=None):
    b=HudiTable(p).read(HudiReadOptions(filters=f) if f else HudiReadOptions())
    return pa.Table.from_batches(b).to_pylist() if b else []
for t,n in (("A","zone=UTC recorded"),("B","no zone, UTC layout"),("C","no zone, Los_Angeles layout")):
    p=f"table/{t}/t"; T=[(r["id"],r["ts"]) for r in rd(p)]
    print(f"[{n}] unfiltered {sorted(i for i,_ in T)}")
    for op,s in ((">=","2024-02-29T00:00:00Z"),("=","2024-02-29T00:00:00Z"),("<=","2024-02-29T00:00:00Z"),(">=","2024-03-01T00:00:00Z")):
        x=d.datetime.fromisoformat(s)
        for lit in (s,str(int(x.timestamp())*10**6)):
            try: got=sorted(r["id"] for r in rd(p,[("ts",op,lit)]))
            except Exception as e: got="ERROR "+str(e)[:110]
            w=want(op,x); print(f"  ts {op} {lit}: {got} expected {w} {'' if isinstance(got,str) or got==w else '<<< MISSING'}")
