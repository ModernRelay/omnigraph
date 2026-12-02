import json,sys
a=json.load(open(sys.argv[1]));b=json.load(open(sys.argv[2]))
def ops(d):
    o={}
    for p,item in d['paths'].items():
        for m,op in item.items():
            if m in('get','post','put','patch','delete','head'): o[(m.upper(),p)]=op
    return o
oa,ob=ops(a),ops(b)
print("ops removed:",sorted(set(oa)-set(ob)))
print("ops added:",len(set(ob)-set(oa)))
# schemas
sa,sb=a['components']['schemas'],b['components']['schemas']
print("schemas removed:",sorted(set(sa)-set(sb)))
print("schemas added:",len(set(sb)-set(sa)))
rm=[];nreq=[];ty=[];enrm=[];enadd=[];req_rm=[]
def typ(s): return json.dumps({k:s.get(k) for k in('type','format','$ref','oneOf','anyOf','items')},sort_keys=True)
for n in set(sa)&set(sb):
    A,B=sa[n],sb[n]
    pa,pb=A.get('properties',{}),B.get('properties',{})
    for p in set(pa)-set(pb): rm.append(f"{n}.{p}")
    for p in set(pa)&set(pb):
        if typ(pa[p])!=typ(pb[p]): ty.append(f"{n}.{p}")
    ra,rb=set(A.get('required',[])),set(B.get('required',[]))
    for p in rb-ra: nreq.append(f"{n}.{p}"+("(new prop)" if p not in pa else ""))
    ea,eb=A.get('enum'),B.get('enum')
    if ea is None and 'oneOf' in A: ea=[x.get('const') or (x.get('enum') or [None])[0] for x in A['oneOf']]
    if eb is None and 'oneOf' in B: eb=[x.get('const') or (x.get('enum') or [None])[0] for x in B['oneOf']]
    if ea and eb:
        for v in set(ea)-set(eb): enrm.append(f"{n}:{v}")
        for v in set(eb)-set(ea): enadd.append(f"{n}:{v}")
print("props removed:",sorted(rm))
print("props retyped:",sorted(ty))
print("newly required:",sorted(nreq))
print("enum values removed:",sorted(enrm))
print("enum values added:",sorted(enadd))
# operationId changes
ida={k:v.get('operationId') for k,v in oa.items()};idb={k:v.get('operationId') for k,v in ob.items()}
print("operationId changed:",[ (k,ida[k],idb[k]) for k in set(ida)&set(idb) if ida[k]!=idb[k]][:20])
# params removed / newly required
pr=[];req_new=[]
for k in set(oa)&set(ob):
    na={(p.get('name'),p.get('in')):p for p in oa[k].get('parameters',[]) if 'name' in p}
    nb={(p.get('name'),p.get('in')):p for p in ob[k].get('parameters',[]) if 'name' in p}
    for x in set(na)-set(nb): pr.append((k,x))
    for x in set(nb)-set(na):
        if nb[x].get('required'): req_new.append((k,x))
print("params removed:",pr[:15], len(pr));print("new required params:",req_new[:10],len(req_new))
