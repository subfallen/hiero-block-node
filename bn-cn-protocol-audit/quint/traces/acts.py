import json,sys,re
sys.argv_=sys.argv
exec(open(__file__.replace('acts.py','show.py')).read().split("t=json.load")[0])
t=json.load(open(sys.argv[1]))
tail=int(sys.argv[2]) if len(sys.argv)>2 else 3
N=len(t['states'])
for i,s in enumerate(t['states']):
    s=cv(s); s={k.split('::')[-1] if not k.startswith('mbt') else k:v for k,v in s.items()}
    pk=','.join(f"{k}={re.sub(r'Some\((.*)\)',r'\1',str(v))}" for k,v in s.get('mbt::nondetPicks',{}).items() if v!='None')
    line=f"{i:3} {s.get('mbt::actionTaken','?')}({pk})"
    b=s['bns']
    line+="  | "+" ".join(f"{k}:st={v['stored']} lp={v['lastPersisted']} nu={v['nextUnstreamed']} lv={v['lastVerified']} infl={ {a:(q['owner']+('*' if q['ended'] else '')) for a,q in v['inflight'].items()} } fwd={list(v['forwarded'].keys())} ver={v['verified']} rs={v['toResend']} hl={v['hlive']}" for k,v in b.items())
    line+=" | "+" ".join(f"{k}:op={v['opened']} cl={v['closed']} buf={v['buf']} ack={v['acked']} bn={v['bn'] or '-'} cu={v['cursor']}/{v['cur']}{'h' if v['hdrSent'] else ''} rq={s['reqs'][k]} rp={s['resps'][k]}" for k,v in s['cns'].items())
    print(line)
