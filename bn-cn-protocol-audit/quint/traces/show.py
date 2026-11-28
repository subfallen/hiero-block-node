import json,sys
def cv(x):
    if isinstance(x,dict):
        if '#bigint' in x: return int(x['#bigint'])
        if '#set' in x: return sorted([cv(e) for e in x['#set']], key=str)
        if '#map' in x: return {str(cv(k)):cv(v) for k,v in x['#map']}
        if '#tup' in x: return tuple(cv(e) for e in x['#tup'])
        if 'tag' in x and 'value' in x:
            v=cv(x['value']); return f"{x['tag']}({v})" if v!={} and v!=() else x['tag']
        return {k:cv(v) for k,v in x.items()}
    if isinstance(x,list): return [cv(e) for e in x]
    return x
t=json.load(open(sys.argv[1]))
prev=None
for i,s in enumerate(t['states']):
    s=cv(s)
    s={k.split('::')[-1] if not k.startswith('mbt') else k:v for k,v in s.items()}
    act=s.get('mbt::actionTaken','?'); pick=s.get('mbt::nondetPicks',{})
    pk={k:v for k,v in pick.items() if v not in ('None',)}
    print(f"--- {i} {act} {pk}")
    for c,v in s['cns'].items():
        print(f"   {c}: op={v['opened']} cl={v['closed']} buf={v['buf']} ack={v['acked']} bn={v['bn']!r} cursor={v['cursor']} cur={v['cur']} hdr={v['hdrSent']} req={s['reqs'][c]} resp={s['resps'][c]}")
    for b,v in s['bns'].items():
        print(f"   {b}: up={v['up']} stored={v['stored']} lp={v['lastPersisted']} nu={v['nextUnstreamed']} lv={v['lastVerified']} infl={v['inflight']} fwdCur={v['fwdCur']} fwd={v['forwarded']} ver={v['verified']} resend={v['toResend']} actRes={v['activeResend']} pAhead={v['persistedAhead']} hlive={v['hlive']} hcur={v['hcur']}")
