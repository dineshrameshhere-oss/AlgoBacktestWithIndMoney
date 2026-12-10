import pandas as pd, numpy as np
exec(open('screen.py').read().split("rows=[]")[0])   # reuse setup
pd.set_option('display.width',200)
def clt(x,days):
    m=x.mean(); s=pd.Series(x-m).groupby(np.asarray(days)).sum(); return m, m*len(x)/np.sqrt((s**2).sum())
# S5 basis lead-lag
j=idx[['open','close','trading_date']].join(fut[['close']],rsuffix='_f',how='inner')
j['b']=j.close_f-j.close; out=[]
for L in [5,15]:
    rows=[]
    for d,g in j.groupby('trading_date'):
        b=g.b; db=b-b.shift(L); sd=db.rolling(60).std().shift(1)
        z=(db/sd); c=g.close
        for h in HS:
            fwd=c.shift(-h)-c   # close-to-close from signal bar close (approx entry next open)
            ok=(z.abs()>2)&(g.index.strftime('%H:%M')>='09:35')&(g.index.strftime('%H:%M')<='14:30')
            # thin to non-overlapping: min spacing 15 min
            sel=g[ok].index; keep=[];last=None
            for t in sel:
                if last is None or (t-last).seconds>=900: keep.append(t);last=t
            x=(np.sign(db[keep])*fwd[keep]).dropna()
            if len(x)<30: continue
            dts=[pd.Timestamp(d).date()]*len(x); db_=dte(pd.Timestamp(d).date()); hu=H[bucket(db_)][HS.index(h)]
            rows.append((h,x.values,hu))
    for h in HS:
        xs=[];hs=[]
        for r in rows:
            if r[0]==h: xs.append(r[1]);hs.append(np.full(len(r[1]),r[2]))
        # rebuild with day labels
    # simpler: recompute with day labels
    for h in HS:
        xs=[];dl=[];hu=[]
        for d,g in j.groupby('trading_date'):
            b=g.b; db=b-b.shift(L); sd=db.rolling(60).std().shift(1); z=db/sd; c=g.close
            fwd=c.shift(-h)-c; tt=g.index.strftime('%H:%M')
            ok=(z.abs()>2)&(tt>='09:35')&(tt<='14:30'); keep=[];last=None
            for t in g[ok].index:
                if last is None or (t-last).seconds>=900: keep.append(t);last=t
            x=(np.sign(db[keep])*fwd[keep]).dropna(); xs+=list(x.values); dl+=[d]*len(x)
            hu+= [H[bucket(dte(pd.Timestamp(d).date()))][HS.index(h)]]*len(x)
        x=np.array(xs); m,t=clt(x,dl)
        out.append(dict(sig=f'S5 basis L={L}',h=h,n=len(x),mean=round(m,2),t=round(t,2),hurdle=round(np.mean(hu),2),net=round(m-np.mean(hu),2)))
print(pd.DataFrame(out).to_string())
# S10/S12 daily carry at 09:20
rows=[];pc=None;pcc=None
vv=vix.vix
for d in days:
    g=byday[d]; dd=pd.Timestamp(d).date(); t=g.index.strftime('%H:%M'); op=pd.Series(g.open.values,index=t)
    if pc is not None and pcc is not None:
        vp=vv[vv.index<dd]; dv=vp.iloc[-1]-vp.iloc[-2] if len(vp)>1 else 0
        for h in HS:
            te=(pd.Timestamp('2000-01-01 09:20')+pd.Timedelta(minutes=h)).strftime('%H:%M')
            rows.append(dict(d=dd,h=h,fwd=op[te]-op['09:20'],pr=pc/pcc-1,dv=-dv,hu=H[bucket(dte(dd))][HS.index(h)]))
    pcc=pc; pc=g.close.iloc[-1]
D=pd.DataFrame(rows);o2=[]
for s in ['pr','dv']:
    for h in HS:
        g=D[(D.h==h)&(D[s]!=0)]; x=np.sign(g[s])*g.fwd; m,t=clt(x.values,g.d.values)
        o2.append(dict(sig=s,h=h,n=len(x),mean=round(m,2),t=round(t,2),hurdle=round(g.hu.mean(),2),net=round(m-g.hu.mean(),2)))
print(pd.DataFrame(o2).to_string())
