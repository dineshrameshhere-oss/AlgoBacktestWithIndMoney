import pandas as pd, numpy as np, glob, os
from load import *
idx=pd.read_pickle('idx.pkl'); fut=pd.read_pickle('fut.pkl')
vix=load('NIDX_40000107','1day')[['close']].rename(columns={'close':'vix'}); vix.index=vix.index.date
exps=sorted({parse(os.path.basename(p)[11:])[0] for p in glob.glob(ROOT+'instrument=NIFTY*')})
exps=pd.Series(exps); print('expiry gaps>8d:',[(a,b) for a,b in zip(exps[:-1],exps[1:]) if (b-a).days>8][:10])
H={0:[1.1,1.8,2.5,4.3,6.0],1:[1.1,1.3,1.6,2.4,3.1],2:[1.2,1.5,1.7,2.4,3.1],3:[1.2,1.4,1.6,2.0,2.5]}
HS=[1,3,5,10,15]
def dte(d):
    n=exps[exps>=d].iloc[0]; return (n-d).days
def bucket(x): return 0 if x==0 else 1 if x==1 else 2 if x<=3 else 3
days=sorted(idx.trading_date.unique()); days=[d for d in days if len(idx[idx.trading_date==d])>300]
byday={d:g for d,g in idx.groupby('trading_date')}
fbyday={d:g for d,g in fut.groupby('trading_date')}
vd=vix.vix; vmed=vd.median()
rows=[]
prevclose=None
for d in days:
    g=byday[d]; dd=pd.Timestamp(d).date()
    if prevclose is not None:
        t=g.index.strftime('%H:%M'); fg=fbyday[d]; op=pd.Series(fg.open.values,index=fg.index.strftime('%H:%M')); cl=g.close.copy(); cl.index=t
        vprev=vd[vd.index<dd]; vp=vprev.iloc[-1] if len(vprev) else np.nan
        r1=cl['09:44']/prevclose-1
        for T in ['14:30','14:45','15:00']:
            prev=(pd.Timestamp(f'2000-01-01 {T}')-pd.Timedelta(minutes=1)).strftime('%H:%M')
            rrod=cl[prev]/prevclose-1
            for h in HS:
                te=(pd.Timestamp(f'2000-01-01 {T}')+pd.Timedelta(minutes=h)).strftime('%H:%M')
                if te not in op.index or T not in op.index: continue
                fwd=op[te]-op[T]
                rows.append(dict(d=dd,T=T,h=h,rrod=rrod,r1=r1,fwd=fwd,vp=vp,dte=dte(dd)))
    prevclose=g.close.iloc[-1]
S=pd.DataFrame(rows);S['b']=S.dte.map(bucket)
S['hurd']=[H[b][HS.index(h)] for b,h in zip(S.b,S.h)]
def summ(df,sig,label):
    out=[]
    for (T,h),g in df.groupby(['T','h']):
        g=g[g[sig]!=0]
        if len(g)<30: continue
        x=np.sign(g[sig])*g.fwd
        m=x.mean(); t=m/(x.std(ddof=1)/np.sqrt(len(x)))
        hs=x[g.d<pd.Timestamp('2025-11-01').date()].mean(), x[g.d>=pd.Timestamp('2025-11-01').date()].mean()
        out.append(dict(sig=label,T=T,h=h,n=len(x),mean=round(m,2),t=round(t,2),hurdle=round(g.hurd.mean(),2),net=round(m-g.hurd.mean(),2),h1=round(hs[0],2),h2=round(hs[1],2),hit=round((x>0).mean(),3)))
    return out
res=[]
for fname,flt in [('all',lambda d:d),('vixhi',lambda d:d[d.vp>vmed]),('dte<=1',lambda d:d[d.dte<=1])]:
    D=flt(S)
    res+=summ(D,'rrod',f'S1 rrod/{fname}')
    res+=summ(D,'r1',f'S2a r1/{fname}')
    A=D[np.sign(D.rrod)==np.sign(D.r1)]
    res+=summ(A,'rrod',f'S2b agree/{fname}')
R=pd.DataFrame(res);R.to_csv('screen_s12_fut.csv',index=False)
pd.set_option('display.width',200);pd.set_option('display.max_rows',500)
print('vix median',vmed,'days',S.d.nunique())
print(R.sort_values('t',ascending=False).head(15).to_string())
print('cells',len(R),'| cells with net>0:',(R.net>0).sum(),'| max|t|',R.t.abs().max())
