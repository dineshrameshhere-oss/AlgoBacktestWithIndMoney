from load import *
import numpy as np
idx=pd.read_pickle('idx.pkl')
names=sorted(os.path.basename(p)[11:] for p in glob.glob(ROOT+'instrument=NIFTY*CE')+glob.glob(ROOT+'instrument=NIFTY*PE'))
rows=[]
for n in names:
    exp,k,cp=parse(n)
    o=load(n)
    if not len(o): continue
    j=o[['close']].join(idx[['close']],rsuffix='_i',how='inner')
    j=j[j.index.time>=pd.Timestamp('09:30').time()]
    j['d']=j.index.date; j['dte']=(pd.Timestamp(exp)-pd.to_datetime(j.d)).dt.days
    j['m']=(j.close_i-k)*(1 if cp=='CE' else -1)  # intrinsic moneyness
    j=j[(j.m.abs()<=60)]
    if len(j)<30: continue
    # 5-min changes within day
    for d,g in j.groupby('d'):
        g5=g.iloc[::5]
        if len(g5)<8: continue
        dd=g5.close.diff().dropna(); di=(g5.close_i.diff()*(1 if cp=='CE' else -1)).dropna()
        rows.append(dict(n=n,cp=cp,dte=g.dte.iloc[0],prem=g.close.mean(),dd=dd.values,di=di.values,span=(g.index[-1]-g.index[0]).seconds/60))
r=pd.DataFrame(rows);print(len(r))
res=[]
for b,g in r.groupby(pd.cut(r.dte,[-1,0,1,3,10],labels=['0','1','2-3','4+'])):
    x=np.concatenate(g.di.values);y=np.concatenate(g.dd.values)
    dl=(x*y).sum()/(x*x).sum()
    th=(y-dl*x).mean()/5   # per minute residual drift
    res.append((b,len(g),len(x),round(g.prem.median(),1),round(dl,3),round(th,4)))
print(pd.DataFrame(res,columns=['dte','n_days','n_obs','med_prem','delta','theta_per_min']))
