import pandas as pd, numpy as np
exec(open('screen.py').read().split("rows=[]")[0])
def clt(x,days):
    m=x.mean(); s=pd.Series(x-m).groupby(np.asarray(days)).sum(); return m, m*len(x)/np.sqrt((s**2).sum())
j=idx[['close','trading_date']].join(fut[['close']],rsuffix='_f',how='inner'); j['b']=j.close_f-j.close
out=[]
for L in [5,15]:
  for tgt in ['idx','fut']:
    for h in HS:
        xs=[];dl=[];hu=[]
        for d,g in j.groupby('trading_date'):
            db=g.b-g.b.shift(L); z=db/db.rolling(60).std().shift(1); c=g['close' if tgt=='idx' else 'close_f']
            fwd=c.shift(-1-h)-c.shift(-1)   # enter 1 min after signal bar close
            tt=g.index.strftime('%H:%M'); ok=(z.abs()>2)&(tt>='09:35')&(tt<='14:30'); keep=[];last=None
            for t in g[ok].index:
                if last is None or (t-last).seconds>=900: keep.append(t);last=t
            x=(np.sign(db[keep])*fwd[keep]).dropna(); xs+=list(x.values); dl+=[d]*len(x)
            hu+=[H[bucket(dte(pd.Timestamp(d).date()))][HS.index(h)]]*len(x)
        x=np.array(xs); m,t=clt(x,dl)
        out.append(dict(L=L,target=tgt,h=h,n=len(x),mean=round(m,2),t=round(t,2),hurdle=round(np.mean(hu),2),net=round(m-np.mean(hu),2)))
print(pd.DataFrame(out).to_string())
