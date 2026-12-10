import pandas as pd, numpy as np
d='D:/AlgoBacktestWithIndMoney/AlgoBacktestWithIndMoney/rust/runs/bbv1-exit-80-140-1796878379-0/'
e=pd.read_parquet(d+'equity_curve.parquet');print(e.dtypes);print(e.head(3));print(len(e))
t=pd.read_parquet(d+'trades.parquet')
t['et']=t.entry_time.dt.tz_convert('Asia/Kolkata')
cut=pd.Timestamp('2026-05-01',tz='Asia/Kolkata')
for nm,g in [('IS',t[t.et<cut]),('HO',t[t.et>=cut]),('ALL',t)]:
    w=g.pnl_net[g.pnl_net>0].sum();l=-g.pnl_net[g.pnl_net<0].sum()
    print(nm,len(g),round(g.pnl_net.sum(),1),'PF',round(w/l,3),'WR',round((g.pnl_net>0).mean(),3))
print(t.qty.value_counts().head())
e['ts']=e.timestamp.dt.tz_convert('Asia/Kolkata')
def mdd(x):
    pk=x.cummax(); return (pk-x).max()
for nm,g in [('IS',e[e.ts<cut]),('HO',e[e.ts>=cut]),('ALL',e)]:
    x=g.equity.values-g.equity.values[0]; x=pd.Series(x)
    print(nm,'delta eq',round(x.iloc[-1],1),'MTM maxDD Rs',round(mdd(x),1))
