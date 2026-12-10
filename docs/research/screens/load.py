import pyarrow.dataset as ds, pandas as pd, glob, re, os, sys
ROOT='D:/AlgoBacktestWithIndMoney/AlgoBacktestWithIndMoney/rust/cache/indstocks/provider=INDstocks/'
HOLD='2026-05-01'
def load(inst,interval='1minute',allow_hold=False):
    fs=glob.glob(f'{ROOT}instrument={inst}/interval={interval}/trading_date=*/*.parquet')
    out=[]
    for f in fs:
        d=re.search(r'trading_date=([\d-]+)',f).group(1)
        if not allow_hold and d>=HOLD: continue
        out.append(pd.read_parquet(f).assign(trading_date=d))
    if not out: return pd.DataFrame()
    df=pd.concat(out); df=df[df.record_kind=='candle']
    df=df.drop_duplicates('timestamp_utc_ms').sort_values('timestamp_utc_ms')
    df['ts']=pd.to_datetime(df.timestamp_utc_ms,unit='ms',utc=True).dt.tz_convert('Asia/Kolkata')
    return df.set_index('ts')[['open','high','low','close','volume','trading_date']]

MON={m:i+1 for i,m in enumerate('JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC'.split())}
def parse(name):
    m=re.match(r'NIFTY(\d\d)([A-Z]{3})(\d\d)(?:(\d{5})(CE|PE)|FUT)$',name)
    y,mo,d,k,cp=m.groups(); return pd.Timestamp(2000+int(y),MON[mo],int(d)).date(),(int(k) if k else None),cp
def futures_cont():
    names=sorted(os.path.basename(p)[11:] for p in glob.glob(ROOT+'instrument=NIFTY*FUT'))
    parts={}
    for n in names:
        df=load(n)
        if len(df): df['exp']=parse(n)[0]; df['c']=n; parts[n]=df
    al=pd.concat(parts.values()); al['d']=pd.to_datetime(al.trading_date).dt.date
    al=al[al.d<=al.exp]
    al=al.reset_index().sort_values(['ts','exp']).drop_duplicates('ts').set_index('ts')  # earliest expiry
    return al
