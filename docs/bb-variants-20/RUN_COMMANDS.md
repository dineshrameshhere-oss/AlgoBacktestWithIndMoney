# Commands for the one variant that could not run offline

`bbv06_keltner` enters at times the baseline never did, so it needs option candles missing from the cache. Run it online with a fresh token (expires 07:00 IST). Do not paste the token anywhere else.

```powershell
cd D:\AlgoBacktestWithIndMoney\AlgoBacktestWithIndMoney\rust
$env:INDSTOCKS_TOKEN = "<fresh token>"
Remove-Item Env:BHAV_OFFLINE -ErrorAction SilentlyContinue
.\target\release\bhav.exe run bbv06_keltner
```

Everything else (baseline + 19 variants) was run with:

```powershell
$env:BHAV_OFFLINE = "1"
.\target\release\bhav.exe run bb_h15_sl65_tp180
.\target\release\bhav.exe run bbv01_g_dayloss1 bbv02_g_skipday bbv03_g_slot bbv04_g_escalate bbv05_g_sidelock
.\target\release\bhav.exe run bbv07_donchian bbv08_bbw_expand bbv09_atr_stretch bbv10_hma_gate
.\target\release\bhav.exe run bbv11_kama_gate bbv12_chop_gate bbv13_zlema_st bbv14_stochrsi bbv15_willr
.\target\release\bhav.exe run bbv16_rsi_band bbv17_mfi bbv18_cmf bbv19_vwap bbv20_composite
```
