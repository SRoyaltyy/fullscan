# A+B1 Feature Checklist — 2026-12-07

- Gate: Market Cap > $80M · ADV > 500,000 shares → **2,634** names
- Export: `finviz_2026-12-07.csv` · prior export for Δ: `2026-12-04`
- score = sum of flags over **30** features

## Framing (per asof trading day)

- **A05/A06/A12/A13** use **exactly two connected sessions**: `pair_day_a` (prev) + `pair_day_b` (asof).
  No multi-day green/red sums.
- **RSI crosses**: cross **up** through 30 or 50 → GOOD; cross **down** through 50 or 70 → BAD.
- **A11 downside structure**: last ~63 sessions split into 3 equal sections; lowest **low** in each;
  GOOD if rising lows or span(highest low − lowest low)/lowest ≤ 12%.
- **B17/B18**: current export EPS/Rev surprise vs **prior export** snapshot (proxy for last 2 prints).
- Analyst last-2 rating actions (upgrade/downgrade) come from quote scrape → merge step (B19).

## Ranked (top 15)

| Rank | Ticker | score | good | bad | pair | Industry |
|-----:|--------|------:|-----:|----:|------|----------|
| 1 | GME | +17 | 17 | 0 | 2026-12-04→2026-12-07 | Specialty Retail |
| 2 | FLYW | +17 | 19 | 2 | 2026-12-04→2026-12-07 | Software - Infrastructure |
| 3 | MBGL | +15 | 16 | 1 | 2026-12-04→2026-12-07 | Software - Infrastructure |
| 4 | OPRT | +15 | 16 | 1 | 2026-12-04→2026-12-07 | Credit Services |
| 5 | WAY | +15 | 16 | 1 | 2026-12-04→2026-12-07 | Health Information Services |
| 6 | TFX | +15 | 16 | 1 | 2026-12-04→2026-12-07 | Medical Instruments & Supplies |
| 7 | TMO | +15 | 17 | 2 | 2026-12-04→2026-12-07 | Diagnostics & Research |
| 8 | FA | +14 | 16 | 2 | 2026-12-04→2026-12-07 | Specialty Business Services |
| 9 | EMBC | +14 | 14 | 0 | 2026-12-04→2026-12-07 | Medical Instruments & Supplies |
| 10 | EGHT | +14 | 16 | 2 | 2026-12-04→2026-12-07 | Software - Application |
| 11 | QGEN | +14 | 14 | 0 | 2026-12-04→2026-12-07 | Diagnostics & Research |
| 12 | PTRN | +14 | 16 | 2 | 2026-12-04→2026-12-07 | Internet Retail |
| 13 | PRTH | +14 | 15 | 1 | 2026-12-04→2026-12-07 | Software - Infrastructure |
| 14 | CNX | +14 | 15 | 1 | 2026-12-04→2026-12-07 | Oil & Gas E&P |
| 15 | PLX | +14 | 15 | 1 | 2026-12-04→2026-12-07 | Biotechnology |

## Full checklist — top 15

### GME  ·  score **+17**  ·  Specialty Retail
price=25.700000762939453  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=50.30 on 2026-12-07; prev RSI=45.51 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 45.51@2026-12-04 → 50.30@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 45.51@2026-12-04 → 50.30@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 45.51@2026-12-04 → 50.30@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=2.478 (G=0.5700 R=0.2300); 2026-12-04:RED:O=25.4300,C=25.2000,body=-0.2300,vol=5575800.0; 2026-12-07:GREEN:O=25.1300,C=25.7000,body=+0.5700,vol=6733100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=1.208 (Gvol=6733100 Rvol=5575800); 2026-12-04:RED:O=25.4300,C=25.2000,body=-0.2300,vol=5575800.0; 2026-12-07:GREEN:O=25.1300,C=25.7000,body=+0.5700,vol=6733100.0 | **GOOD** |
| `A07_rvol` | RVOL=1.019 on 2026-12-07: today_vol=6733100 / avg20=6606624 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.227 on 2026-12-07 (price=25.7000, mid=26.0205, upper=27.4295, lower=24.6115; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=25.7000 vs SMA50=25.5112 dist=+0.74% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-07: SMA20=26.0205 SMA50=25.5112 SMA80=23.4974 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-09→2026-12-07 (63 bars); S1[2026-09-09→2026-10-07] low=2026-09-09@18.9700; S2[2026-10-08→2026-11-05] low=2026-10-30@23.0703; S3[2026-11-06→2026-12-07] low=2026-11-06@23.8500 | lows=[18.969999313354492, 23.07029914855957, 23.850000381469727] span=25.72% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.7125026822115729 wick_frac=0.28749731778842713 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=0.23232282364727527 wick_frac=0.7676771763527247 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.4782727679830163 need>1.4; red_wick_gt_green=True 5d trail=2026-12-01:RED:body=-0.1300:wick=0.7200; 2026-12-02:GREEN:body=+0.1900:wick=0.1700; 2026-12-03:GREEN:body=+0.3100:wick=0.2600; 2026-12-04:RED:body=-0.2300:wick=0.7600; 2026-12-07:GREEN:body=+0.5700:wick=0.2300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=0.0 (current export asof; earnings_date=12/8/2026 4:30:00 PM) | **NEUTRAL** |
| `B02_revenue_surprise` | Revenue surprise=4.41 (current export; earnings_date=12/8/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 3550.8 | **NEUTRAL** |
| `B04_income` | 893.3 | **GOOD** |
| `B05_profit_margin` | 25.16 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 33.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=33.0 vs prior_export=33.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 1.0 | **GOOD** |
| `B10_insider_transactions` | 5.31 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=5.31 vs prior=5.31 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 5.72 | **GOOD** |
| `B13_short_float` | 9.74 | **NEUTRAL** |
| `B14_earnings_date` | 12/8/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=0.0 (this export) | prior_export=0.0 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **NEUTRAL** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=4.41 (this export) | prior_export=4.41 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### FLYW  ·  score **+17**  ·  Software - Infrastructure
price=23.93000030517578  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=65.60 on 2026-12-07; prev RSI=68.91 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 68.91@2026-12-04 → 65.60@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 68.91@2026-12-04 → 65.60@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 68.91@2026-12-04 → 65.60@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=2.094 (G=0.6700 R=0.3200); 2026-12-04:GREEN:O=23.5700,C=24.2400,body=+0.6700,vol=4296800.0; 2026-12-07:RED:O=24.2500,C=23.9300,body=-0.3200,vol=4672500.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=0.920 (Gvol=4296800 Rvol=4672500); 2026-12-04:GREEN:O=23.5700,C=24.2400,body=+0.6700,vol=4296800.0; 2026-12-07:RED:O=24.2500,C=23.9300,body=-0.3200,vol=4672500.0 | **BAD** |
| `A07_rvol` | RVOL=1.754 on 2026-12-07: today_vol=4672500 / avg20=2663250 (avg window 2026-11-06→2026-12-04, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.695 on 2026-12-07 (price=23.9300, mid=22.5722, upper=24.5262, lower=20.6183; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=23.9300 vs SMA50=20.2370 dist=+18.25% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-07: SMA20=22.5722 SMA50=20.2370 SMA80=19.5006 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-07 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-24@16.6700; S2[2026-10-05→2026-11-05] low=2026-10-05@17.5600; S3[2026-11-06→2026-12-07] low=2026-11-20@20.7200 | lows=[16.670000076293945, 17.559999465942383, 20.719999313354492] span=24.30% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.604147318019524 wick_frac=0.3958526819804759 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=0.39024367550870404 wick_frac=0.609756324491296 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.0937522351763107 need>1.4; red_wick_gt_green=True 5d trail=2026-12-01:GREEN:body=+0.3800:wick=0.2200; 2026-12-02:RED:body=-0.1200:wick=0.4700; 2026-12-03:GREEN:body=+0.1500:wick=0.2900; 2026-12-04:GREEN:body=+0.6700:wick=0.4390; 2026-12-07:RED:body=-0.3200:wick=0.5000 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=82.75 (current export asof; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=4.82 (current export; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 763.7 | **NEUTRAL** |
| `B04_income` | 78.95 | **GOOD** |
| `B05_profit_margin` | 10.34 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 23.97 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.1999999999999993 (now=23.97 vs prior_export=23.77 on finviz_2026-12-04) | **GOOD** |
| `B09_analyst_recom` | 1.94 | **GOOD** |
| `B10_insider_transactions` | -14.79 | **BAD** |
| `B11_insider_tx_delta` | delta=0.5700000000000003 (now=-14.79 vs prior=-15.36 on finviz_2026-12-04) | **GOOD** |
| `B12_institutional_transactions` | 1.13 | **GOOD** |
| `B13_short_float` | 10.23 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=82.75 (this export) | prior_export=82.75 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=4.82 (this export) | prior_export=4.82 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### MBGL  ·  score **+15**  ·  Software - Infrastructure
price=24.979999542236328  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=73.92 on 2026-12-07; prev RSI=70.39 on 2026-12-04 | **BAD** |
| `A02_rsi_cross_30` | above | RSI 70.39@2026-12-04 → 73.92@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 70.39@2026-12-04 → 73.92@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | above | RSI 70.39@2026-12-04 → 73.92@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.9200 R=0.0000); 2026-12-04:GREEN:O=23.9700,C=24.2800,body=+0.3100,vol=4306000.0; 2026-12-07:GREEN:O=24.3700,C=24.9800,body=+0.6100,vol=3959200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=99.000 (Gvol=8265200 Rvol=0); 2026-12-04:GREEN:O=23.9700,C=24.2800,body=+0.3100,vol=4306000.0; 2026-12-07:GREEN:O=24.3700,C=24.9800,body=+0.6100,vol=3959200.0 | **GOOD** |
| `A07_rvol` | RVOL=0.829 on 2026-12-07: today_vol=3959200 / avg20=4777789 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.680 on 2026-12-07 (price=24.9800, mid=22.9880, upper=25.9176, lower=20.0584; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=24.9800 vs SMA50=20.2500 dist=+23.36% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-07: SMA20=22.9880 SMA50=20.2500 SMA80=20.1223 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-09→2026-12-07 (63 bars); S1[2026-09-09→2026-10-07] low=2026-10-01@16.9500; S2[2026-10-08→2026-11-05] low=2026-10-08@17.2600; S3[2026-11-06→2026-12-07] low=2026-11-06@19.2500 | lows=[16.950000762939453, 17.260000228881836, 19.25] span=13.57% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.5246467207412864 wick_frac=0.4753532792587136 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-12-01:GREEN:body=+0.4000:wick=0.3000; 2026-12-02:GREEN:body=+0.6900:wick=0.3300; 2026-12-03:GREEN:body=+0.1100:wick=0.3300; 2026-12-04:GREEN:body=+0.3100:wick=0.8500; 2026-12-07:GREEN:body=+0.6100:wick=0.1700 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=5.88 (current export asof; earnings_date=11/12/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.61 (current export; earnings_date=11/12/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 1847.0 | **NEUTRAL** |
| `B04_income` | 176.0 | **GOOD** |
| `B05_profit_margin` | 9.53 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 25.55 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=25.55 vs prior_export=25.55 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 2.42 | **GOOD** |
| `B10_insider_transactions` | 3.01 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=3.01 vs prior=3.01 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 265.88 | **GOOD** |
| `B13_short_float` | 4.33 | **NEUTRAL** |
| `B14_earnings_date` | 11/12/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=5.88 (this export) | prior_export=5.88 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.61 (this export) | prior_export=0.61 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### OPRT  ·  score **+15**  ·  Credit Services
price=11.15999984741211  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=54.54 on 2026-12-07; prev RSI=57.59 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 57.59@2026-12-04 → 54.54@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 57.59@2026-12-04 → 54.54@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 57.59@2026-12-04 → 54.54@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=4.786 (G=0.6700 R=0.1400); 2026-12-04:GREEN:O=10.7200,C=11.3900,body=+0.6700,vol=494300.0; 2026-12-07:RED:O=11.3000,C=11.1600,body=-0.1400,vol=309000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=1.600 (Gvol=494300 Rvol=309000); 2026-12-04:GREEN:O=10.7200,C=11.3900,body=+0.6700,vol=494300.0; 2026-12-07:RED:O=11.3000,C=11.1600,body=-0.1400,vol=309000.0 | **GOOD** |
| `A07_rvol` | RVOL=0.635 on 2026-12-07: today_vol=309000 / avg20=486279 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.066 on 2026-12-07 (price=11.1600, mid=11.2155, upper=12.0514, lower=10.3796; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=11.1600 vs SMA50=10.0401 dist=+11.15% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-07: SMA20=11.2155 SMA50=10.0401 SMA80=9.1534 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-07 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-03@7.3900; S2[2026-10-05→2026-11-05] low=2026-10-07@8.1500; S3[2026-11-06→2026-12-07] low=2026-11-25@10.1400 | lows=[7.389999866485596, 8.149999618530273, 10.140000343322754] span=37.21% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.6767672583617429 wick_frac=0.32323274163825716 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=0.28571511983215325 wick_frac=0.7142848801678467 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=4.785703094665568 need>1.4; red_wick_gt_green=False 5d trail=2026-12-01:RED:body=-0.0400:wick=0.2780; 2026-12-02:RED:body=-0.1300:wick=0.1560; 2026-12-03:RED:body=-0.4000:wick=0.1000; 2026-12-04:GREEN:body=+0.6700:wick=0.3200; 2026-12-07:RED:body=-0.1400:wick=0.3500 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=10.87 (current export asof; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=3.55 (current export; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 956.07 | **NEUTRAL** |
| `B04_income` | 37.21 | **GOOD** |
| `B05_profit_margin` | 3.89 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 13.33 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=13.33 vs prior_export=13.33 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 2.33 | **GOOD** |
| `B10_insider_transactions` | -0.18 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.18 vs prior=-0.18 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 8.81 | **GOOD** |
| `B13_short_float` | 3.44 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=10.87 (this export) | prior_export=10.87 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=3.55 (this export) | prior_export=3.55 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### WAY  ·  score **+15**  ·  Health Information Services
price=27.889999389648438  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=51.95 on 2026-12-07; prev RSI=53.72 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 53.72@2026-12-04 → 51.95@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 53.72@2026-12-04 → 51.95@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 53.72@2026-12-04 → 51.95@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=3.500 (G=1.0500 R=0.3000); 2026-12-04:GREEN:O=27.0900,C=28.1400,body=+1.0500,vol=1806200.0; 2026-12-07:RED:O=28.1900,C=27.8900,body=-0.3000,vol=939800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=1.922 (Gvol=1806200 Rvol=939800); 2026-12-04:GREEN:O=27.0900,C=28.1400,body=+1.0500,vol=1806200.0; 2026-12-07:RED:O=28.1900,C=27.8900,body=-0.3000,vol=939800.0 | **GOOD** |
| `A07_rvol` | RVOL=0.677 on 2026-12-07: today_vol=939800 / avg20=1388383 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.105 on 2026-12-07 (price=27.8900, mid=27.7200, upper=29.3350, lower=26.1050; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=27.8900 vs SMA50=27.5193 dist=+1.35% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-07: SMA20=27.7200 SMA50=27.5193 SMA80=26.6108 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-09→2026-12-07 (63 bars); S1[2026-09-09→2026-10-07] low=2026-09-10@22.9550; S2[2026-10-08→2026-11-05] low=2026-11-03@24.1000; S3[2026-11-06→2026-12-07] low=2026-11-24@26.0100 | lows=[22.954999923706055, 24.100000381469727, 26.010000228881836] span=13.31% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.648148104541612 wick_frac=0.35185189545838796 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=0.3260881734028548 wick_frac=0.6739118265971452 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=3.4999841054886924 need>1.4; red_wick_gt_green=False 5d trail=2026-12-01:RED:body=-0.2600:wick=0.7000; 2026-12-02:GREEN:body=+0.0500:wick=0.7350; 2026-12-03:RED:body=-0.3000:wick=0.6000; 2026-12-04:GREEN:body=+1.0500:wick=0.5700; 2026-12-07:RED:body=-0.3000:wick=0.6200 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=8.06 (current export asof; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.68 (current export; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1262.71 | **NEUTRAL** |
| `B04_income` | 135.16 | **GOOD** |
| `B05_profit_margin` | 10.7 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 34.82 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=34.82 vs prior_export=34.82 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 1.24 | **GOOD** |
| `B10_insider_transactions` | -0.67 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.67 vs prior=-0.67 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.99 | **GOOD** |
| `B13_short_float` | 10.86 | **NEUTRAL** |
| `B14_earnings_date` | 11/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=8.06 (this export) | prior_export=8.06 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.68 (this export) | prior_export=0.68 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### TFX  ·  score **+15**  ·  Medical Instruments & Supplies
price=169.22000122070312  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=69.59 on 2026-12-07; prev RSI=69.31 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 69.31@2026-12-04 → 69.59@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 69.31@2026-12-04 → 69.59@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 69.31@2026-12-04 → 69.59@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=20.056 (G=3.6100 R=0.1800); 2026-12-04:GREEN:O=165.3300,C=168.9400,body=+3.6100,vol=838100.0; 2026-12-07:RED:O=169.4000,C=169.2200,body=-0.1800,vol=644300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=1.301 (Gvol=838100 Rvol=644300); 2026-12-04:GREEN:O=165.3300,C=168.9400,body=+3.6100,vol=838100.0; 2026-12-07:RED:O=169.4000,C=169.2200,body=-0.1800,vol=644300.0 | **GOOD** |
| `A07_rvol` | RVOL=0.776 on 2026-12-07: today_vol=644300 / avg20=830538 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.617 on 2026-12-07 (price=169.2200, mid=162.5055, upper=173.3897, lower=151.6213; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=169.2200 vs SMA50=144.5696 dist=+17.05% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-07: SMA20=162.5055 SMA50=144.5696 SMA80=140.2934 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-09→2026-12-07 (63 bars); S1[2026-09-09→2026-10-07] low=2026-09-25@118.3100; S2[2026-10-08→2026-11-05] low=2026-10-08@122.0600; S3[2026-11-06→2026-12-07] low=2026-11-06@146.7400 | lows=[118.30999755859375, 122.05999755859375, 146.74000549316406] span=24.03% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.6087682597026984 wick_frac=0.39123174029730157 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=0.05055977506129237 wick_frac=0.9494402249387076 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=20.05637504238725 need>1.4; red_wick_gt_green=True 5d trail=2026-12-01:RED:body=-1.3500:wick=2.6000; 2026-12-02:GREEN:body=+1.9000:wick=1.2300; 2026-12-03:RED:body=-0.7300:wick=2.5000; 2026-12-04:GREEN:body=+3.6100:wick=2.3200; 2026-12-07:RED:body=-0.1800:wick=3.3800 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=38.13 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.4 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 2255.36 | **NEUTRAL** |
| `B04_income` | 304.64 | **GOOD** |
| `B05_profit_margin` | 13.51 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 168.09 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=168.09 vs prior_export=168.09 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 2.27 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | -4.08 | **BAD** |
| `B13_short_float` | 10.73 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=38.13 (this export) | prior_export=38.13 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.4 (this export) | prior_export=0.4 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### TMO  ·  score **+15**  ·  Diagnostics & Research
price=709.3400268554688  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=56.73 on 2026-12-07; prev RSI=55.67 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 55.67@2026-12-04 → 56.73@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 55.67@2026-12-04 → 56.73@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 55.67@2026-12-04 → 56.73@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=18.7400 R=0.0000); 2026-12-04:GREEN:O=694.5000,C=705.9200,body=+11.4200,vol=1804600.0; 2026-12-07:GREEN:O=702.0200,C=709.3400,body=+7.3200,vol=1729500.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=99.000 (Gvol=3534100 Rvol=0); 2026-12-04:GREEN:O=694.5000,C=705.9200,body=+11.4200,vol=1804600.0; 2026-12-07:GREEN:O=702.0200,C=709.3400,body=+7.3200,vol=1729500.0 | **GOOD** |
| `A07_rvol` | RVOL=0.925 on 2026-12-07: today_vol=1729500 / avg20=1870022 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.492 on 2026-12-07 (price=709.3400, mid=695.7870, upper=723.3527, lower=668.2213; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=709.3400 vs SMA50=686.0980 dist=+3.39% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-07: SMA20=695.7870 SMA50=686.0980 SMA80=663.8853 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-09→2026-12-07 (63 bars); S1[2026-09-09→2026-10-07] low=2026-09-10@594.8200; S2[2026-10-08→2026-11-05] low=2026-10-08@635.3200; S3[2026-11-06→2026-12-07] low=2026-11-06@661.6000 | lows=[594.8200073242188, 635.3200073242188, 661.5999755859375] span=11.23% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.5968694257919369 wick_frac=0.40313057420806303 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-12-01:RED:body=-13.6000:wick=6.8700; 2026-12-02:GREEN:body=+26.5000:wick=4.1000; 2026-12-03:RED:body=-2.1600:wick=7.9100; 2026-12-04:GREEN:body=+11.4200:wick=4.8600; 2026-12-07:GREEN:body=+7.3200:wick=7.5500 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=4.32 (current export asof; earnings_date=10/21/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.54 (current export; earnings_date=10/21/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 47351.0 | **NEUTRAL** |
| `B04_income` | 7072.0 | **GOOD** |
| `B05_profit_margin` | 14.94 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 766.92 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.7999999999999545 (now=766.92 vs prior_export=766.12 on finviz_2026-12-04) | **GOOD** |
| `B09_analyst_recom` | 1.61 | **GOOD** |
| `B10_insider_transactions` | -11.09 | **BAD** |
| `B11_insider_tx_delta` | delta=-0.8499999999999996 (now=-11.09 vs prior=-10.24 on finviz_2026-12-04) | **BAD** |
| `B12_institutional_transactions` | 1.53 | **GOOD** |
| `B13_short_float` | 1.28 | **NEUTRAL** |
| `B14_earnings_date` | 10/21/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=4.32 (this export) | prior_export=4.32 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.54 (this export) | prior_export=1.54 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### FA  ·  score **+14**  ·  Specialty Business Services
price=22.850000381469727  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=62.50 on 2026-12-07; prev RSI=64.42 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 64.42@2026-12-04 → 62.50@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 64.42@2026-12-04 → 62.50@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 64.42@2026-12-04 → 62.50@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=1.087 (G=0.5000 R=0.4600); 2026-12-04:GREEN:O=22.5000,C=23.0000,body=+0.5000,vol=1713400.0; 2026-12-07:RED:O=23.3100,C=22.8500,body=-0.4600,vol=1170200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=1.464 (Gvol=1713400 Rvol=1170200); 2026-12-04:GREEN:O=22.5000,C=23.0000,body=+0.5000,vol=1713400.0; 2026-12-07:RED:O=23.3100,C=22.8500,body=-0.4600,vol=1170200.0 | **GOOD** |
| `A07_rvol` | RVOL=0.435 on 2026-12-07: today_vol=1170200 / avg20=2689297 (avg window 2026-11-06→2026-12-04, excludes asof) | **BAD** |
| `A08_bollinger_position` | pos=0.771 on 2026-12-07 (price=22.8500, mid=21.7835, upper=23.1674, lower=20.3996; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=22.8500 vs SMA50=20.7298 dist=+10.23% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=21.78_50=20.73_80=20.81 on 2026-12-07: SMA20=21.7835 SMA50=20.7298 SMA80=20.8129 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-07 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-30@17.3350; S2[2026-10-05→2026-11-05] low=2026-10-05@17.8100; S3[2026-11-06→2026-12-07] low=2026-11-19@20.8100 | lows=[17.334999084472656, 17.809999465942383, 20.809999465942383] span=20.05% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.609756324491296 wick_frac=0.39024367550870404 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=0.4883220383940196 wick_frac=0.5116779616059804 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.0869586850878212 need>1.4; red_wick_gt_green=False 5d trail=2026-12-01:GREEN:body=+0.0400:wick=0.4900; 2026-12-02:GREEN:body=+0.3350:wick=0.4040; 2026-12-03:RED:body=-0.1600:wick=0.3950; 2026-12-04:GREEN:body=+0.5000:wick=0.3200; 2026-12-07:RED:body=-0.4600:wick=0.4820 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=13.37 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=6.44 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 1719.76 | **NEUTRAL** |
| `B04_income` | 43.04 | **GOOD** |
| `B05_profit_margin` | 2.5 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 27.75 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=27.75 vs prior_export=27.75 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 2.0 | **GOOD** |
| `B10_insider_transactions` | -22.65 | **BAD** |
| `B11_insider_tx_delta` | delta=0.020000000000003126 (now=-22.65 vs prior=-22.67 on finviz_2026-12-04) | **GOOD** |
| `B12_institutional_transactions` | 0.07 | **GOOD** |
| `B13_short_float` | 10.28 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=13.37 (this export) | prior_export=13.37 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=6.44 (this export) | prior_export=6.44 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### EMBC  ·  score **+14**  ·  Medical Instruments & Supplies
price=7.78000020980835  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=60.26 on 2026-12-07; prev RSI=59.52 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 59.52@2026-12-04 → 60.26@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 59.52@2026-12-04 → 60.26@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 59.52@2026-12-04 → 60.26@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.5350 R=0.0000); 2026-12-04:GREEN:O=7.2200,C=7.7050,body=+0.4850,vol=937700.0; 2026-12-07:GREEN:O=7.7300,C=7.7800,body=+0.0500,vol=1216300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=99.000 (Gvol=2154000 Rvol=0); 2026-12-04:GREEN:O=7.2200,C=7.7050,body=+0.4850,vol=937700.0; 2026-12-07:GREEN:O=7.7300,C=7.7800,body=+0.0500,vol=1216300.0 | **GOOD** |
| `A07_rvol` | RVOL=0.957 on 2026-12-07: today_vol=1216300 / avg20=1271137 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.457 on 2026-12-07 (price=7.7800, mid=6.9820, upper=8.7274, lower=5.2366; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=7.7800 vs SMA50=6.4755 dist=+20.15% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-07: SMA20=6.9820 SMA50=6.4755 SMA80=5.9983 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-07 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-10@4.8700; S2[2026-10-05→2026-11-05] low=2026-10-05@5.5790; S3[2026-11-06→2026-12-07] low=2026-11-23@5.5550 | lows=[4.869999885559082, 5.578999996185303, 5.554999828338623] span=14.56% rising_lows=False flatish(≤12%)=False | **NEUTRAL** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.5288599734308824 wick_frac=0.4711400265691175 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-12-01:GREEN:body=+0.1850:wick=0.2950; 2026-12-02:RED:body=-0.0800:wick=0.2700; 2026-12-03:RED:body=-0.6900:wick=0.2300; 2026-12-04:GREEN:body=+0.4850:wick=0.0150; 2026-12-07:GREEN:body=+0.0500:wick=0.5200 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=148.53 (current export asof; earnings_date=11/24/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=11.72 (current export; earnings_date=11/24/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 1053.4 | **NEUTRAL** |
| `B04_income` | 127.1 | **GOOD** |
| `B05_profit_margin` | 12.07 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 5.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=5.0 vs prior_export=5.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 3.0 | **NEUTRAL** |
| `B10_insider_transactions` | 2.38 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=2.38 vs prior=2.38 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 4.01 | **GOOD** |
| `B13_short_float` | 10.16 | **NEUTRAL** |
| `B14_earnings_date` | 11/24/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=148.53 (this export) | prior_export=148.53 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=11.72 (this export) | prior_export=11.72 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### EGHT  ·  score **+14**  ·  Software - Application
price=2.0999999046325684  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=50.51 on 2026-12-07; prev RSI=43.28 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 43.28@2026-12-04 → 50.51@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 43.28@2026-12-04 → 50.51@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 43.28@2026-12-04 → 50.51@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=3.000 (G=0.0900 R=0.0300); 2026-12-04:RED:O=2.0400,C=2.0100,body=-0.0300,vol=1113800.0; 2026-12-07:GREEN:O=2.0100,C=2.1000,body=+0.0900,vol=1354100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=1.216 (Gvol=1354100 Rvol=1113800); 2026-12-04:RED:O=2.0400,C=2.0100,body=-0.0300,vol=1113800.0; 2026-12-07:GREEN:O=2.0100,C=2.1000,body=+0.0900,vol=1354100.0 | **GOOD** |
| `A07_rvol` | RVOL=1.421 on 2026-12-07: today_vol=1354100 / avg20=953177 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.047 on 2026-12-07 (price=2.1000, mid=2.1115, upper=2.3554, lower=1.8676; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=False on 2026-12-07: price=2.1000 vs SMA50=2.1477 dist=-2.22% | **BAD** |
| `A10_sma20_50_80_stack` | mixed_20=2.11_50=2.15_80=2.07 on 2026-12-07: SMA20=2.1115 SMA50=2.1477 SMA80=2.0667 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-07 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-10@1.7500; S2[2026-10-05→2026-11-05] low=2026-10-16@1.9300; S3[2026-11-06→2026-12-07] low=2026-11-20@1.8900 | lows=[1.75, 1.9299999475479126, 1.8899999856948853] span=10.29% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.6 wick_frac=0.4 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=0.17647058823529413 wick_frac=0.8235294117647058 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=3.0 need>1.4; red_wick_gt_green=True 5d trail=2026-12-01:RED:body=-0.0800:wick=0.0100; 2026-12-02:GREEN:body=+0.0200:wick=0.0200; 2026-12-03:GREEN:body=+0.0400:wick=0.0500; 2026-12-04:RED:body=-0.0300:wick=0.1400; 2026-12-07:GREEN:body=+0.0900:wick=0.0600 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=50.0 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.36 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 752.47 | **NEUTRAL** |
| `B04_income` | 7.38 | **GOOD** |
| `B05_profit_margin` | 0.98 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 2.58 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=2.58 vs prior_export=2.58 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 2.33 | **GOOD** |
| `B10_insider_transactions` | -2.28 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-2.28 vs prior=-2.28 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.49 | **GOOD** |
| `B13_short_float` | 1.83 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=50.0 (this export) | prior_export=50.0 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.36 (this export) | prior_export=2.36 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### QGEN  ·  score **+14**  ·  Diagnostics & Research
price=49.33000183105469  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.80 on 2026-12-07; prev RSI=50.51 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 50.51@2026-12-04 → 52.80@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 50.51@2026-12-04 → 52.80@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 50.51@2026-12-04 → 52.80@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.2500 R=0.0000); 2026-12-04:GREEN:O=49.0400,C=49.2000,body=+0.1600,vol=3349900.0; 2026-12-07:GREEN:O=49.2400,C=49.3300,body=+0.0900,vol=2716700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=99.000 (Gvol=6066600 Rvol=0); 2026-12-04:GREEN:O=49.0400,C=49.2000,body=+0.1600,vol=3349900.0; 2026-12-07:GREEN:O=49.2400,C=49.3300,body=+0.0900,vol=2716700.0 | **GOOD** |
| `A07_rvol` | RVOL=0.995 on 2026-12-07: today_vol=2716700 / avg20=2729816 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.275 on 2026-12-07 (price=49.3300, mid=49.5915, upper=50.5411, lower=48.6419; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=49.3300 vs SMA50=48.3356 dist=+2.06% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-07: SMA20=49.5915 SMA50=48.3356 SMA80=46.4671 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-09→2026-12-07 (63 bars); S1[2026-09-09→2026-10-07] low=2026-09-14@41.7400; S2[2026-10-08→2026-11-05] low=2026-10-08@43.6500; S3[2026-11-06→2026-12-07] low=2026-12-03@48.7900 | lows=[41.7400016784668, 43.650001525878906, 48.790000915527344] span=16.89% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.6309536784741144 wick_frac=0.36904632152588557 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-12-01:RED:body=-0.2900:wick=0.0600; 2026-12-02:RED:body=-0.1300:wick=0.1000; 2026-12-03:GREEN:body=+0.2200:wick=0.2100; 2026-12-04:GREEN:body=+0.1600:wick=0.0500; 2026-12-07:GREEN:body=+0.0900:wick=0.0900 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=3.75 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.74 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2115.65 | **NEUTRAL** |
| `B04_income` | 384.93 | **GOOD** |
| `B05_profit_margin` | 18.19 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 50.94 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=50.94 vs prior_export=50.94 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 3.0 | **NEUTRAL** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.05 | **GOOD** |
| `B13_short_float` | 2.71 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=3.75 (this export) | prior_export=3.75 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.74 (this export) | prior_export=1.74 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### PTRN  ·  score **+14**  ·  Internet Retail
price=22.149999618530273  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=60.21 on 2026-12-07; prev RSI=63.80 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 63.80@2026-12-04 → 60.21@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 63.80@2026-12-04 → 60.21@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 63.80@2026-12-04 → 60.21@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=2.186 (G=0.7650 R=0.3500); 2026-12-04:GREEN:O=21.9650,C=22.7300,body=+0.7650,vol=4802000.0; 2026-12-07:RED:O=22.5000,C=22.1500,body=-0.3500,vol=1088600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=4.411 (Gvol=4802000 Rvol=1088600); 2026-12-04:GREEN:O=21.9650,C=22.7300,body=+0.7650,vol=4802000.0; 2026-12-07:RED:O=22.5000,C=22.1500,body=-0.3500,vol=1088600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.849 on 2026-12-07: today_vol=1088600 / avg20=1282732 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.548 on 2026-12-07 (price=22.1500, mid=20.5785, upper=23.4464, lower=17.7106; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=22.1500 vs SMA50=18.6172 dist=+18.98% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=20.58_50=18.62_80=19.37 on 2026-12-07: SMA20=20.5785 SMA50=18.6172 SMA80=19.3724 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-07 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-28@16.2300; S2[2026-10-05→2026-11-05] low=2026-10-26@15.4400; S3[2026-11-06→2026-12-07] low=2026-11-06@17.0000 | lows=[16.229999542236328, 15.4399995803833, 17.0] span=10.10% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.3415173287602413 wick_frac=0.6584826712397587 | **BAD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=0.3381646696324253 wick_frac=0.6618353303675747 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.185710159617659 need>1.4; red_wick_gt_green=True 5d trail=2026-12-01:GREEN:body=+1.0400:wick=0.5100; 2026-12-02:GREEN:body=+2.6300:wick=0.8600; 2026-12-03:RED:body=-0.0600:wick=1.9300; 2026-12-04:GREEN:body=+0.7650:wick=1.4750; 2026-12-07:RED:body=-0.3500:wick=0.6850 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=20.0 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=3.73 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 3259.45 | **NEUTRAL** |
| `B04_income` | 117.51 | **GOOD** |
| `B05_profit_margin` | 3.61 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 27.88 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=27.88 vs prior_export=27.88 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 1.11 | **GOOD** |
| `B10_insider_transactions` | -6.34 | **BAD** |
| `B11_insider_tx_delta` | delta=0.009999999999999787 (now=-6.34 vs prior=-6.35 on finviz_2026-12-04) | **GOOD** |
| `B12_institutional_transactions` | 5.95 | **GOOD** |
| `B13_short_float` | 15.79 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=20.0 (this export) | prior_export=20.0 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=3.73 (this export) | prior_export=3.73 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### PRTH  ·  score **+14**  ·  Software - Infrastructure
price=7.929999828338623  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=66.79 on 2026-12-07; prev RSI=65.35 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 65.35@2026-12-04 → 66.79@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 65.35@2026-12-04 → 66.79@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 65.35@2026-12-04 → 66.79@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=0.0100 R=0.0000); 2026-12-04:DOJI:O=7.9200,C=7.9200,body=+0.0000,vol=316500.0; 2026-12-07:GREEN:O=7.9200,C=7.9300,body=+0.0100,vol=424600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=3.683 (Gvol=582850 Rvol=158250); 2026-12-04:DOJI:O=7.9200,C=7.9200,body=+0.0000,vol=316500.0; 2026-12-07:GREEN:O=7.9200,C=7.9300,body=+0.0100,vol=424600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.954 on 2026-12-07: today_vol=424600 / avg20=444859 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.618 on 2026-12-07 (price=7.9300, mid=7.9115, upper=7.9414, lower=7.8816; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=7.9300 vs SMA50=7.8568 dist=+0.93% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-07: SMA20=7.9115 SMA50=7.8568 SMA80=7.0574 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-07 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-04@5.2850; S2[2026-10-05→2026-11-05] low=2026-10-07@7.7700; S3[2026-11-06→2026-12-07] low=2026-11-06@7.8450 | lows=[5.284999847412109, 7.769999980926514, 7.84499979019165] span=48.44% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=1.0 wick_frac=0.0 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-12-01:RED:body=-0.0100:wick=0.0100; 2026-12-02:GREEN:body=+0.0200:wick=0.0000; 2026-12-03:GREEN:body=+0.0100:wick=0.0000; 2026-12-04:DOJI:body=+0.0000:wick=0.0150; 2026-12-07:GREEN:body=+0.0100:wick=0.0000 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=20.0 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=3.52 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 1027.57 | **NEUTRAL** |
| `B04_income` | 40.79 | **GOOD** |
| `B05_profit_margin` | 3.97 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 8.03 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=8.03 vs prior_export=8.03 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 3.0 | **NEUTRAL** |
| `B10_insider_transactions` | -0.01 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.01 vs prior=-0.01 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.2 | **GOOD** |
| `B13_short_float` | 9.47 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=20.0 (this export) | prior_export=20.0 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=3.52 (this export) | prior_export=3.52 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### CNX  ·  score **+14**  ·  Oil & Gas E&P
price=36.029998779296875  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=50.96 on 2026-12-07; prev RSI=48.22 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 48.22@2026-12-04 → 50.96@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 48.22@2026-12-04 → 50.96@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 48.22@2026-12-04 → 50.96@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=1.455 (G=0.6400 R=0.4400); 2026-12-04:RED:O=36.0100,C=35.5700,body=-0.4400,vol=1407700.0; 2026-12-07:GREEN:O=35.3900,C=36.0300,body=+0.6400,vol=1693900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=1.203 (Gvol=1693900 Rvol=1407700); 2026-12-04:RED:O=36.0100,C=35.5700,body=-0.4400,vol=1407700.0; 2026-12-07:GREEN:O=35.3900,C=36.0300,body=+0.6400,vol=1693900.0 | **GOOD** |
| `A07_rvol` | RVOL=0.991 on 2026-12-07: today_vol=1693900 / avg20=1709960 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.043 on 2026-12-07 (price=36.0300, mid=35.9540, upper=37.7387, lower=34.1693; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=36.0300 vs SMA50=35.2030 dist=+2.35% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=35.95_50=35.20_80=35.41 on 2026-12-07: SMA20=35.9540 SMA50=35.2030 SMA80=35.4124 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-07 (63 bars); S1[2026-09-03→2026-10-02] low=2026-10-01@30.7800; S2[2026-10-05→2026-11-05] low=2026-10-05@31.1100; S3[2026-11-06→2026-12-07] low=2026-11-23@33.5500 | lows=[30.780000686645508, 31.110000610351562, 33.54999923706055] span=9.00% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.6464629339210782 wick_frac=0.3535370660789217 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=0.4150925062888442 wick_frac=0.5849074937111558 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.4545486071976625 need>1.4; red_wick_gt_green=True 5d trail=2026-12-01:DOJI:body=+0.0000:wick=0.8800; 2026-12-02:RED:body=-0.4700:wick=0.1700; 2026-12-03:RED:body=-0.2500:wick=0.7600; 2026-12-04:RED:body=-0.4400:wick=0.6200; 2026-12-07:GREEN:body=+0.6400:wick=0.3500 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=3.59 (current export asof; earnings_date=10/29/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=22.03 (current export; earnings_date=10/29/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 2183.14 | **NEUTRAL** |
| `B04_income` | 912.58 | **GOOD** |
| `B05_profit_margin` | 41.8 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 39.54 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=39.54 vs prior_export=39.54 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 3.06 | **NEUTRAL** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | -3.08 | **BAD** |
| `B13_short_float` | 12.84 | **NEUTRAL** |
| `B14_earnings_date` | 10/29/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=3.59 (this export) | prior_export=3.59 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=22.03 (this export) | prior_export=22.03 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

### PLX  ·  score **+14**  ·  Biotechnology
price=3.3499999046325684  pair=`2026-12-04→2026-12-07`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=64.81 on 2026-12-07; prev RSI=64.81 on 2026-12-04 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 64.81@2026-12-04 → 64.81@2026-12-07 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 64.81@2026-12-04 → 64.81@2026-12-07 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 64.81@2026-12-04 → 64.81@2026-12-07 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_body_sum/RED_body_sum=4.000 (G=0.1200 R=0.0300); 2026-12-04:GREEN:O=3.2300,C=3.3500,body=+0.1200,vol=920400.0; 2026-12-07:RED:O=3.3800,C=3.3500,body=-0.0300,vol=1388900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-04 + 2026-12-07; ratio=GREEN_vol/RED_vol=0.663 (Gvol=920400 Rvol=1388900); 2026-12-04:GREEN:O=3.2300,C=3.3500,body=+0.1200,vol=920400.0; 2026-12-07:RED:O=3.3800,C=3.3500,body=-0.0300,vol=1388900.0 | **BAD** |
| `A07_rvol` | RVOL=1.030 on 2026-12-07: today_vol=1388900 / avg20=1347985 (avg window 2026-11-06→2026-12-04, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.700 on 2026-12-07 (price=3.3500, mid=3.0785, upper=3.4662, lower=2.6908; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-07: price=3.3500 vs SMA50=2.8200 dist=+18.79% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-07: SMA20=3.0785 SMA50=2.8200 SMA80=2.7204 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-03→2026-12-07 (63 bars); S1[2026-09-03→2026-10-02] low=2026-09-03@2.5700; S2[2026-10-05→2026-11-05] low=2026-10-26@2.4600; S3[2026-11-06→2026-12-07] low=2026-11-10@2.4500 | lows=[2.569999933242798, 2.4600000381469727, 2.450000047683716] span=4.90% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: GREEN body_frac=0.7058823529411765 wick_frac=0.29411764705882354 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-04+2026-12-07: RED body_frac=0.20000127156494676 wick_frac=0.7999987284350533 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=3.999968211078439 need>1.4; red_wick_gt_green=False 5d trail=2026-12-01:RED:body=-0.0500:wick=0.0300; 2026-12-02:GREEN:body=+0.0700:wick=0.0800; 2026-12-03:GREEN:body=+0.0900:wick=0.0800; 2026-12-04:GREEN:body=+0.1200:wick=0.0500; 2026-12-07:RED:body=-0.0300:wick=0.1200 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=350.0 (current export asof; earnings_date=11/10/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=76.53 (current export; earnings_date=11/10/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 84.69 | **NEUTRAL** |
| `B04_income` | 20.55 | **GOOD** |
| `B05_profit_margin` | 24.27 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 9.08 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=9.08 vs prior_export=9.08 on finviz_2026-12-04) | **NEUTRAL** |
| `B09_analyst_recom` | 2.0 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-04) | **NEUTRAL** |
| `B12_institutional_transactions` | 8.28 | **GOOD** |
| `B13_short_float` | 4.39 | **NEUTRAL** |
| `B14_earnings_date` | 11/10/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=350.0 (this export) | prior_export=350.0 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=76.53 (this export) | prior_export=76.53 (finviz_2026-12-04) | GOOD if latest beat (and better if both beat) | **GOOD** |

CSV: `data/ab_checklist/2026-12-07_ab_checklist.csv`
Columns: `val_*`, `flag_*`, `status_*`, `pair_day_a`, `pair_day_b`.