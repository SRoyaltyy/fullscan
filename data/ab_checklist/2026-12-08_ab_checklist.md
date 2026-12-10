# A+B1 Feature Checklist — 2026-12-08

- Gate: Market Cap > $80M · ADV > 500,000 shares → **2,578** names
- Export: `finviz_2026-12-08.csv` · prior export for Δ: `2026-12-07`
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
| 1 | V | +17 | 17 | 0 | 2026-12-07→2026-12-08 | Credit Services |
| 2 | MH | +16 | 17 | 1 | 2026-12-07→2026-12-08 | Education & Training Services |
| 3 | EVER | +16 | 18 | 2 | 2026-12-07→2026-12-08 | Internet Content & Information |
| 4 | ABBV | +15 | 16 | 1 | 2026-12-07→2026-12-08 | Drug Manufacturers - General |
| 5 | WTRG | +15 | 16 | 1 | 2026-12-07→2026-12-08 | Utilities - Regulated Water |
| 6 | MBGL | +15 | 16 | 1 | 2026-12-07→2026-12-08 | Software - Infrastructure |
| 7 | TMO | +15 | 17 | 2 | 2026-12-07→2026-12-08 | Diagnostics & Research |
| 8 | OLLI | +15 | 17 | 2 | 2026-12-07→2026-12-08 | Discount Stores |
| 9 | MAX | +15 | 17 | 2 | 2026-12-07→2026-12-08 | Internet Content & Information |
| 10 | SONO | +15 | 17 | 2 | 2026-12-07→2026-12-08 | Consumer Electronics |
| 11 | TS | +15 | 16 | 1 | 2026-12-07→2026-12-08 | Oil & Gas Equipment & Services |
| 12 | HTHT | +15 | 16 | 1 | 2026-12-07→2026-12-08 | Lodging |
| 13 | HONA | +15 | 16 | 1 | 2026-12-07→2026-12-08 | Aerospace & Defense |
| 14 | LFTO | +15 | 16 | 1 | 2026-12-07→2026-12-08 | Advertising Agencies |
| 15 | CELH | +14 | 16 | 2 | 2026-12-07→2026-12-08 | Beverages - Non-Alcoholic |

## Full checklist — top 15

### V  ·  score **+17**  ·  Credit Services
price=437.4700012207031  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=64.41 on 2026-12-08; prev RSI=62.08 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 62.08@2026-12-07 → 64.41@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 62.08@2026-12-07 → 64.41@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 62.08@2026-12-07 → 64.41@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=2.826 (G=4.0700 R=1.4400); 2026-12-07:RED:O=435.0000,C=433.5600,body=-1.4400,vol=4024400.0; 2026-12-08:GREEN:O=433.4000,C=437.4700,body=+4.0700,vol=4532300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=1.126 (Gvol=4532300 Rvol=4024400); 2026-12-07:RED:O=435.0000,C=433.5600,body=-1.4400,vol=4024400.0; 2026-12-08:GREEN:O=433.4000,C=437.4700,body=+4.0700,vol=4532300.0 | **GOOD** |
| `A07_rvol` | RVOL=0.700 on 2026-12-08: today_vol=4532300 / avg20=6477628 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.741 on 2026-12-08 (price=437.4700, mid=422.8240, upper=442.5858, lower=403.0622; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=437.4700 vs SMA50=407.4914 dist=+7.36% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=422.8240 SMA50=407.4914 SMA80=394.0786 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-10-02@356.7500; S2[2026-10-09→2026-11-06] low=2026-10-09@375.5000; S3[2026-11-09→2026-12-08] low=2026-11-19@400.7400 | lows=[356.75, 375.5, 400.739990234375] span=12.33% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.7664800744836148 wick_frac=0.23351992551638526 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=0.2909106602302082 wick_frac=0.7090893397697918 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.8263891832323145 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:GREEN:body=+4.7800:wick=2.3500; 2026-12-03:GREEN:body=+6.3400:wick=1.7100; 2026-12-04:RED:body=-4.0300:wick=2.3900; 2026-12-07:RED:body=-1.4400:wick=3.5100; 2026-12-08:GREEN:body=+4.0700:wick=1.2400 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=1.2 (current export asof; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.4 (current export; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 45903.0 | **NEUTRAL** |
| `B04_income` | 23313.0 | **GOOD** |
| `B05_profit_margin` | 50.79 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 460.92 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=460.92 vs prior_export=460.92 on finviz_2026-12-07) | **NEUTRAL** |
| `B09_analyst_recom` | 1.42 | **GOOD** |
| `B10_insider_transactions` | nan | **NEUTRAL** |
| `B11_insider_tx_delta` | n/a (now=nan, prior_export_date=2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.08 | **GOOD** |
| `B13_short_float` | 1.27 | **NEUTRAL** |
| `B14_earnings_date` | 10/27/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=1.2 (this export) | prior_export=1.2 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.4 (this export) | prior_export=0.4 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### MH  ·  score **+16**  ·  Education & Training Services
price=13.34000015258789  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.97 on 2026-12-08; prev RSI=57.72 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 57.72@2026-12-07 → 59.97@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 57.72@2026-12-07 → 59.97@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 57.72@2026-12-07 → 59.97@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=1.682 (G=0.3700 R=0.2200); 2026-12-07:RED:O=13.3400,C=13.1200,body=-0.2200,vol=410200.0; 2026-12-08:GREEN:O=12.9700,C=13.3400,body=+0.3700,vol=626200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=1.527 (Gvol=626200 Rvol=410200); 2026-12-07:RED:O=13.3400,C=13.1200,body=-0.2200,vol=410200.0; 2026-12-08:GREEN:O=12.9700,C=13.3400,body=+0.3700,vol=626200.0 | **GOOD** |
| `A07_rvol` | RVOL=0.907 on 2026-12-08: today_vol=626200 / avg20=690475 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.717 on 2026-12-08 (price=13.3400, mid=12.2050, upper=13.7874, lower=10.6226; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=13.3400 vs SMA50=12.7924 dist=+4.28% | **GOOD** |
| `A10_sma20_50_80_stack` | bear_aligned_20<50<80 on 2026-12-08: SMA20=12.2050 SMA50=12.7924 SMA80=12.8830 | **BAD** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-08 (63 bars); S1[2026-09-04→2026-10-05] low=2026-09-10@11.9950; S2[2026-10-06→2026-11-06] low=2026-11-06@10.2800; S3[2026-11-09→2026-12-08] low=2026-11-10@10.2400 | lows=[11.994999885559082, 10.279999732971191, 10.239999771118164] span=17.14% rising_lows=False flatish(≤12%)=False | **NEUTRAL** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.8409096327700147 wick_frac=0.1590903672299853 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=0.376068808004995 wick_frac=0.623931191995005 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.6818156202993666 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:RED:body=-0.1600:wick=0.2900; 2026-12-03:GREEN:body=+0.6900:wick=0.0800; 2026-12-04:RED:body=-0.1600:wick=0.4100; 2026-12-07:RED:body=-0.2200:wick=0.3650; 2026-12-08:GREEN:body=+0.3700:wick=0.0700 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=4.73 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.46 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 2079.99 | **NEUTRAL** |
| `B04_income` | 73.77 | **GOOD** |
| `B05_profit_margin` | 3.55 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 17.58 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0799999999999983 (now=17.58 vs prior_export=17.5 on finviz_2026-12-07) | **GOOD** |
| `B09_analyst_recom` | 1.23 | **GOOD** |
| `B10_insider_transactions` | 0.01 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.01 vs prior=0.01 on finviz_2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.01 | **GOOD** |
| `B13_short_float` | 10.79 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=4.73 (this export) | prior_export=4.73 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.46 (this export) | prior_export=0.46 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### EVER  ·  score **+16**  ·  Internet Content & Information
price=29.799999237060547  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=63.53 on 2026-12-08; prev RSI=58.93 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 58.93@2026-12-07 → 63.53@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 58.93@2026-12-07 → 63.53@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 58.93@2026-12-07 → 63.53@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=1.848 (G=0.8500 R=0.4600); 2026-12-07:RED:O=29.2500,C=28.7900,body=-0.4600,vol=520400.0; 2026-12-08:GREEN:O=28.9500,C=29.8000,body=+0.8500,vol=564600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=1.085 (Gvol=564600 Rvol=520400); 2026-12-07:RED:O=29.2500,C=28.7900,body=-0.4600,vol=520400.0; 2026-12-08:GREEN:O=28.9500,C=29.8000,body=+0.8500,vol=564600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.998 on 2026-12-08: today_vol=564600 / avg20=565812 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=1.092 on 2026-12-08 (price=29.8000, mid=28.3845, upper=29.6805, lower=27.0885; 20d BB) | **BAD** |
| `A09_above_sma50` | above=True on 2026-12-08: price=29.8000 vs SMA50=24.9218 dist=+19.57% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=28.3845 SMA50=24.9218 SMA80=24.4300 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-09-23@17.3800; S2[2026-10-09→2026-11-06] low=2026-10-14@19.0218; S3[2026-11-09→2026-12-08] low=2026-11-25@26.7630 | lows=[17.3799991607666, 19.021799087524414, 26.76300048828125] span=53.99% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.542437000872731 wick_frac=0.457562999127269 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=0.3709670720808716 wick_frac=0.6290329279191283 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.8478264475146369 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:GREEN:body=+0.2100:wick=0.4950; 2026-12-03:GREEN:body=+0.6600:wick=0.5200; 2026-12-04:RED:body=-0.3900:wick=1.3900; 2026-12-07:RED:body=-0.4600:wick=0.7800; 2026-12-08:GREEN:body=+0.8500:wick=0.7170 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=0.51 (current export asof; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=6.32 (current export; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 799.34 | **NEUTRAL** |
| `B04_income` | 113.77 | **GOOD** |
| `B05_profit_margin` | 14.23 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 32.33 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=32.33 vs prior_export=32.33 on finviz_2026-12-07) | **NEUTRAL** |
| `B09_analyst_recom` | 1.62 | **GOOD** |
| `B10_insider_transactions` | -1.84 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-1.84 vs prior=-1.84 on finviz_2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | 11.18 | **GOOD** |
| `B13_short_float` | 23.25 | **GOOD** |
| `B14_earnings_date` | 11/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=0.51 (this export) | prior_export=0.51 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=6.32 (this export) | prior_export=6.32 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### ABBV  ·  score **+15**  ·  Drug Manufacturers - General
price=290.9100036621094  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=53.21 on 2026-12-08; prev RSI=51.36 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 51.36@2026-12-07 → 53.21@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 51.36@2026-12-07 → 53.21@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 51.36@2026-12-07 → 53.21@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=1.848 (G=3.0300 R=1.6400); 2026-12-07:RED:O=291.0100,C=289.3700,body=-1.6400,vol=4807000.0; 2026-12-08:GREEN:O=287.8800,C=290.9100,body=+3.0300,vol=5552000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=1.155 (Gvol=5552000 Rvol=4807000); 2026-12-07:RED:O=291.0100,C=289.3700,body=-1.6400,vol=4807000.0; 2026-12-08:GREEN:O=287.8800,C=290.9100,body=+3.0300,vol=5552000.0 | **GOOD** |
| `A07_rvol` | RVOL=1.021 on 2026-12-08: today_vol=5552000 / avg20=5435350 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.023 on 2026-12-08 (price=290.9100, mid=290.7060, upper=299.5397, lower=281.8723; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=290.9100 vs SMA50=284.7388 dist=+2.17% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=290.7060 SMA50=284.7388 SMA80=275.7276 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-09-10@249.7400; S2[2026-10-09→2026-11-06] low=2026-10-09@270.3800; S3[2026-11-09→2026-12-08] low=2026-11-19@279.8800 | lows=[249.74000549316406, 270.3800048828125, 279.8800048828125] span=12.07% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.6763373546501726 wick_frac=0.3236626453498273 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=0.48378239694642744 wick_frac=0.5162176030535726 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.8475437290658727 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:RED:body=-0.7200:wick=5.7600; 2026-12-03:RED:body=-0.3800:wick=3.7300; 2026-12-04:GREEN:body=+0.4900:wick=4.3800; 2026-12-07:RED:body=-1.6400:wick=1.7500; 2026-12-08:GREEN:body=+3.0300:wick=1.4500 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=2.51 (current export asof; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.51 (current export; earnings_date=10/30/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 66014.0 | **NEUTRAL** |
| `B04_income` | 10297.0 | **GOOD** |
| `B05_profit_margin` | 15.6 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 318.88 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=318.88 vs prior_export=318.88 on finviz_2026-12-07) | **NEUTRAL** |
| `B09_analyst_recom` | 1.62 | **GOOD** |
| `B10_insider_transactions` | nan | **NEUTRAL** |
| `B11_insider_tx_delta` | n/a (now=nan, prior_export_date=2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | -0.25 | **BAD** |
| `B13_short_float` | 0.95 | **NEUTRAL** |
| `B14_earnings_date` | 10/30/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=2.51 (this export) | prior_export=2.51 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.51 (this export) | prior_export=0.51 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### WTRG  ·  score **+15**  ·  Utilities - Regulated Water
price=47.459999084472656  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=64.33 on 2026-12-08; prev RSI=69.40 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 69.40@2026-12-07 → 64.33@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 69.40@2026-12-07 → 64.33@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 69.40@2026-12-07 → 64.33@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=1.643 (G=0.2300 R=0.1400); 2026-12-07:GREEN:O=47.8000,C=48.0300,body=+0.2300,vol=2565600.0; 2026-12-08:RED:O=47.6000,C=47.4600,body=-0.1400,vol=2143900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=1.197 (Gvol=2565600 Rvol=2143900); 2026-12-07:GREEN:O=47.8000,C=48.0300,body=+0.2300,vol=2565600.0; 2026-12-08:RED:O=47.6000,C=47.4600,body=-0.1400,vol=2143900.0 | **GOOD** |
| `A07_rvol` | RVOL=1.028 on 2026-12-08: today_vol=2143900 / avg20=2086045 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.787 on 2026-12-08 (price=47.4600, mid=45.8405, upper=47.8973, lower=43.7837; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=47.4600 vs SMA50=43.1578 dist=+9.97% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=45.8405 SMA50=43.1578 SMA80=42.3407 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-08 (63 bars); S1[2026-09-04→2026-10-05] low=2026-10-01@38.1900; S2[2026-10-06→2026-11-06] low=2026-10-08@38.2100; S3[2026-11-09→2026-12-08] low=2026-11-23@44.0000 | lows=[38.189998626708984, 38.209999084472656, 44.0] span=15.21% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.5897433389412732 wick_frac=0.4102566610587269 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=0.20895369426715327 wick_frac=0.7910463057328467 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.6428610354223434 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:GREEN:body=+0.3500:wick=0.3700; 2026-12-03:GREEN:body=+0.7400:wick=0.0900; 2026-12-04:GREEN:body=+0.1100:wick=0.5400; 2026-12-07:GREEN:body=+0.2300:wick=0.1600; 2026-12-08:RED:body=-0.1400:wick=0.5300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=13.7 (current export asof; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=12.84 (current export; earnings_date=11/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2599.98 | **NEUTRAL** |
| `B04_income` | 566.63 | **GOOD** |
| `B05_profit_margin` | 21.79 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 40.33 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=40.33 vs prior_export=40.33 on finviz_2026-12-07) | **NEUTRAL** |
| `B09_analyst_recom` | 3.14 | **NEUTRAL** |
| `B10_insider_transactions` | -0.92 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.92 vs prior=-0.92 on finviz_2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.81 | **GOOD** |
| `B13_short_float` | 2.72 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=13.7 (this export) | prior_export=13.7 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=12.84 (this export) | prior_export=12.84 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### MBGL  ·  score **+15**  ·  Software - Infrastructure
price=25.200000762939453  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=74.93 on 2026-12-08; prev RSI=73.92 on 2026-12-07 | **BAD** |
| `A02_rsi_cross_30` | above | RSI 73.92@2026-12-07 → 74.93@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 73.92@2026-12-07 → 74.93@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | above | RSI 73.92@2026-12-07 → 74.93@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.0300 R=0.0000); 2026-12-07:GREEN:O=24.3700,C=24.9800,body=+0.6100,vol=3959200.0; 2026-12-08:GREEN:O=24.7800,C=25.2000,body=+0.4200,vol=5506100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=99.000 (Gvol=9465300 Rvol=0); 2026-12-07:GREEN:O=24.3700,C=24.9800,body=+0.6100,vol=3959200.0; 2026-12-08:GREEN:O=24.7800,C=25.2000,body=+0.4200,vol=5506100.0 | **GOOD** |
| `A07_rvol` | RVOL=1.139 on 2026-12-08: today_vol=5506100 / avg20=4833069 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.722 on 2026-12-08 (price=25.2000, mid=23.2550, upper=25.9481, lower=20.5619; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=25.2000 vs SMA50=20.3988 dist=+23.54% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=23.2550 SMA50=20.3988 SMA80=20.1830 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-10-01@16.9500; S2[2026-10-09→2026-11-06] low=2026-10-14@17.6500; S3[2026-11-09→2026-12-08] low=2026-11-09@19.2500 | lows=[16.950000762939453, 17.649999618530273, 19.25] span=13.57% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.7530945004885298 wick_frac=0.24690549951147023 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=False 5d trail=2026-12-02:GREEN:body=+0.6900:wick=0.3300; 2026-12-03:GREEN:body=+0.1100:wick=0.3300; 2026-12-04:GREEN:body=+0.3100:wick=0.8500; 2026-12-07:GREEN:body=+0.6100:wick=0.1700; 2026-12-08:GREEN:body=+0.4200:wick=0.1600 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=5.88 (current export asof; earnings_date=11/12/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.61 (current export; earnings_date=11/12/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 1847.0 | **NEUTRAL** |
| `B04_income` | 176.0 | **GOOD** |
| `B05_profit_margin` | 9.53 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 25.55 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=25.55 vs prior_export=25.55 on finviz_2026-12-07) | **NEUTRAL** |
| `B09_analyst_recom` | 2.42 | **GOOD** |
| `B10_insider_transactions` | 3.01 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=3.01 vs prior=3.01 on finviz_2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | 265.97 | **GOOD** |
| `B13_short_float` | 4.33 | **NEUTRAL** |
| `B14_earnings_date` | 11/12/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=5.88 (this export) | prior_export=5.88 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.61 (this export) | prior_export=0.61 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### TMO  ·  score **+15**  ·  Diagnostics & Research
price=714.1500244140625  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=58.25 on 2026-12-08; prev RSI=56.73 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 56.73@2026-12-07 → 58.25@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 56.73@2026-12-07 → 58.25@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 56.73@2026-12-07 → 58.25@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=13.6801 R=0.0000); 2026-12-07:GREEN:O=702.0200,C=709.3400,body=+7.3200,vol=1729500.0; 2026-12-08:GREEN:O=707.7900,C=714.1500,body=+6.3600,vol=1629300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=99.000 (Gvol=3358800 Rvol=0); 2026-12-07:GREEN:O=702.0200,C=709.3400,body=+7.3200,vol=1729500.0; 2026-12-08:GREEN:O=707.7900,C=714.1500,body=+6.3600,vol=1629300.0 | **GOOD** |
| `A07_rvol` | RVOL=0.880 on 2026-12-08: today_vol=1629300 / avg20=1851962 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.713 on 2026-12-08 (price=714.1500, mid=695.4130, upper=721.6745, lower=669.1515; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=714.1500 vs SMA50=686.8090 dist=+3.98% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=695.4130 SMA50=686.8090 SMA80=665.4585 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-09-10@594.8200; S2[2026-10-09→2026-11-06] low=2026-10-09@644.1605; S3[2026-11-09→2026-12-08] low=2026-11-20@667.9400 | lows=[594.8200073242188, 644.1605224609375, 667.9400024414062] span=12.29% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.5113566490241062 wick_frac=0.48864335097589384 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:GREEN:body=+26.5000:wick=4.1000; 2026-12-03:RED:body=-2.1600:wick=7.9100; 2026-12-04:GREEN:body=+11.4200:wick=4.8600; 2026-12-07:GREEN:body=+7.3200:wick=7.5500; 2026-12-08:GREEN:body=+6.3600:wick=5.6299 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=4.32 (current export asof; earnings_date=10/21/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.54 (current export; earnings_date=10/21/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 47351.0 | **NEUTRAL** |
| `B04_income` | 7072.0 | **GOOD** |
| `B05_profit_margin` | 14.94 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 768.12 | **NEUTRAL** |
| `B08_target_price_delta` | delta=1.2000000000000455 (now=768.12 vs prior_export=766.92 on finviz_2026-12-07) | **GOOD** |
| `B09_analyst_recom` | 1.61 | **GOOD** |
| `B10_insider_transactions` | -12.7 | **BAD** |
| `B11_insider_tx_delta` | delta=-1.6099999999999994 (now=-12.7 vs prior=-11.09 on finviz_2026-12-07) | **BAD** |
| `B12_institutional_transactions` | 1.55 | **GOOD** |
| `B13_short_float` | 1.28 | **NEUTRAL** |
| `B14_earnings_date` | 10/21/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=4.32 (this export) | prior_export=4.32 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.54 (this export) | prior_export=1.54 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### OLLI  ·  score **+15**  ·  Discount Stores
price=92.87000274658203  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=50.49 on 2026-12-08; prev RSI=49.81 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 49.81@2026-12-07 → 50.49@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 49.81@2026-12-07 → 50.49@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 49.81@2026-12-07 → 50.49@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=2.823 (G=5.2500 R=1.8600); 2026-12-07:RED:O=94.3900,C=92.5300,body=-1.8600,vol=3633500.0; 2026-12-08:GREEN:O=87.6200,C=92.8700,body=+5.2500,vol=4191800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=1.154 (Gvol=4191800 Rvol=3633500); 2026-12-07:RED:O=94.3900,C=92.5300,body=-1.8600,vol=3633500.0; 2026-12-08:GREEN:O=87.6200,C=92.8700,body=+5.2500,vol=4191800.0 | **GOOD** |
| `A07_rvol` | RVOL=2.840 on 2026-12-08: today_vol=4191800 / avg20=1475745 (avg window 2026-11-09→2026-12-07, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=-0.268 on 2026-12-08 (price=92.8700, mid=93.9900, upper=98.1738, lower=89.8062; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=92.8700 vs SMA50=91.2842 dist=+1.74% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=93.9900 SMA50=91.2842 SMA80=85.7007 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-09-10@71.2800; S2[2026-10-09→2026-11-06] low=2026-10-28@83.5110; S3[2026-11-09→2026-12-08] low=2026-12-08@86.0000 | lows=[71.27999877929688, 83.51100158691406, 86.0] span=20.65% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.5993149223430596 wick_frac=0.40068507765694034 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=0.46268710536354474 wick_frac=0.5373128946364553 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.822579718943042 need>1.4; red_wick_gt_green=False 5d trail=2026-12-02:GREEN:body=+0.5100:wick=3.3340; 2026-12-03:RED:body=-0.9500:wick=1.4100; 2026-12-04:RED:body=-0.4900:wick=2.8550; 2026-12-07:RED:body=-1.8600:wick=2.1600; 2026-12-08:GREEN:body=+5.2500:wick=3.5100 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=26.54 (current export asof; earnings_date=12/8/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=-0.86 (current export; earnings_date=12/8/2026 8:30:00 AM) | **BAD** |
| `B03_sales` | 2793.11 | **NEUTRAL** |
| `B04_income` | 273.58 | **GOOD** |
| `B05_profit_margin` | 9.79 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 107.25 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.9399999999999977 (now=107.25 vs prior_export=106.31 on finviz_2026-12-07) | **GOOD** |
| `B09_analyst_recom` | 1.5 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | 6.12 | **GOOD** |
| `B13_short_float` | 11.83 | **NEUTRAL** |
| `B14_earnings_date` | 12/8/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=26.54 (this export) | prior_export=26.54 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=-0.86 (this export) | prior_export=-0.86 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **BAD** |

### MAX  ·  score **+15**  ·  Internet Content & Information
price=14.899999618530273  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=65.22 on 2026-12-08; prev RSI=59.08 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 59.08@2026-12-07 → 65.22@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 59.08@2026-12-07 → 65.22@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 59.08@2026-12-07 → 65.22@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=2.941 (G=0.5000 R=0.1700); 2026-12-07:RED:O=14.4100,C=14.2400,body=-0.1700,vol=413500.0; 2026-12-08:GREEN:O=14.4000,C=14.9000,body=+0.5000,vol=436900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=1.057 (Gvol=436900 Rvol=413500); 2026-12-07:RED:O=14.4100,C=14.2400,body=-0.1700,vol=413500.0; 2026-12-08:GREEN:O=14.4000,C=14.9000,body=+0.5000,vol=436900.0 | **GOOD** |
| `A07_rvol` | RVOL=0.535 on 2026-12-08: today_vol=436900 / avg20=815967 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.661 on 2026-12-08 (price=14.9000, mid=14.0025, upper=15.3601, lower=12.6449; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=14.9000 vs SMA50=12.6674 dist=+17.62% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=14.0025 SMA50=12.6674 SMA80=12.3035 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-09-29@9.0500; S2[2026-10-09→2026-11-06] low=2026-10-12@9.8900; S3[2026-11-09→2026-12-08] low=2026-11-27@12.5100 | lows=[9.050000190734863, 9.890000343322754, 12.510000228881836] span=38.23% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.6821275372199317 wick_frac=0.31787246278006837 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=0.23611112950759958 wick_frac=0.7638888704924004 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.941175150624376 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:GREEN:body=+0.2100:wick=0.4200; 2026-12-03:GREEN:body=+0.3100:wick=0.3000; 2026-12-04:GREEN:body=+0.0700:wick=0.4150; 2026-12-07:RED:body=-0.1700:wick=0.5500; 2026-12-08:GREEN:body=+0.5000:wick=0.2330 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=63.18 (current export asof; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=8.05 (current export; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1293.98 | **NEUTRAL** |
| `B04_income` | 108.06 | **GOOD** |
| `B05_profit_margin` | 8.35 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 16.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=16.0 vs prior_export=16.0 on finviz_2026-12-07) | **NEUTRAL** |
| `B09_analyst_recom` | 1.67 | **GOOD** |
| `B10_insider_transactions` | -27.28 | **BAD** |
| `B11_insider_tx_delta` | delta=-2.8800000000000026 (now=-27.28 vs prior=-24.4 on finviz_2026-12-07) | **BAD** |
| `B12_institutional_transactions` | 1.06 | **GOOD** |
| `B13_short_float` | 12.58 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=63.18 (this export) | prior_export=63.18 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=8.05 (this export) | prior_export=8.05 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SONO  ·  score **+15**  ·  Consumer Electronics
price=19.84000015258789  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=66.34 on 2026-12-08; prev RSI=61.26 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 61.26@2026-12-07 → 66.34@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 61.26@2026-12-07 → 66.34@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 61.26@2026-12-07 → 66.34@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.1900 R=0.0000); 2026-12-07:GREEN:O=18.4700,C=19.0200,body=+0.5500,vol=1615800.0; 2026-12-08:GREEN:O=19.2000,C=19.8400,body=+0.6400,vol=1943600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=99.000 (Gvol=3559400 Rvol=0); 2026-12-07:GREEN:O=18.4700,C=19.0200,body=+0.5500,vol=1615800.0; 2026-12-08:GREEN:O=19.2000,C=19.8400,body=+0.6400,vol=1943600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.999 on 2026-12-08: today_vol=1943600 / avg20=1945442 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=1.152 on 2026-12-08 (price=19.8400, mid=18.0270, upper=19.6009, lower=16.4531; 20d BB) | **BAD** |
| `A09_above_sma50` | above=True on 2026-12-08: price=19.8400 vs SMA50=17.5605 dist=+12.98% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=18.0270 SMA50=17.5605 SMA80=16.9202 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-09-10@14.2500; S2[2026-10-09→2026-11-06] low=2026-11-06@15.4000; S3[2026-11-09→2026-12-08] low=2026-11-09@16.3700 | lows=[14.25, 15.399999618530273, 16.3700008392334] span=14.88% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.6218640004319208 wick_frac=0.3781359995680792 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:GREEN:body=+0.7100:wick=0.2100; 2026-12-03:RED:body=-0.2000:wick=0.5500; 2026-12-04:RED:body=-0.2400:wick=0.3400; 2026-12-07:GREEN:body=+0.5500:wick=0.4400; 2026-12-08:GREEN:body=+0.6400:wick=0.2900 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=77.78 (current export asof; earnings_date=11/10/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.21 (current export; earnings_date=11/10/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 1546.89 | **NEUTRAL** |
| `B04_income` | 89.6 | **GOOD** |
| `B05_profit_margin` | 5.79 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 21.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=1.3299999999999983 (now=21.0 vs prior_export=19.67 on finviz_2026-12-07) | **GOOD** |
| `B09_analyst_recom` | 1.5 | **GOOD** |
| `B10_insider_transactions` | 0.17 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.17 vs prior=0.17 on finviz_2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | -3.1 | **BAD** |
| `B13_short_float` | 9.99 | **NEUTRAL** |
| `B14_earnings_date` | 11/10/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=77.78 (this export) | prior_export=77.78 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.21 (this export) | prior_export=1.21 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### TS  ·  score **+15**  ·  Oil & Gas Equipment & Services
price=58.959999084472656  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=55.58 on 2026-12-08; prev RSI=51.31 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 51.31@2026-12-07 → 55.58@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 51.31@2026-12-07 → 55.58@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 51.31@2026-12-07 → 55.58@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=2.417 (G=0.5800 R=0.2400); 2026-12-07:RED:O=58.2100,C=57.9700,body=-0.2400,vol=764200.0; 2026-12-08:GREEN:O=58.3800,C=58.9600,body=+0.5800,vol=823000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=1.077 (Gvol=823000 Rvol=764200); 2026-12-07:RED:O=58.2100,C=57.9700,body=-0.2400,vol=764200.0; 2026-12-08:GREEN:O=58.3800,C=58.9600,body=+0.5800,vol=823000.0 | **GOOD** |
| `A07_rvol` | RVOL=0.869 on 2026-12-08: today_vol=823000 / avg20=947472 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.229 on 2026-12-08 (price=58.9600, mid=58.0015, upper=62.1932, lower=53.8098; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=58.9600 vs SMA50=57.7924 dist=+2.02% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=58.0015 SMA50=57.7924 SMA80=56.7751 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-04→2026-12-08 (63 bars); S1[2026-09-04→2026-10-05] low=2026-10-01@54.2900; S2[2026-10-06→2026-11-06] low=2026-11-04@55.3300; S3[2026-11-09→2026-12-08] low=2026-11-24@53.2900 | lows=[54.290000915527344, 55.33000183105469, 53.290000915527344] span=3.83% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.6373578926188 wick_frac=0.3626421073811999 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=0.2474201667453201 wick_frac=0.7525798332546799 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.416679912261182 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:RED:body=-0.0700:wick=0.6000; 2026-12-03:RED:body=-0.1500:wick=0.5700; 2026-12-04:GREEN:body=+0.1400:wick=0.5200; 2026-12-07:RED:body=-0.2400:wick=0.7300; 2026-12-08:GREEN:body=+0.5800:wick=0.3300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=23.19 (current export asof; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.41 (current export; earnings_date=11/4/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 12166.3 | **NEUTRAL** |
| `B04_income` | 1976.26 | **GOOD** |
| `B05_profit_margin` | 16.24 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 68.85 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=68.85 vs prior_export=68.85 on finviz_2026-12-07) | **NEUTRAL** |
| `B09_analyst_recom` | 2.0 | **GOOD** |
| `B10_insider_transactions` | nan | **NEUTRAL** |
| `B11_insider_tx_delta` | n/a (now=nan, prior_export_date=2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | -1.43 | **BAD** |
| `B13_short_float` | 0.56 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=23.19 (this export) | prior_export=23.19 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.41 (this export) | prior_export=2.41 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HTHT  ·  score **+15**  ·  Lodging
price=53.59000015258789  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=62.90 on 2026-12-08; prev RSI=61.97 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 61.97@2026-12-07 → 62.90@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 61.97@2026-12-07 → 62.90@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 61.97@2026-12-07 → 62.90@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=2.080 (G=0.5200 R=0.2500); 2026-12-07:RED:O=53.5900,C=53.3400,body=-0.2500,vol=1165700.0; 2026-12-08:GREEN:O=53.0700,C=53.5900,body=+0.5200,vol=1344300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=1.153 (Gvol=1344300 Rvol=1165700); 2026-12-07:RED:O=53.5900,C=53.3400,body=-0.2500,vol=1165700.0; 2026-12-08:GREEN:O=53.0700,C=53.5900,body=+0.5200,vol=1344300.0 | **GOOD** |
| `A07_rvol` | RVOL=0.590 on 2026-12-08: today_vol=1344300 / avg20=2279340 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.558 on 2026-12-08 (price=53.5900, mid=52.0965, upper=54.7747, lower=49.4183; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=53.5900 vs SMA50=48.2720 dist=+11.02% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=52.0965 SMA50=48.2720 SMA80=47.1991 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-10-02@41.2900; S2[2026-10-09→2026-11-06] low=2026-10-09@43.2000; S3[2026-11-09→2026-12-08] low=2026-11-13@49.3900 | lows=[41.290000915527344, 43.20000076293945, 49.38999938964844] span=19.62% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.5842705779484629 wick_frac=0.415729422051537 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=0.304878162245648 wick_frac=0.695121837754352 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.0800018310546875 need>1.4; red_wick_gt_green=False 5d trail=2026-12-02:GREEN:body=+0.7700:wick=0.3200; 2026-12-03:RED:body=-0.4300:wick=0.3500; 2026-12-04:GREEN:body=+0.0900:wick=0.5900; 2026-12-07:RED:body=-0.2500:wick=0.5700; 2026-12-08:GREEN:body=+0.5200:wick=0.3700 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=12.36 (current export asof; earnings_date=11/16/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=5.29 (current export; earnings_date=11/16/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 3981.83 | **NEUTRAL** |
| `B04_income` | 782.23 | **GOOD** |
| `B05_profit_margin` | 19.64 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 63.75 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.060000000000002274 (now=63.75 vs prior_export=63.69 on finviz_2026-12-07) | **GOOD** |
| `B09_analyst_recom` | 1.29 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | -2.16 | **BAD** |
| `B13_short_float` | 3.87 | **NEUTRAL** |
| `B14_earnings_date` | 11/16/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=12.36 (this export) | prior_export=12.36 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=5.29 (this export) | prior_export=5.29 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HONA  ·  score **+15**  ·  Aerospace & Defense
price=164.9499969482422  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.29 on 2026-12-08; prev RSI=50.88 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 50.88@2026-12-07 → 52.29@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 50.88@2026-12-07 → 52.29@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 50.88@2026-12-07 → 52.29@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=2.337 (G=2.1500 R=0.9200); 2026-12-07:RED:O=164.3000,C=163.3800,body=-0.9200,vol=2155200.0; 2026-12-08:GREEN:O=162.8000,C=164.9500,body=+2.1500,vol=2403200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=1.115 (Gvol=2403200 Rvol=2155200); 2026-12-07:RED:O=164.3000,C=163.3800,body=-0.9200,vol=2155200.0; 2026-12-08:GREEN:O=162.8000,C=164.9500,body=+2.1500,vol=2403200.0 | **GOOD** |
| `A07_rvol` | RVOL=0.835 on 2026-12-08: today_vol=2403200 / avg20=2877300 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.173 on 2026-12-08 (price=164.9500, mid=162.9085, upper=174.6839, lower=151.1331; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=164.9500 vs SMA50=160.7374 dist=+2.62% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=162.9085 SMA50=160.7374 SMA80=160.6935 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-09-10@149.1900; S2[2026-10-09→2026-11-06] low=2026-11-06@147.4000; S3[2026-11-09→2026-12-08] low=2026-11-25@149.9700 | lows=[149.19000244140625, 147.39999389648438, 149.97000122070312] span=1.74% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.45167991126811585 wick_frac=0.5483200887318842 | **BAD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=0.17005499929488083 wick_frac=0.8299450007051191 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.3369545386694974 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:RED:body=-4.3300:wick=5.0200; 2026-12-03:GREEN:body=+5.8100:wick=1.9100; 2026-12-04:RED:body=-7.8600:wick=1.7100; 2026-12-07:RED:body=-0.9200:wick=4.4900; 2026-12-08:GREEN:body=+2.1500:wick=2.6100 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=18.34 (current export asof; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.7 (current export; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 18338.0 | **NEUTRAL** |
| `B04_income` | 1898.0 | **GOOD** |
| `B05_profit_margin` | 10.35 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 187.2 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=187.2 vs prior_export=187.2 on finviz_2026-12-07) | **NEUTRAL** |
| `B09_analyst_recom` | 2.42 | **GOOD** |
| `B10_insider_transactions` | 7.21 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=7.21 vs prior=7.21 on finviz_2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | 4.38 | **GOOD** |
| `B13_short_float` | 2.86 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=18.34 (this export) | prior_export=18.34 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.7 (this export) | prior_export=1.7 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### LFTO  ·  score **+15**  ·  Advertising Agencies
price=26.209999084472656  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=64.48 on 2026-12-08; prev RSI=60.44 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 60.44@2026-12-07 → 64.48@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 60.44@2026-12-07 → 64.48@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 60.44@2026-12-07 → 64.48@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.9200 R=0.0000); 2026-12-07:GREEN:O=24.3500,C=24.7600,body=+0.4100,vol=1919900.0; 2026-12-08:GREEN:O=24.7000,C=26.2100,body=+1.5100,vol=2763800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=99.000 (Gvol=4683700 Rvol=0); 2026-12-07:GREEN:O=24.3500,C=24.7600,body=+0.4100,vol=1919900.0; 2026-12-08:GREEN:O=24.7000,C=26.2100,body=+1.5100,vol=2763800.0 | **GOOD** |
| `A07_rvol` | RVOL=1.052 on 2026-12-08: today_vol=2763800 / avg20=2627521 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.581 on 2026-12-08 (price=26.2100, mid=23.4400, upper=28.2073, lower=18.6727; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-12-08: price=26.2100 vs SMA50=19.0494 dist=+37.59% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-12-08: SMA20=23.4400 SMA50=19.0494 SMA80=18.6842 | **GOOD** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-10-05@15.0200; S2[2026-10-09→2026-11-06] low=2026-11-02@13.9550; S3[2026-11-09→2026-12-08] low=2026-11-09@17.7600 | lows=[15.020000457763672, 13.954999923706055, 17.760000228881836] span=27.27% rising_lows=False flatish(≤12%)=False | **BAD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.5910593528232326 wick_frac=0.4089406471767673 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:GREEN:body=+1.6800:wick=0.9600; 2026-12-03:RED:body=-0.6300:wick=0.4900; 2026-12-04:RED:body=-0.9800:wick=1.0500; 2026-12-07:GREEN:body=+0.4100:wick=0.6600; 2026-12-08:GREEN:body=+1.5100:wick=0.3800 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=161.69 (current export asof; earnings_date=11/12/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=7.14 (current export; earnings_date=11/12/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 856.83 | **NEUTRAL** |
| `B04_income` | 134.31 | **GOOD** |
| `B05_profit_margin` | 15.68 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 31.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=31.0 vs prior_export=31.0 on finviz_2026-12-07) | **NEUTRAL** |
| `B09_analyst_recom` | 1.55 | **GOOD** |
| `B10_insider_transactions` | 1.88 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=1.88 vs prior=1.88 on finviz_2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.36 | **GOOD** |
| `B13_short_float` | 11.48 | **NEUTRAL** |
| `B14_earnings_date` | 11/12/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=161.69 (this export) | prior_export=161.69 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=7.14 (this export) | prior_export=7.14 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

### CELH  ·  score **+14**  ·  Beverages - Non-Alcoholic
price=35.099998474121094  pair=`2026-12-07→2026-12-08`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=63.43 on 2026-12-08; prev RSI=66.14 on 2026-12-07 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 66.14@2026-12-07 → 63.43@2026-12-08 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 66.14@2026-12-07 → 63.43@2026-12-08 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 66.14@2026-12-07 → 63.43@2026-12-08 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_body_sum/RED_body_sum=5.486 (G=2.0300 R=0.3700); 2026-12-07:GREEN:O=33.6600,C=35.6900,body=+2.0300,vol=8006900.0; 2026-12-08:RED:O=35.4700,C=35.1000,body=-0.3700,vol=6846900.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-12-07 + 2026-12-08; ratio=GREEN_vol/RED_vol=1.169 (Gvol=8006900 Rvol=6846900); 2026-12-07:GREEN:O=33.6600,C=35.6900,body=+2.0300,vol=8006900.0; 2026-12-08:RED:O=35.4700,C=35.1000,body=-0.3700,vol=6846900.0 | **GOOD** |
| `A07_rvol` | RVOL=1.041 on 2026-12-08: today_vol=6846900 / avg20=6579242 (avg window 2026-11-09→2026-12-07, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.805 on 2026-12-08 (price=35.1000, mid=31.7640, upper=35.9075, lower=27.6205; 20d BB) | **BAD** |
| `A09_above_sma50` | above=True on 2026-12-08: price=35.1000 vs SMA50=29.8872 dist=+17.44% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=31.76_50=29.89_80=30.03 on 2026-12-08: SMA20=31.7640 SMA50=29.8872 SMA80=30.0302 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-09-10→2026-12-08 (63 bars); S1[2026-09-10→2026-10-08] low=2026-10-02@26.4300; S2[2026-10-09→2026-11-06] low=2026-10-14@26.7900; S3[2026-11-09→2026-12-08] low=2026-11-25@27.5900 | lows=[26.43000030517578, 26.790000915527344, 27.59000015258789] span=4.39% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: GREEN body_frac=0.9398143160653514 wick_frac=0.06018568393464858 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-12-07+2026-12-08: RED body_frac=0.2256115148075438 wick_frac=0.7743884851924562 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=5.486442460358373 need>1.4; red_wick_gt_green=True 5d trail=2026-12-02:RED:body=-2.3900:wick=1.1400; 2026-12-03:GREEN:body=+3.3600:wick=0.0400; 2026-12-04:GREEN:body=+0.3200:wick=0.7200; 2026-12-07:GREEN:body=+2.0300:wick=0.1300; 2026-12-08:RED:body=-0.3700:wick=1.2700 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=20.69 (current export asof; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=5.82 (current export; earnings_date=11/5/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 3169.4 | **NEUTRAL** |
| `B04_income` | 230.17 | **GOOD** |
| `B05_profit_margin` | 7.26 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 40.49 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=40.49 vs prior_export=40.49 on finviz_2026-12-07) | **NEUTRAL** |
| `B09_analyst_recom` | 1.52 | **GOOD** |
| `B10_insider_transactions` | 0.1 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.1 vs prior=0.1 on finviz_2026-12-07) | **NEUTRAL** |
| `B12_institutional_transactions` | -4.51 | **BAD** |
| `B13_short_float` | 14.95 | **NEUTRAL** |
| `B14_earnings_date` | 11/5/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=20.69 (this export) | prior_export=20.69 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=5.82 (this export) | prior_export=5.82 (finviz_2026-12-07) | GOOD if latest beat (and better if both beat) | **GOOD** |

CSV: `data/ab_checklist/2026-12-08_ab_checklist.csv`
Columns: `val_*`, `flag_*`, `status_*`, `pair_day_a`, `pair_day_b`.