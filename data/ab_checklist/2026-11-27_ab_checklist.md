# A+B1 Feature Checklist — 2026-11-27

- Gate: Market Cap > $80M · ADV > 500,000 shares → **2,607** names
- Export: `finviz_2026-11-27.csv` · prior export for Δ: `2026-11-26`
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
| 1 | CNM | +16 | 16 | 0 | 2026-11-25→2026-11-27 | Industrial Distribution |
| 2 | HLI | +16 | 17 | 1 | 2026-11-25→2026-11-27 | Capital Markets |
| 3 | HONA | +16 | 17 | 1 | 2026-11-25→2026-11-27 | Aerospace & Defense |
| 4 | RHP | +16 | 16 | 0 | 2026-11-25→2026-11-27 | REIT - Hotel & Motel |
| 5 | SWBI | +15 | 16 | 1 | 2026-11-25→2026-11-27 | Aerospace & Defense |
| 6 | ZTO | +15 | 16 | 1 | 2026-11-25→2026-11-27 | Integrated Freight & Logistics |
| 7 | BSX | +15 | 16 | 1 | 2026-11-25→2026-11-27 | Medical Devices |
| 8 | HGTY | +15 | 17 | 2 | 2026-11-25→2026-11-27 | Insurance - Property & Casualty |
| 9 | REZI | +15 | 16 | 1 | 2026-11-25→2026-11-27 | Industrial Distribution |
| 10 | RF | +15 | 15 | 0 | 2026-11-25→2026-11-27 | Banks - Regional |
| 11 | FE | +15 | 16 | 1 | 2026-11-25→2026-11-27 | Utilities - Regulated Electric |
| 12 | TRIN | +15 | 15 | 0 | 2026-11-25→2026-11-27 | Asset Management |
| 13 | DSGX | +15 | 16 | 1 | 2026-11-25→2026-11-27 | Software - Application |
| 14 | EL | +15 | 16 | 1 | 2026-11-25→2026-11-27 | Household & Personal Products |
| 15 | GEHC | +15 | 16 | 1 | 2026-11-25→2026-11-27 | Medical Devices |

## Full checklist — top 15

### CNM  ·  score **+16**  ·  Industrial Distribution
price=44.63999938964844  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=54.33 on 2026-11-27; prev RSI=53.23 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 53.23@2026-11-25 → 54.33@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 53.23@2026-11-25 → 54.33@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 53.23@2026-11-25 → 54.33@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=2.4300 R=0.0000); 2026-11-25:GREEN:O=42.2100,C=44.3300,body=+2.1200,vol=2695800.0; 2026-11-27:GREEN:O=44.3300,C=44.6400,body=+0.3100,vol=1778600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=99.000 (Gvol=4474400 Rvol=0); 2026-11-25:GREEN:O=42.2100,C=44.3300,body=+2.1200,vol=2695800.0; 2026-11-27:GREEN:O=44.3300,C=44.6400,body=+0.3100,vol=1778600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.751 on 2026-11-27: today_vol=1778600 / avg20=2367504 (avg window 2026-10-29→2026-11-25, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.021 on 2026-11-27 (price=44.6400, mid=44.5470, upper=48.9803, lower=40.1137; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=44.6400 vs SMA50=42.9928 dist=+3.83% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=44.55_50=42.99_80=43.51 on 2026-11-27: SMA20=44.5470 SMA50=42.9928 SMA80=43.5056 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-26→2026-11-27 (63 bars); S1[2026-08-26→2026-09-24] low=2026-09-14@40.0300; S2[2026-09-25→2026-10-28] low=2026-10-07@39.4150; S3[2026-10-29→2026-11-27] low=2026-11-20@40.3700 | lows=[40.029998779296875, 39.415000915527344, 40.369998931884766] span=2.42% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.6378686645466645 wick_frac=0.3621313354533355 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-20:RED:body=-1.0700:wick=0.8400; 2026-11-23:GREEN:body=+0.2100:wick=1.0700; 2026-11-24:GREEN:body=+1.3900:wick=0.3400; 2026-11-25:GREEN:body=+2.1200:wick=0.2800; 2026-11-27:GREEN:body=+0.3100:wick=0.4800 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=3.43 (current export asof; earnings_date=12/8/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.43 (current export; earnings_date=12/8/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 7698.0 | **NEUTRAL** |
| `B04_income` | 459.0 | **GOOD** |
| `B05_profit_margin` | 5.96 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 54.29 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=54.29 vs prior_export=54.29 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 2.06 | **GOOD** |
| `B10_insider_transactions` | 0.22 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.22 vs prior=0.22 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.37 | **GOOD** |
| `B13_short_float` | 6.39 | **NEUTRAL** |
| `B14_earnings_date` | 12/8/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=3.43 (this export) | prior_export=3.43 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.43 (this export) | prior_export=0.43 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HLI  ·  score **+16**  ·  Capital Markets
price=136.86000061035156  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=48.23 on 2026-11-27; prev RSI=46.71 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 46.71@2026-11-25 → 48.23@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | below | RSI 46.71@2026-11-25 → 48.23@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 46.71@2026-11-25 → 48.23@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=15.261 (G=3.5100 R=0.2300); 2026-11-25:GREEN:O=132.4500,C=135.9600,body=+3.5100,vol=415400.0; 2026-11-27:RED:O=137.0900,C=136.8600,body=-0.2300,vol=206600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=2.011 (Gvol=415400 Rvol=206600); 2026-11-25:GREEN:O=132.4500,C=135.9600,body=+3.5100,vol=415400.0; 2026-11-27:RED:O=137.0900,C=136.8600,body=-0.2300,vol=206600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.276 on 2026-11-27: today_vol=206600 / avg20=749606 (avg window 2026-10-29→2026-11-25, excludes asof) | **BAD** |
| `A08_bollinger_position` | pos=-0.411 on 2026-11-27 (price=136.8600, mid=141.7715, upper=153.7122, lower=129.8308; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=136.8600 vs SMA50=134.7436 dist=+1.57% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-27: SMA20=141.7715 SMA50=134.7436 SMA80=133.1789 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-26→2026-11-27 (63 bars); S1[2026-08-26→2026-09-24] low=2026-09-24@125.3400; S2[2026-09-25→2026-10-28] low=2026-10-07@121.8950; S3[2026-10-29→2026-11-27] low=2026-11-25@131.2000 | lows=[125.33999633789062, 121.8949966430664, 131.1999969482422] span=7.63% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.7200020032051282 wick_frac=0.2799979967948718 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=0.08363481001420454 wick_frac=0.9163651899857954 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=15.261195515159557 need>1.4; red_wick_gt_green=False 5d trail=2026-11-20:RED:body=-3.3900:wick=1.7000; 2026-11-23:RED:body=-1.0700:wick=1.7500; 2026-11-24:GREEN:body=+0.2500:wick=2.5000; 2026-11-25:GREEN:body=+3.5100:wick=1.3650; 2026-11-27:RED:body=-0.2300:wick=2.5200 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=13.76 (current export asof; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=10.56 (current export; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2555.72 | **NEUTRAL** |
| `B04_income` | 403.38 | **GOOD** |
| `B05_profit_margin` | 15.78 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 162.89 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=162.89 vs prior_export=162.89 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 2.09 | **GOOD** |
| `B10_insider_transactions` | 0.02 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.02 vs prior=0.02 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.54 | **GOOD** |
| `B13_short_float` | 3.81 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=13.76 (this export) | prior_export=13.76 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=10.56 (this export) | prior_export=10.56 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HONA  ·  score **+16**  ·  Aerospace & Defense
price=167.60000610351562  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=57.64 on 2026-11-27; prev RSI=48.36 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 48.36@2026-11-25 → 57.64@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 48.36@2026-11-25 → 57.64@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 48.36@2026-11-25 → 57.64@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=13.2000 R=0.0000); 2026-11-25:GREEN:O=152.0000,C=157.8400,body=+5.8400,vol=2530300.0; 2026-11-27:GREEN:O=160.2400,C=167.6000,body=+7.3600,vol=1906300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=99.000 (Gvol=4436600 Rvol=0); 2026-11-25:GREEN:O=152.0000,C=157.8400,body=+5.8400,vol=2530300.0; 2026-11-27:GREEN:O=160.2400,C=167.6000,body=+7.3600,vol=1906300.0 | **GOOD** |
| `A07_rvol` | RVOL=0.562 on 2026-11-27: today_vol=1906300 / avg20=3391990 (avg window 2026-10-29→2026-11-25, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.713 on 2026-11-27 (price=167.6000, mid=159.1870, upper=170.9834, lower=147.3906; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=167.6000 vs SMA50=160.0402 dist=+4.72% | **GOOD** |
| `A10_sma20_50_80_stack` | bear_aligned_20<50<80 on 2026-11-27: SMA20=159.1870 SMA50=160.0402 SMA80=160.5719 | **BAD** |
| `A11_three_section_lows` | window=2026-08-31→2026-11-27 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-10@149.1900; S2[2026-09-30→2026-10-28] low=2026-10-08@149.8800; S3[2026-10-29→2026-11-27] low=2026-11-06@147.4000 | lows=[149.19000244140625, 149.8800048828125, 147.39999389648438] span=1.68% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.8202556397939863 wick_frac=0.1797443602060137 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-20:RED:body=-5.3600:wick=5.2600; 2026-11-23:RED:body=-2.4500:wick=2.1000; 2026-11-24:GREEN:body=+1.2100:wick=3.2200; 2026-11-25:GREEN:body=+5.8400:wick=2.4400; 2026-11-27:GREEN:body=+7.3600:wick=0.5100 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=18.34 (current export asof; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.7 (current export; earnings_date=10/28/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 18338.0 | **NEUTRAL** |
| `B04_income` | 1898.0 | **GOOD** |
| `B05_profit_margin` | 10.35 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 187.2 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=187.2 vs prior_export=187.2 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 2.42 | **GOOD** |
| `B10_insider_transactions` | 7.21 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=7.21 vs prior=7.21 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 4.38 | **GOOD** |
| `B13_short_float` | 2.86 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=18.34 (this export) | prior_export=18.34 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.7 (this export) | prior_export=1.7 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### RHP  ·  score **+16**  ·  REIT - Hotel & Motel
price=137.22000122070312  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=59.53 on 2026-11-27; prev RSI=56.88 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 56.88@2026-11-25 → 59.53@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 56.88@2026-11-25 → 59.53@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 56.88@2026-11-25 → 59.53@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=2.2400 R=0.0000); 2026-11-25:GREEN:O=135.2100,C=135.9700,body=+0.7600,vol=414700.0; 2026-11-27:GREEN:O=135.7400,C=137.2200,body=+1.4800,vol=289600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=99.000 (Gvol=704300 Rvol=0); 2026-11-25:GREEN:O=135.2100,C=135.9700,body=+0.7600,vol=414700.0; 2026-11-27:GREEN:O=135.7400,C=137.2200,body=+1.4800,vol=289600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.519 on 2026-11-27: today_vol=289600 / avg20=557704 (avg window 2026-10-29→2026-11-25, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.436 on 2026-11-27 (price=137.2200, mid=135.4775, upper=139.4708, lower=131.4842; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=137.2200 vs SMA50=128.7296 dist=+6.60% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-27: SMA20=135.4775 SMA50=128.7296 SMA80=127.5284 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-26→2026-11-27 (63 bars); S1[2026-08-26→2026-09-24] low=2026-09-18@118.6300; S2[2026-09-25→2026-10-28] low=2026-10-01@117.9600; S3[2026-10-29→2026-11-27] low=2026-11-06@130.3400 | lows=[118.62999725341797, 117.95999908447266, 130.33999633789062] span=10.50% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.514983580133124 wick_frac=0.48501641986687605 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-20:RED:body=-0.3400:wick=3.4100; 2026-11-23:RED:body=-0.2900:wick=1.7300; 2026-11-24:GREEN:body=+1.5600:wick=2.0700; 2026-11-25:GREEN:body=+0.7600:wick=2.8200; 2026-11-27:GREEN:body=+1.4800:wick=0.3300 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=32.6 (current export asof; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.5 (current export; earnings_date=11/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 2807.16 | **NEUTRAL** |
| `B04_income` | 277.26 | **GOOD** |
| `B05_profit_margin` | 9.88 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 144.79 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=144.79 vs prior_export=144.79 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 1.29 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 10.11 | **GOOD** |
| `B13_short_float` | 4.09 | **NEUTRAL** |
| `B14_earnings_date` | 11/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=32.6 (this export) | prior_export=32.6 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.5 (this export) | prior_export=1.5 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### SWBI  ·  score **+15**  ·  Aerospace & Defense
price=15.069999694824219  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=51.14 on 2026-11-27; prev RSI=46.62 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 46.62@2026-11-25 → 51.14@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 46.62@2026-11-25 → 51.14@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 46.62@2026-11-25 → 51.14@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=1.280 (G=0.3200 R=0.2500); 2026-11-25:RED:O=14.9300,C=14.6800,body=-0.2500,vol=1071200.0; 2026-11-27:GREEN:O=14.7500,C=15.0700,body=+0.3200,vol=414300.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=0.387 (Gvol=414300 Rvol=1071200); 2026-11-25:RED:O=14.9300,C=14.6800,body=-0.2500,vol=1071200.0; 2026-11-27:GREEN:O=14.7500,C=15.0700,body=+0.3200,vol=414300.0 | **BAD** |
| `A07_rvol` | RVOL=0.536 on 2026-11-27: today_vol=414300 / avg20=772476 (avg window 2026-10-29→2026-11-25, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.022 on 2026-11-27 (price=15.0700, mid=15.0285, upper=16.9375, lower=13.1195; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=15.0700 vs SMA50=14.5308 dist=+3.71% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-27: SMA20=15.0285 SMA50=14.5308 SMA80=14.1581 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-31→2026-11-27 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-03@12.0900; S2[2026-09-30→2026-10-28] low=2026-10-23@13.3200; S3[2026-10-29→2026-11-27] low=2026-11-02@13.1200 | lows=[12.09000015258789, 13.319999694824219, 13.119999885559082] span=10.17% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.6956514527983083 wick_frac=0.30434854720169174 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=0.3048778076673028 wick_frac=0.6951221923326971 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.279998779296875 need>1.4; red_wick_gt_green=True 5d trail=2026-11-20:RED:body=-0.2600:wick=0.7200; 2026-11-23:GREEN:body=+0.3900:wick=0.3000; 2026-11-24:RED:body=-0.5100:wick=0.1700; 2026-11-25:RED:body=-0.2500:wick=0.5700; 2026-11-27:GREEN:body=+0.3200:wick=0.1400 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=209.09 (current export asof; earnings_date=12/3/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=14.07 (current export; earnings_date=12/3/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 551.35 | **NEUTRAL** |
| `B04_income` | 24.48 | **GOOD** |
| `B05_profit_margin` | 4.44 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 17.25 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=17.25 vs prior_export=17.25 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 1.0 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.3 | **GOOD** |
| `B13_short_float` | 3.58 | **NEUTRAL** |
| `B14_earnings_date` | 12/3/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=209.09 (this export) | prior_export=209.09 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=14.07 (this export) | prior_export=14.07 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### ZTO  ·  score **+15**  ·  Integrated Freight & Logistics
price=20.399999618530273  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=52.40 on 2026-11-27; prev RSI=40.55 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 40.55@2026-11-25 → 52.40@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 40.55@2026-11-25 → 52.40@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 40.55@2026-11-25 → 52.40@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=1.400 (G=0.1400 R=0.1000); 2026-11-25:GREEN:O=19.4900,C=19.6300,body=+0.1400,vol=10876400.0; 2026-11-27:RED:O=20.5000,C=20.4000,body=-0.1000,vol=5379100.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=2.022 (Gvol=10876400 Rvol=5379100); 2026-11-25:GREEN:O=19.4900,C=19.6300,body=+0.1400,vol=10876400.0; 2026-11-27:RED:O=20.5000,C=20.4000,body=-0.1000,vol=5379100.0 | **GOOD** |
| `A07_rvol` | RVOL=1.617 on 2026-11-27: today_vol=5379100 / avg20=3326851 (avg window 2026-10-29→2026-11-25, excludes asof) | **GOOD** |
| `A08_bollinger_position` | pos=0.089 on 2026-11-27 (price=20.4000, mid=20.3355, upper=21.0579, lower=19.6131; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=20.4000 vs SMA50=20.0834 dist=+1.58% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=20.34_50=20.08_80=20.83 on 2026-11-27: SMA20=20.3355 SMA50=20.0834 SMA80=20.8266 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-26→2026-11-27 (63 bars); S1[2026-08-26→2026-09-24] low=2026-09-21@18.9530; S2[2026-09-25→2026-10-28] low=2026-09-29@19.3350; S3[2026-10-29→2026-11-27] low=2026-11-24@18.6500 | lows=[18.952999114990234, 19.334999084472656, 18.649999618530273] span=3.67% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.3733317057291667 wick_frac=0.6266682942708334 | **BAD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=0.3225804466867655 wick_frac=0.6774195533132344 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.3999885559518588 need>1.4; red_wick_gt_green=False 5d trail=2026-11-20:RED:body=-0.2300:wick=0.1050; 2026-11-23:GREEN:body=+0.0500:wick=0.3050; 2026-11-24:GREEN:body=+0.2500:wick=0.5250; 2026-11-25:GREEN:body=+0.1400:wick=0.2350; 2026-11-27:RED:body=-0.1000:wick=0.2100 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=2.3 (current export asof; earnings_date=11/17/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.92 (current export; earnings_date=11/17/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 8232.41 | **NEUTRAL** |
| `B04_income` | 1502.74 | **GOOD** |
| `B05_profit_margin` | 18.25 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 27.32 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=27.32 vs prior_export=27.32 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 1.65 | **GOOD** |
| `B10_insider_transactions` | nan | **NEUTRAL** |
| `B11_insider_tx_delta` | n/a (now=nan, prior_export_date=2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 8.46 | **GOOD** |
| `B13_short_float` | 1.95 | **NEUTRAL** |
| `B14_earnings_date` | 11/17/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=2.3 (this export) | prior_export=2.3 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.92 (this export) | prior_export=2.92 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### BSX  ·  score **+15**  ·  Medical Devices
price=45.25  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=55.83 on 2026-11-27; prev RSI=55.34 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 55.34@2026-11-25 → 55.83@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 55.34@2026-11-25 → 55.83@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 55.34@2026-11-25 → 55.83@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=7.400 (G=1.1100 R=0.1500); 2026-11-25:GREEN:O=44.0100,C=45.1200,body=+1.1100,vol=14156800.0; 2026-11-27:RED:O=45.4000,C=45.2500,body=-0.1500,vol=5690400.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=2.488 (Gvol=14156800 Rvol=5690400); 2026-11-25:GREEN:O=44.0100,C=45.1200,body=+1.1100,vol=14156800.0; 2026-11-27:RED:O=45.4000,C=45.2500,body=-0.1500,vol=5690400.0 | **GOOD** |
| `A07_rvol` | RVOL=0.323 on 2026-11-27: today_vol=5690400 / avg20=17608576 (avg window 2026-10-29→2026-11-25, excludes asof) | **BAD** |
| `A08_bollinger_position` | pos=0.620 on 2026-11-27 (price=45.2500, mid=43.8785, upper=46.0903, lower=41.6667; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=45.2500 vs SMA50=43.8492 dist=+3.19% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=43.88_50=43.85_80=45.42 on 2026-11-27: SMA20=43.8785 SMA50=43.8492 SMA80=45.4220 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-31→2026-11-27 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-21@42.7200; S2[2026-09-30→2026-10-28] low=2026-10-28@39.5700; S3[2026-10-29→2026-11-27] low=2026-10-29@41.6750 | lows=[42.720001220703125, 39.56999969482422, 41.67499923706055] span=7.96% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.518692021932733 wick_frac=0.48130797806726705 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=0.17241500267466436 wick_frac=0.8275849973253356 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=7.399928793042063 need>1.4; red_wick_gt_green=False 5d trail=2026-11-20:RED:body=-0.7900:wick=0.5200; 2026-11-23:GREEN:body=+0.1600:wick=0.5600; 2026-11-24:GREEN:body=+2.2200:wick=0.7500; 2026-11-25:GREEN:body=+1.1100:wick=1.0300; 2026-11-27:RED:body=-0.1500:wick=0.7200 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=0.43 (current export asof; earnings_date=10/28/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.99 (current export; earnings_date=10/28/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 21069.0 | **NEUTRAL** |
| `B04_income` | 3502.0 | **GOOD** |
| `B05_profit_margin` | 16.62 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 49.93 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=49.93 vs prior_export=49.93 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 1.82 | **GOOD** |
| `B10_insider_transactions` | 2.13 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=2.13 vs prior=2.13 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 1.8 | **GOOD** |
| `B13_short_float` | 2.16 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=0.43 (this export) | prior_export=0.43 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.99 (this export) | prior_export=0.99 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### HGTY  ·  score **+15**  ·  Insurance - Property & Casualty
price=16.440000534057617  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=58.01 on 2026-11-27; prev RSI=60.15 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 60.15@2026-11-25 → 58.01@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 60.15@2026-11-25 → 58.01@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 60.15@2026-11-25 → 58.01@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=2.357 (G=0.3300 R=0.1400); 2026-11-25:GREEN:O=16.2500,C=16.5800,body=+0.3300,vol=865400.0; 2026-11-27:RED:O=16.5800,C=16.4400,body=-0.1400,vol=177600.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=4.873 (Gvol=865400 Rvol=177600); 2026-11-25:GREEN:O=16.2500,C=16.5800,body=+0.3300,vol=865400.0; 2026-11-27:RED:O=16.5800,C=16.4400,body=-0.1400,vol=177600.0 | **GOOD** |
| `A07_rvol` | RVOL=0.147 on 2026-11-27: today_vol=177600 / avg20=1208540 (avg window 2026-10-29→2026-11-25, excludes asof) | **BAD** |
| `A08_bollinger_position` | pos=-0.103 on 2026-11-27 (price=16.4400, mid=16.6155, upper=18.3221, lower=14.9089; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=16.4400 vs SMA50=14.6924 dist=+11.89% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-27: SMA20=16.6155 SMA50=14.6924 SMA80=13.5817 | **GOOD** |
| `A11_three_section_lows` | window=2026-07-10→2026-11-27 (63 bars); S1[2026-07-10→2026-08-12] low=2026-07-23@11.2500; S2[2026-08-13→2026-10-28] low=2026-08-19@12.7000; S3[2026-10-29→2026-11-27] low=2026-10-29@15.3000 | lows=[11.25, 12.699999809265137, 15.300000190734863] span=36.00% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.5999986128402442 wick_frac=0.4000013871597557 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=0.42424067277403693 wick_frac=0.575759327225963 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=2.3571525885558584 need>1.4; red_wick_gt_green=True 5d trail=2026-11-20:RED:body=-0.0600:wick=0.5050; 2026-11-23:GREEN:body=+0.0800:wick=0.3800; 2026-11-24:GREEN:body=+0.1700:wick=0.1800; 2026-11-25:GREEN:body=+0.3300:wick=0.2200; 2026-11-27:RED:body=-0.1400:wick=0.1900 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=834.58 (current export asof; earnings_date=11/3/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=4.5 (current export; earnings_date=11/3/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 1378.22 | **NEUTRAL** |
| `B04_income` | 6.71 | **GOOD** |
| `B05_profit_margin` | 0.49 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 17.57 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=17.57 vs prior_export=17.57 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 2.5 | **GOOD** |
| `B10_insider_transactions` | -67.66 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-67.66 vs prior=-67.66 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 7.1 | **GOOD** |
| `B13_short_float` | 0.9 | **NEUTRAL** |
| `B14_earnings_date` | 11/3/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=834.58 (this export) | prior_export=834.58 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=4.5 (this export) | prior_export=4.5 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### REZI  ·  score **+15**  ·  Industrial Distribution
price=22.770000457763672  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=63.28 on 2026-11-27; prev RSI=61.86 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 61.86@2026-11-25 → 63.28@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 61.86@2026-11-25 → 63.28@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 61.86@2026-11-25 → 63.28@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.3100 R=0.0000); 2026-11-25:GREEN:O=21.3600,C=22.4400,body=+1.0800,vol=1200500.0; 2026-11-27:GREEN:O=22.5400,C=22.7700,body=+0.2300,vol=496700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=99.000 (Gvol=1697200 Rvol=0); 2026-11-25:GREEN:O=21.3600,C=22.4400,body=+1.0800,vol=1200500.0; 2026-11-27:GREEN:O=22.5400,C=22.7700,body=+0.2300,vol=496700.0 | **GOOD** |
| `A07_rvol` | RVOL=0.271 on 2026-11-27: today_vol=496700 / avg20=1834700 (avg window 2026-10-29→2026-11-25, excludes asof) | **BAD** |
| `A08_bollinger_position` | pos=0.726 on 2026-11-27 (price=22.7700, mid=20.8800, upper=23.4850, lower=18.2750; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=22.7700 vs SMA50=19.1650 dist=+18.81% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=20.88_50=19.16_80=19.98 on 2026-11-27: SMA20=20.8800 SMA50=19.1650 SMA80=19.9828 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-26→2026-11-27 (63 bars); S1[2026-08-26→2026-09-24] low=2026-09-24@18.1400; S2[2026-09-25→2026-10-28] low=2026-10-16@16.3400; S3[2026-10-29→2026-11-27] low=2026-10-29@18.2600 | lows=[18.139999389648438, 16.34000015258789, 18.260000228881836] span=11.75% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.6227046099795199 wick_frac=0.37729539002048 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-20:RED:body=-0.6000:wick=0.6200; 2026-11-23:GREEN:body=+0.5100:wick=0.7300; 2026-11-24:GREEN:body=+0.3500:wick=0.2900; 2026-11-25:GREEN:body=+1.0800:wick=0.4400; 2026-11-27:GREEN:body=+0.2300:wick=0.2000 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=55.04 (current export asof; earnings_date=11/10/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=2.02 (current export; earnings_date=11/10/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 6515.0 | **NEUTRAL** |
| `B04_income` | 240.0 | **GOOD** |
| `B05_profit_margin` | 3.68 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 27.8 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=27.8 vs prior_export=27.8 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 1.43 | **GOOD** |
| `B10_insider_transactions` | 0.22 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.22 vs prior=0.22 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 5.39 | **GOOD** |
| `B13_short_float` | 5.22 | **NEUTRAL** |
| `B14_earnings_date` | 11/10/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=55.04 (this export) | prior_export=55.04 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=2.02 (this export) | prior_export=2.02 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### RF  ·  score **+15**  ·  Banks - Regional
price=28.100000381469727  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=50.56 on 2026-11-27; prev RSI=47.09 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 47.09@2026-11-25 → 50.56@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | cross_up | RSI 47.09@2026-11-25 → 50.56@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **GOOD** |
| `A04_rsi_cross_70` | below | RSI 47.09@2026-11-25 → 50.56@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=15.750 (G=0.6300 R=0.0400); 2026-11-25:GREEN:O=27.1500,C=27.7800,body=+0.6300,vol=11556100.0; 2026-11-27:RED:O=28.1400,C=28.1000,body=-0.0400,vol=5631800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=2.052 (Gvol=11556100 Rvol=5631800); 2026-11-25:GREEN:O=27.1500,C=27.7800,body=+0.6300,vol=11556100.0; 2026-11-27:RED:O=28.1400,C=28.1000,body=-0.0400,vol=5631800.0 | **GOOD** |
| `A07_rvol` | RVOL=0.539 on 2026-11-27: today_vol=5631800 / avg20=10456150 (avg window 2026-10-29→2026-11-25, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.105 on 2026-11-27 (price=28.1000, mid=28.2385, upper=29.5583, lower=26.9187; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=28.1000 vs SMA50=27.8478 dist=+0.91% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=28.24_50=27.85_80=28.84 on 2026-11-27: SMA20=28.2385 SMA50=27.8478 SMA80=28.8425 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-31→2026-11-27 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-29@26.7420; S2[2026-09-30→2026-10-28] low=2026-10-01@26.1400; S3[2026-10-29→2026-11-27] low=2026-11-20@26.5800 | lows=[26.742000579833984, 26.139999389648438, 26.579999923706055] span=2.30% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.7590375012351807 wick_frac=0.2409624987648193 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=0.13792717897450738 wick_frac=0.8620728210254927 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=15.750417242859186 need>1.4; red_wick_gt_green=True 5d trail=2026-11-20:RED:body=-0.8000:wick=0.3300; 2026-11-23:RED:body=-0.0600:wick=0.4700; 2026-11-24:GREEN:body=+0.1900:wick=0.3600; 2026-11-25:GREEN:body=+0.6300:wick=0.2000; 2026-11-27:RED:body=-0.0400:wick=0.2500 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=9.72 (current export asof; earnings_date=10/16/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.13 (current export; earnings_date=10/16/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 9628.0 | **NEUTRAL** |
| `B04_income` | 2213.0 | **GOOD** |
| `B05_profit_margin` | 22.99 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 31.01 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=31.01 vs prior_export=31.01 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 2.72 | **NEUTRAL** |
| `B10_insider_transactions` | -0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.0 vs prior=-0.0 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.48 | **GOOD** |
| `B13_short_float` | 7.59 | **NEUTRAL** |
| `B14_earnings_date` | 10/16/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=9.72 (this export) | prior_export=9.72 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.13 (this export) | prior_export=0.13 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### FE  ·  score **+15**  ·  Utilities - Regulated Electric
price=47.34000015258789  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=56.15 on 2026-11-27; prev RSI=59.74 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 59.74@2026-11-25 → 56.15@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 59.74@2026-11-25 → 56.15@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 59.74@2026-11-25 → 56.15@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=1.789 (G=0.3400 R=0.1900); 2026-11-25:GREEN:O=47.2800,C=47.6200,body=+0.3400,vol=4215500.0; 2026-11-27:RED:O=47.5300,C=47.3400,body=-0.1900,vol=1856000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=2.271 (Gvol=4215500 Rvol=1856000); 2026-11-25:GREEN:O=47.2800,C=47.6200,body=+0.3400,vol=4215500.0; 2026-11-27:RED:O=47.5300,C=47.3400,body=-0.1900,vol=1856000.0 | **GOOD** |
| `A07_rvol` | RVOL=0.379 on 2026-11-27: today_vol=1856000 / avg20=4898008 (avg window 2026-10-29→2026-11-25, excludes asof) | **BAD** |
| `A08_bollinger_position` | pos=0.297 on 2026-11-27 (price=47.3400, mid=47.0945, upper=47.9200, lower=46.2690; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=47.3400 vs SMA50=45.7712 dist=+3.43% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=47.09_50=45.77_80=46.05 on 2026-11-27: SMA20=47.0945 SMA50=45.7712 SMA80=46.0543 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-31→2026-11-27 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-28@42.6700; S2[2026-09-30→2026-10-28] low=2026-10-01@42.7100; S3[2026-10-29→2026-11-27] low=2026-11-06@45.8200 | lows=[42.66999816894531, 42.709999084472656, 45.81999969482422] span=7.38% rising_lows=True flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.6071416407245183 wick_frac=0.3928583592754818 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=0.49999498067560105 wick_frac=0.5000050193243989 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=1.7894874214467846 need>1.4; red_wick_gt_green=True 5d trail=2026-11-20:RED:body=-0.4200:wick=0.6700; 2026-11-23:GREEN:body=+0.5400:wick=0.2500; 2026-11-24:RED:body=-0.1700:wick=0.5500; 2026-11-25:GREEN:body=+0.3400:wick=0.2200; 2026-11-27:RED:body=-0.1900:wick=0.1900 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=8.88 (current export asof; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=8.42 (current export; earnings_date=10/27/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 16234.0 | **NEUTRAL** |
| `B04_income` | 1201.0 | **GOOD** |
| `B05_profit_margin` | 7.4 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 51.73 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=51.73 vs prior_export=51.73 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 1.95 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.53 | **GOOD** |
| `B13_short_float` | 5.62 | **NEUTRAL** |
| `B14_earnings_date` | 10/27/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=8.88 (this export) | prior_export=8.88 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=8.42 (this export) | prior_export=8.42 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### TRIN  ·  score **+15**  ·  Asset Management
price=17.469999313354492  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=53.88 on 2026-11-27; prev RSI=51.01 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 51.01@2026-11-25 → 53.88@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 51.01@2026-11-25 → 53.88@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 51.01@2026-11-25 → 53.88@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=3.625 (G=0.2900 R=0.0800); 2026-11-25:GREEN:O=17.0200,C=17.3100,body=+0.2900,vol=1157300.0; 2026-11-27:RED:O=17.5500,C=17.4700,body=-0.0800,vol=633800.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=1.826 (Gvol=1157300 Rvol=633800); 2026-11-25:GREEN:O=17.0200,C=17.3100,body=+0.2900,vol=1157300.0; 2026-11-27:RED:O=17.5500,C=17.4700,body=-0.0800,vol=633800.0 | **GOOD** |
| `A07_rvol` | RVOL=0.665 on 2026-11-27: today_vol=633800 / avg20=953151 (avg window 2026-10-29→2026-11-25, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.045 on 2026-11-27 (price=17.4700, mid=17.4315, upper=18.2898, lower=16.5732; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=17.4700 vs SMA50=17.2090 dist=+1.52% | **GOOD** |
| `A10_sma20_50_80_stack` | mixed_20=17.43_50=17.21_80=17.57 on 2026-11-27: SMA20=17.4315 SMA50=17.2090 SMA80=17.5712 | **NEUTRAL** |
| `A11_three_section_lows` | window=2026-08-31→2026-11-27 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-25@17.3450; S2[2026-09-30→2026-10-28] low=2026-10-19@15.7450; S3[2026-10-29→2026-11-27] low=2026-11-20@16.6100 | lows=[17.344999313354492, 15.744999885559082, 16.610000610351562] span=10.16% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.8529378765609398 wick_frac=0.14706212343906025 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=0.42105527335515086 wick_frac=0.5789447266448491 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=3.624991059294757 need>1.4; red_wick_gt_green=False 5d trail=2026-11-20:RED:body=-0.1600:wick=0.2150; 2026-11-23:DOJI:body=+0.0000:wick=0.3450; 2026-11-24:GREEN:body=+0.0600:wick=0.2700; 2026-11-25:GREEN:body=+0.2900:wick=0.0500; 2026-11-27:RED:body=-0.0800:wick=0.1100 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=0.42 (current export asof; earnings_date=11/4/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=4.78 (current export; earnings_date=11/4/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 311.92 | **NEUTRAL** |
| `B04_income` | 160.62 | **GOOD** |
| `B05_profit_margin` | 51.49 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 19.0 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=19.0 vs prior_export=19.0 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 1.6 | **GOOD** |
| `B10_insider_transactions` | 0.18 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.18 vs prior=0.18 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | nan | **NEUTRAL** |
| `B13_short_float` | 5.31 | **NEUTRAL** |
| `B14_earnings_date` | 11/4/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=0.42 (this export) | prior_export=0.42 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=4.78 (this export) | prior_export=4.78 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### DSGX  ·  score **+15**  ·  Software - Application
price=92.2300033569336  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=54.69 on 2026-11-27; prev RSI=53.51 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 53.51@2026-11-25 → 54.69@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 53.51@2026-11-25 → 54.69@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 53.51@2026-11-25 → 54.69@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=3.250 (G=1.0400 R=0.3200); 2026-11-25:GREEN:O=90.8200,C=91.8600,body=+1.0400,vol=469900.0; 2026-11-27:RED:O=92.5500,C=92.2300,body=-0.3200,vol=188700.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=2.490 (Gvol=469900 Rvol=188700); 2026-11-25:GREEN:O=90.8200,C=91.8600,body=+1.0400,vol=469900.0; 2026-11-27:RED:O=92.5500,C=92.2300,body=-0.3200,vol=188700.0 | **GOOD** |
| `A07_rvol` | RVOL=0.513 on 2026-11-27: today_vol=188700 / avg20=367504 (avg window 2026-10-29→2026-11-25, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=-0.121 on 2026-11-27 (price=92.2300, mid=92.7510, upper=97.0433, lower=88.4587; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=92.2300 vs SMA50=87.4255 dist=+5.50% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-27: SMA20=92.7510 SMA50=87.4255 SMA80=83.8244 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-26→2026-11-27 (63 bars); S1[2026-08-26→2026-09-24] low=2026-09-10@70.5500; S2[2026-09-25→2026-10-28] low=2026-09-28@75.5700; S3[2026-10-29→2026-11-27] low=2026-11-03@87.7100 | lows=[70.55000305175781, 75.56999969482422, 87.70999908447266] span=24.32% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.4482763156596632 wick_frac=0.5517236843403368 | **BAD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=0.2147652037665709 wick_frac=0.7852347962334291 | **GOOD** |
| `A15_tape_recovery_setup` | body_rg_2d=3.250005960470162 need>1.4; red_wick_gt_green=True 5d trail=2026-11-20:RED:body=-0.7100:wick=1.3400; 2026-11-23:GREEN:body=+0.4600:wick=0.7300; 2026-11-24:GREEN:body=+1.0900:wick=0.9600; 2026-11-25:GREEN:body=+1.0400:wick=1.2800; 2026-11-27:RED:body=-0.3200:wick=1.1700 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=3.07 (current export asof; earnings_date=12/2/2026 4:30:00 PM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=0.83 (current export; earnings_date=12/2/2026 4:30:00 PM) | **GOOD** |
| `B03_sales` | 775.17 | **NEUTRAL** |
| `B04_income` | 188.01 | **GOOD** |
| `B05_profit_margin` | 24.25 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 102.62 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=102.62 vs prior_export=102.62 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 1.29 | **GOOD** |
| `B10_insider_transactions` | 0.0 | **NEUTRAL** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.0 vs prior=0.0 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 6.01 | **GOOD** |
| `B13_short_float` | 1.31 | **NEUTRAL** |
| `B14_earnings_date` | 12/2/2026 4:30:00 PM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=3.07 (this export) | prior_export=3.07 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=0.83 (this export) | prior_export=0.83 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### EL  ·  score **+15**  ·  Household & Personal Products
price=112.0199966430664  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=58.99 on 2026-11-27; prev RSI=55.74 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 55.74@2026-11-25 → 58.99@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 55.74@2026-11-25 → 58.99@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 55.74@2026-11-25 → 58.99@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=6.0000 R=0.0000); 2026-11-25:GREEN:O=106.6300,C=109.6100,body=+2.9800,vol=3867200.0; 2026-11-27:GREEN:O=109.0000,C=112.0200,body=+3.0200,vol=2221200.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=99.000 (Gvol=6088400 Rvol=0); 2026-11-25:GREEN:O=106.6300,C=109.6100,body=+2.9800,vol=3867200.0; 2026-11-27:GREEN:O=109.0000,C=112.0200,body=+3.0200,vol=2221200.0 | **GOOD** |
| `A07_rvol` | RVOL=0.550 on 2026-11-27: today_vol=2221200 / avg20=4038793 (avg window 2026-10-29→2026-11-25, excludes asof) | **NEUTRAL** |
| `A08_bollinger_position` | pos=0.483 on 2026-11-27 (price=112.0200, mid=108.1115, upper=116.2052, lower=100.0178; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=112.0200 vs SMA50=103.1928 dist=+8.55% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-27: SMA20=108.1115 SMA50=103.1928 SMA80=100.5506 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-31→2026-11-27 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-28@91.6400; S2[2026-09-30→2026-10-28] low=2026-10-01@88.6800; S3[2026-10-29→2026-11-27] low=2026-11-20@99.2200 | lows=[91.63999938964844, 88.68000030517578, 99.22000122070312] span=11.89% rising_lows=False flatish(≤12%)=True | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.6949297939624322 wick_frac=0.3050702060375678 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-20:RED:body=-1.7800:wick=2.4900; 2026-11-23:GREEN:body=+1.7500:wick=2.8500; 2026-11-24:GREEN:body=+4.6000:wick=1.4500; 2026-11-25:GREEN:body=+2.9800:wick=2.9300; 2026-11-27:GREEN:body=+3.0200:wick=0.3900 | **GOOD** |
| `B01_eps_surprise` | EPS surprise=41.87 (current export asof; earnings_date=11/2/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=1.7 (current export; earnings_date=11/2/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 15320.0 | **NEUTRAL** |
| `B04_income` | 368.0 | **GOOD** |
| `B05_profit_margin` | 2.4 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 116.73 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=116.73 vs prior_export=116.73 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 2.18 | **GOOD** |
| `B10_insider_transactions` | -0.21 | **BAD** |
| `B11_insider_tx_delta` | delta=0.0 (now=-0.21 vs prior=-0.21 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 0.1 | **GOOD** |
| `B13_short_float` | 2.83 | **NEUTRAL** |
| `B14_earnings_date` | 11/2/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=41.87 (this export) | prior_export=41.87 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=1.7 (this export) | prior_export=1.7 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

### GEHC  ·  score **+15**  ·  Medical Devices
price=84.62000274658203  pair=`2026-11-25→2026-11-27`

| Feature | Value (with dates) | Status |
|---------|--------------------|:------:|
| `A01_rsi_value` | RSI=65.68 on 2026-11-27; prev RSI=62.91 on 2026-11-25 | **NEUTRAL** |
| `A02_rsi_cross_30` | above | RSI 62.91@2026-11-25 → 65.68@2026-11-27 vs 30 | rule: cross_up=GOOD | **NEUTRAL** |
| `A03_rsi_cross_50` | above | RSI 62.91@2026-11-25 → 65.68@2026-11-27 vs 50 | rule: cross_up=GOOD cross_down=BAD | **NEUTRAL** |
| `A04_rsi_cross_70` | below | RSI 62.91@2026-11-25 → 65.68@2026-11-27 vs 70 | rule: cross_down=BAD | **NEUTRAL** |
| `A05_body_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_body_sum/RED_body_sum=99.000 (G=1.9200 R=0.0000); 2026-11-25:GREEN:O=81.9300,C=83.3300,body=+1.4000,vol=2617000.0; 2026-11-27:GREEN:O=84.1000,C=84.6200,body=+0.5200,vol=1313000.0 | **GOOD** |
| `A06_volume_red_green_2day` | STRICT 2-day pair only: 2026-11-25 + 2026-11-27; ratio=GREEN_vol/RED_vol=99.000 (Gvol=3930000 Rvol=0); 2026-11-25:GREEN:O=81.9300,C=83.3300,body=+1.4000,vol=2617000.0; 2026-11-27:GREEN:O=84.1000,C=84.6200,body=+0.5200,vol=1313000.0 | **GOOD** |
| `A07_rvol` | RVOL=0.329 on 2026-11-27: today_vol=1313000 / avg20=3986127 (avg window 2026-10-29→2026-11-25, excludes asof) | **BAD** |
| `A08_bollinger_position` | pos=0.572 on 2026-11-27 (price=84.6200, mid=82.3315, upper=86.3321, lower=78.3309; 20d BB) | **NEUTRAL** |
| `A09_above_sma50` | above=True on 2026-11-27: price=84.6200 vs SMA50=73.7016 dist=+14.81% | **GOOD** |
| `A10_sma20_50_80_stack` | bull_aligned_20>50>80 on 2026-11-27: SMA20=82.3315 SMA50=73.7016 SMA80=72.4236 | **GOOD** |
| `A11_three_section_lows` | window=2026-08-31→2026-11-27 (63 bars); S1[2026-08-31→2026-09-29] low=2026-09-17@62.9950; S2[2026-09-30→2026-10-28] low=2026-10-08@63.3150; S3[2026-10-29→2026-11-27] low=2026-10-29@75.4000 | lows=[62.994998931884766, 63.314998626708984, 75.4000015258789] span=19.69% rising_lows=True flatish(≤12%)=False | **GOOD** |
| `A12_green_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: GREEN body_frac=0.5334115557615141 wick_frac=0.4665884442384859 | **GOOD** |
| `A13_red_body_vs_wick_2day` | pair 2026-11-25+2026-11-27: RED body_frac=nan wick_frac=nan | **NEUTRAL** |
| `A15_tape_recovery_setup` | body_rg_2d=99.0 need>1.4; red_wick_gt_green=True 5d trail=2026-11-20:RED:body=-1.8600:wick=0.9200; 2026-11-23:GREEN:body=+0.6700:wick=0.6100; 2026-11-24:GREEN:body=+1.8000:wick=0.3980; 2026-11-25:GREEN:body=+1.4000:wick=0.8100; 2026-11-27:GREEN:body=+0.5200:wick=0.6800 | **NEUTRAL** |
| `B01_eps_surprise` | EPS surprise=11.28 (current export asof; earnings_date=10/28/2026 8:30:00 AM) | **GOOD** |
| `B02_revenue_surprise` | Revenue surprise=3.02 (current export; earnings_date=10/28/2026 8:30:00 AM) | **GOOD** |
| `B03_sales` | 21637.0 | **NEUTRAL** |
| `B04_income` | 2154.0 | **GOOD** |
| `B05_profit_margin` | 9.96 | **GOOD** |
| `B06_profitable` | True | **GOOD** |
| `B07_target_price` | 88.26 | **NEUTRAL** |
| `B08_target_price_delta` | delta=0.0 (now=88.26 vs prior_export=88.26 on finviz_2026-11-26) | **NEUTRAL** |
| `B09_analyst_recom` | 1.76 | **GOOD** |
| `B10_insider_transactions` | 0.7 | **GOOD** |
| `B11_insider_tx_delta` | delta=0.0 (now=0.7 vs prior=0.7 on finviz_2026-11-26) | **NEUTRAL** |
| `B12_institutional_transactions` | 3.64 | **GOOD** |
| `B13_short_float` | 3.99 | **NEUTRAL** |
| `B14_earnings_date` | 10/28/2026 8:30:00 AM | **NEUTRAL** |
| `B17_eps_surprise_pair` | last2 EPS surprises: current=11.28 (this export) | prior_export=11.28 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |
| `B18_rev_surprise_pair` | last2 Revenue surprises: current=3.02 (this export) | prior_export=3.02 (finviz_2026-11-26) | GOOD if latest beat (and better if both beat) | **GOOD** |

CSV: `data/ab_checklist/2026-11-27_ab_checklist.csv`
Columns: `val_*`, `flag_*`, `status_*`, `pair_day_a`, `pair_day_b`.