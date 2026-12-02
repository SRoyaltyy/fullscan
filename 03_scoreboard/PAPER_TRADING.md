# Paper trading — Futubull-fee simulation

As of **2026-12-01** · $10,000 starting capital per sleeve · fees per `00_grounding/futubull_fees.json`

Latest book **2026-12-01** ranker: **weighted** (green pile liquid=0, need 8).

Sleeves: `{horizon}_top` = top-N overall buys, `{horizon}_size` = top 3 per size bucket. Fill at signal-day close. Sell only after min-hold (1d=1, 3d=3, 1w=5, 2w=10, 1m=21 **trading sessions** — weekends and NYSE holidays do not count) AND the name has left the book.

| Sleeve | Equity | Return | Cash | Open pos | Trades | Fees paid | Realized P/L | Unrealized P/L | Closed win | Open win |
|--------|--------|--------|------|----------|--------|-----------|--------------|----------------|------------|----------|
| 1d_top | $8,423.38 | -15.77% | $8,423.38 | 0 | 712 | $1,534.84 | $-1,576.62 | $+0.00 | 36.0% | — |
| 1d_size | $8,878.68 | -11.21% | $8,878.68 | 0 | 638 | $1,510.58 | $-1,121.32 | $+0.00 | 38.6% | — |
| 3d_top | $8,780.66 | -12.19% | $2,048.33 | 9 | 725 | $1,358.67 | $-1,200.95 | $-18.38 | 34.4% | 44.4% |
| 3d_size | $9,132.27 | -8.68% | $214.33 | 9 | 665 | $1,276.20 | $-898.82 | $+31.09 | 33.8% | 66.7% |
| 1w_top | $9,177.47 | -8.23% | $94.69 | 19 | 583 | $1,038.77 | $-807.38 | $-15.15 | 29.1% | 26.3% |
| 1w_size | $8,904.26 | -10.96% | $153.89 | 15 | 569 | $996.54 | $-1,024.85 | $-70.89 | 31.4% | 40.0% |
| 2w_top | $10,012.67 | +0.13% | $103.74 | 22 | 382 | $554.65 | $-262.93 | $+275.60 | 37.8% | 59.1% |
| 2w_size | $10,445.51 | +4.46% | $60.47 | 20 | 394 | $571.53 | $-98.33 | $+543.83 | 36.4% | 70.0% |
| 1m_top | $9,445.21 | -5.55% | $42.12 | 23 | 265 | $277.29 | $-833.17 | $+278.38 | 38.8% | 39.1% |
| 1m_size | $10,112.12 | +1.12% | $33.18 | 19 | 227 | $322.49 | $-63.68 | $+175.80 | 39.4% | 47.4% |

Equity curves + positions: `dashboard/index.html`
