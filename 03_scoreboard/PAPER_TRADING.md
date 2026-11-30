# Paper trading — Futubull-fee simulation

As of **2026-11-30** · $10,000 starting capital per sleeve · fees per `00_grounding/futubull_fees.json`

Latest book **2026-11-30** ranker: **weighted** (green pile liquid=0, need 8).

Sleeves: `{horizon}_top` = top-N overall buys, `{horizon}_size` = top 3 per size bucket. Fill at signal-day close. Sell only after min-hold (1d=1, 3d=3, 1w=5, 2w=10, 1m=21 **trading sessions** — weekends and NYSE holidays do not count) AND the name has left the book.

| Sleeve | Equity | Return | Cash | Open pos | Trades | Fees paid | Realized P/L | Unrealized P/L | Closed win | Open win |
|--------|--------|--------|------|----------|--------|-----------|--------------|----------------|------------|----------|
| 1d_top | $8,423.38 | -15.77% | $8,423.38 | 0 | 712 | $1,534.84 | $-1,576.62 | $+0.00 | 36.0% | — |
| 1d_size | $8,878.68 | -11.21% | $8,878.68 | 0 | 638 | $1,510.58 | $-1,121.32 | $+0.00 | 38.6% | — |
| 3d_top | $8,766.43 | -12.34% | $104.93 | 17 | 717 | $1,344.36 | $-1,239.33 | $+5.75 | 33.7% | 29.4% |
| 3d_size | $9,087.63 | -9.12% | $100.37 | 12 | 662 | $1,274.93 | $-895.47 | $-16.90 | 33.8% | 25.0% |
| 1w_top | $9,186.19 | -8.14% | $94.69 | 19 | 583 | $1,038.77 | $-807.38 | $-6.43 | 29.1% | 26.3% |
| 1w_size | $8,988.75 | -10.11% | $153.89 | 15 | 569 | $996.54 | $-1,024.85 | $+13.60 | 31.4% | 46.7% |
| 2w_top | $10,054.62 | +0.55% | $97.43 | 23 | 381 | $554.56 | $-263.19 | $+317.81 | 37.4% | 73.9% |
| 2w_size | $10,524.59 | +5.25% | $54.16 | 21 | 393 | $571.45 | $-98.59 | $+623.18 | 36.0% | 81.0% |
| 1m_top | $9,430.65 | -5.69% | $42.12 | 23 | 265 | $277.29 | $-833.17 | $+263.82 | 38.8% | 34.8% |
| 1m_size | $10,238.67 | +2.39% | $33.18 | 19 | 227 | $322.49 | $-63.68 | $+302.35 | 39.4% | 52.6% |

Equity curves + positions: `dashboard/index.html`
