# Paper trading — Futubull-fee simulation

As of **2026-12-04** · $10,000 starting capital per sleeve · fees per `00_grounding/futubull_fees.json`

Latest book **2026-12-04** ranker: **weighted** (green pile liquid=0, need 8).

Sleeves: `{horizon}_top` = top-N overall buys, `{horizon}_size` = top 3 per size bucket. Fill at signal-day close. Sell only after min-hold (1d=1, 3d=3, 1w=5, 2w=10, 1m=21 **trading sessions** — weekends and NYSE holidays do not count) AND the name has left the book.

| Sleeve | Equity | Return | Cash | Open pos | Trades | Fees paid | Realized P/L | Unrealized P/L | Closed win | Open win |
|--------|--------|--------|------|----------|--------|-----------|--------------|----------------|------------|----------|
| 1d_top | $8,381.62 | -16.18% | $156.29 | 5 | 727 | $1,579.30 | $-1,604.41 | $-13.97 | 36.0% | 0.0% |
| 1d_size | $8,835.06 | -11.65% | $71.81 | 5 | 653 | $1,556.16 | $-1,150.65 | $-14.30 | 38.6% | 0.0% |
| 3d_top | $8,812.47 | -11.88% | $112.41 | 14 | 748 | $1,408.40 | $-1,127.13 | $-60.39 | 35.1% | 21.4% |
| 3d_size | $9,070.06 | -9.30% | $356.42 | 12 | 686 | $1,320.46 | $-912.17 | $-17.77 | 34.7% | 25.0% |
| 1w_top | $9,031.78 | -9.68% | $190.96 | 18 | 608 | $1,081.28 | $-908.31 | $-59.90 | 29.5% | 38.9% |
| 1w_size | $9,089.11 | -9.11% | $131.73 | 12 | 584 | $1,025.60 | $-1,143.57 | $+232.68 | 32.2% | 66.7% |
| 2w_top | $10,158.41 | +1.58% | $123.34 | 21 | 413 | $620.05 | $+229.09 | $-70.67 | 41.3% | 38.1% |
| 2w_size | $10,670.97 | +6.71% | $140.51 | 17 | 413 | $606.11 | $+697.72 | $-26.75 | 38.4% | 47.1% |
| 1m_top | $9,369.31 | -6.31% | $126.70 | 23 | 285 | $318.10 | $-597.02 | $-33.68 | 39.7% | 17.4% |
| 1m_size | $10,228.50 | +2.28% | $345.42 | 17 | 243 | $357.37 | $+248.11 | $-19.61 | 39.8% | 23.5% |

Equity curves + positions: `dashboard/index.html`
