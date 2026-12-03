# Paper trading — Futubull-fee simulation

As of **2026-12-02** · $10,000 starting capital per sleeve · fees per `00_grounding/futubull_fees.json`

Latest book **2026-12-02** ranker: **weighted** (green pile liquid=0, need 8).

Sleeves: `{horizon}_top` = top-N overall buys, `{horizon}_size` = top 3 per size bucket. Fill at signal-day close. Sell only after min-hold (1d=1, 3d=3, 1w=5, 2w=10, 1m=21 **trading sessions** — weekends and NYSE holidays do not count) AND the name has left the book.

| Sleeve | Equity | Return | Cash | Open pos | Trades | Fees paid | Realized P/L | Unrealized P/L | Closed win | Open win |
|--------|--------|--------|------|----------|--------|-----------|--------------|----------------|------------|----------|
| 1d_top | $8,423.38 | -15.77% | $8,423.38 | 0 | 712 | $1,534.84 | $-1,576.62 | $+0.00 | 36.0% | — |
| 1d_size | $8,878.68 | -11.21% | $8,878.68 | 0 | 638 | $1,510.58 | $-1,121.32 | $+0.00 | 38.6% | — |
| 3d_top | $8,949.15 | -10.51% | $2,048.33 | 9 | 725 | $1,358.67 | $-1,200.95 | $+150.11 | 34.4% | 55.6% |
| 3d_size | $9,224.87 | -7.75% | $250.82 | 8 | 666 | $1,276.61 | $-894.53 | $+119.40 | 34.0% | 62.5% |
| 1w_top | $9,258.43 | -7.42% | $111.95 | 18 | 584 | $1,038.98 | $-807.34 | $+65.77 | 29.3% | 50.0% |
| 1w_size | $8,960.34 | -10.40% | $195.50 | 13 | 571 | $997.03 | $-1,024.50 | $-15.16 | 31.5% | 53.8% |
| 2w_top | $10,151.67 | +1.52% | $103.74 | 22 | 382 | $554.65 | $-262.93 | $+414.61 | 37.8% | 81.8% |
| 2w_size | $10,566.20 | +5.66% | $60.47 | 20 | 394 | $571.53 | $-98.33 | $+664.53 | 36.4% | 80.0% |
| 1m_top | $9,356.90 | -6.43% | $42.12 | 23 | 265 | $277.29 | $-833.17 | $+190.07 | 38.8% | 34.8% |
| 1m_size | $10,170.39 | +1.70% | $33.18 | 19 | 227 | $322.49 | $-63.68 | $+234.07 | 39.4% | 47.4% |

Equity curves + positions: `dashboard/index.html`
