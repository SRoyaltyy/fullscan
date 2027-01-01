# Boring winners — book × mine overlay

Starts from the **same 1d BUY list** the Top Gainer As-Of walk uses, then overlays the fixed FEATURE_MINE stacks. Equal-weight, close-to-close, clip ±30 on the book line. Per-name 1d/2d/3d/1w are raw.

**2027-01-01 is this morning's live book.** 1d/2d are blank until later tapes. Buys/sells vs yesterday are the eval.

## How a seat is won

1. **Keep** a 1d BUY name that is not fade. Prefer a named mine stack.
2. **Drop** a 1d BUY name that printed fade / first_crack.
3. **Swap** a stack-less book name for a gated extra with a named stack.
4. **Add** at most 5 extras the book missed — only if they pass the BUY floor (`mcap ≥ $400M`, `ADV ≥ 500k`, not micro) and print a named stack. Extras also honor the book's 4/sector, 3/industry, 4 large/mega caps.
5. **Paint** every seat with the 12 as-of cameras, 6 coaches, 🔵🚨⚪ marks, Cond, and hall-pass — same board as Top Gainer As-Of.
6. **Short** is book SELL ∩ fade, not the raw fade dump.

Mine-only 25-seat fill is kept as a comparison column. It is not the live book.

## Edges the overlay prefers

| priority | stack | mine-board 1d | role |
|---:|---|---|---|
| 1 | `hot+ab+peer` | 70.6% hit · +3.14 mean · n=51 | scalp, if the book or a gated extra has it |
| 2 | `steady+blue` | 52.0% hit · +9.54 mean · n=1394 | core swing |
| 3 | `blue+white` | 49.4% hit · +10.48 mean · n=1246 | white only with blue |
| 4 | `blue` | 57.7% hit · +4.46 mean · n=3387 | baseline |
| 5 | `ab AND peer` | ~65% hit · ~+1 mean | modest fill |
| 6 | `alarm AND NOT white` | 47.7% hit · +2.27 mean | rebound |
| 7 | `rsi=oversold` / `gap=down` | low hit · huge mean | extras only if mine_score ≥ 3 |
| short | book SELL ∩ `fade` | 38.2% hit · −0.72 mean | short only |

Never seated as a long: white alone, fade, `ab OR peer` dump, `join AND Band` alphabet dump, micro / sub-$400M extras.
Thin 1d BUY mornings stay thin — we do not force 25 junk seats. A cameras print from **2026-08-20**. Panel yfinance 1d is settled through **2026-08-20**; later days use the next Finviz tape (`Price`/`Price`, else `Change%`). The parquet is not rebuilt.

Per-day files: `03_scoreboard/boring_winners/<date>.md` · today also at `01_daily/<date>_boring_winners.md` and `latest_boring_winners.md`.

## Daily book returns

| date | stacks | n | keep | add | drop | overlay 1d | book BUY 1d | mine-only 1d | uni med | 2d | W | L |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-08-13 | `rsi_oversold+gap_down` | 25 | 25 | 0 | 0 | +2.00 | +2.00 | +3.37 | +0.00 | +3.47 | 9 | 8 |
| 2026-08-14 | `steady_blue+blue_white` | 25 | 25 | 0 | 0 | +0.52 | +0.52 | +1.58 | -0.23 | -0.86 | 10 | 7 |
| 2026-08-17 | `steady_blue+blue_white` | 23 | 23 | 0 | 2 | -1.56 | -1.59 | -2.15 | -0.59 | +0.48 | 10 | 13 |
| 2026-08-18 | `alarm_rebound` | 22 | 17 | 5 | 8 | +2.32 | +2.07 | -0.74 | +0.88 | +1.68 | 20 | 2 |
| 2026-08-19 | `steady_blue+blue+alarm_rebound` | 25 | 24 | 1 | 1 | -0.64 | -0.78 | -0.99 | -0.97 | -0.42 | 6 | 18 |
| 2026-08-20 | `steady_blue+blue_white+blue+hot_ab_peer` | 17 | 15 | 2 | 0 | +0.93 | +1.21 | +1.16 | +0.72 | +0.29 | 9 | 8 |
| 2026-08-21 | `hot_ab_peer+steady_blue+blue_white+blue+ab_and_peer` | 24 | 22 | 2 | 3 | -0.41 | -0.74 | +0.69 | -0.36 | -0.04 | 11 | 12 |
| 2026-08-27 | `steady_blue+blue_white+ab_and_peer+hot_ab_peer` | 19 | 16 | 3 | 9 | -0.13 | -0.27 | +1.13 | -0.13 | -1.15 | 8 | 11 |
| 2026-08-30 | `steady_blue+ab_and_peer+alarm_rebound+hot_ab_peer` | 25 | 20 | 5 | 5 | +0.14 | +0.06 | -0.10 | +0.00 | -0.62 | 7 | 6 |
| 2026-08-31 | `hot_ab_peer+steady_blue+blue` | 12 | 10 | 2 | 0 | -0.33 | -0.48 | -0.08 | -0.80 | -1.27 | 5 | 7 |
| 2026-09-01 | `steady_blue+blue+ab_and_peer` | 11 | 10 | 1 | 0 | -1.01 | -1.01 | -0.64 | -1.04 | -0.60 | 2 | 9 |
| 2026-09-02 | `hot_ab_peer+blue` | 13 | 10 | 3 | 0 | +0.08 | +0.41 | -0.29 | +0.75 | -0.77 | 7 | 5 |
| 2026-09-03 | `hot_ab_peer+blue_white+blue` | 12 | 8 | 4 | 0 | +0.04 | -0.11 | -0.54 | +0.40 | -0.65 | 4 | 7 |
| 2026-09-04 | `hot_ab_peer+blue_white+ab_and_peer` | 16 | 16 | 0 | 0 | -1.47 | -1.47 | -0.55 | +0.11 | -1.47 | 3 | 13 |
| 2026-09-06 | `hot_ab_peer+blue_white+ab_and_peer` | 12 | 8 | 4 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | -0.14 | 0 | 0 |
| 2026-09-07 | `blue_white+hot_ab_peer` | 11 | 6 | 5 | 0 | +0.33 | -0.66 | -0.13 | +0.00 | -0.35 | 5 | 3 |
| 2026-09-08 | `hot_ab_peer+blue` | 6 | 1 | 5 | 0 | -3.94 | -2.55 | -2.69 | -2.39 | -3.91 | 0 | 6 |
| 2026-09-09 | `blue` | 13 | 9 | 4 | 0 | -1.33 | -1.24 | -0.41 | -1.38 | -1.14 | 4 | 9 |
| 2026-09-10 | `blue+hot_ab_peer` | 6 | 1 | 5 | 0 | +0.04 | +0.94 | +0.41 | +0.57 | +0.04 | 4 | 2 |
| 2026-09-11 | `blue_white+blue+hot_ab_peer` | 6 | 2 | 4 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-09-12 | `hot_ab_peer+blue_white` | 6 | 5 | 1 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | -4.92 | 0 | 0 |
| 2026-09-13 | `hot_ab_peer+blue_white` | 10 | 8 | 2 | 0 | +1.80 | +2.88 | -1.41 | +0.00 | -0.89 | 5 | 5 |
| 2026-09-14 | `blue` | 5 | 1 | 4 | 0 | +0.97 | +1.95 | -1.57 | -1.12 | -0.72 | 2 | 3 |
| 2026-09-15 | `blue+hot_ab_peer` | 12 | 8 | 4 | 0 | -0.98 | -0.73 | -1.52 | -0.54 | +1.75 | 3 | 9 |
| 2026-09-16 | `hot_ab_peer+blue_white+blue` | 13 | 12 | 1 | 0 | -0.43 | -0.68 | +1.85 | +0.78 | -2.02 | 5 | 8 |
| 2026-09-17 | `hot_ab_peer+blue_white+ab_and_peer` | 17 | 17 | 0 | 0 | -1.64 | -1.64 | -1.10 | -0.67 | -1.64 | 4 | 13 |
| 2026-09-18 | `hot_ab_peer+blue_white+ab_and_peer` | 14 | 14 | 0 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +2.07 | 0 | 0 |
| 2026-09-20 | `hot_ab_peer+blue_white` | 13 | 8 | 5 | 0 | +1.24 | +1.01 | -0.36 | +0.61 | +3.12 | 8 | 5 |
| 2026-09-21 | `blue_white+ab_and_peer` | 12 | 12 | 0 | 0 | +0.30 | +0.30 | +1.57 | +0.65 | -1.29 | 6 | 6 |
| 2026-09-22 | `ab_and_peer+blue_white+blue` | 9 | 4 | 5 | 0 | -1.61 | -1.16 | -2.34 | -1.85 | -1.91 | 2 | 7 |
| 2026-09-23 | `blue_white+blue` | 15 | 15 | 0 | 0 | +0.04 | +0.04 | +0.68 | -0.56 | -0.33 | 6 | 9 |
| 2026-09-24 | `blue+ab_and_peer` | 9 | 7 | 2 | 0 | -1.07 | -2.38 | -0.46 | +0.00 | -1.07 | 4 | 5 |
| 2026-09-25 | `blue_white+blue+ab_and_peer` | 20 | 20 | 0 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | -0.75 | 0 | 0 |
| 2026-09-27 | `hot_ab_peer+blue_white` | 11 | 8 | 3 | 0 | -2.59 | -2.28 | -1.10 | -1.03 | -2.05 | 2 | 9 |
| 2026-09-28 | `blue+ab_and_peer` | 11 | 9 | 2 | 0 | +0.01 | +0.21 | -0.01 | -0.15 | -0.30 | 4 | 7 |
| 2026-09-29 | `blue_white+blue+ab_and_peer` | 22 | 21 | 1 | 0 | -0.19 | -0.09 | +0.02 | -0.41 | +1.05 | 11 | 11 |
| 2026-09-30 | `blue+ab_and_peer+blue_white` | 10 | 5 | 5 | 0 | +0.33 | +0.14 | +0.63 | +0.05 | +0.79 | 5 | 4 |
| 2026-10-01 | `blue+ab_and_peer` | 7 | 5 | 2 | 0 | +4.06 | +1.79 | +1.17 | +0.33 | +4.60 | 6 | 1 |
| 2026-10-02 | `blue_white+blue+ab_and_peer` | 19 | 19 | 0 | 0 | +1.35 | +1.35 | +0.64 | +0.43 | +0.10 | 14 | 5 |
| 2026-10-05 | `blue+ab_and_peer` | 9 | 6 | 3 | 0 | +1.36 | +1.58 | -1.28 | +0.00 | +0.52 | 9 | 0 |
| 2026-10-06 | `blue+blue_white` | 13 | 8 | 5 | 0 | -1.00 | -0.87 | -0.34 | -1.18 | -0.33 | 3 | 8 |
| 2026-10-07 | `blue` | 7 | 2 | 5 | 0 | +0.81 | +1.51 | +0.45 | +0.07 | +1.17 | 6 | 1 |
| 2026-10-08 | `blue` | 13 | 8 | 5 | 0 | +0.27 | +0.10 | +2.14 | +0.48 | +0.33 | 9 | 4 |
| 2026-10-09 | `blue_white+blue` | 11 | 7 | 4 | 0 | -3.06 | -2.91 | -1.52 | +0.38 | -3.06 | 2 | 9 |
| 2026-10-12 | `blue+ab_and_peer+blue_white` | 12 | 8 | 4 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-13 | `ab_and_peer+blue` | 8 | 7 | 1 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-14 | `blue+ab_and_peer` | 13 | 8 | 5 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-15 | `blue_white+blue+ab_and_peer` | 12 | 8 | 4 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-16 | `blue_white+blue` | 17 | 13 | 4 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-18 | `blue_white` | 12 | 8 | 4 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-19 | `blue_white+ab_and_peer` | 17 | 17 | 0 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-20 | `ab_and_peer+blue` | 6 | 1 | 5 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-21 | `blue_white+blue+ab_and_peer` | 20 | 17 | 3 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-22 | `ab_and_peer` | 6 | 1 | 5 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-23 | `blue+ab_and_peer` | 9 | 9 | 0 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-26 | `ab_and_peer+blue` | 11 | 7 | 4 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-27 | `blue_white+blue` | 13 | 13 | 0 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-28 | `blue_white+blue+ab_and_peer` | 16 | 15 | 1 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-29 | `ab_and_peer+blue` | 6 | 1 | 5 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-10-30 | `blue+ab_and_peer` | 12 | 9 | 3 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-11-02 | `blue_white` | 19 | 15 | 4 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.00 | 0 | 0 |
| 2026-11-03 | `blue+ab_and_peer` | 8 | 5 | 3 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | -0.09 | 0 | 0 |
| 2026-11-04 | `blue_white+blue` | 13 | 12 | 1 | 0 | +9.35 | +7.48 | +7.35 | -0.62 | +5.11 | 8 | 4 |
| 2026-11-05 | `hot_ab_peer+blue` | 13 | 8 | 5 | 0 | -1.78 | -1.44 | -0.09 | -4.47 | -3.19 | 2 | 11 |
| 2026-11-06 | `hot_ab_peer+blue_white+ab_and_peer` | 13 | 8 | 5 | 0 | +0.48 | +0.68 | -0.11 | +0.69 | +1.81 | 5 | 8 |
| 2026-11-09 | `hot_ab_peer+blue_white+blue+ab_and_peer` | 9 | 7 | 2 | 0 | +3.50 | +3.48 | +1.98 | +3.00 | +4.79 | 8 | 1 |
| 2026-11-10 | `hot_ab_peer+blue_white+ab_and_peer` | 24 | 24 | 0 | 0 | -1.67 | -1.67 | -0.11 | -0.78 | -0.89 | 4 | 20 |
| 2026-11-11 | `hot_ab_peer+blue_white+blue+ab_and_peer` | 15 | 15 | 0 | 0 | +1.40 | +1.40 | +0.01 | +0.68 | -0.26 | 10 | 5 |
| 2026-11-12 | `hot_ab_peer+blue+ab_and_peer` | 8 | 4 | 4 | 0 | -4.43 | -7.18 | -2.20 | -1.89 | -5.70 | 1 | 7 |
| 2026-11-13 | `blue_white+blue+ab_and_peer+hot_ab_peer` | 9 | 5 | 4 | 0 | -0.66 | -1.07 | +0.98 | -0.08 | -1.49 | 3 | 6 |
| 2026-11-16 | `blue_white+ab_and_peer+hot_ab_peer` | 9 | 5 | 4 | 0 | -0.33 | +2.56 | -2.07 | -2.26 | -2.74 | 5 | 4 |
| 2026-11-17 | `hot_ab_peer+blue_white+blue` | 10 | 5 | 5 | 0 | -2.42 | -2.90 | -1.49 | -1.60 | -3.05 | 1 | 9 |
| 2026-11-18 | `hot_ab_peer+blue_white+blue+ab_and_peer` | 12 | 7 | 5 | 0 | +2.95 | +0.39 | +1.56 | -0.18 | +1.00 | 7 | 5 |
| 2026-11-19 | `hot_ab_peer+blue_white+blue+ab_and_peer` | 13 | 8 | 5 | 0 | -1.41 | -0.25 | -3.16 | -2.23 | -2.92 | 5 | 8 |
| 2026-11-20 | `hot_ab_peer+blue_white+blue+ab_and_peer` | 11 | 8 | 3 | 0 | -2.64 | -3.29 | -1.14 | -2.99 | +1.11 | 2 | 9 |
| 2026-11-23 | `hot_ab_peer+ab_and_peer` | 11 | 8 | 3 | 0 | +1.31 | +1.59 | +1.27 | +3.41 | +3.00 | 9 | 2 |
| 2026-11-24 | `blue_white+hot_ab_peer` | 6 | 2 | 4 | 0 | +2.34 | +4.31 | +1.42 | +0.50 | +4.51 | 4 | 2 |
| 2026-11-25 | `hot_ab_peer+blue_white` | 8 | 8 | 0 | 0 | +0.98 | +0.98 | +1.63 | +1.07 | +0.98 | 4 | 4 |
| 2026-11-26 | `hot_ab_peer+blue_white+ab_and_peer` | 10 | 8 | 2 | 0 | +0.00 | +0.00 | +0.00 | +0.00 | +0.83 | 0 | 0 |
| 2026-11-27 | `hot_ab_peer+ab_and_peer` | 11 | 8 | 3 | 0 | +1.70 | +1.19 | +1.75 | +1.80 | +2.42 | 9 | 2 |
| 2026-11-30 | `hot_ab_peer` | 5 | 0 | 5 | 0 | +0.24 | — | +1.76 | +1.26 | -1.01 | 2 | 2 |
| 2026-12-01 | `blue_white` | 4 | 0 | 4 | 0 | +2.01 | — | +0.25 | +0.17 | +2.01 | 3 | 1 |
| 2026-12-02 | `blue_white` | 5 | 0 | 5 | 0 | +0.00 | — | +0.00 | +0.00 | +0.08 | 0 | 0 |
| 2026-12-03 | `hot_ab_peer+blue_white` | 7 | 5 | 2 | 0 | +0.32 | +0.82 | -1.73 | +0.12 | -0.01 | 2 | 5 |
| 2026-12-04 | `hot_ab_peer+blue_white+ab_and_peer` | 7 | 5 | 2 | 0 | -0.53 | -1.30 | +0.21 | -0.58 | +0.32 | 2 | 5 |
| 2026-12-07 | `blue_white+ab_and_peer+hot_ab_peer` | 7 | 5 | 2 | 0 | -0.52 | -1.64 | -1.18 | -1.46 | — | 4 | 3 |
| 2026-12-08 | `blue_white+ab_and_peer` | 8 | 6 | 2 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-09 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-10 | `blue+alarm_rebound` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-11 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-15 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-16 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-17 | `blue` | 2 | 0 | 2 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-18 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-21 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-22 | `empty` | 0 | 0 | 0 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-23 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-24 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-25 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-28 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-29 | `empty` | 0 | 0 | 0 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-30 | `empty` | 0 | 0 | 0 | 0 | — | — | — | — | — | 0 | 0 |
| 2026-12-31 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |
| 2027-01-01 | `blue_white` | 5 | 0 | 5 | 0 | — | — | — | — | — | 0 | 0 |

Overlay 1d: 86 priced days · p(loss day)=32.6% · mean=+0.07 · cum=+5.71.
Stock-book BUY 1d (same panel): 83 priced days · p(loss day)=34.9% · mean=+0.01 · cum=+0.56.
Mine-only 25 1d (comparison): 86 priced days · p(loss day)=39.5% · mean=+0.02 · cum=+2.09.
Overlay names 1d: n=1051 · p_win=32.4% · p_loss=37.9% · avg_win=+2.90 · avg_loss=-2.39 · mean=+0.04 · clip30=+0.03 · payoff=1.22.
Overlay names 2d: n=1044 · p_win=36.0% · p_loss=42.4% · avg_win=+3.73 · avg_loss=-3.22 · mean=-0.02 · clip30=-0.06 · payoff=1.16.

## Daily short overlay (book SELL ∩ fade, −1 × clipped name return)

| date | n | 1d | 2d | new | covered |
|---|---:|---:|---:|---:|---:|
| 2026-08-13 | 0 | — | — | 0 | 0 |
| 2026-08-14 | 0 | — | — | 0 | 0 |
| 2026-08-17 | 0 | — | — | 0 | 0 |
| 2026-08-18 | 0 | — | — | 0 | 0 |
| 2026-08-19 | 0 | — | — | 0 | 0 |
| 2026-08-20 | 0 | — | — | 0 | 0 |
| 2026-08-21 | 0 | — | — | 0 | 0 |
| 2026-08-27 | 0 | — | — | 0 | 0 |
| 2026-08-30 | 0 | — | — | 0 | 0 |
| 2026-08-31 | 8 | +2.93 | +3.93 | 8 | 0 |
| 2026-09-01 | 7 | +2.44 | +0.55 | 7 | 8 |
| 2026-09-02 | 4 | -0.15 | +0.43 | 4 | 7 |
| 2026-09-03 | 0 | — | — | 0 | 4 |
| 2026-09-04 | 2 | -0.35 | -0.35 | 2 | 0 |
| 2026-09-06 | 0 | — | — | 0 | 2 |
| 2026-09-07 | 0 | — | — | 0 | 0 |
| 2026-09-08 | 7 | +3.29 | +5.63 | 7 | 0 |
| 2026-09-09 | 8 | +1.93 | +2.41 | 7 | 6 |
| 2026-09-10 | 3 | +0.01 | +0.01 | 3 | 8 |
| 2026-09-11 | 0 | — | — | 0 | 3 |
| 2026-09-12 | 4 | -0.00 | +7.27 | 4 | 0 |
| 2026-09-13 | 0 | — | — | 0 | 4 |
| 2026-09-14 | 4 | +2.38 | -2.18 | 4 | 0 |
| 2026-09-15 | 6 | -0.64 | -2.72 | 6 | 4 |
| 2026-09-16 | 0 | — | — | 0 | 6 |
| 2026-09-17 | 4 | -0.19 | -0.19 | 4 | 0 |
| 2026-09-18 | 8 | -0.00 | -1.85 | 8 | 4 |
| 2026-09-20 | 0 | — | — | 0 | 8 |
| 2026-09-21 | 0 | — | — | 0 | 0 |
| 2026-09-22 | 8 | +1.34 | +4.16 | 8 | 0 |
| 2026-09-23 | 0 | — | — | 0 | 8 |
| 2026-09-24 | 8 | -0.94 | -0.94 | 8 | 0 |
| 2026-09-25 | 0 | — | — | 0 | 8 |
| 2026-09-27 | 0 | — | — | 0 | 0 |
| 2026-09-28 | 7 | +0.74 | +1.62 | 7 | 0 |
| 2026-09-29 | 0 | — | — | 0 | 7 |
| 2026-09-30 | 0 | — | — | 0 | 0 |
| 2026-10-01 | 8 | -5.90 | -4.46 | 8 | 0 |
| 2026-10-02 | 0 | — | — | 0 | 8 |
| 2026-10-05 | 6 | -2.70 | +0.93 | 6 | 0 |
| 2026-10-06 | 2 | +5.23 | +11.22 | 2 | 6 |
| 2026-10-07 | 7 | +5.80 | +6.89 | 5 | 0 |
| 2026-10-08 | 0 | — | — | 0 | 7 |
| 2026-10-09 | 0 | — | — | 0 | 0 |
| 2026-10-12 | 7 | -0.00 | -0.00 | 7 | 0 |
| 2026-10-13 | 6 | -0.00 | -0.00 | 6 | 7 |
| 2026-10-14 | 6 | -0.00 | -0.00 | 6 | 6 |
| 2026-10-15 | 0 | — | — | 0 | 6 |
| 2026-10-16 | 0 | — | — | 0 | 0 |
| 2026-10-18 | 0 | — | — | 0 | 0 |
| 2026-10-19 | 8 | -0.00 | -0.00 | 8 | 0 |
| 2026-10-20 | 8 | -0.00 | -0.00 | 7 | 7 |
| 2026-10-21 | 0 | — | — | 0 | 8 |
| 2026-10-22 | 8 | -0.00 | -0.00 | 8 | 0 |
| 2026-10-23 | 2 | -0.00 | -0.00 | 2 | 8 |
| 2026-10-26 | 1 | -0.00 | -0.00 | 1 | 2 |
| 2026-10-27 | 0 | — | — | 0 | 1 |
| 2026-10-28 | 0 | — | — | 0 | 0 |
| 2026-10-29 | 8 | -0.00 | -0.00 | 8 | 0 |
| 2026-10-30 | 0 | — | — | 0 | 8 |
| 2026-11-02 | 0 | — | — | 0 | 0 |
| 2026-11-03 | 8 | -0.00 | +22.38 | 8 | 0 |
| 2026-11-04 | 0 | — | — | 0 | 8 |
| 2026-11-05 | 7 | +12.94 | +2.54 | 7 | 0 |
| 2026-11-06 | 0 | — | — | 0 | 7 |
| 2026-11-09 | 0 | — | — | 0 | 0 |
| 2026-11-10 | 8 | +0.60 | -3.10 | 8 | 0 |
| 2026-11-11 | 7 | -3.65 | -0.01 | 7 | 8 |
| 2026-11-12 | 7 | +5.95 | +5.15 | 7 | 7 |
| 2026-11-13 | 0 | — | — | 0 | 7 |
| 2026-11-16 | 4 | +8.34 | +11.90 | 4 | 0 |
| 2026-11-17 | 2 | +4.40 | +6.63 | 2 | 4 |
| 2026-11-18 | 1 | -2.24 | +1.73 | 1 | 2 |
| 2026-11-19 | 1 | +7.19 | +20.86 | 1 | 1 |
| 2026-11-20 | 0 | — | — | 0 | 1 |
| 2026-11-23 | 0 | — | — | 0 | 0 |
| 2026-11-24 | 8 | +5.30 | -0.54 | 8 | 0 |
| 2026-11-25 | 0 | — | — | 0 | 8 |
| 2026-11-26 | 1 | -0.00 | -5.19 | 1 | 0 |
| 2026-11-27 | 0 | — | — | 0 | 1 |
| 2026-11-30 | 3 | -4.68 | -7.82 | 3 | 0 |
| 2026-12-01 | 0 | — | — | 0 | 3 |
| 2026-12-02 | 2 | -0.00 | -3.14 | 2 | 0 |
| 2026-12-03 | 8 | -0.00 | +1.91 | 8 | 2 |
| 2026-12-04 | 1 | +4.22 | +0.84 | 1 | 8 |
| 2026-12-07 | 1 | +1.30 | — | 1 | 1 |
| 2026-12-08 | 8 | — | — | 8 | 1 |
| 2026-12-09 | 0 | — | — | 0 | 8 |
| 2026-12-10 | 0 | — | — | 0 | 0 |
| 2026-12-11 | 0 | — | — | 0 | 0 |
| 2026-12-15 | 0 | — | — | 0 | 0 |
| 2026-12-16 | 1 | — | — | 1 | 0 |
| 2026-12-17 | 0 | — | — | 0 | 1 |
| 2026-12-18 | 0 | — | — | 0 | 0 |
| 2026-12-21 | 0 | — | — | 0 | 0 |
| 2026-12-22 | 0 | — | — | 0 | 0 |
| 2026-12-23 | 0 | — | — | 0 | 0 |
| 2026-12-24 | 0 | — | — | 0 | 0 |
| 2026-12-25 | 0 | — | — | 0 | 0 |
| 2026-12-28 | 5 | — | — | 5 | 0 |
| 2026-12-29 | 0 | — | — | 0 | 5 |
| 2026-12-30 | 0 | — | — | 0 | 0 |
| 2026-12-31 | 0 | — | — | 0 | 0 |
| 2027-01-01 | 0 | — | — | 0 | 0 |

Short overlay 1d: 44 priced days · p(loss day)=25.0% · mean=+1.25 · cum=+54.89.

## Each day's stocks

`keep` = on 1d BUY. `add` = gated extra. `buy` / `hold` this morning. `sell` = dropped overnight. Cameras and coaches are the Top Gainer As-Of 09:30 ET paint.

### 2026-08-13 · `rsi_oversold+gap_down` · n=25 (keep 25 / add 0 / drop 0)

Market: — · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → lottery `rsi=oversold` (low hit, huge mean) → lottery `gap=down`

Overlay 1d +2.00 · 2d +3.47 · 3d +4.66 · 1w +5.07 · W/L 9/8 · stock-book BUY 1d +2.00 · mine-only 1d +3.37 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `MBRX` | book | `rsi_oversold` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +7.18 | +6.30 | +6.83 | +3.50 |
| 2 | buy | `ABEO` | book | `gap_down` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -5.67 | -6.46 | -2.99 | -6.14 |
| 3 | buy | `TKVA` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | — | — | — | — |
| 4 | buy | `APNAU` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | — | — | — | — |
| 5 | buy | `BCACU` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | — | — | — | — |
| 6 | buy | `IDIAU` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | — | — | — | — |
| 7 | buy | `LEDRU` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | — | — | — | — |
| 8 | buy | `PHAXU` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | — | — | — | — |
| 9 | buy | `SCATU` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | — | — | — | — |
| 10 | buy | `SKAIU` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | — | — | — | — |
| 11 | buy | `TNDM` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -1.77 | -3.78 | +2.59 | -2.42 |
| 12 | buy | `ACHV` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +4.69 | +3.45 | +3.72 | +10.62 |
| 13 | buy | `AGEN` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +4.57 | +2.14 | +7.57 | +7.00 |
| 14 | buy | `VOR` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -1.12 | -1.20 | -0.04 | -0.97 |
| 15 | buy | `SGRY` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -1.05 | -5.46 | -6.25 | -8.23 |
| 16 | buy | `WW` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -2.70 | -6.02 | -3.88 | +3.81 |
| 17 | buy | `FDMT` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +4.63 | +24.85 | +26.35 | +38.20 |
| 18 | buy | `FTRE` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -2.30 | +1.57 | -1.24 | +2.08 |
| 19 | buy | `IMNN` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +4.43 | +1.27 | +0.00 | +0.00 |
| 20 | buy | `NRXP` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -2.10 | +2.69 | +2.99 | +5.09 |
| 21 | buy | `PROK` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -5.34 | -0.36 | -1.78 | +1.07 |
| 22 | buy | `SPRB` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +5.77 | +6.33 | +6.18 | +4.45 |
| 23 | buy | `TGTX` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +1.67 | +2.79 | +4.84 | +5.46 |
| 24 | buy | `UNCY` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +2.04 | +3.15 | +4.26 | +0.93 |
| 25 | buy | `INO` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +21.11 | +27.78 | +33.33 | +34.44 |

Seats 1d n=17 · p_win=52.9% · p_loss=47.1% · avg_win=+6.23 · avg_loss=-2.76 · mean=+2.00 · clip30=+2.00 · payoff=2.26.

### 2026-08-14 · `steady_blue+blue_white` · n=25 (keep 25 / add 0 / drop 0)

Market: — · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → core `steady+blue` (52% hit / +9.54 mean on the mine board) → swing `blue+white` (white only with blue)

Overlay 1d +0.52 · 2d -0.86 · 3d -0.45 · 1w -0.89 · W/L 10/7 · stock-book BUY 1d +0.52 · mine-only 1d +1.58 · universe med -0.23.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `TLN` | book | `steady_blue` | 🔵 — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -1.60 | -12.43 | -11.13 | -13.31 |
| 2 | buy | `VST` | book | `steady_blue` | 🔵 — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -1.36 | -5.14 | -3.67 | -8.05 |
| 3 | buy | `DVN` | book | `steady_blue` | 🔵 — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +3.75 | +4.32 | +5.10 | +7.09 |
| 4 | buy | `EOG` | book | `steady_blue` | 🔵 — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +2.48 | +4.27 | +4.82 | +7.32 |
| 5 | buy | `FANG` | book | `steady_blue` | 🔵 — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.89 | +3.73 | +3.00 | +4.08 |
| 6 | buy | `OXY` | book | `steady_blue` | 🔵 — — | 🟢 3/2/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.17 | +2.47 | +2.96 | +5.04 |
| 7 | buy | `COP` | book | `steady_blue` | 🔵 — — | 🟢 3/2/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +0.61 | +2.32 | +3.00 | +6.38 |
| 8 | buy | `NRG` | book | `steady_blue` | 🔵 — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -3.07 | -8.46 | -4.48 | -10.40 |
| 9 | buy | `CEG` | book | `steady_blue` | 🔵 — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -1.67 | -5.55 | -2.95 | -3.40 |
| 10 | buy | `XOM` | book | `steady_blue` | 🔵 — — | 🟢 3/2/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +0.85 | +3.41 | +2.92 | +3.13 |
| 11 | buy | `CVX` | book | `steady_blue` | 🔵 — — | 🟢 3/2/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +0.47 | +1.98 | +2.88 | +2.63 |
| 12 | buy | `NEE` | book | `steady_blue` | 🔵 — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +0.04 | +0.04 | -0.33 | -2.95 |
| 13 | buy | `APA` | book | `blue_white` | 🔵 — — | 🟢 3/2/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +2.74 | +4.70 | +7.36 | +7.21 |
| 14 | hold | `APNAU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| 15 | hold | `BCACU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| 16 | buy | `BEMD` | book | `none` | 🔵 — ⚪ | 🟢 3/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy🟡 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -0.52 | -0.80 | -0.36 | -0.76 |
| 17 | hold | `IDIAU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| 18 | hold | `LEDRU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| 19 | hold | `PHAXU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| 20 | hold | `SCATU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| 21 | hold | `SKAIU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| 22 | buy | `CLRS` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| 23 | buy | `PGY` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -2.92 | -5.75 | -5.06 | +0.56 |
| 24 | buy | `TBCH` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -4.00 | -2.75 | -3.22 | -0.71 |
| 25 | buy | `WOLF` | book | `none` | — — ⚪ | 🟢 4/2/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🟡 | +9.97 | -1.04 | -8.49 | -18.97 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABEO` | book | `gap_down` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -5.67 | -6.46 | -2.99 | -6.14 |
| — | sell | `ACHV` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +4.69 | +3.45 | +3.72 | +10.62 |
| — | sell | `AGEN` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +4.57 | +2.14 | +7.57 | +7.00 |
| — | sell | `FDMT` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +4.63 | +24.85 | +26.35 | +38.20 |
| — | sell | `FTRE` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -2.30 | +1.57 | -1.24 | +2.08 |
| — | sell | `IMNN` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +4.43 | +1.27 | +0.00 | +0.00 |
| — | sell | `INO` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +21.11 | +27.78 | +33.33 | +34.44 |
| — | sell | `MBRX` | book | `rsi_oversold` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +7.18 | +6.30 | +6.83 | +3.50 |
| — | sell | `NRXP` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -2.10 | +2.69 | +2.99 | +5.09 |
| — | sell | `PROK` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -5.34 | -0.36 | -1.78 | +1.07 |
| — | sell | `SGRY` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -1.05 | -5.46 | -6.25 | -8.23 |
| — | sell | `SPRB` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +5.77 | +6.33 | +6.18 | +4.45 |
| — | sell | `TGTX` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +1.67 | +2.79 | +4.84 | +5.46 |
| — | sell | `TKVA` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | — | — | — | — |
| — | sell | `TNDM` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -1.77 | -3.78 | +2.59 | -2.42 |
| — | sell | `UNCY` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | +2.04 | +3.15 | +4.26 | +0.93 |
| — | sell | `VOR` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -1.12 | -1.20 | -0.04 | -0.97 |
| — | sell | `WW` | book | `none` | 🔵 — ⚪ | 🟢 3/0/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -2.70 | -6.02 | -3.88 | +3.81 |

Seats 1d n=17 · p_win=58.8% · p_loss=41.2% · avg_win=+2.40 · avg_loss=-2.16 · mean=+0.52 · clip30=+0.52 · payoff=1.11.

### 2026-08-17 · `steady_blue+blue_white` · n=23 (keep 23 / add 0 / drop 2)

Market: — · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → core `steady+blue` (52% hit / +9.54 mean on the mine board) → swing `blue+white` (white only with blue)

Overlay 1d -1.56 · 2d +0.48 · 3d +1.24 · 1w +2.36 · W/L 10/13 · stock-book BUY 1d -1.59 · mine-only 1d -2.15 · universe med -0.59.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `TMC` | book | `steady_blue` | 🔵 — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟢 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟢 | +3.98 | +5.30 | +5.30 | +20.79 |
| 2 | buy | `TGB` | book | `steady_blue` | 🔵 — ⚪ | 🟢 3/2/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | -4.67 | -3.42 | -0.91 | +6.24 |
| 3 | buy | `ERO` | book | `steady_blue` | — — — | 🟢 3/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🔴 | -5.56 | -2.38 | +3.18 | +9.34 |
| 4 | buy | `MOS` | book | `steady_blue` | 🔵 — — | 🟢 3/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🔴 | -0.42 | +4.71 | +9.99 | +14.29 |
| 5 | buy | `INTC` | book | `steady_blue` | — 🚨 ⚪ | 🟢 4/3/0 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🟡 | -6.57 | -10.33 | -10.98 | -16.81 |
| 6 | buy | `AMD` | book | `steady_blue` | — 🚨 ⚪ | 🟢 4/3/0 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🟡 | -4.27 | -7.82 | -7.22 | -10.47 |
| 7 | buy | `NVDA` | book | `steady_blue` | — 🚨 — | 🟢 4/2/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -2.34 | -3.31 | -3.63 | -7.38 |
| 8 | buy | `MU` | book | `blue_white` | — 🚨 ⚪ | 🟢 4/3/0 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🟡 | -7.02 | -7.38 | -3.70 | -11.77 |
| 9 | hold | `DVN` | book | `none` | — — — | 🟢 5/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +0.55 | +1.30 | +3.64 | +2.77 |
| 10 | hold | `EOG` | book | `none` | — — — | 🟢 5/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.75 | +2.28 | +4.13 | +4.22 |
| 11 | hold | `FANG` | book | `none` | — — — | 🟢 5/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.81 | +1.10 | +2.29 | +1.03 |
| 12 | hold | `OXY` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.29 | +1.78 | +4.20 | +2.44 |
| 13 | hold | `APA` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.90 | +4.50 | +6.76 | +3.57 |
| 14 | hold | `COP` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.69 | +2.37 | +5.75 | +6.14 |
| 15 | hold | `XOM` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +2.54 | +2.05 | +2.90 | +1.31 |
| 16 | hold | `CVX` | book | `none` | 🔵 — ⚪ | 🟢 4/2/0 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🟡 | +1.50 | +2.40 | +2.40 | +0.57 |
| 17 | hold | `TLN` | book | `none` | — 🚨 — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -11.00 | -9.69 | -11.19 | -14.24 |
| 18 | hold | `CEG` | book | `none` | — 🚨 — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -3.94 | -1.30 | -1.75 | -1.17 |
| 19 | hold | `NRG` | book | `none` | — 🚨 — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -5.57 | -1.46 | -5.73 | -8.61 |
| 20 | buy | `ELF` | book | `none` | — — — | 🟢 3/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🔴 | -1.23 | +6.39 | +5.12 | +11.78 |
| 21 | buy | `DNN` | book | `none` | — — ⚪ | 🟢 3/2/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | -1.25 | +0.94 | -1.57 | +8.59 |
| 22 | buy | `HNST` | book | `none` | — 🚨 ⚪ | 🟡 2/3/0 | ⬜ | join🟡 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +1.06 | +6.81 | +5.53 | +9.66 |
| 23 | buy | `EL` | book | `none` | — — — | 🟢 3/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🔴 | -0.08 | +16.21 | +14.00 | +21.92 |

Dropped from 1d BUY:

| Ticker | why | stack | 1d |
|---|---|---|---:|
| `VST` | fade | `fade` | -3.83 |
| `NEE` | fade | `fade` | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `APNAU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| — | sell | `BCACU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| — | sell | `BEMD` | book | `none` | 🔵 — ⚪ | 🟢 3/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol⬛ cat⬜ buy🟡 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw⬛ | -0.52 | -0.80 | -0.36 | -0.76 |
| — | sell | `CLRS` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| — | sell | `IDIAU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| — | sell | `LEDRU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| — | sell | `NEE` | book | `steady_blue` | 🔵 — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +0.04 | +0.04 | -0.33 | -2.95 |
| — | sell | `PGY` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -2.92 | -5.75 | -5.06 | +0.56 |
| — | sell | `PHAXU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| — | sell | `SCATU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| — | sell | `SKAIU` | book | `none` | — — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ⬛ | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | — | — | — | — |
| — | sell | `TBCH` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -4.00 | -2.75 | -3.22 | -0.71 |
| — | sell | `VST` | book | `steady_blue` | 🔵 — — | 🟢 4/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -1.36 | -5.14 | -3.67 | -8.05 |
| — | sell | `WOLF` | book | `none` | — — ⚪ | 🟢 4/2/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🟡 | +9.97 | -1.04 | -8.49 | -18.97 |

Seats 1d n=23 · p_win=43.5% · p_loss=56.5% · avg_win=+1.81 · avg_loss=-4.15 · mean=-1.56 · clip30=-1.56 · payoff=0.43.

### 2026-08-18 · `alarm_rebound` · n=22 (keep 17 / add 5 / drop 8)

Market: — · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → rebound `alarm AND NOT white`

Overlay 1d +2.32 · 2d +1.68 · 3d +1.92 · 1w +1.13 · W/L 20/2 · stock-book BUY 1d +2.07 · mine-only 1d -0.74 · universe med +0.88.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `MUR` | book | `alarm_rebound` | — — — | 🟡 2/2/1 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟡 cat⬜ buy🟢 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +4.80 | +8.81 | +6.34 | +1.74 |
| 2 | buy | `ABEV` | extra | `alarm_rebound` | — — — | 🟡 2/2/1 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +1.08 | +1.80 | +3.60 | +3.93 |
| 3 | buy | `DHT` | extra | `alarm_rebound` | — 🚨 — | 🟡 1/3/1 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +3.52 | +2.54 | +2.64 | +2.36 |
| 4 | buy | `ENB` | extra | `alarm_rebound` | — 🚨 — | 🟡 1/2/2 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | -2.22 | -0.78 | -1.81 | -2.36 |
| 5 | buy | `CIG` | extra | `alarm_rebound` | — — — | 🟡 2/2/1 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟢 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟢 | +1.58 | -1.05 | +1.05 | +2.62 |
| 6 | buy | `SFD` | extra | `alarm_rebound` | — — — | 🟡 1/3/1 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +0.09 | -1.11 | -1.24 | -1.72 |
| 7 | buy | `STE` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +1.95 | +1.44 | +2.38 | +2.78 |
| 8 | buy | `DHR` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +5.97 | +8.18 | +9.65 | +7.54 |
| 9 | buy | `SYK` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +2.60 | -1.11 | -0.58 | -2.55 |
| 10 | buy | `TMO` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +4.16 | +6.54 | +6.83 | +7.15 |
| 11 | buy | `EW` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +1.43 | -1.26 | -1.31 | -2.36 |
| 12 | buy | `UTHR` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +2.10 | +0.53 | -0.99 | -0.47 |
| 13 | buy | `COO` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +1.28 | +0.53 | +0.61 | -0.98 |
| 14 | buy | `FAST` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +0.33 | -1.19 | -0.02 | -0.45 |
| 15 | buy | `MDT` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +2.21 | +0.23 | +1.37 | +0.57 |
| 16 | buy | `IQV` | book | `none` | — — — | 🟡 1/3/1 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +3.85 | +6.67 | +8.24 | +5.18 |
| 17 | buy | `RMD` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +4.85 | +4.14 | +5.55 | +3.66 |
| 18 | buy | `ES` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | -0.32 | -0.10 | -2.78 | -1.61 |
| 19 | buy | `AOS` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +4.83 | +2.58 | +3.65 | +2.75 |
| 20 | buy | `GGG` | book | `none` | — — — | 🟡 2/1/2 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +2.07 | +0.86 | -0.46 | -1.44 |
| 21 | buy | `MLYS` | book | `none` | — — — | 🟡 1/2/2 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +1.28 | -3.23 | -3.61 | -4.25 |
| 22 | buy | `PFE` | book | `none` | — — — | 🟡 2/2/1 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +3.63 | +1.98 | +3.01 | +2.75 |

Dropped from 1d BUY:

| Ticker | why | stack | 1d |
|---|---|---|---:|
| `OXY` | fade | `fade` | +0.48 |
| `COP` | fade | `fade` | +0.66 |
| `APA` | fade | `fade` | +2.55 |
| `DVN` | fade | `fade` | +0.75 |
| `EOG` | fade | `fade` | +0.53 |
| `FANG` | fade | `fade` | -0.70 |
| `XOM` | fade | `fade` | -0.48 |
| `CVX` | fade | `fade` | +0.88 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AMD` | book | `steady_blue` | — 🚨 ⚪ | 🟢 4/3/0 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🟡 | -4.27 | -7.82 | -7.22 | -10.47 |
| — | sell | `APA` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.90 | +4.50 | +6.76 | +3.57 |
| — | sell | `CEG` | book | `none` | — 🚨 — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -3.94 | -1.30 | -1.75 | -1.17 |
| — | sell | `COP` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.69 | +2.37 | +5.75 | +6.14 |
| — | sell | `CVX` | book | `none` | 🔵 — ⚪ | 🟢 4/2/0 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🟡 | +1.50 | +2.40 | +2.40 | +0.57 |
| — | sell | `DNN` | book | `none` | — — ⚪ | 🟢 3/2/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | -1.25 | +0.94 | -1.57 | +8.59 |
| — | sell | `DVN` | book | `none` | — — — | 🟢 5/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +0.55 | +1.30 | +3.64 | +2.77 |
| — | sell | `EL` | book | `none` | — — — | 🟢 3/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🔴 | -0.08 | +16.21 | +14.00 | +21.92 |
| — | sell | `ELF` | book | `none` | — — — | 🟢 3/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🔴 | -1.23 | +6.39 | +5.12 | +11.78 |
| — | sell | `EOG` | book | `none` | — — — | 🟢 5/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.75 | +2.28 | +4.13 | +4.22 |
| — | sell | `ERO` | book | `steady_blue` | — — — | 🟢 3/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🔴 | -5.56 | -2.38 | +3.18 | +9.34 |
| — | sell | `FANG` | book | `none` | — — — | 🟢 5/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.81 | +1.10 | +2.29 | +1.03 |
| — | sell | `HNST` | book | `none` | — 🚨 ⚪ | 🟡 2/3/0 | ⬜ | join🟡 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +1.06 | +6.81 | +5.53 | +9.66 |
| — | sell | `INTC` | book | `steady_blue` | — 🚨 ⚪ | 🟢 4/3/0 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🟡 | -6.57 | -10.33 | -10.98 | -16.81 |
| — | sell | `MOS` | book | `steady_blue` | 🔵 — — | 🟢 3/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🔴 | -0.42 | +4.71 | +9.99 | +14.29 |
| — | sell | `MU` | book | `blue_white` | — 🚨 ⚪ | 🟢 4/3/0 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🟡 | -7.02 | -7.38 | -3.70 | -11.77 |
| — | sell | `NRG` | book | `none` | — 🚨 — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -5.57 | -1.46 | -5.73 | -8.61 |
| — | sell | `NVDA` | book | `steady_blue` | — 🚨 — | 🟢 4/2/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg🟢 AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -2.34 | -3.31 | -3.63 | -7.38 |
| — | sell | `OXY` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +1.29 | +1.78 | +4.20 | +2.44 |
| — | sell | `TGB` | book | `steady_blue` | 🔵 — ⚪ | 🟢 3/2/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟡 | -4.67 | -3.42 | -0.91 | +6.24 |
| — | sell | `TLN` | book | `none` | — 🚨 — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | -11.00 | -9.69 | -11.19 | -14.24 |
| — | sell | `TMC` | book | `steady_blue` | 🔵 — ⚪ | 🟢 4/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🟢 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set⬜ flw🟢 | +3.98 | +5.30 | +5.30 | +20.79 |
| — | sell | `XOM` | book | `none` | — — — | 🟢 4/1/1 | ⬜ | join🟡 sect🟢 gen🟢 news🟢 dig⬜ jdg⬜ AB⬜ peer⬜ heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set⬜ flw🔴 | +2.54 | +2.05 | +2.90 | +1.31 |

Seats 1d n=22 · p_win=90.9% · p_loss=9.1% · avg_win=+2.68 · avg_loss=-1.27 · mean=+2.32 · clip30=+2.32 · payoff=2.11.

### 2026-08-19 · `steady_blue+blue+alarm_rebound` · n=25 (keep 24 / add 1 / drop 1)

Market: — · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → core `steady+blue` (52% hit / +9.54 mean on the mine board) → baseline `blue` → rebound `alarm AND NOT white`

Overlay 1d -0.64 · 2d -0.42 · 3d -0.13 · 1w — · W/L 6/18 · stock-book BUY 1d -0.78 · mine-only 1d -0.99 · universe med -0.97.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `NEE` | book | `steady_blue` | 🔵 🚨 — | 🟡 2/4/1 | ⬜ | join🟢 sect🟡 gen🔴 news🟢 dig⬜ jdg⬛ AB⬛ peer🟡 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd⬜ co🟢 set⬛ flw🟡 | -1.02 | -2.63 | -2.56 | — |
| 2 | buy | `NRG` | book | `blue` | 🔵 🚨 — | 🔴 1/2/4 | ⬜ | join🔴 sect🟡 gen🔴 news🟢 dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd⬜ co🟢 set⬛ flw🔴 | -4.33 | -6.20 | -5.21 | — |
| 3 | hold | `MUR` | book | `alarm_rebound` | — 🚨 — | 🔴 1/2/3 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +3.82 | +1.47 | -1.22 | — |
| 4 | hold | `IQV` | book | `alarm_rebound` | — 🚨 — | 🔴 1/2/3 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +2.72 | +4.23 | +4.41 | — |
| 5 | buy | `SKM` | extra | `blue` | 🔵 — — | 🟡 2/3/1 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟢 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🟡 | -1.11 | +4.00 | +4.58 | — |
| 6 | hold | `STE` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -0.49 | +0.43 | +0.44 | — |
| 7 | hold | `DHR` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🔴 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +2.08 | +3.48 | +2.49 | — |
| 8 | hold | `SYK` | book | `none` | — — — | 🟡 2/2/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🟡 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🟡 | -3.61 | -3.10 | -2.83 | — |
| 9 | hold | `UTHR` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -1.54 | -3.03 | -2.41 | — |
| 10 | buy | `CEG` | book | `none` | — 🚨 — | 🟡 1/3/3 | ⬜ | join🟡 sect🟡 gen🔴 news🟢 dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd⬜ co🟢 set⬛ flw🔴 | -0.46 | -0.47 | +0.17 | — |
| 11 | hold | `EW` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -2.65 | -2.70 | -2.06 | — |
| 12 | hold | `FAST` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -1.52 | -0.35 | +0.12 | — |
| 13 | hold | `COO` | book | `none` | — 🚨 — | 🟡 1/3/2 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟡 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -0.74 | -0.67 | -1.52 | — |
| 14 | hold | `TMO` | book | `none` | — 🚨 — | 🔴 1/2/3 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +2.28 | +2.56 | +0.66 | — |
| 15 | buy | `VST` | book | `none` | — 🚨 — | 🟡 1/3/3 | ⬜ | join🟡 sect🟡 gen🔴 news🟢 dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd⬜ co🟢 set⬛ flw🔴 | -2.63 | -4.55 | -3.09 | — |
| 16 | hold | `MDT` | book | `none` | — 🚨 — | 🟢 3/1/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -1.94 | -0.83 | -0.36 | — |
| 17 | buy | `WTW` | book | `none` | 🔵 — — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +1.70 | +1.95 | +4.19 | — |
| 18 | hold | `GGG` | book | `none` | — 🚨 — | 🟡 2/2/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟡 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🔴 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -1.19 | -2.48 | -1.27 | — |
| 19 | hold | `RMD` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -0.67 | +0.67 | +2.40 | — |
| 20 | hold | `ES` | book | `none` | — 🚨 — | 🟢 3/1/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +0.22 | -2.47 | -1.51 | — |
| 21 | buy | `ITW` | book | `none` | — 🚨 — | 🟡 0/4/2 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟡 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -0.53 | -0.69 | -1.38 | — |
| 22 | hold | `AOS` | book | `none` | — 🚨 — | 🔴 1/2/3 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🔴 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -2.15 | -1.13 | -1.30 | — |
| 23 | buy | `ELV` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -0.55 | +0.53 | +0.29 | — |
| 24 | buy | `HLN` | book | `none` | — — — | 🟡 2/2/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🟡 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🟡 | +0.00 | +1.32 | +3.46 | — |
| 25 | buy | `ZBH` | book | `none` | — 🚨 — | 🟢 3/1/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -1.76 | +0.24 | +0.35 | — |

Dropped from 1d BUY:

| Ticker | why | stack | 1d |
|---|---|---|---:|
| `MLYS` | swapped_for_mine_extra | `none` | -4.45 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABEV` | extra | `alarm_rebound` | — — — | 🟡 2/2/1 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +1.08 | +1.80 | +3.60 | +3.93 |
| — | sell | `CIG` | extra | `alarm_rebound` | — — — | 🟡 2/2/1 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟢 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟢 | +1.58 | -1.05 | +1.05 | +2.62 |
| — | sell | `DHT` | extra | `alarm_rebound` | — 🚨 — | 🟡 1/3/1 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +3.52 | +2.54 | +2.64 | +2.36 |
| — | sell | `ENB` | extra | `alarm_rebound` | — 🚨 — | 🟡 1/2/2 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | -2.22 | -0.78 | -1.81 | -2.36 |
| — | sell | `MLYS` | book | `none` | — — — | 🟡 1/2/2 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🔴 | +1.28 | -3.23 | -3.61 | -4.25 |
| — | sell | `PFE` | book | `none` | — — — | 🟡 2/2/1 | ⬜ | join🟢 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +3.63 | +1.98 | +3.01 | +2.75 |
| — | sell | `SFD` | extra | `alarm_rebound` | — — — | 🟡 1/3/1 | ⬜ | join🟡 sect🟢 gen🔴 news⬛ dig⬜ jdg⬜ AB⬜ peer⬛ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd⬜ co⬛ set⬜ flw🟡 | +0.09 | -1.11 | -1.24 | -1.72 |

Seats 1d n=25 · p_win=24.0% · p_loss=72.0% · avg_win=+2.14 · avg_loss=-1.60 · mean=-0.64 · clip30=-0.64 · payoff=1.33.

### 2026-08-20 · `steady_blue+blue_white+blue+hot_ab_peer` · n=17 (keep 15 / add 2 / drop 0)

Market: — · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → core `steady+blue` (52% hit / +9.54 mean on the mine board) → swing `blue+white` (white only with blue) → baseline `blue` → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d +0.93 · 2d +0.29 · 3d +0.52 · 1w -0.85 · W/L 9/8 · stock-book BUY 1d +1.21 · mine-only 1d +1.16 · universe med +0.72.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `GSHD` | book | `steady_blue` | 🔵 — — | 🟢 5/2/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟢 flw🔴 | +2.74 | +4.98 | +3.78 | +1.38 |
| 2 | buy | `ELF` | book | `steady_blue` | 🔵 — — | 🟢 4/3/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟡 set🟢 flw🔴 | +3.53 | +4.52 | +6.20 | +7.39 |
| 3 | buy | `MOS` | book | `steady_blue` | 🔵 — — | 🟢 4/3/2 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🔴 peer🔴 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🔴 flw🟡 | +4.54 | +4.39 | +3.35 | +5.13 |
| 4 | buy | `CE` | book | `steady_blue` | 🔵 — — | 🟢 6/2/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟢 flw🔴 | -0.38 | -2.60 | -2.79 | -4.14 |
| 5 | buy | `IRTC` | book | `steady_blue` | 🔵 — — | 🟡 3/3/2 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟡 flw🔴 | +0.42 | -0.78 | -2.67 | -6.86 |
| 6 | buy | `CALX` | book | `steady_blue` | 🔵 — — | 🟢 5/2/2 | ⬜ | join🟡 sect🟢 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟡 set🟢 flw🔴 | -0.64 | +0.20 | -1.36 | -4.93 |
| 7 | buy | `OGS` | book | `steady_blue` | 🔵 — — | 🟢 4/3/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟡 set🟢 flw🔴 | -3.15 | -3.61 | -2.39 | -1.48 |
| 8 | buy | `HLNE` | book | `steady_blue` | 🔵 — — | 🟢 5/2/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟢 flw🔴 | +1.24 | +1.82 | +1.14 | +1.06 |
| 9 | buy | `NHI` | book | `steady_blue` | 🔵 — — | 🟢 4/1/2 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig⬛ jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd⬜ co⬛ set🟢 flw🔴 | -0.74 | -1.48 | -1.93 | -1.50 |
| 10 | buy | `AUPH` | book | `blue_white` | 🔵 — — | 🟢 4/3/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟢 flw🟡 | -3.59 | -2.87 | -2.22 | -3.22 |
| 11 | buy | `OCUL` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/0 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟢 flw🟡 | -0.09 | -7.09 | -4.46 | -5.77 |
| 12 | buy | `WRBY` | book | `blue_white` | 🔵 — — | 🟢 5/2/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟢 flw🔴 | -0.07 | -4.73 | -2.58 | -7.24 |
| 13 | buy | `CELH` | book | `blue_white` | 🔵 — ⚪ | 🟡 4/4/0 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟡 set🟢 flw🟡 | +2.52 | +7.11 | +8.84 | +8.84 |
| 14 | buy | `FIGR` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/0 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer⬛ heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟢 flw🟡 | +8.43 | +6.98 | +7.39 | +2.29 |
| 15 | buy | `EPAM` | book | `blue` | 🔵 — — | 🟢 5/2/2 | ⬜ | join🔴 sect🟢 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟡 set🟢 flw🟡 | +3.35 | +3.32 | +2.97 | +1.13 |
| 16 | buy | `KC` | extra | `hot_ab_peer` | 🔵 — — | 🟢 6/1/2 | ⬜ | join🔴 sect🟢 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat⬜ vol🟢 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟡 set🟢 flw🟢 | -2.45 | -6.40 | -5.78 | -9.07 |
| 17 | buy | `UBS` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/0 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟢 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟢 flw🟢 | +0.17 | +1.18 | +1.30 | +2.50 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AOS` | book | `none` | — 🚨 — | 🔴 1/2/3 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🔴 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -2.15 | -1.13 | -1.30 | — |
| — | sell | `CEG` | book | `none` | — 🚨 — | 🟡 1/3/3 | ⬜ | join🟡 sect🟡 gen🔴 news🟢 dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd⬜ co🟢 set⬛ flw🔴 | -0.46 | -0.47 | +0.17 | — |
| — | sell | `COO` | book | `none` | — 🚨 — | 🟡 1/3/2 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟡 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -0.74 | -0.67 | -1.52 | — |
| — | sell | `DHR` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🔴 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +2.08 | +3.48 | +2.49 | — |
| — | sell | `ELV` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -0.55 | +0.53 | +0.29 | — |
| — | sell | `ES` | book | `none` | — 🚨 — | 🟢 3/1/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +0.22 | -2.47 | -1.51 | — |
| — | sell | `EW` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -2.65 | -2.70 | -2.06 | — |
| — | sell | `FAST` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -1.52 | -0.35 | +0.12 | — |
| — | sell | `GGG` | book | `none` | — 🚨 — | 🟡 2/2/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟡 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🔴 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -1.19 | -2.48 | -1.27 | — |
| — | sell | `HLN` | book | `none` | — — — | 🟡 2/2/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🟡 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🟡 | +0.00 | +1.32 | +3.46 | — |
| — | sell | `IQV` | book | `alarm_rebound` | — 🚨 — | 🔴 1/2/3 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +2.72 | +4.23 | +4.41 | — |
| — | sell | `ITW` | book | `none` | — 🚨 — | 🟡 0/4/2 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟡 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -0.53 | -0.69 | -1.38 | — |
| — | sell | `MDT` | book | `none` | — 🚨 — | 🟢 3/1/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -1.94 | -0.83 | -0.36 | — |
| — | sell | `MUR` | book | `alarm_rebound` | — 🚨 — | 🔴 1/2/3 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +3.82 | +1.47 | -1.22 | — |
| — | sell | `NEE` | book | `steady_blue` | 🔵 🚨 — | 🟡 2/4/1 | ⬜ | join🟢 sect🟡 gen🔴 news🟢 dig⬜ jdg⬛ AB⬛ peer🟡 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd⬜ co🟢 set⬛ flw🟡 | -1.02 | -2.63 | -2.56 | — |
| — | sell | `NRG` | book | `blue` | 🔵 🚨 — | 🔴 1/2/4 | ⬜ | join🔴 sect🟡 gen🔴 news🟢 dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd⬜ co🟢 set⬛ flw🔴 | -4.33 | -6.20 | -5.21 | — |
| — | sell | `RMD` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -0.67 | +0.67 | +2.40 | — |
| — | sell | `SKM` | extra | `blue` | 🔵 — — | 🟡 2/3/1 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟢 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🟡 | -1.11 | +4.00 | +4.58 | — |
| — | sell | `STE` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -0.49 | +0.43 | +0.44 | — |
| — | sell | `SYK` | book | `none` | — — — | 🟡 2/2/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🟡 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🟡 | -3.61 | -3.10 | -2.83 | — |
| — | sell | `TMO` | book | `none` | — 🚨 — | 🔴 1/2/3 | ⬜ | join🟡 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +2.28 | +2.56 | +0.66 | — |
| — | sell | `UTHR` | book | `none` | — 🚨 — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -1.54 | -3.03 | -2.41 | — |
| — | sell | `VST` | book | `none` | — 🚨 — | 🟡 1/3/3 | ⬜ | join🟡 sect🟡 gen🔴 news🟢 dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd⬜ co🟢 set⬛ flw🔴 | -2.63 | -4.55 | -3.09 | — |
| — | sell | `WTW` | book | `none` | 🔵 — — | 🔴 2/1/3 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🔴 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | +1.70 | +1.95 | +4.19 | — |
| — | sell | `ZBH` | book | `none` | — 🚨 — | 🟢 3/1/2 | ⬜ | join🟢 sect🟡 gen🔴 news⬛ dig⬜ jdg⬛ AB⬛ peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd⬜ co⬛ set⬛ flw🔴 | -1.76 | +0.24 | +0.35 | — |

Seats 1d n=17 · p_win=52.9% · p_loss=47.1% · avg_win=+3.00 · avg_loss=-1.39 · mean=+0.93 · clip30=+0.93 · payoff=2.15.

### 2026-08-21 · `hot_ab_peer+steady_blue+blue_white+blue+ab_and_peer` · n=24 (keep 22 / add 2 / drop 3)

Market: — · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → core `steady+blue` (52% hit / +9.54 mean on the mine board) → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d -0.41 · 2d -0.04 · 3d — · 1w -0.68 · W/L 11/12 · stock-book BUY 1d -0.74 · mine-only 1d +0.69 · universe med -0.36.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CRSP` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟢 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🟢 | -8.15 | -7.96 | — | -4.18 |
| 2 | buy | `OPCH` | book | `steady_blue` | 🔵 — — | 🟢 5/1/2 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | -0.50 | +0.96 | — | +0.04 |
| 3 | buy | `XP` | book | `steady_blue` | 🔵 — ⚪ | 🟢 6/2/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🟡 | +3.49 | +1.01 | — | +4.68 |
| 4 | buy | `FBRT` | book | `steady_blue` | — — — | 🟢 4/1/2 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬛ jdg⬛ AB🟢 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set🟢 flw🔴 | +0.60 | +0.96 | — | +0.60 |
| 5 | hold | `MOS` | book | `steady_blue` | 🔵 — ⚪ | 🟢 7/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat⬜ vol🟢 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟡 flw🟢 | -2.56 | -3.53 | — | -3.49 |
| 6 | hold | `GSHD` | book | `steady_blue` | 🔵 — — | 🟢 7/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | +2.17 | +1.01 | — | -2.52 |
| 7 | buy | `WGS` | book | `steady_blue` | — — — | 🟢 5/1/2 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | +2.18 | +1.77 | — | +6.22 |
| 8 | hold | `HLNE` | book | `steady_blue` | 🔵 — — | 🟢 7/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | +0.96 | +0.29 | — | +1.73 |
| 9 | hold | `NHI` | book | `steady_blue` | 🔵 — — | 🟢 6/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬛ jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co⬛ set🟢 flw🔴 | -0.85 | -1.31 | — | -2.00 |
| 10 | hold | `CE` | book | `steady_blue` | 🔵 — — | 🟢 7/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | -4.44 | -4.63 | — | -5.60 |
| 11 | buy | `NMRK` | book | `steady_blue` | — — — | 🟢 5/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬛ jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set🟢 flw🔴 | -0.25 | +1.57 | — | -2.51 |
| 12 | buy | `Z` | book | `steady_blue` | — — — | 🟡 3/2/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd⬜ co🟡 set🟢 flw🔴 | +1.16 | +4.37 | — | -2.10 |
| 13 | buy | `DNN` | book | `steady_blue` | 🔵 — — | 🟢 4/2/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg🟢 AB🔴 peer🔴 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd⬜ co🟢 set🔴 flw🟡 | +1.14 | +2.57 | — | +4.86 |
| 14 | hold | `OCUL` | book | `blue_white` | — — — | 🟢 7/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | -6.18 | -3.53 | — | -4.42 |
| 15 | buy | `ABR` | book | `blue_white` | — — — | 🟢 4/1/2 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬛ jdg⬛ AB🟢 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set🟢 flw🔴 | +0.00 | +0.38 | — | -4.01 |
| 16 | hold | `FIGR` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer⬛ heat⬜ vol🟡 cat⬜ buy🟢 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🟡 | -0.49 | -0.10 | — | -2.44 |
| 17 | buy | `GPK` | book | `blue` | — — — | 🔴 3/1/4 | ⬜ | join🔴 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd⬜ co🟢 set🟢 flw🔴 | -4.87 | -4.54 | — | -6.44 |
| 18 | hold | `EPAM` | book | `ab_and_peer` | — 🚨 — | 🟢 6/0/3 | ⬜ | join🔴 sect🟢 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟡 set🟢 flw🔴 | -0.01 | -0.35 | — | +0.92 |
| 19 | buy | `ZG` | book | `ab_and_peer` | — — — | 🟢 4/2/2 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd⬜ co🟡 set🟢 flw🔴 | +1.21 | +3.07 | — | -2.02 |
| 20 | buy | `VNT` | book | `ab_and_peer` | — — — | 🟢 5/1/3 | ⬜ | join🔴 sect🟢 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟡 set🟢 flw🔴 | +0.24 | +0.48 | — | +0.09 |
| 21 | buy | `NFG` | book | `ab_and_peer` | 🔵 — — | 🟢 6/1/2 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd⬜ co🟢 set🟢 flw🔴 | -1.46 | -0.88 | — | -0.39 |
| 22 | buy | `BFAM` | book | `ab_and_peer` | — 🚨 — | 🟢 4/1/3 | ⬜ | join🔴 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd⬜ co🟢 set🟢 flw🔴 | +3.16 | +1.48 | — | +1.82 |
| 23 | buy | `MT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟢 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🟢 | -0.20 | +0.71 | — | +2.09 |
| 24 | buy | `SUZ` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟢 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🟢 | +3.78 | +5.16 | — | +2.63 |

Dropped from 1d BUY:

| Ticker | why | stack | 1d |
|---|---|---|---:|
| `DUOL` | fade | `fade` | -0.46 |
| `CALX` | fade | `fade` | +0.37 |
| `BZ` | fade | `fade` | -4.89 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AUPH` | book | `blue_white` | 🔵 — — | 🟢 4/3/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟢 flw🟡 | -3.59 | -2.87 | -2.22 | -3.22 |
| — | sell | `CALX` | book | `steady_blue` | 🔵 — — | 🟢 5/2/2 | ⬜ | join🟡 sect🟢 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟡 set🟢 flw🔴 | -0.64 | +0.20 | -1.36 | -4.93 |
| — | sell | `CELH` | book | `blue_white` | 🔵 — ⚪ | 🟡 4/4/0 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟡 set🟢 flw🟡 | +2.52 | +7.11 | +8.84 | +8.84 |
| — | sell | `ELF` | book | `steady_blue` | 🔵 — — | 🟢 4/3/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟡 set🟢 flw🔴 | +3.53 | +4.52 | +6.20 | +7.39 |
| — | sell | `IRTC` | book | `steady_blue` | 🔵 — — | 🟡 3/3/2 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟡 flw🔴 | +0.42 | -0.78 | -2.67 | -6.86 |
| — | sell | `KC` | extra | `hot_ab_peer` | 🔵 — — | 🟢 6/1/2 | ⬜ | join🔴 sect🟢 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat⬜ vol🟢 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟡 set🟢 flw🟢 | -2.45 | -6.40 | -5.78 | -9.07 |
| — | sell | `OGS` | book | `steady_blue` | 🔵 — — | 🟢 4/3/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟡 set🟢 flw🔴 | -3.15 | -3.61 | -2.39 | -1.48 |
| — | sell | `UBS` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/0 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟢 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟢 flw🟢 | +0.17 | +1.18 | +1.30 | +2.50 |
| — | sell | `WRBY` | book | `blue_white` | 🔵 — — | 🟢 5/2/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd⬜ co🟢 set🟢 flw🔴 | -0.07 | -4.73 | -2.58 | -7.24 |

Seats 1d n=24 · p_win=45.8% · p_loss=50.0% · avg_win=+1.83 · avg_loss=-2.50 · mean=-0.41 · clip30=-0.41 · payoff=0.73.

### 2026-08-27 · `steady_blue+blue_white+ab_and_peer+hot_ab_peer` · n=19 (keep 16 / add 3 / drop 9)

Market: — · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → core `steady+blue` (52% hit / +9.54 mean on the mine board) → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean) → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d -0.13 · 2d -1.15 · 3d -1.15 · 1w -2.42 · W/L 8/11 · stock-book BUY 1d -0.27 · mine-only 1d +1.13 · universe med -0.13.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `ACMR` | book | `steady_blue` | 🔵 — — | 🟢 8/2/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟢 set🟢 flw🔴 | +1.74 | -5.93 | -5.93 | -9.14 |
| 2 | hold | `VNT` | book | `steady_blue` | 🔵 — — | 🟢 7/1/2 | ⬜ | join🔴 sect🟢 gen🟢 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬜ buy🟢 yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟢 set🟢 flw🔴 | -1.69 | -2.76 | -2.76 | -4.39 |
| 3 | buy | `MNDY` | book | `steady_blue` | 🔵 — — | 🟢 6/2/2 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🟢 chd🔴 co🟢 set🟢 flw🔴 | +7.51 | +8.82 | +8.82 | +7.17 |
| 4 | buy | `CRK` | book | `steady_blue` | — — — | 🟡 4/1/4 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | +0.83 | -1.45 | -1.45 | +2.76 |
| 5 | buy | `CXT` | book | `steady_blue` | — — — | 🟢 4/2/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -1.84 | -1.01 | -1.01 | -3.44 |
| 6 | hold | `BFAM` | book | `steady_blue` | — — — | 🟢 6/0/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬜ buy🟢 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -0.17 | +0.47 | +0.47 | -0.78 |
| 7 | buy | `SFM` | book | `steady_blue` | — 🚨 — | 🟡 3/3/3 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🔴 co🟡 set🟢 flw🔴 | -6.67 | -6.18 | -6.18 | -5.56 |
| 8 | buy | `DEC` | book | `steady_blue` | — — — | 🔴 4/1/5 | ⬜ | join🔴 sect🔴 gen🟢 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | +0.94 | -1.21 | -1.21 | +0.34 |
| 9 | buy | `KBR` | book | `steady_blue` | — — — | 🟢 5/1/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | +0.69 | +0.26 | +0.26 | +3.85 |
| 10 | buy | `OSK` | book | `steady_blue` | — — — | 🟢 5/1/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -0.49 | -2.23 | -2.23 | -2.14 |
| 11 | buy | `RRC` | book | `steady_blue` | — — — | 🟢 5/1/4 | ⬜ | join🟢 sect🔴 gen🟢 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | +0.22 | -0.22 | -0.22 | -0.55 |
| 12 | hold | `EPAM` | book | `blue_white` | 🔵 — — | 🟢 7/1/2 | ⬜ | join🔴 sect🟢 gen🟢 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬜ buy🟢 yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟢 set🟢 flw🔴 | +3.12 | +4.97 | +4.97 | +5.98 |
| 13 | buy | `ICL` | book | `ab_and_peer` | — — — | 🟢 6/1/3 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🟢 chd🔴 co🟢 set🟢 flw🔴 | -0.18 | -1.41 | -1.41 | -0.35 |
| 14 | buy | `ALHC` | book | `ab_and_peer` | — — — | 🔴 3/2/5 | ⬜ | join🔴 sect🟡 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🔴 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🔴 co🟡 set🟢 flw🔴 | -2.45 | -2.01 | -2.01 | -3.60 |
| 15 | hold | `Z` | book | `ab_and_peer` | — — — | 🟢 6/2/1 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬜ buy🟢 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🔴 | +1.37 | +2.03 | +2.03 | -1.69 |
| 16 | buy | `ROST` | extra | `hot_ab_peer` | — — — | 🟢 4/2/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -2.71 | -3.27 | -3.27 | -3.50 |
| 17 | buy | `TRON` | extra | `hot_ab_peer` | — — — | 🟢 4/2/3 | ⬜ | join🟡 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -0.47 | -3.26 | -3.26 | -20.93 |
| 18 | buy | `RZLT` | extra | `hot_ab_peer` | — — — | 🟢 5/2/3 | ⬜ | join🔴 sect🟡 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🔴 | -1.19 | -8.33 | -8.33 | -7.74 |
| 19 | hold | `GPK` | book | `none` | — — — | 🟢 6/0/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬜ buy🟢 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -1.05 | +0.96 | +0.96 | -2.18 |

Dropped from 1d BUY:

| Ticker | why | stack | 1d |
|---|---|---|---:|
| `MOS` | fade | `fade` | -1.66 |
| `ELF` | fade | `fade` | -0.75 |
| `XP` | fade | `fade` | -0.73 |
| `SLI` | fade | `fade` | +1.15 |
| `LW` | fade | `fade` | -0.83 |
| `WT` | fade | `fade` | +1.13 |
| `TIGR` | fade | `fade` | -7.33 |
| `BXSL` | fade | `fade` | -0.76 |
| `DNN` | fade | `fade` | +1.10 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABR` | book | `blue_white` | — — — | 🟢 4/1/2 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬛ jdg⬛ AB🟢 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set🟢 flw🔴 | +0.00 | +0.38 | — | -4.01 |
| — | sell | `CE` | book | `steady_blue` | 🔵 — — | 🟢 7/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | -4.44 | -4.63 | — | -5.60 |
| — | sell | `CRSP` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟢 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🟢 | -8.15 | -7.96 | — | -4.18 |
| — | sell | `DNN` | book | `steady_blue` | 🔵 — — | 🟢 4/2/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg🟢 AB🔴 peer🔴 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd⬜ co🟢 set🔴 flw🟡 | +1.14 | +2.57 | — | +4.86 |
| — | sell | `FBRT` | book | `steady_blue` | — — — | 🟢 4/1/2 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬛ jdg⬛ AB🟢 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set🟢 flw🔴 | +0.60 | +0.96 | — | +0.60 |
| — | sell | `FIGR` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer⬛ heat⬜ vol🟡 cat⬜ buy🟢 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🟡 | -0.49 | -0.10 | — | -2.44 |
| — | sell | `GSHD` | book | `steady_blue` | 🔵 — — | 🟢 7/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | +2.17 | +1.01 | — | -2.52 |
| — | sell | `HLNE` | book | `steady_blue` | 🔵 — — | 🟢 7/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | +0.96 | +0.29 | — | +1.73 |
| — | sell | `MOS` | book | `steady_blue` | 🔵 — ⚪ | 🟢 7/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat⬜ vol🟢 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟡 flw🟢 | -2.56 | -3.53 | — | -3.49 |
| — | sell | `MT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟢 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🟢 | -0.20 | +0.71 | — | +2.09 |
| — | sell | `NFG` | book | `ab_and_peer` | 🔵 — — | 🟢 6/1/2 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd⬜ co🟢 set🟢 flw🔴 | -1.46 | -0.88 | — | -0.39 |
| — | sell | `NHI` | book | `steady_blue` | 🔵 — — | 🟢 6/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬛ jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd⬜ co⬛ set🟢 flw🔴 | -0.85 | -1.31 | — | -2.00 |
| — | sell | `NMRK` | book | `steady_blue` | — — — | 🟢 5/1/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig⬛ jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co⬛ set🟢 flw🔴 | -0.25 | +1.57 | — | -2.51 |
| — | sell | `OCUL` | book | `blue_white` | — — — | 🟢 7/0/1 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟢 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | -6.18 | -3.53 | — | -4.42 |
| — | sell | `OPCH` | book | `steady_blue` | 🔵 — — | 🟢 5/1/2 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | -0.50 | +0.96 | — | +0.04 |
| — | sell | `SUZ` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟢 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🟢 | +3.78 | +5.16 | — | +2.63 |
| — | sell | `WGS` | book | `steady_blue` | — — — | 🟢 5/1/2 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🔴 | +2.18 | +1.77 | — | +6.22 |
| — | sell | `XP` | book | `steady_blue` | 🔵 — ⚪ | 🟢 6/2/0 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat⬜ vol🟡 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd⬜ co🟢 set🟢 flw🟡 | +3.49 | +1.01 | — | +4.68 |
| — | sell | `ZG` | book | `ab_and_peer` | — — — | 🟢 4/2/2 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat⬜ vol🔴 cat⬜ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd⬜ co🟡 set🟢 flw🔴 | +1.21 | +3.07 | — | -2.02 |

Seats 1d n=19 · p_win=42.1% · p_loss=57.9% · avg_win=+2.05 · avg_loss=-1.72 · mean=-0.13 · clip30=-0.13 · payoff=1.19.

### 2026-08-30 · `steady_blue+ab_and_peer+alarm_rebound+hot_ab_peer` · n=25 (keep 20 / add 5 / drop 5)

Market: — · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → core `steady+blue` (52% hit / +9.54 mean on the mine board) → scalp `ab AND peer` (high hit, modest mean) → rebound `alarm AND NOT white` → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d +0.14 · 2d -0.62 · 3d -1.48 · 1w -0.27 · W/L 7/6 · stock-book BUY 1d +0.06 · mine-only 1d -0.10 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `DUOL` | book | `steady_blue` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -0.21 | +6.00 | +8.02 | +8.06 |
| 2 | buy | `WAY` | book | `steady_blue` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -0.23 | -1.83 | -0.61 |
| 3 | buy | `ATHM` | book | `steady_blue` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -5.12 | -3.20 | -5.61 |
| 4 | hold | `BFAM` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -1.24 | -2.33 | -4.97 |
| 5 | buy | `NCNO` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -0.48 | -1.70 | -3.00 | +2.78 |
| 6 | hold | `MNDY` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -0.58 | -1.51 | -4.17 | -3.36 |
| 7 | buy | `KD` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -0.30 | +1.89 | -0.61 | +1.06 |
| 8 | hold | `CRK` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +1.54 | +4.27 | +12.11 | +4.62 |
| 9 | buy | `ZG` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -2.24 | -6.15 | -1.56 |
| 10 | buy | `COUR` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.15 | -0.62 | -4.48 | -7.11 |
| 11 | buy | `LW` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -2.75 | -4.33 | -8.26 |
| 12 | buy | `KT` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | +0.26 | +0.20 | +1.02 |
| 13 | buy | `ELF` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -1.01 | +4.23 | +1.38 | +3.18 |
| 14 | hold | `Z` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -0.06 | -3.65 | -6.20 | -0.90 |
| 15 | hold | `ALHC` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -1.61 | -0.22 | -0.51 |
| 16 | buy | `CVI` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | +2.63 | +2.66 | +4.36 |
| 17 | buy | `TFPM` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -2.73 | -3.97 | +1.62 |
| 18 | buy | `PBH` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -1.26 | +0.32 | +0.17 |
| 19 | buy | `FIGR` | book | `alarm_rebound` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +1.00 | -0.97 | -6.52 | +0.44 |
| 20 | buy | `DTM` | extra | `hot_ab_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.78 | +1.15 | +0.35 | -0.73 |
| 21 | buy | `ANF` | extra | `hot_ab_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.58 | -3.65 | -5.21 | -3.29 |
| 22 | buy | `MATV` | extra | `hot_ab_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -1.98 | -0.66 | +3.21 |
| 23 | buy | `URBN` | extra | `hot_ab_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -0.49 | -2.22 | -0.63 |
| 24 | buy | `CRML` | extra | `hot_ab_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +1.26 | -0.70 | -2.81 | +3.37 |
| 25 | buy | `LEU` | book | `none` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.68 | -3.52 | -4.25 | -3.03 |

Dropped from 1d BUY:

| Ticker | why | stack | 1d |
|---|---|---|---:|
| `RRC` | fade | `fade` | +0.77 |
| `XP` | fade | `fade` | +0.00 |
| `HLNE` | fade | `fade` | +0.00 |
| `SEZL` | fade | `fade` | -0.10 |
| `MH` | swapped_for_mine_extra | `none` | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ACMR` | book | `steady_blue` | 🔵 — — | 🟢 8/2/1 | ⬜ | join🟢 sect🟢 gen🟢 news🟢 dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟢 set🟢 flw🔴 | +1.74 | -5.93 | -5.93 | -9.14 |
| — | sell | `CXT` | book | `steady_blue` | — — — | 🟢 4/2/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -1.84 | -1.01 | -1.01 | -3.44 |
| — | sell | `DEC` | book | `steady_blue` | — — — | 🔴 4/1/5 | ⬜ | join🔴 sect🔴 gen🟢 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | +0.94 | -1.21 | -1.21 | +0.34 |
| — | sell | `EPAM` | book | `blue_white` | 🔵 — — | 🟢 7/1/2 | ⬜ | join🔴 sect🟢 gen🟢 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬜ buy🟢 yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟢 set🟢 flw🔴 | +3.12 | +4.97 | +4.97 | +5.98 |
| — | sell | `GPK` | book | `none` | — — — | 🟢 6/0/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬜ buy🟢 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -1.05 | +0.96 | +0.96 | -2.18 |
| — | sell | `ICL` | book | `ab_and_peer` | — — — | 🟢 6/1/3 | ⬜ | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🟢 chd🔴 co🟢 set🟢 flw🔴 | -0.18 | -1.41 | -1.41 | -0.35 |
| — | sell | `KBR` | book | `steady_blue` | — — — | 🟢 5/1/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | +0.69 | +0.26 | +0.26 | +3.85 |
| — | sell | `OSK` | book | `steady_blue` | — — — | 🟢 5/1/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -0.49 | -2.23 | -2.23 | -2.14 |
| — | sell | `ROST` | extra | `hot_ab_peer` | — — — | 🟢 4/2/3 | ⬜ | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -2.71 | -3.27 | -3.27 | -3.50 |
| — | sell | `RRC` | book | `steady_blue` | — — — | 🟢 5/1/4 | ⬜ | join🟢 sect🔴 gen🟢 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | +0.22 | -0.22 | -0.22 | -0.55 |
| — | sell | `RZLT` | extra | `hot_ab_peer` | — — — | 🟢 5/2/3 | ⬜ | join🔴 sect🟡 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🔴 | -1.19 | -8.33 | -8.33 | -7.74 |
| — | sell | `SFM` | book | `steady_blue` | — 🚨 — | 🟡 3/3/3 | ⬜ | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🔴 co🟡 set🟢 flw🔴 | -6.67 | -6.18 | -6.18 | -5.56 |
| — | sell | `TRON` | extra | `hot_ab_peer` | — — — | 🟢 4/2/3 | ⬜ | join🟡 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬜ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -0.47 | -3.26 | -3.26 | -20.93 |
| — | sell | `VNT` | book | `steady_blue` | 🔵 — — | 🟢 7/1/2 | ⬜ | join🔴 sect🟢 gen🟢 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬜ buy🟢 yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟢 set🟢 flw🔴 | -1.69 | -2.76 | -2.76 | -4.39 |

Seats 1d n=25 · p_win=28.0% · p_loss=24.0% · avg_win=+0.86 · avg_loss=-0.44 · mean=+0.14 · clip30=+0.14 · payoff=1.95.

### 2026-08-31 · `hot_ab_peer+steady_blue+blue` · n=12 (keep 10 / add 2 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → core `steady+blue` (52% hit / +9.54 mean on the mine board) → baseline `blue`

Overlay 1d -0.33 · 2d -1.27 · 3d -0.87 · 1w -0.70 · W/L 5/7 · stock-book BUY 1d -0.48 · mine-only 1d -0.08 · universe med -0.80.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CRM` | book | `hot_ab_peer` | 🔵 — — | 🟢 7/2/2 | probable | join🔴 sect🟢 gen🔴 news🟢 dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟢 set🟢 flw🟡 | +0.62 | +1.65 | +1.19 | +2.09 |
| 2 | buy | `CVX` | book | `steady_blue` | 🔵 — — | 🟢 6/3/2 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +1.09 | +2.51 | +2.87 | +1.32 |
| 3 | buy | `BMO` | book | `steady_blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +6.36 | -3.10 | -0.50 | +0.98 |
| 4 | buy | `CVE` | book | `steady_blue` | 🔵 — — | 🟢 5/2/4 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg🟢 AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.67 | +1.25 | +0.28 | -1.07 |
| 5 | buy | `AON` | book | `steady_blue` | 🔵 — — | 🟢 4/2/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟢 set🟢 flw🟡 | -8.67 | -8.15 | -6.86 | -9.05 |
| 6 | buy | `LIN` | book | `blue` | 🔵 — — | 🟢 7/2/2 | probable | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.07 | -0.60 | -0.46 | -2.48 |
| 7 | buy | `AMZN` | book | `blue` | 🔵 — — | 🟢 4/3/3 | probable | join🟡 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟡 | -2.83 | -3.83 | -3.80 | -2.47 |
| 8 | buy | `MPC` | book | `blue` | 🔵 — — | 🟢 7/3/1 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.91 | +2.24 | +3.31 | +3.82 |
| 9 | buy | `CM` | book | `blue` | 🔵 — — | 🟢 8/1/1 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟡 | -1.38 | -1.67 | +1.16 | +2.77 |
| 10 | buy | `AMGN` | book | `blue` | 🔵 — — | 🔴 3/2/6 | probable | join🟢 sect🔴 gen🔴 news🔴 dig🔴 jdg🟢 AB🟢 peer🟡 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -0.22 | +1.64 | +2.73 | +1.43 |
| 11 | buy | `TENB` | extra | `hot_ab_peer` | — — — | 🟢 5/3/2 | probable | join🔴 sect🟢 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟡 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.64 | -5.41 | -8.69 | -8.67 |
| 12 | buy | `ESI` | extra | `hot_ab_peer` | — — — | 🟢 6/2/2 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +1.54 | -1.83 | -1.63 | +2.89 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ALHC` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -1.61 | -0.22 | -0.51 |
| — | sell | `ANF` | extra | `hot_ab_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.58 | -3.65 | -5.21 | -3.29 |
| — | sell | `ATHM` | book | `steady_blue` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -5.12 | -3.20 | -5.61 |
| — | sell | `BFAM` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -1.24 | -2.33 | -4.97 |
| — | sell | `COUR` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.15 | -0.62 | -4.48 | -7.11 |
| — | sell | `CRK` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +1.54 | +4.27 | +12.11 | +4.62 |
| — | sell | `CRML` | extra | `hot_ab_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +1.26 | -0.70 | -2.81 | +3.37 |
| — | sell | `CVI` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | +2.63 | +2.66 | +4.36 |
| — | sell | `DTM` | extra | `hot_ab_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.78 | +1.15 | +0.35 | -0.73 |
| — | sell | `DUOL` | book | `steady_blue` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -0.21 | +6.00 | +8.02 | +8.06 |
| — | sell | `ELF` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -1.01 | +4.23 | +1.38 | +3.18 |
| — | sell | `FIGR` | book | `alarm_rebound` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +1.00 | -0.97 | -6.52 | +0.44 |
| — | sell | `KD` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -0.30 | +1.89 | -0.61 | +1.06 |
| — | sell | `KT` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | +0.26 | +0.20 | +1.02 |
| — | sell | `LEU` | book | `none` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.68 | -3.52 | -4.25 | -3.03 |
| — | sell | `LW` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -2.75 | -4.33 | -8.26 |
| — | sell | `MATV` | extra | `hot_ab_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -1.98 | -0.66 | +3.21 |
| — | sell | `MNDY` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -0.58 | -1.51 | -4.17 | -3.36 |
| — | sell | `NCNO` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -0.48 | -1.70 | -3.00 | +2.78 |
| — | sell | `PBH` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -1.26 | +0.32 | +0.17 |
| — | sell | `TFPM` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -2.73 | -3.97 | +1.62 |
| — | sell | `URBN` | extra | `hot_ab_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -0.49 | -2.22 | -0.63 |
| — | sell | `WAY` | book | `steady_blue` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -0.23 | -1.83 | -0.61 |
| — | sell | `Z` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | -0.06 | -3.65 | -6.20 | -0.90 |
| — | sell | `ZG` | book | `ab_and_peer` | ⬜ ⬜ ⬜ | ⬜ | ⬜ | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬜ buy⬛ yΔ⬛ | mkt🟡 par⬛ chd⬛ co⬛ set⬛ flw⬛ | +0.00 | -2.24 | -6.15 | -1.56 |

Seats 1d n=12 · p_win=41.7% · p_loss=58.3% · avg_win=+2.10 · avg_loss=-2.07 · mean=-0.33 · clip30=-0.33 · payoff=1.02.

### 2026-09-01 · `steady_blue+blue+ab_and_peer` · n=11 (keep 10 / add 1 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → core `steady+blue` (52% hit / +9.54 mean on the mine board) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d -1.01 · 2d -0.60 · 3d -0.58 · 1w -1.11 · W/L 2/9 · stock-book BUY 1d -1.01 · mine-only 1d -0.64 · universe med -1.04.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `DHT` | book | `steady_blue` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.05 | +0.85 | +1.46 | +4.87 |
| 2 | buy | `CNR` | book | `steady_blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.04 | +0.35 | -4.76 | -2.62 |
| 3 | buy | `KMI` | book | `steady_blue` | 🔵 — — | 🟢 4/2/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.69 | -2.08 | -3.22 | -3.83 |
| 4 | buy | `FTI` | book | `steady_blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.53 | +0.18 | +0.69 | +0.39 |
| 5 | buy | `LNG` | book | `steady_blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.12 | +0.47 | -1.23 | -0.84 |
| 6 | buy | `DK` | book | `steady_blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.72 | -5.23 | -3.97 | -4.68 |
| 7 | buy | `OXY` | book | `steady_blue` | 🔵 — — | 🟢 7/1/2 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.03 | -0.03 | -0.53 | -1.46 |
| 8 | buy | `INVX` | book | `steady_blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.37 | +1.56 | +0.42 | -1.96 |
| 9 | buy | `DOCS` | book | `blue` | 🔵 — — | 🟢 6/1/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.61 | -1.72 | +1.20 | -1.61 |
| 10 | hold | `CRM` | book | `ab_and_peer` | — — — | 🟢 7/1/3 | probable | join🔴 sect🟢 gen🔴 news🟢 dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🔴 par🟡 chd🟡 co🟢 set🟢 flw🟡 | +1.02 | +0.56 | +3.50 | +1.46 |
| 11 | buy | `G` | extra | `steady_blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.02 | -1.55 | +0.00 | -2.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AMGN` | book | `blue` | 🔵 — — | 🔴 3/2/6 | probable | join🟢 sect🔴 gen🔴 news🔴 dig🔴 jdg🟢 AB🟢 peer🟡 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟢 set🟢 flw🔴 | -0.22 | +1.64 | +2.73 | +1.43 |
| — | sell | `AMZN` | book | `blue` | 🔵 — — | 🟢 4/3/3 | probable | join🟡 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟡 | -2.83 | -3.83 | -3.80 | -2.47 |
| — | sell | `AON` | book | `steady_blue` | 🔵 — — | 🟢 4/2/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟢 set🟢 flw🟡 | -8.67 | -8.15 | -6.86 | -9.05 |
| — | sell | `BMO` | book | `steady_blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +6.36 | -3.10 | -0.50 | +0.98 |
| — | sell | `CM` | book | `blue` | 🔵 — — | 🟢 8/1/1 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟡 | -1.38 | -1.67 | +1.16 | +2.77 |
| — | sell | `CVE` | book | `steady_blue` | 🔵 — — | 🟢 5/2/4 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg🟢 AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.67 | +1.25 | +0.28 | -1.07 |
| — | sell | `CVX` | book | `steady_blue` | 🔵 — — | 🟢 6/3/2 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +1.09 | +2.51 | +2.87 | +1.32 |
| — | sell | `ESI` | extra | `hot_ab_peer` | — — — | 🟢 6/2/2 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +1.54 | -1.83 | -1.63 | +2.89 |
| — | sell | `LIN` | book | `blue` | 🔵 — — | 🟢 7/2/2 | probable | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.07 | -0.60 | -0.46 | -2.48 |
| — | sell | `MPC` | book | `blue` | 🔵 — — | 🟢 7/3/1 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.91 | +2.24 | +3.31 | +3.82 |
| — | sell | `TENB` | extra | `hot_ab_peer` | — — — | 🟢 5/3/2 | probable | join🔴 sect🟢 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟡 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.64 | -5.41 | -8.69 | -8.67 |

Seats 1d n=11 · p_win=18.2% · p_loss=81.8% · avg_win=+0.53 · avg_loss=-1.35 · mean=-1.01 · clip30=-1.01 · payoff=0.39.

### 2026-09-02 · `hot_ab_peer+blue` · n=13 (keep 10 / add 3 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → baseline `blue`

Overlay 1d +0.08 · 2d -0.77 · 3d -1.32 · 1w -1.32 · W/L 7/5 · stock-book BUY 1d +0.41 · mine-only 1d -0.29 · universe med +0.75.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `PBF` | book | `hot_ab_peer` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.65 | +0.45 | -0.87 | -0.87 |
| 2 | buy | `BG` | book | `blue` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.50 | -0.76 | -1.93 | -1.93 |
| 3 | buy | `CVS` | book | `blue` | 🔵 — — | 🟢 6/2/3 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.38 | -0.41 | -0.88 | -0.88 |
| 4 | buy | `ADM` | book | `blue` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.98 | -0.20 | +0.07 | +0.07 |
| 5 | buy | `COR` | book | `blue` | 🔵 — — | 🟢 4/3/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg🟢 AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.63 | +1.89 | -0.01 | -0.01 |
| 6 | buy | `CVE` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.97 | -1.00 | -2.29 | -2.29 |
| 7 | buy | `CVX` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.35 | +0.13 | -1.16 | -1.16 |
| 8 | buy | `EOG` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +0.41 | -1.61 | -2.13 | -2.13 |
| 9 | buy | `CNQ` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -1.29 | -2.61 | -2.61 |
| 10 | buy | `BZ` | extra | `hot_ab_peer` | 🔵 — — | 🟡 3/3/3 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | -1.43 | -4.05 | -3.59 | -3.59 |
| 11 | buy | `CHEF` | extra | `hot_ab_peer` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.81 | -1.13 | -1.00 | -1.00 |
| 12 | buy | `EDU` | extra | `hot_ab_peer` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.15 | -1.42 | +0.76 | +0.76 |
| 13 | hold | `OXY` | book | `none` | 🔵 — — | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.07 | -0.56 | -1.49 | -1.49 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `CNR` | book | `steady_blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.04 | +0.35 | -4.76 | -2.62 |
| — | sell | `CRM` | book | `ab_and_peer` | — — — | 🟢 7/1/3 | probable | join🔴 sect🟢 gen🔴 news🟢 dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🔴 par🟡 chd🟡 co🟢 set🟢 flw🟡 | +1.02 | +0.56 | +3.50 | +1.46 |
| — | sell | `DHT` | book | `steady_blue` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.05 | +0.85 | +1.46 | +4.87 |
| — | sell | `DK` | book | `steady_blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.72 | -5.23 | -3.97 | -4.68 |
| — | sell | `DOCS` | book | `blue` | 🔵 — — | 🟢 6/1/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.61 | -1.72 | +1.20 | -1.61 |
| — | sell | `FTI` | book | `steady_blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.53 | +0.18 | +0.69 | +0.39 |
| — | sell | `G` | extra | `steady_blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.02 | -1.55 | +0.00 | -2.00 |
| — | sell | `INVX` | book | `steady_blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.37 | +1.56 | +0.42 | -1.96 |
| — | sell | `KMI` | book | `steady_blue` | 🔵 — — | 🟢 4/2/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.69 | -2.08 | -3.22 | -3.83 |
| — | sell | `LNG` | book | `steady_blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.12 | +0.47 | -1.23 | -0.84 |

Seats 1d n=13 · p_win=53.8% · p_loss=38.5% · avg_win=+0.81 · avg_loss=-0.93 · mean=+0.08 · clip30=+0.08 · payoff=0.87.

### 2026-09-03 · `hot_ab_peer+blue_white+blue` · n=12 (keep 8 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → baseline `blue`

Overlay 1d +0.04 · 2d -0.65 · 3d -0.65 · 1w +0.14 · W/L 4/7 · stock-book BUY 1d -0.11 · mine-only 1d -0.54 · universe med +0.40.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `VAL` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/4/2 | group leader | join🟡 sect🔴 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -3.00 | -6.25 | -6.25 | -5.97 |
| 2 | buy | `AVGO` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/3/1 | catalyst | join🔴 sect🟢 gen🟡 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟢 set🟡 flw🟢 | -2.75 | -2.55 | -2.55 | -2.03 |
| 3 | buy | `WAY` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/4/0 | group leader | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.40 | -2.53 | -2.53 | -2.53 |
| 4 | buy | `VFF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.04 | +1.04 | +1.04 |
| 5 | buy | `CEG` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/4/0 | group leader | join🟢 sect🟡 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.72 | +3.08 | +3.08 | +3.67 |
| 6 | buy | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.30 | -2.01 | -2.01 | -2.65 |
| 7 | hold | `ADM` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/1 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat🟡 buy🟢 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.17 | -0.90 | -0.90 | -1.58 |
| 8 | buy | `HPE` | book | `blue` | 🔵 — ⚪ | 🟢 6/4/1 | catalyst | join🟢 sect🟢 gen🟡 news🟢 dig🟢 jdg🟡 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟢 set🟢 flw🟢 | +5.04 | +0.33 | +0.33 | -0.62 |
| 9 | buy | `CABA` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/4/0 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.52 | -2.80 | -2.80 | +8.96 |
| 10 | buy | `MGNI` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/4/2 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.00 | -2.97 | -2.97 | -3.50 |
| 11 | buy | `VSTM` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/3/0 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.50 | +2.24 | +2.24 | +1.37 |
| 12 | buy | `TDS` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/5/1 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +5.44 | +5.46 | +5.46 | +5.46 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BG` | book | `blue` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.50 | -0.76 | -1.93 | -1.93 |
| — | sell | `BZ` | extra | `hot_ab_peer` | 🔵 — — | 🟡 3/3/3 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | -1.43 | -4.05 | -3.59 | -3.59 |
| — | sell | `CHEF` | extra | `hot_ab_peer` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.81 | -1.13 | -1.00 | -1.00 |
| — | sell | `CNQ` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -1.29 | -2.61 | -2.61 |
| — | sell | `COR` | book | `blue` | 🔵 — — | 🟢 4/3/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg🟢 AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.63 | +1.89 | -0.01 | -0.01 |
| — | sell | `CVE` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.97 | -1.00 | -2.29 | -2.29 |
| — | sell | `CVS` | book | `blue` | 🔵 — — | 🟢 6/2/3 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.38 | -0.41 | -0.88 | -0.88 |
| — | sell | `CVX` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.35 | +0.13 | -1.16 | -1.16 |
| — | sell | `EDU` | extra | `hot_ab_peer` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.15 | -1.42 | +0.76 | +0.76 |
| — | sell | `EOG` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +0.41 | -1.61 | -2.13 | -2.13 |
| — | sell | `OXY` | book | `none` | 🔵 — — | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.07 | -0.56 | -1.49 | -1.49 |
| — | sell | `PBF` | book | `hot_ab_peer` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.65 | +0.45 | -0.87 | -0.87 |

Seats 1d n=12 · p_win=33.3% · p_loss=58.3% · avg_win=+3.29 · avg_loss=-1.81 · mean=+0.04 · clip30=+0.04 · payoff=1.82.

### 2026-09-04 · `hot_ab_peer+blue_white+ab_and_peer` · n=16 (keep 16 / add 0 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d -1.47 · 2d -1.47 · 3d -1.47 · 1w -5.25 · W/L 3/13 · stock-book BUY 1d -1.47 · mine-only 1d -0.55 · universe med +0.11.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `MRX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +3.46 | +3.46 | +3.46 | +0.09 |
| 2 | buy | `HOOD` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.09 | -2.09 | -2.09 | -7.57 |
| 3 | buy | `XP` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.70 | -0.70 | -0.70 | -4.80 |
| 4 | buy | `ASND` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.21 | -0.21 | -0.21 | -3.80 |
| 5 | buy | `OSCR` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.03 | +0.03 | +0.03 | -1.49 |
| 6 | buy | `NVAX` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.16 | -1.16 | -1.16 | -4.74 |
| 7 | buy | `ATRC` | book | `blue_white` | 🔵 — ⚪ | 🟢 9/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.79 | -1.79 | -1.79 | +1.09 |
| 8 | buy | `NU` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/3/0 | standard | join🟢 sect🟡 gen🟢 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.98 | -1.98 | -1.98 | -4.34 |
| 9 | buy | `DUOL` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.75 | -2.75 | -2.75 | -12.33 |
| 10 | buy | `SONO` | book | `ab_and_peer` | — — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.95 | -4.95 | -4.95 | -9.96 |
| 11 | buy | `FUBO` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟡 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.93 | -2.93 | -2.93 | -7.59 |
| 12 | buy | `VNT` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.85 | +0.85 | +0.85 | -3.51 |
| 13 | buy | `STGW` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.46 | -1.46 | -1.46 | -4.27 |
| 14 | buy | `MTCH` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.34 | -1.34 | -1.34 | -2.36 |
| 15 | buy | `NCNO` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.16 | -2.16 | -2.16 | -8.04 |
| 16 | buy | `UPWK` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.35 | -4.35 | -4.35 | -10.34 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ADM` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/1 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat🟡 buy🟢 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.17 | -0.90 | -0.90 | -1.58 |
| — | sell | `AVGO` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/3/1 | catalyst | join🔴 sect🟢 gen🟡 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟢 set🟡 flw🟢 | -2.75 | -2.55 | -2.55 | -2.03 |
| — | sell | `CABA` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/4/0 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.52 | -2.80 | -2.80 | +8.96 |
| — | sell | `CEG` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/4/0 | group leader | join🟢 sect🟡 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.72 | +3.08 | +3.08 | +3.67 |
| — | sell | `HPE` | book | `blue` | 🔵 — ⚪ | 🟢 6/4/1 | catalyst | join🟢 sect🟢 gen🟡 news🟢 dig🟢 jdg🟡 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟢 set🟢 flw🟢 | +5.04 | +0.33 | +0.33 | -0.62 |
| — | sell | `MGNI` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/4/2 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.00 | -2.97 | -2.97 | -3.50 |
| — | sell | `TDS` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/5/1 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +5.44 | +5.46 | +5.46 | +5.46 |
| — | sell | `VAL` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/4/2 | group leader | join🟡 sect🔴 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -3.00 | -6.25 | -6.25 | -5.97 |
| — | sell | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.30 | -2.01 | -2.01 | -2.65 |
| — | sell | `VFF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.04 | +1.04 | +1.04 |
| — | sell | `VSTM` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/3/0 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.50 | +2.24 | +2.24 | +1.37 |
| — | sell | `WAY` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/4/0 | group leader | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.40 | -2.53 | -2.53 | -2.53 |

Seats 1d n=16 · p_win=18.8% · p_loss=81.2% · avg_win=+1.45 · avg_loss=-2.14 · mean=-1.47 · clip30=-1.47 · payoff=0.68.

### 2026-09-06 · `hot_ab_peer+blue_white+ab_and_peer` · n=12 (keep 8 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d -0.14 · 3d -2.79 · 1w -4.29 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `WWW` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -5.64 | -4.00 |
| 2 | buy | `CMBT` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.62 | -0.72 | -0.05 |
| 3 | buy | `FIVE` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.87 | -2.01 | -3.01 |
| 4 | buy | `VYX` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.88 | -8.53 | -6.46 |
| 5 | buy | `ORCL` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +2.67 | +1.79 | -5.35 |
| 6 | buy | `KNX` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -1.62 | -4.45 | -5.58 |
| 7 | buy | `WCC` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.16 | +1.15 | +1.38 |
| 8 | buy | `MHK` | book | `ab_and_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.99 | -4.26 | -5.12 |
| 9 | buy | `SWBI` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | -0.47 | +3.96 | +2.02 |
| 10 | buy | `DAKT` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | -1.55 | -7.54 |
| 11 | buy | `KMT` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -4.45 | -5.09 |
| 12 | buy | `TARS` | extra | `hot_ab_peer` | — 🚨 ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | -8.82 | -12.63 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ASND` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.21 | -0.21 | -0.21 | -3.80 |
| — | sell | `ATRC` | book | `blue_white` | 🔵 — ⚪ | 🟢 9/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.79 | -1.79 | -1.79 | +1.09 |
| — | sell | `DUOL` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.75 | -2.75 | -2.75 | -12.33 |
| — | sell | `FUBO` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟡 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.93 | -2.93 | -2.93 | -7.59 |
| — | sell | `HOOD` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.09 | -2.09 | -2.09 | -7.57 |
| — | sell | `MRX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +3.46 | +3.46 | +3.46 | +0.09 |
| — | sell | `MTCH` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.34 | -1.34 | -1.34 | -2.36 |
| — | sell | `NCNO` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.16 | -2.16 | -2.16 | -8.04 |
| — | sell | `NU` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/3/0 | standard | join🟢 sect🟡 gen🟢 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.98 | -1.98 | -1.98 | -4.34 |
| — | sell | `NVAX` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.16 | -1.16 | -1.16 | -4.74 |
| — | sell | `OSCR` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.03 | +0.03 | +0.03 | -1.49 |
| — | sell | `SONO` | book | `ab_and_peer` | — — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.95 | -4.95 | -4.95 | -9.96 |
| — | sell | `STGW` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.46 | -1.46 | -1.46 | -4.27 |
| — | sell | `UPWK` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.35 | -4.35 | -4.35 | -10.34 |
| — | sell | `VNT` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.85 | +0.85 | +0.85 | -3.51 |
| — | sell | `XP` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.70 | -0.70 | -0.70 | -4.80 |

Seats 1d n=12 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-09-07 · `blue_white+hot_ab_peer` · n=11 (keep 6 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d +0.33 · 2d -0.35 · 3d -2.79 · 1w -1.56 · W/L 5/3 · stock-book BUY 1d -0.66 · mine-only 1d -0.13 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `ALAB` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.63 | -3.18 | -8.33 | -6.18 |
| 2 | buy | `MOS` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.08 | +1.39 | -1.74 | -2.55 |
| 3 | buy | `JCI` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.01 | -1.47 | +0.74 |
| 4 | buy | `CRWD` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | -0.75 | -2.49 | -1.99 | -2.98 |
| 5 | buy | `BKR` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.28 | +0.22 | -6.46 | -6.99 |
| 6 | buy | `HPE` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | -0.94 | +13.27 | +6.19 | +19.40 |
| 7 | buy | `MRX` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.43 | -3.26 | -5.34 | -6.73 |
| 8 | hold | `TARS` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | -8.82 | -10.64 | -12.63 |
| 9 | buy | `GPRK` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.11 | +3.03 | +3.55 | -0.69 |
| 10 | hold | `WWW` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -5.64 | -7.08 | -4.00 |
| 11 | buy | `DHT` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.02 | +1.58 | +2.68 | +5.41 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `CMBT` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.62 | -0.72 | -0.05 |
| — | sell | `DAKT` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | -1.55 | -7.54 |
| — | sell | `FIVE` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.87 | -2.01 | -3.01 |
| — | sell | `KMT` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -4.45 | -5.09 |
| — | sell | `KNX` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -1.62 | -4.45 | -5.58 |
| — | sell | `MHK` | book | `ab_and_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.99 | -4.26 | -5.12 |
| — | sell | `ORCL` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +2.67 | +1.79 | -5.35 |
| — | sell | `SWBI` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | -0.47 | +3.96 | +2.02 |
| — | sell | `VYX` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.88 | -8.53 | -6.46 |
| — | sell | `WCC` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.16 | +1.15 | +1.38 |

Seats 1d n=11 · p_win=45.5% · p_loss=27.3% · avg_win=+1.58 · avg_loss=-1.44 · mean=+0.33 · clip30=+0.33 · payoff=1.10.

### 2026-09-08 · `hot_ab_peer+blue` · n=6 (keep 1 / add 5 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → baseline `blue`

Overlay 1d -3.94 · 2d -3.91 · 3d -3.94 · 1w -3.94 · W/L 0/6 · stock-book BUY 1d -2.55 · mine-only 1d -2.69 · universe med -2.39.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `ZIM` | book | `hot_ab_peer` | — — — | 🔴 3/2/4 | probable | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.55 | -2.25 | -1.92 | -1.92 |
| 2 | buy | `ST` | extra | `blue` | 🔵 — — | 🟢 6/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -3.31 | -2.94 | +0.39 | +0.39 |
| 3 | buy | `ACMR` | extra | `blue` | 🔵 — — | 🟢 5/1/4 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.84 | -4.74 | -5.25 | -5.25 |
| 4 | buy | `ORA` | extra | `blue` | 🔵 — — | 🟡 3/4/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -7.48 | -9.50 | -11.15 | -11.15 |
| 5 | buy | `GRND` | extra | `blue` | 🔵 — — | 🟢 6/1/3 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🔴 co🟡 set🟡 flw🟢 | -3.24 | -0.32 | -0.97 | -0.97 |
| 6 | buy | `TUYA` | extra | `blue` | 🔵 — — | 🟢 5/1/4 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🔴 co🟡 set🟢 flw🟡 | -4.23 | -3.70 | -4.76 | -4.76 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ALAB` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.63 | -3.18 | -8.33 | -6.18 |
| — | sell | `BKR` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.28 | +0.22 | -6.46 | -6.99 |
| — | sell | `CRWD` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | -0.75 | -2.49 | -1.99 | -2.98 |
| — | sell | `DHT` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.02 | +1.58 | +2.68 | +5.41 |
| — | sell | `GPRK` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.11 | +3.03 | +3.55 | -0.69 |
| — | sell | `HPE` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | -0.94 | +13.27 | +6.19 | +19.40 |
| — | sell | `JCI` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.01 | -1.47 | +0.74 |
| — | sell | `MOS` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.08 | +1.39 | -1.74 | -2.55 |
| — | sell | `MRX` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.43 | -3.26 | -5.34 | -6.73 |
| — | sell | `TARS` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | -8.82 | -10.64 | -12.63 |
| — | sell | `WWW` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -5.64 | -7.08 | -4.00 |

Seats 1d n=6 · p_win=0.0% · p_loss=100.0% · avg_win=— · avg_loss=-3.94 · mean=-3.94 · clip30=-3.94.

### 2026-09-09 · `blue` · n=13 (keep 9 / add 4 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue`

Overlay 1d -1.33 · 2d -1.14 · 3d -1.14 · 1w -2.85 · W/L 4/9 · stock-book BUY 1d -1.24 · mine-only 1d -0.41 · universe med -1.38.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CIG` | book | `blue` | 🔵 — — | 🟡 3/4/3 | probable | join🟢 sect🟡 gen🟡 news⬛ dig🟡 jdg🔴 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.84 | +1.38 | +1.38 | -0.92 |
| 2 | buy | `MIR` | book | `blue` | 🔵 — — | 🟡 4/1/4 | probable | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -4.69 | -3.85 | -3.85 | -7.46 |
| 3 | buy | `XIFR` | book | `blue` | 🔵 — — | 🟢 4/3/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.05 | -2.73 | -2.73 | -4.44 |
| 4 | buy | `ATRO` | book | `blue` | 🔵 — — | 🔴 3/1/5 | probable | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.79 | -2.14 | -2.14 | -6.14 |
| 5 | buy | `NXE` | book | `blue` | 🔵 — — | 🟢 5/1/4 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -4.04 | -7.42 | -7.42 | -11.00 |
| 6 | buy | `AR` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.13 | -1.76 | -1.76 | -2.61 |
| 7 | buy | `BG` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.88 | -0.88 | -0.88 | -1.84 |
| 8 | buy | `ITT` | book | `blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.02 | +2.97 | +2.97 | +0.62 |
| 9 | buy | `EMBJ` | book | `blue` | 🔵 — — | 🟡 4/1/4 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.56 | +1.56 | +1.56 | +0.90 |
| 10 | buy | `TDS` | extra | `blue` | 🔵 — — | 🟡 3/4/2 | probable | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟡 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.19 | -1.14 | -1.14 | -0.47 |
| 11 | buy | `IMAX` | extra | `blue` | 🔵 — — | 🟢 4/3/2 | blocked | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟡 | -0.48 | +0.95 | +0.95 | +3.55 |
| 12 | buy | `EFXT` | extra | `blue` | 🔵 — — | 🔴 4/1/5 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟡 co🟡 set🟡 flw🟢 | -1.06 | +1.55 | +1.55 | -1.82 |
| 13 | buy | `XPRO` | extra | `blue` | 🔵 — — | 🟢 5/1/4 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -3.41 | -3.35 | -3.35 | -5.44 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ACMR` | extra | `blue` | 🔵 — — | 🟢 5/1/4 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.84 | -4.74 | -5.25 | -5.25 |
| — | sell | `GRND` | extra | `blue` | 🔵 — — | 🟢 6/1/3 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🔴 co🟡 set🟡 flw🟢 | -3.24 | -0.32 | -0.97 | -0.97 |
| — | sell | `ORA` | extra | `blue` | 🔵 — — | 🟡 3/4/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -7.48 | -9.50 | -11.15 | -11.15 |
| — | sell | `ST` | extra | `blue` | 🔵 — — | 🟢 6/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -3.31 | -2.94 | +0.39 | +0.39 |
| — | sell | `TUYA` | extra | `blue` | 🔵 — — | 🟢 5/1/4 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🔴 co🟡 set🟢 flw🟡 | -4.23 | -3.70 | -4.76 | -4.76 |
| — | sell | `ZIM` | book | `hot_ab_peer` | — — — | 🔴 3/2/4 | probable | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.55 | -2.25 | -1.92 | -1.92 |

Seats 1d n=13 · p_win=30.8% · p_loss=69.2% · avg_win=+0.85 · avg_loss=-2.30 · mean=-1.33 · clip30=-1.33 · payoff=0.37.

### 2026-09-10 · `blue+hot_ab_peer` · n=6 (keep 1 / add 5 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d +0.04 · 2d +0.04 · 3d +0.04 · 1w -1.71 · W/L 4/2 · stock-book BUY 1d +0.94 · mine-only 1d +0.41 · universe med +0.57.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `AEHR` | book | `blue` | 🔵 — — | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.94 | +0.94 | +0.94 | -13.04 |
| 2 | buy | `SLDP` | extra | `hot_ab_peer` | 🔵 — — | 🟡 3/3/3 | probable | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +2.43 | +2.43 | +2.43 | -2.02 |
| 3 | buy | `ZIM` | extra | `hot_ab_peer` | — 🚨 — | 🟢 4/2/3 | blocked | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.34 | +0.34 | +0.34 | +0.34 |
| 4 | buy | `DEC` | extra | `blue` | 🔵 — — | 🟢 6/1/3 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟡 | -0.87 | -0.87 | -0.87 | +0.47 |
| 5 | buy | `INSW` | extra | `blue` | 🔵 — — | 🟢 5/3/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +1.48 | +1.48 | +1.48 | +5.48 |
| 6 | buy | `GPRK` | extra | `blue` | 🔵 — — | 🟢 6/2/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -4.09 | -4.09 | -4.09 | -1.50 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AR` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.13 | -1.76 | -1.76 | -2.61 |
| — | sell | `ATRO` | book | `blue` | 🔵 — — | 🔴 3/1/5 | probable | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.79 | -2.14 | -2.14 | -6.14 |
| — | sell | `BG` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.88 | -0.88 | -0.88 | -1.84 |
| — | sell | `CIG` | book | `blue` | 🔵 — — | 🟡 3/4/3 | probable | join🟢 sect🟡 gen🟡 news⬛ dig🟡 jdg🔴 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.84 | +1.38 | +1.38 | -0.92 |
| — | sell | `EFXT` | extra | `blue` | 🔵 — — | 🔴 4/1/5 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟡 co🟡 set🟡 flw🟢 | -1.06 | +1.55 | +1.55 | -1.82 |
| — | sell | `EMBJ` | book | `blue` | 🔵 — — | 🟡 4/1/4 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.56 | +1.56 | +1.56 | +0.90 |
| — | sell | `IMAX` | extra | `blue` | 🔵 — — | 🟢 4/3/2 | blocked | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟡 | -0.48 | +0.95 | +0.95 | +3.55 |
| — | sell | `ITT` | book | `blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.02 | +2.97 | +2.97 | +0.62 |
| — | sell | `MIR` | book | `blue` | 🔵 — — | 🟡 4/1/4 | probable | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -4.69 | -3.85 | -3.85 | -7.46 |
| — | sell | `NXE` | book | `blue` | 🔵 — — | 🟢 5/1/4 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -4.04 | -7.42 | -7.42 | -11.00 |
| — | sell | `TDS` | extra | `blue` | 🔵 — — | 🟡 3/4/2 | probable | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟡 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.19 | -1.14 | -1.14 | -0.47 |
| — | sell | `XIFR` | book | `blue` | 🔵 — — | 🟢 4/3/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.05 | -2.73 | -2.73 | -4.44 |
| — | sell | `XPRO` | extra | `blue` | 🔵 — — | 🟢 5/1/4 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -3.41 | -3.35 | -3.35 | -5.44 |

Seats 1d n=6 · p_win=66.7% · p_loss=33.3% · avg_win=+1.30 · avg_loss=-2.48 · mean=+0.04 · clip30=+0.04 · payoff=0.52.

### 2026-09-11 · `blue_white+blue+hot_ab_peer` · n=6 (keep 2 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue` → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d +0.00 · 2d +0.00 · 3d -8.99 · 1w -6.78 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `NVT` | book | `blue_white` | 🔵 — ⚪ | 🟡 4/4/2 | group leader | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -9.69 | -9.07 |
| 2 | buy | `ORCL` | book | `blue` | 🔵 — — | 🟢 8/2/1 | catalyst | join🟢 sect🟢 gen🟡 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🔴 co🟢 set🟢 flw🟢 | +0.00 | +0.00 | -3.65 | -4.74 |
| 3 | buy | `ACVA` | extra | `hot_ab_peer` | 🔵 — — | 🟢 4/2/3 | probable | join🔴 sect🔴 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.10 |
| 4 | buy | `SIMO` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/3/2 | standard | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -16.76 | -15.23 |
| 5 | buy | `AXTI` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/3/2 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -11.90 | -0.73 |
| 6 | hold | `AEHR` | extra | `blue_white` | 🔵 — ⚪ | 🟢 6/3/1 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -11.96 | -11.03 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `DEC` | extra | `blue` | 🔵 — — | 🟢 6/1/3 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟡 | -0.87 | -0.87 | -0.87 | +0.47 |
| — | sell | `GPRK` | extra | `blue` | 🔵 — — | 🟢 6/2/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -4.09 | -4.09 | -4.09 | -1.50 |
| — | sell | `INSW` | extra | `blue` | 🔵 — — | 🟢 5/3/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +1.48 | +1.48 | +1.48 | +5.48 |
| — | sell | `SLDP` | extra | `hot_ab_peer` | 🔵 — — | 🟡 3/3/3 | probable | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +2.43 | +2.43 | +2.43 | -2.02 |
| — | sell | `ZIM` | extra | `hot_ab_peer` | — 🚨 — | 🟢 4/2/3 | blocked | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.34 | +0.34 | +0.34 | +0.34 |

Seats 1d n=6 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-09-12 · `hot_ab_peer+blue_white` · n=6 (keep 5 / add 1 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue)

Overlay 1d +0.00 · 2d -4.92 · 3d -4.84 · 1w +0.36 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `AVT` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -7.32 | -7.02 | -6.53 |
| 2 | buy | `HPQ` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -4.12 | -4.68 | -2.31 |
| 3 | buy | `DELL` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -5.82 | -4.19 | +3.72 |
| 4 | buy | `VICR` | book | `blue_white` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -6.66 | -7.04 | +9.34 |
| 5 | buy | `ARW` | book | `blue_white` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -6.29 | -6.74 | -5.78 |
| 6 | buy | `DHT` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.68 | +0.64 | +3.73 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ACVA` | extra | `hot_ab_peer` | 🔵 — — | 🟢 4/2/3 | probable | join🔴 sect🔴 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.10 |
| — | sell | `AEHR` | extra | `blue_white` | 🔵 — ⚪ | 🟢 6/3/1 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -11.96 | -11.03 |
| — | sell | `AXTI` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/3/2 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -11.90 | -0.73 |
| — | sell | `NVT` | book | `blue_white` | 🔵 — ⚪ | 🟡 4/4/2 | group leader | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -9.69 | -9.07 |
| — | sell | `ORCL` | book | `blue` | 🔵 — — | 🟢 8/2/1 | catalyst | join🟢 sect🟢 gen🟡 news🟢 dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🔴 co🟢 set🟢 flw🟢 | +0.00 | +0.00 | -3.65 | -4.74 |
| — | sell | `SIMO` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/3/2 | standard | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg🟢 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -16.76 | -15.23 |

Seats 1d n=6 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-09-13 · `hot_ab_peer+blue_white` · n=10 (keep 8 / add 2 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue)

Overlay 1d +1.80 · 2d -0.89 · 3d -0.27 · 1w +1.69 · W/L 5/5 · stock-book BUY 1d +2.88 · mine-only 1d -1.41 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `INSP` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.81 | +2.19 | -0.34 | +5.18 |
| 2 | buy | `ICLR` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.22 | +1.85 | +2.73 | -3.07 |
| 3 | buy | `CYPH` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +13.66 | -2.20 | +7.49 | +58.59 |
| 4 | buy | `ATRC` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.29 | +3.08 | +4.77 | +6.53 |
| 5 | buy | `CLOV` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +5.81 | -3.32 | -5.39 | -7.47 |
| 6 | buy | `PTGX` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.27 | -3.23 | -3.60 | -3.50 |
| 7 | buy | `ACAD` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.11 | -3.85 | -1.04 | -1.94 |
| 8 | buy | `BMRN` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.11 | -1.87 | -1.45 | -2.65 |
| 9 | buy | `KHC` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | -1.34 | +0.53 | +0.53 | -0.69 |
| 10 | buy | `OBE` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -3.70 | -2.08 | -6.40 | -5.47 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ARW` | book | `blue_white` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -6.29 | -6.74 | -5.78 |
| — | sell | `AVT` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -7.32 | -7.02 | -6.53 |
| — | sell | `DELL` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -5.82 | -4.19 | +3.72 |
| — | sell | `DHT` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.68 | +0.64 | +3.73 |
| — | sell | `HPQ` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -4.12 | -4.68 | -2.31 |
| — | sell | `VICR` | book | `blue_white` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -6.66 | -7.04 | +9.34 |

Seats 1d n=10 · p_win=50.0% · p_loss=50.0% · avg_win=+4.93 · avg_loss=-1.33 · mean=+1.80 · clip30=+1.80 · payoff=3.71.

### 2026-09-14 · `blue` · n=5 (keep 1 / add 4 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue`

Overlay 1d +0.97 · 2d -0.72 · 3d +0.51 · 1w +1.08 · W/L 2/3 · stock-book BUY 1d +1.95 · mine-only 1d -1.57 · universe med -1.12.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CVE` | book | `blue` | 🔵 — — | 🟢 6/3/2 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg🔴 AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.95 | -2.25 | -1.08 | -1.95 |
| 2 | buy | `SM` | extra | `blue` | 🔵 — — | 🟢 5/3/3 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg🔴 AB🟢 peer🟡 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +5.79 | -2.23 | -5.28 | -5.28 |
| 3 | buy | `CCJ` | extra | `blue` | 🔵 — — | 🟢 5/2/3 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟡 flw🟡 | -2.20 | -2.53 | -0.49 | -1.76 |
| 4 | buy | `ETN` | extra | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟡 | -0.19 | +1.18 | +4.15 | +8.04 |
| 5 | buy | `KEYS` | extra | `blue` | 🔵 — — | 🟢 5/2/4 | probable | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg🟡 AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.51 | +2.25 | +5.23 | +6.36 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ACAD` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.11 | -3.85 | -1.04 | -1.94 |
| — | sell | `ATRC` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.29 | +3.08 | +4.77 | +6.53 |
| — | sell | `BMRN` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.11 | -1.87 | -1.45 | -2.65 |
| — | sell | `CLOV` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +5.81 | -3.32 | -5.39 | -7.47 |
| — | sell | `CYPH` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +13.66 | -2.20 | +7.49 | +58.59 |
| — | sell | `ICLR` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.22 | +1.85 | +2.73 | -3.07 |
| — | sell | `INSP` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.81 | +2.19 | -0.34 | +5.18 |
| — | sell | `KHC` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | -1.34 | +0.53 | +0.53 | -0.69 |
| — | sell | `OBE` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -3.70 | -2.08 | -6.40 | -5.47 |
| — | sell | `PTGX` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.27 | -3.23 | -3.60 | -3.50 |

Seats 1d n=5 · p_win=40.0% · p_loss=60.0% · avg_win=+3.87 · avg_loss=-0.97 · mean=+0.97 · clip30=+0.97 · payoff=4.01.

### 2026-09-15 · `blue+hot_ab_peer` · n=12 (keep 8 / add 4 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d -0.98 · 2d +1.75 · 3d -0.48 · 1w +0.84 · W/L 3/9 · stock-book BUY 1d -0.73 · mine-only 1d -1.52 · universe med -0.54.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `S` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.32 | -1.24 | -4.13 | +1.36 |
| 2 | buy | `DBX` | book | `blue` | 🔵 — — | 🟢 4/3/3 | probable | join🔴 sect🟢 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.29 | -0.05 | -3.06 | -4.30 |
| 3 | buy | `AVAH` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟡 | -0.35 | -2.38 | -4.47 | -6.08 |
| 4 | buy | `ZD` | book | `blue` | 🔵 — — | 🟢 4/3/2 | probable | join🔴 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.78 | -0.14 | -2.90 | -2.94 |
| 5 | buy | `OKTA` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.22 | -0.23 | -4.24 | +0.46 |
| 6 | buy | `MTCH` | book | `blue` | 🔵 — — | 🟢 5/3/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.85 | -1.42 | -2.70 | -2.79 |
| 7 | buy | `TWLO` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.35 | +1.69 | +0.69 | +9.87 |
| 8 | buy | `MPC` | book | `blue` | 🔵 — — | 🟢 7/1/3 | catalyst exception | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟢 cat🟢 buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟢 set🟢 flw🟢 | +0.75 | +2.71 | +3.42 | -2.06 |
| 9 | buy | `WAY` | extra | `hot_ab_peer` | 🔵 — — | 🟢 4/2/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.30 | -0.60 | -3.79 | -3.60 |
| 10 | buy | `CLOV` | extra | `hot_ab_peer` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.15 | -2.58 | -4.29 | -2.58 |
| 11 | buy | `VAL` | extra | `hot_ab_peer` | 🔵 — — | 🟡 4/2/4 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🔴 co🟡 set🟢 flw🟢 | -6.47 | -4.74 | -5.07 | -7.30 |
| 12 | buy | `SDGR` | extra | `hot_ab_peer` | 🔵 — — | 🟢 5/1/3 | probable | join🔴 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.92 | +30.07 | +24.82 | +30.07 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `CCJ` | extra | `blue` | 🔵 — — | 🟢 5/2/3 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟡 flw🟡 | -2.20 | -2.53 | -0.49 | -1.76 |
| — | sell | `CVE` | book | `blue` | 🔵 — — | 🟢 6/3/2 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg🔴 AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.95 | -2.25 | -1.08 | -1.95 |
| — | sell | `ETN` | extra | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟡 | -0.19 | +1.18 | +4.15 | +8.04 |
| — | sell | `KEYS` | extra | `blue` | 🔵 — — | 🟢 5/2/4 | probable | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg🟡 AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.51 | +2.25 | +5.23 | +6.36 |
| — | sell | `SM` | extra | `blue` | 🔵 — — | 🟢 5/3/3 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg🔴 AB🟢 peer🟡 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +5.79 | -2.23 | -5.28 | -5.28 |

Seats 1d n=12 · p_win=25.0% · p_loss=75.0% · avg_win=+1.32 · avg_loss=-1.75 · mean=-0.98 · clip30=-0.98 · payoff=0.75.

### 2026-09-16 · `hot_ab_peer+blue_white+blue` · n=13 (keep 12 / add 1 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → baseline `blue`

Overlay 1d -0.43 · 2d -2.02 · 3d -2.02 · 1w -3.54 · W/L 5/8 · stock-book BUY 1d -0.68 · mine-only 1d +1.85 · universe med +0.78.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `TENB` | book | `hot_ab_peer` | 🔵 — — | 🟢 6/2/2 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.85 | -2.58 | -2.58 | -1.26 |
| 2 | buy | `RDNT` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.64 | +0.29 | +0.29 | -2.44 |
| 3 | buy | `BLFS` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.05 | +1.61 | +1.61 | +5.43 |
| 4 | hold | `AVAH` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.03 | -4.14 | -4.14 | -7.29 |
| 5 | buy | `STGW` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.24 | -2.52 | -2.52 | +2.16 |
| 6 | buy | `NYT` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟡 | -3.41 | -3.04 | -3.04 | -9.61 |
| 7 | buy | `FOXA` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.78 | -2.58 | -2.58 | -2.89 |
| 8 | buy | `FOX` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.22 | -2.38 | -2.38 | -3.09 |
| 9 | buy | `IQV` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.23 | -0.89 | -0.89 | +0.47 |
| 10 | hold | `DBX` | book | `blue` | 🔵 — — | 🟢 7/2/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.34 | -3.34 | -3.34 | -10.18 |
| 11 | buy | `SPT` | book | `blue` | 🔵 — — | 🟢 7/2/1 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -3.99 | -9.76 | -9.76 | -12.33 |
| 12 | buy | `SAIC` | book | `blue` | 🔵 — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.78 | +0.43 | +0.43 | -2.21 |
| 13 | buy | `GFR` | extra | `hot_ab_peer` | — — — | 🟢 6/1/2 | blocked | join🔴 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +2.62 | +2.62 | +2.62 | -2.77 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `CLOV` | extra | `hot_ab_peer` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.15 | -2.58 | -4.29 | -2.58 |
| — | sell | `MPC` | book | `blue` | 🔵 — — | 🟢 7/1/3 | catalyst exception | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟢 cat🟢 buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟢 set🟢 flw🟢 | +0.75 | +2.71 | +3.42 | -2.06 |
| — | sell | `MTCH` | book | `blue` | 🔵 — — | 🟢 5/3/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.85 | -1.42 | -2.70 | -2.79 |
| — | sell | `OKTA` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.22 | -0.23 | -4.24 | +0.46 |
| — | sell | `S` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.32 | -1.24 | -4.13 | +1.36 |
| — | sell | `SDGR` | extra | `hot_ab_peer` | 🔵 — — | 🟢 5/1/3 | probable | join🔴 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.92 | +30.07 | +24.82 | +30.07 |
| — | sell | `TWLO` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.35 | +1.69 | +0.69 | +9.87 |
| — | sell | `VAL` | extra | `hot_ab_peer` | 🔵 — — | 🟡 4/2/4 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🔴 co🟡 set🟢 flw🟢 | -6.47 | -4.74 | -5.07 | -7.30 |
| — | sell | `WAY` | extra | `hot_ab_peer` | 🔵 — — | 🟢 4/2/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.30 | -0.60 | -3.79 | -3.60 |
| — | sell | `ZD` | book | `blue` | 🔵 — — | 🟢 4/3/2 | probable | join🔴 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.78 | -0.14 | -2.90 | -2.94 |

Seats 1d n=13 · p_win=38.5% · p_loss=61.5% · avg_win=+1.66 · avg_loss=-1.73 · mean=-0.43 · clip30=-0.43 · payoff=0.96.

### 2026-09-17 · `hot_ab_peer+blue_white+ab_and_peer` · n=17 (keep 17 / add 0 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d -1.64 · 2d -1.64 · 3d +0.21 · 1w -0.01 · W/L 4/13 · stock-book BUY 1d -1.64 · mine-only 1d -1.10 · universe med -0.67.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `MGNI` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.87 | -1.87 | -1.25 | -6.13 |
| 2 | buy | `PGEN` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.14 | -1.14 | -2.16 | -5.46 |
| 3 | buy | `ATRC` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.73 | -1.73 | -1.35 | +1.42 |
| 4 | buy | `CROX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.62 | -0.62 | +0.56 | +1.32 |
| 5 | buy | `ILMN` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.27 | -2.27 | -2.59 | +4.16 |
| 6 | buy | `ASAN` | book | `hot_ab_peer` | 🔵 — — | 🟢 9/1/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -5.75 | -5.75 | -5.45 | -6.14 |
| 7 | buy | `M` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.39 | +1.39 | +2.54 | +2.77 |
| 8 | buy | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.63 | +0.63 | +0.49 | -1.15 |
| 9 | buy | `GME` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.57 | -0.57 | -0.04 | +6.28 |
| 10 | buy | `IOVA` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.29 | +2.29 | +1.70 | +1.70 |
| 11 | buy | `FIVN` | book | `ab_and_peer` | — — — | 🟢 8/2/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -5.88 | -5.88 | +7.28 | +9.22 |
| 12 | buy | `SONO` | book | `ab_and_peer` | 🔵 — — | 🟢 8/2/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.36 | -3.36 | +1.80 | +6.41 |
| 13 | buy | `CARG` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.60 | -1.60 | -1.72 | -9.42 |
| 14 | buy | `ZD` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.77 | -2.77 | -2.81 | -4.03 |
| 15 | buy | `NXDR` | book | `ab_and_peer` | — — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.40 | +0.40 | +6.45 | -4.03 |
| 16 | buy | `BBY` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.81 | -1.81 | -1.42 | -3.98 |
| 17 | buy | `CRWD` | book | `ab_and_peer` | 🔵 — — | 🟢 8/2/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.28 | -3.28 | +1.49 | +6.83 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AVAH` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.03 | -4.14 | -4.14 | -7.29 |
| — | sell | `BLFS` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.05 | +1.61 | +1.61 | +5.43 |
| — | sell | `DBX` | book | `blue` | 🔵 — — | 🟢 7/2/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.34 | -3.34 | -3.34 | -10.18 |
| — | sell | `FOX` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.22 | -2.38 | -2.38 | -3.09 |
| — | sell | `FOXA` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.78 | -2.58 | -2.58 | -2.89 |
| — | sell | `GFR` | extra | `hot_ab_peer` | — — — | 🟢 6/1/2 | blocked | join🔴 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +2.62 | +2.62 | +2.62 | -2.77 |
| — | sell | `IQV` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.23 | -0.89 | -0.89 | +0.47 |
| — | sell | `NYT` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟡 | -3.41 | -3.04 | -3.04 | -9.61 |
| — | sell | `RDNT` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.64 | +0.29 | +0.29 | -2.44 |
| — | sell | `SAIC` | book | `blue` | 🔵 — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.78 | +0.43 | +0.43 | -2.21 |
| — | sell | `SPT` | book | `blue` | 🔵 — — | 🟢 7/2/1 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -3.99 | -9.76 | -9.76 | -12.33 |
| — | sell | `STGW` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.24 | -2.52 | -2.52 | +2.16 |
| — | sell | `TENB` | book | `hot_ab_peer` | 🔵 — — | 🟢 6/2/2 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.85 | -2.58 | -2.58 | -1.26 |

Seats 1d n=17 · p_win=23.5% · p_loss=76.5% · avg_win=+1.18 · avg_loss=-2.51 · mean=-1.64 · clip30=-1.64 · payoff=0.47.

### 2026-09-18 · `hot_ab_peer+blue_white+ab_and_peer` · n=14 (keep 14 / add 0 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d +2.07 · 3d +3.96 · 1w +3.29 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `VICR` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.53 | +20.48 | +23.95 |
| 2 | buy | `ECO` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -2.73 | -8.72 | -7.92 |
| 3 | buy | `XMTR` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +2.42 | +8.18 | +0.21 |
| 4 | hold | `M` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +1.14 | +3.83 | +1.69 |
| 5 | buy | `GNRC` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -1.20 | -0.61 | -4.53 |
| 6 | buy | `RBRK` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +5.86 | +4.84 | +6.64 |
| 7 | buy | `DELL` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.28 | -3.37 | -5.64 |
| 8 | buy | `SDGR` | book | `hot_ab_peer` | — — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +4.20 | +5.79 | +1.48 |
| 9 | hold | `FIVN` | book | `hot_ab_peer` | — — ⚪ | 🟢 9/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +13.98 | +19.03 | +12.90 |
| 10 | hold | `ILMN` | book | `hot_ab_peer` | — — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.33 | +3.27 | +14.31 |
| 11 | buy | `BRKR` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🔴 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.31 | -0.29 | +4.25 |
| 12 | buy | `SFL` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | -1.03 | -6.16 | -4.77 |
| 13 | buy | `GLBE` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +4.34 | +9.23 | +7.47 |
| 14 | buy | `WAY` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.20 | -0.12 | -3.98 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ASAN` | book | `hot_ab_peer` | 🔵 — — | 🟢 9/1/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -5.75 | -5.75 | -5.45 | -6.14 |
| — | sell | `ATRC` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.73 | -1.73 | -1.35 | +1.42 |
| — | sell | `BBY` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.81 | -1.81 | -1.42 | -3.98 |
| — | sell | `CARG` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.60 | -1.60 | -1.72 | -9.42 |
| — | sell | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.63 | +0.63 | +0.49 | -1.15 |
| — | sell | `CROX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.62 | -0.62 | +0.56 | +1.32 |
| — | sell | `CRWD` | book | `ab_and_peer` | 🔵 — — | 🟢 8/2/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.28 | -3.28 | +1.49 | +6.83 |
| — | sell | `GME` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.57 | -0.57 | -0.04 | +6.28 |
| — | sell | `IOVA` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.29 | +2.29 | +1.70 | +1.70 |
| — | sell | `MGNI` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.87 | -1.87 | -1.25 | -6.13 |
| — | sell | `NXDR` | book | `ab_and_peer` | — — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.40 | +0.40 | +6.45 | -4.03 |
| — | sell | `PGEN` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.14 | -1.14 | -2.16 | -5.46 |
| — | sell | `SONO` | book | `ab_and_peer` | 🔵 — — | 🟢 8/2/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.36 | -3.36 | +1.80 | +6.41 |
| — | sell | `ZD` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.77 | -2.77 | -2.81 | -4.03 |

Seats 1d n=14 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-09-20 · `hot_ab_peer+blue_white` · n=13 (keep 8 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue)

Overlay 1d +1.24 · 2d +3.12 · 3d -1.36 · 1w -2.29 · W/L 8/5 · stock-book BUY 1d +1.01 · mine-only 1d -0.36 · universe med +0.61.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `AVO` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.78 | -1.86 | -1.55 | +1.86 |
| 2 | buy | `ACRS` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.27 | +4.00 | -4.36 | -6.36 |
| 3 | buy | `MATV` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.75 | +4.75 | +2.50 | -0.58 |
| 4 | buy | `CLYM` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.92 | +1.14 | -10.89 | -17.01 |
| 5 | buy | `PGEN` | book | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.03 | +1.41 | -4.37 | -0.39 |
| 6 | buy | `SPCE` | book | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +7.82 | +8.14 | +1.63 | +3.91 |
| 7 | buy | `HOOD` | book | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.90 | +3.70 | +2.40 | -0.35 |
| 8 | buy | `GAU` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.94 | +2.35 | -3.29 | -3.29 |
| 9 | buy | `HLF` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.25 | +2.86 | +0.84 | +5.55 |
| 10 | buy | `ARE` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.07 | +1.03 | -2.70 | -6.32 |
| 11 | buy | `LEU` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +6.62 | +8.68 | +4.19 | +1.27 |
| 12 | buy | `AVTX` | extra | `hot_ab_peer` | 🔵 — — | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | -2.41 | -0.36 | -7.66 | -6.64 |
| 13 | buy | `QLYS` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.47 | +4.78 | +5.62 | -1.45 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BRKR` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🔴 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.31 | -0.29 | +4.25 |
| — | sell | `DELL` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.28 | -3.37 | -5.64 |
| — | sell | `ECO` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -2.73 | -8.72 | -7.92 |
| — | sell | `FIVN` | book | `hot_ab_peer` | — — ⚪ | 🟢 9/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +13.98 | +19.03 | +12.90 |
| — | sell | `GLBE` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +4.34 | +9.23 | +7.47 |
| — | sell | `GNRC` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -1.20 | -0.61 | -4.53 |
| — | sell | `ILMN` | book | `hot_ab_peer` | — — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.33 | +3.27 | +14.31 |
| — | sell | `M` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +1.14 | +3.83 | +1.69 |
| — | sell | `RBRK` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +5.86 | +4.84 | +6.64 |
| — | sell | `SDGR` | book | `hot_ab_peer` | — — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +4.20 | +5.79 | +1.48 |
| — | sell | `SFL` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | -1.03 | -6.16 | -4.77 |
| — | sell | `VICR` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.53 | +20.48 | +23.95 |
| — | sell | `WAY` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.20 | -0.12 | -3.98 |
| — | sell | `XMTR` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +2.42 | +8.18 | +0.21 |

Seats 1d n=13 · p_win=61.5% · p_loss=38.5% · avg_win=+3.02 · avg_loss=-1.61 · mean=+1.24 · clip30=+1.24 · payoff=1.87.

### 2026-09-21 · `blue_white+ab_and_peer` · n=12 (keep 12 / add 0 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.30 · 2d -1.29 · 3d +0.29 · 1w +0.54 · W/L 6/6 · stock-book BUY 1d +0.30 · mine-only 1d +1.57 · universe med +0.65.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `MGNI` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.02 | -4.94 | -4.90 | -5.29 |
| 2 | buy | `NEOG` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.72 | -0.29 | +0.37 | +1.10 |
| 3 | hold | `PGEN` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.47 | -3.38 | +0.00 | +0.65 |
| 4 | buy | `IOVA` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +4.42 | +0.00 | +5.99 | +7.95 |
| 5 | buy | `HAE` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.19 | -1.76 | -2.51 | -3.15 |
| 6 | buy | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/3 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.02 | -1.27 | +2.01 | +4.19 |
| 7 | buy | `ZD` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.27 | -1.25 | -1.74 | -1.67 |
| 8 | buy | `IMAX` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟡 | -0.83 | -1.37 | +2.07 | +3.72 |
| 9 | buy | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.11 | -1.64 | -0.31 | -0.39 |
| 10 | buy | `TAL` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/6/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟡 heat🟡 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.42 | +1.35 | +3.38 | +1.52 |
| 11 | buy | `DAR` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.58 | -3.00 | -2.40 | -3.11 |
| 12 | buy | `SJM` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +1.03 | +2.11 | +1.49 | +0.93 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ACRS` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.27 | +4.00 | -4.36 | -6.36 |
| — | sell | `ARE` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.07 | +1.03 | -2.70 | -6.32 |
| — | sell | `AVO` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.78 | -1.86 | -1.55 | +1.86 |
| — | sell | `AVTX` | extra | `hot_ab_peer` | 🔵 — — | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | -2.41 | -0.36 | -7.66 | -6.64 |
| — | sell | `CLYM` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.92 | +1.14 | -10.89 | -17.01 |
| — | sell | `GAU` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.94 | +2.35 | -3.29 | -3.29 |
| — | sell | `HLF` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.25 | +2.86 | +0.84 | +5.55 |
| — | sell | `HOOD` | book | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.90 | +3.70 | +2.40 | -0.35 |
| — | sell | `LEU` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +6.62 | +8.68 | +4.19 | +1.27 |
| — | sell | `MATV` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.75 | +4.75 | +2.50 | -0.58 |
| — | sell | `QLYS` | extra | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.47 | +4.78 | +5.62 | -1.45 |
| — | sell | `SPCE` | book | `hot_ab_peer` | — — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +7.82 | +8.14 | +1.63 | +3.91 |

Seats 1d n=12 · p_win=50.0% · p_loss=50.0% · avg_win=+2.05 · avg_loss=-1.46 · mean=+0.30 · clip30=+0.30 · payoff=1.41.

### 2026-09-22 · `ab_and_peer+blue_white+blue` · n=9 (keep 4 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `ab AND peer` (high hit, modest mean) → swing `blue+white` (white only with blue) → baseline `blue`

Overlay 1d -1.61 · 2d -1.91 · 3d -2.80 · 1w -3.62 · W/L 2/7 · stock-book BUY 1d -1.16 · mine-only 1d -2.34 · universe med -1.85.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `PAYS` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.86 | +0.39 | -1.86 | -1.47 |
| 2 | buy | `ATEN` | book | `ab_and_peer` | — — — | 🟢 5/1/3 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.19 | -2.66 | -3.63 | -4.49 |
| 3 | buy | `PACS` | book | `ab_and_peer` | — — — | 🔴 2/3/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.16 | -0.17 | -0.55 | +3.68 |
| 4 | buy | `AMN` | book | `ab_and_peer` | — — — | 🔴 2/3/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.82 | +0.06 | +0.06 | -0.81 |
| 5 | buy | `LW` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.85 | -4.29 | -6.00 | -6.86 |
| 6 | buy | `GTN` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/3/3 | standard | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟡 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.50 | -1.72 | -1.50 | -1.29 |
| 7 | buy | `ORA` | extra | `blue` | 🔵 🚨 — | 🔴 3/2/4 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟢 | -1.49 | -4.87 | -3.75 | -7.11 |
| 8 | buy | `CEG` | extra | `blue` | 🔵 — — | 🟢 4/3/3 | blocked | join🟢 sect🔴 gen🔴 news🟢 dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.16 | -0.70 | -0.07 | -1.15 |
| 9 | buy | `WIX` | extra | `blue` | 🔵 — — | 🟢 5/2/2 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟡 | -4.12 | -3.21 | -7.88 | -13.11 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.11 | -1.64 | -0.31 | -0.39 |
| — | sell | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/3 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.02 | -1.27 | +2.01 | +4.19 |
| — | sell | `DAR` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.58 | -3.00 | -2.40 | -3.11 |
| — | sell | `HAE` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.19 | -1.76 | -2.51 | -3.15 |
| — | sell | `IMAX` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟡 | -0.83 | -1.37 | +2.07 | +3.72 |
| — | sell | `IOVA` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +4.42 | +0.00 | +5.99 | +7.95 |
| — | sell | `MGNI` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.02 | -4.94 | -4.90 | -5.29 |
| — | sell | `NEOG` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.72 | -0.29 | +0.37 | +1.10 |
| — | sell | `PGEN` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.47 | -3.38 | +0.00 | +0.65 |
| — | sell | `SJM` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +1.03 | +2.11 | +1.49 | +0.93 |
| — | sell | `TAL` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/6/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟡 heat🟡 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.42 | +1.35 | +3.38 | +1.52 |
| — | sell | `ZD` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.27 | -1.25 | -1.74 | -1.67 |

Seats 1d n=9 · p_win=22.2% · p_loss=77.8% · avg_win=+0.17 · avg_loss=-2.12 · mean=-1.61 · clip30=-1.61 · payoff=0.08.

### 2026-09-23 · `blue_white+blue` · n=15 (keep 15 / add 0 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue`

Overlay 1d +0.04 · 2d -0.33 · 3d -0.33 · 1w -0.08 · W/L 6/9 · stock-book BUY 1d +0.04 · mine-only 1d +0.68 · universe med -0.56.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `ARQT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.42 | +2.05 | +2.05 | +1.40 |
| 2 | buy | `PGEN` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +3.50 | +4.17 | +4.17 | +8.20 |
| 3 | buy | `ADMA` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.86 | -3.30 | -3.30 | +2.68 |
| 4 | buy | `ELF` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.21 | -1.26 | -1.26 | +0.91 |
| 5 | buy | `TAL` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.00 | +0.17 | +0.17 | -2.09 |
| 6 | buy | `SHOO` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.91 | +3.83 | +3.83 | +4.01 |
| 7 | buy | `DXCM` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.30 | -1.26 | -1.26 | -1.24 |
| 8 | buy | `TH` | book | `blue` | 🔵 — — | 🟢 7/2/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +1.18 | -2.92 | -2.92 | -9.06 |
| 9 | buy | `CTOS` | book | `blue` | 🔵 — — | 🟢 7/2/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -2.94 | -0.63 | -0.63 | -3.05 |
| 10 | buy | `PUBM` | book | `blue` | 🔵 — — | 🟡 3/7/0 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg🟡 AB🟡 peer🟢 heat🟡 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +6.30 | +6.59 | +6.59 | +7.74 |
| 11 | buy | `APPS` | book | `blue` | 🔵 — — | 🟡 4/5/1 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg🟡 AB🟢 peer🟢 heat🟡 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -5.72 | -3.73 | -3.73 | +0.95 |
| 12 | hold | `PAYS` | book | `blue` | 🔵 — — | 🟢 5/4/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg🟡 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.29 | +0.00 | +0.00 | +1.42 |
| 13 | buy | `NICE` | book | `blue` | 🔵 — — | 🟡 5/5/0 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg🟡 AB🟢 peer🟢 heat🟡 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -3.53 | -4.23 | -4.23 | -9.32 |
| 14 | buy | `VSTS` | book | `blue` | 🔵 — — | 🟢 7/2/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -0.22 | -1.59 | -1.59 | -2.96 |
| 15 | buy | `SB` | book | `blue` | 🔵 — — | 🟢 6/2/1 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -1.43 | -2.75 | -2.75 | -0.84 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AMN` | book | `ab_and_peer` | — — — | 🔴 2/3/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.82 | +0.06 | +0.06 | -0.81 |
| — | sell | `ATEN` | book | `ab_and_peer` | — — — | 🟢 5/1/3 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.19 | -2.66 | -3.63 | -4.49 |
| — | sell | `CEG` | extra | `blue` | 🔵 — — | 🟢 4/3/3 | blocked | join🟢 sect🔴 gen🔴 news🟢 dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.16 | -0.70 | -0.07 | -1.15 |
| — | sell | `GTN` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/3/3 | standard | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟡 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.50 | -1.72 | -1.50 | -1.29 |
| — | sell | `LW` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.85 | -4.29 | -6.00 | -6.86 |
| — | sell | `ORA` | extra | `blue` | 🔵 🚨 — | 🔴 3/2/4 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟢 | -1.49 | -4.87 | -3.75 | -7.11 |
| — | sell | `PACS` | book | `ab_and_peer` | — — — | 🔴 2/3/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg🔴 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.16 | -0.17 | -0.55 | +3.68 |
| — | sell | `WIX` | extra | `blue` | 🔵 — — | 🟢 5/2/2 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟡 | -4.12 | -3.21 | -7.88 | -13.11 |

Seats 1d n=15 · p_win=40.0% · p_loss=60.0% · avg_win=+2.86 · avg_loss=-1.85 · mean=+0.04 · clip30=+0.04 · payoff=1.55.

### 2026-09-24 · `blue+ab_and_peer` · n=9 (keep 7 / add 2 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d -1.07 · 2d -1.07 · 3d -1.48 · 1w -1.94 · W/L 4/5 · stock-book BUY 1d -2.38 · mine-only 1d -0.46 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `RRC` | book | `blue` | 🔵 — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟡 | -1.35 | -1.35 | -3.27 | -5.37 |
| 2 | buy | `EOG` | book | `blue` | 🔵 — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.76 | -1.76 | -1.56 | -3.57 |
| 3 | buy | `CVE` | book | `blue` | 🔵 — — | 🟢 7/1/2 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟡 | -1.12 | -1.12 | -0.57 | -0.64 |
| 4 | buy | `S` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -6.67 | -6.67 | -5.17 | -0.92 |
| 5 | buy | `RPD` | book | `ab_and_peer` | — — — | 🟢 7/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -9.57 | -9.57 | -8.17 | -4.90 |
| 6 | buy | `GCT` | book | `ab_and_peer` | — — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.13 | +0.13 | -2.39 | -4.14 |
| 7 | buy | `HITI` | book | `ab_and_peer` | — — — | 🟡 4/2/4 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +3.72 | +3.72 | +4.46 | +1.49 |
| 8 | buy | `BKR` | extra | `blue` | 🔵 — — | 🟢 7/2/2 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat🟢 buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🔴 co🟡 set🟢 flw🟢 | +0.94 | +0.94 | -0.30 | -4.17 |
| 9 | buy | `SYNA` | extra | `blue` | 🔵 — — | 🟢 5/2/3 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟡 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🔴 co🟡 set🟡 flw🟡 | +6.09 | +6.09 | +3.66 | +4.72 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ADMA` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.86 | -3.30 | -3.30 | +2.68 |
| — | sell | `APPS` | book | `blue` | 🔵 — — | 🟡 4/5/1 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg🟡 AB🟢 peer🟢 heat🟡 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -5.72 | -3.73 | -3.73 | +0.95 |
| — | sell | `ARQT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.42 | +2.05 | +2.05 | +1.40 |
| — | sell | `CTOS` | book | `blue` | 🔵 — — | 🟢 7/2/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -2.94 | -0.63 | -0.63 | -3.05 |
| — | sell | `DXCM` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.30 | -1.26 | -1.26 | -1.24 |
| — | sell | `ELF` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.21 | -1.26 | -1.26 | +0.91 |
| — | sell | `NICE` | book | `blue` | 🔵 — — | 🟡 5/5/0 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg🟡 AB🟢 peer🟢 heat🟡 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -3.53 | -4.23 | -4.23 | -9.32 |
| — | sell | `PAYS` | book | `blue` | 🔵 — — | 🟢 5/4/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg🟡 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.29 | +0.00 | +0.00 | +1.42 |
| — | sell | `PGEN` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +3.50 | +4.17 | +4.17 | +8.20 |
| — | sell | `PUBM` | book | `blue` | 🔵 — — | 🟡 3/7/0 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg🟡 AB🟡 peer🟢 heat🟡 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +6.30 | +6.59 | +6.59 | +7.74 |
| — | sell | `SB` | book | `blue` | 🔵 — — | 🟢 6/2/1 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -1.43 | -2.75 | -2.75 | -0.84 |
| — | sell | `SHOO` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.91 | +3.83 | +3.83 | +4.01 |
| — | sell | `TAL` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.00 | +0.17 | +0.17 | -2.09 |
| — | sell | `TH` | book | `blue` | 🔵 — — | 🟢 7/2/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +1.18 | -2.92 | -2.92 | -9.06 |
| — | sell | `VSTS` | book | `blue` | 🔵 — — | 🟢 7/2/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -0.22 | -1.59 | -1.59 | -2.96 |

Seats 1d n=9 · p_win=44.4% · p_loss=55.6% · avg_win=+2.72 · avg_loss=-4.09 · mean=-1.07 · clip30=-1.07 · payoff=0.66.

### 2026-09-25 · `blue_white+blue+ab_and_peer` · n=20 (keep 20 / add 0 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d -0.75 · 3d -1.02 · 1w -0.22 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `OMER` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | -3.24 | -4.13 | -8.02 |
| 2 | buy | `VCYT` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | -0.44 | +1.43 | -2.73 |
| 3 | buy | `ELF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +2.30 | +2.20 | +4.60 |
| 4 | buy | `OLLI` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.52 | +3.00 | +4.34 |
| 5 | buy | `ADMA` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +7.89 | +6.18 | +5.86 |
| 6 | buy | `COCO` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | -1.59 | -3.48 | -2.70 |
| 7 | buy | `TAL` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.92 | -2.25 | +1.33 |
| 8 | buy | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.81 | +0.24 | +1.33 |
| 9 | buy | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.61 | +1.24 | -4.21 |
| 10 | buy | `STGW` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | -1.20 | -1.68 | +1.68 |
| 11 | buy | `MGNI` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -2.38 | +7.09 | +6.13 |
| 12 | buy | `FDS` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -1.98 | -4.80 | +1.66 |
| 13 | buy | `TDS` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | -3.07 | -4.71 | -1.81 |
| 14 | buy | `EZPW` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -1.06 | -3.21 | -3.53 |
| 15 | buy | `SONO` | book | `blue` | 🔵 — — | 🟢 8/2/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -1.10 | -1.76 | -2.31 |
| 16 | buy | `FIVN` | book | `blue` | 🔵 — — | 🟢 7/2/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | -3.10 | -4.92 | -0.06 |
| 17 | buy | `PDFS` | book | `blue` | 🔵 — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.40 | +0.44 | +7.75 |
| 18 | buy | `CCC` | book | `blue` | 🔵 — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -4.06 | -4.64 | -4.06 |
| 19 | buy | `REGN` | book | `ab_and_peer` | — — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -4.54 | -4.76 | -6.75 |
| 20 | buy | `COF` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -1.87 | -1.87 | -2.86 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BKR` | extra | `blue` | 🔵 — — | 🟢 7/2/2 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat🟢 buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🔴 co🟡 set🟢 flw🟢 | +0.94 | +0.94 | -0.30 | -4.17 |
| — | sell | `CVE` | book | `blue` | 🔵 — — | 🟢 7/1/2 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟡 | -1.12 | -1.12 | -0.57 | -0.64 |
| — | sell | `EOG` | book | `blue` | 🔵 — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.76 | -1.76 | -1.56 | -3.57 |
| — | sell | `GCT` | book | `ab_and_peer` | — — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.13 | +0.13 | -2.39 | -4.14 |
| — | sell | `HITI` | book | `ab_and_peer` | — — — | 🟡 4/2/4 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +3.72 | +3.72 | +4.46 | +1.49 |
| — | sell | `RPD` | book | `ab_and_peer` | — — — | 🟢 7/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -9.57 | -9.57 | -8.17 | -4.90 |
| — | sell | `RRC` | book | `blue` | 🔵 — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟡 | -1.35 | -1.35 | -3.27 | -5.37 |
| — | sell | `S` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -6.67 | -6.67 | -5.17 | -0.92 |
| — | sell | `SYNA` | extra | `blue` | 🔵 — — | 🟢 5/2/3 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟡 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🔴 co🟡 set🟡 flw🟡 | +6.09 | +6.09 | +3.66 | +4.72 |

Seats 1d n=20 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-09-27 · `hot_ab_peer+blue_white` · n=11 (keep 8 / add 3 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue)

Overlay 1d -2.59 · 2d -2.05 · 3d -2.87 · 1w -0.39 · W/L 2/9 · stock-book BUY 1d -2.28 · mine-only 1d -1.10 · universe med -1.03.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `QMCO` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.88 | +3.73 | +0.13 | +8.90 |
| 2 | buy | `AAON` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.22 | -4.48 | -7.12 | -6.54 |
| 3 | buy | `RSKD` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.03 | -0.90 | +1.67 | +1.03 |
| 4 | buy | `CRDO` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -8.67 | -8.83 | -7.67 | +3.64 |
| 5 | buy | `VIAV` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.47 | +2.80 | +3.05 | +15.78 |
| 6 | buy | `FIGS` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.49 | +4.77 | +3.28 | +0.74 |
| 7 | buy | `OPRT` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -3.16 | -3.74 | -4.79 | -2.34 |
| 8 | buy | `C` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.21 | -2.59 | -3.58 | -4.30 |
| 9 | buy | `BIRK` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | -1.88 | -1.67 | -3.54 | -0.80 |
| 10 | buy | `EVEX` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -7.83 | -10.60 | -11.06 | -19.82 |
| 11 | buy | `TOL` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | -0.60 | -1.06 | -1.89 | -0.53 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ADMA` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +7.89 | +6.18 | +5.86 |
| — | sell | `CCC` | book | `blue` | 🔵 — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -4.06 | -4.64 | -4.06 |
| — | sell | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.61 | +1.24 | -4.21 |
| — | sell | `COCO` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | -1.59 | -3.48 | -2.70 |
| — | sell | `COF` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -1.87 | -1.87 | -2.86 |
| — | sell | `ELF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +2.30 | +2.20 | +4.60 |
| — | sell | `EZPW` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -1.06 | -3.21 | -3.53 |
| — | sell | `FDS` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -1.98 | -4.80 | +1.66 |
| — | sell | `FIVN` | book | `blue` | 🔵 — — | 🟢 7/2/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | -3.10 | -4.92 | -0.06 |
| — | sell | `MGNI` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -2.38 | +7.09 | +6.13 |
| — | sell | `OLLI` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.52 | +3.00 | +4.34 |
| — | sell | `OMER` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | -3.24 | -4.13 | -8.02 |
| — | sell | `PDFS` | book | `blue` | 🔵 — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.40 | +0.44 | +7.75 |
| — | sell | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.81 | +0.24 | +1.33 |
| — | sell | `REGN` | book | `ab_and_peer` | — — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -4.54 | -4.76 | -6.75 |
| — | sell | `SONO` | book | `blue` | 🔵 — — | 🟢 8/2/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -1.10 | -1.76 | -2.31 |
| — | sell | `STGW` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | -1.20 | -1.68 | +1.68 |
| — | sell | `TAL` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.92 | -2.25 | +1.33 |
| — | sell | `TDS` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | -3.07 | -4.71 | -1.81 |
| — | sell | `VCYT` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | -0.44 | +1.43 | -2.73 |

Seats 1d n=11 · p_win=18.2% · p_loss=81.8% · avg_win=+0.98 · avg_loss=-3.39 · mean=-2.59 · clip30=-2.59 · payoff=0.29.

### 2026-09-28 · `blue+ab_and_peer` · n=11 (keep 9 / add 2 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.01 · 2d -0.30 · 3d +0.54 · 1w +1.84 · W/L 4/7 · stock-book BUY 1d +0.21 · mine-only 1d -0.01 · universe med -0.15.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CNQ` | book | `blue` | 🔵 — — | 🔴 3/3/4 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟡 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟡 | -0.80 | -1.01 | +0.51 | +1.60 |
| 2 | buy | `CVE` | book | `blue` | 🔵 — — | 🔴 3/3/4 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🔴 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟡 | -0.45 | -0.06 | +1.77 | +1.19 |
| 3 | buy | `SONO` | book | `ab_and_peer` | — — — | 🟢 8/1/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.67 | -0.45 | -1.22 | -0.17 |
| 4 | buy | `MQ` | book | `ab_and_peer` | — — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.71 | +0.65 | +0.65 | +0.83 |
| 5 | buy | `BAND` | book | `ab_and_peer` | — — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.08 | -0.49 | +2.34 | +2.49 |
| 6 | buy | `AMN` | book | `ab_and_peer` | — — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.01 | +4.70 | +4.67 | +7.53 |
| 7 | buy | `CON` | book | `ab_and_peer` | — — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.06 | -2.66 | -1.10 | +2.40 |
| 8 | buy | `FIVN` | book | `ab_and_peer` | — — — | 🟢 8/0/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.88 | -1.88 | +3.15 | -0.84 |
| 9 | buy | `ASTH` | book | `ab_and_peer` | — — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.91 | +1.25 | -0.63 | +4.78 |
| 10 | buy | `HCA` | extra | `blue` | 🔵 — — | 🟢 5/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟡 flw🟢 | -0.22 | -1.35 | -2.13 | +0.54 |
| 11 | buy | `NE` | extra | `blue` | 🔵 — — | 🟡 4/2/4 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🔴 vol🔴 cat🟢 buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🔴 co🟢 set🔴 flw🔴 | -1.57 | -2.04 | -2.09 | -0.14 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AAON` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.22 | -4.48 | -7.12 | -6.54 |
| — | sell | `BIRK` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | -1.88 | -1.67 | -3.54 | -0.80 |
| — | sell | `C` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.21 | -2.59 | -3.58 | -4.30 |
| — | sell | `CRDO` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -8.67 | -8.83 | -7.67 | +3.64 |
| — | sell | `EVEX` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -7.83 | -10.60 | -11.06 | -19.82 |
| — | sell | `FIGS` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.49 | +4.77 | +3.28 | +0.74 |
| — | sell | `OPRT` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -3.16 | -3.74 | -4.79 | -2.34 |
| — | sell | `QMCO` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.88 | +3.73 | +0.13 | +8.90 |
| — | sell | `RSKD` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.03 | -0.90 | +1.67 | +1.03 |
| — | sell | `TOL` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | -0.60 | -1.06 | -1.89 | -0.53 |
| — | sell | `VIAV` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.47 | +2.80 | +3.05 | +15.78 |

Seats 1d n=11 · p_win=36.4% · p_loss=63.6% · avg_win=+1.43 · avg_loss=-0.81 · mean=+0.01 · clip30=+0.01 · payoff=1.77.

### 2026-09-29 · `blue_white+blue+ab_and_peer` · n=22 (keep 21 / add 1 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d -0.19 · 2d +1.05 · 3d +2.15 · 1w +1.98 · W/L 11/11 · stock-book BUY 1d -0.09 · mine-only 1d +0.02 · universe med -0.41.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `ARHS` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.11 | +4.33 | +8.24 | +4.86 |
| 2 | buy | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.53 | +3.45 | +4.89 | -0.36 |
| 3 | buy | `SHOO` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.82 | +1.22 | +1.84 | +0.97 |
| 4 | buy | `ARQT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.20 | -5.46 | -5.94 | -10.58 |
| 5 | buy | `OLLI` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.30 | +1.30 | +1.48 | +1.12 |
| 6 | buy | `CAKE` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.97 | +0.56 | +2.14 | +0.82 |
| 7 | buy | `CRON` | book | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.37 | -5.03 | -4.73 | -2.66 |
| 8 | buy | `TAL` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/3 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.90 | +3.67 | +2.81 | +7.42 |
| 9 | buy | `COCO` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.26 | +0.81 | -1.03 | -3.66 |
| 10 | buy | `BJ` | book | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -3.65 | -1.18 | -0.56 | +0.14 |
| 11 | buy | `SN` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.27 | -1.46 | +0.07 | +1.25 |
| 12 | buy | `CORT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.43 | -0.62 | +1.30 | +4.21 |
| 13 | hold | `SONO` | book | `blue` | 🔵 — — | 🟢 7/2/0 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.22 | -0.56 | -0.84 | -2.35 |
| 14 | buy | `PDFS` | book | `blue` | 🔵 — — | 🟢 6/3/0 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +2.57 | +7.27 | +11.51 | +9.38 |
| 15 | buy | `GCT` | book | `blue` | 🔵 — — | 🟢 6/3/0 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.52 | +5.51 | +6.63 | +8.63 |
| 16 | buy | `CTOS` | book | `blue` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -1.19 | +2.82 | +6.07 | +8.03 |
| 17 | buy | `SFL` | book | `blue` | 🔵 — — | 🟢 6/2/1 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.77 | +3.22 | +2.99 | +1.84 |
| 18 | buy | `SNDR` | book | `blue` | 🔵 — — | 🟢 7/2/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -0.41 | +1.03 | +2.85 | -1.19 |
| 19 | buy | `PBI` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🔴 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟡 | +0.18 | +1.96 | +2.88 | +1.66 |
| 20 | buy | `DT` | book | `blue` | 🔵 — — | 🟢 6/3/0 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.36 | +3.01 | +3.11 | +6.12 |
| 21 | buy | `GPRK` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.57 | -0.95 | +3.23 | +8.85 |
| 22 | buy | `SPNT` | extra | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.38 | -1.73 | -1.69 | -0.93 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AMN` | book | `ab_and_peer` | — — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.01 | +4.70 | +4.67 | +7.53 |
| — | sell | `ASTH` | book | `ab_and_peer` | — — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.91 | +1.25 | -0.63 | +4.78 |
| — | sell | `BAND` | book | `ab_and_peer` | — — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.08 | -0.49 | +2.34 | +2.49 |
| — | sell | `CNQ` | book | `blue` | 🔵 — — | 🔴 3/3/4 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟡 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟡 | -0.80 | -1.01 | +0.51 | +1.60 |
| — | sell | `CON` | book | `ab_and_peer` | — — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.06 | -2.66 | -1.10 | +2.40 |
| — | sell | `CVE` | book | `blue` | 🔵 — — | 🔴 3/3/4 | probable | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🔴 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟡 | -0.45 | -0.06 | +1.77 | +1.19 |
| — | sell | `FIVN` | book | `ab_and_peer` | — — — | 🟢 8/0/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.88 | -1.88 | +3.15 | -0.84 |
| — | sell | `HCA` | extra | `blue` | 🔵 — — | 🟢 5/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟡 flw🟢 | -0.22 | -1.35 | -2.13 | +0.54 |
| — | sell | `MQ` | book | `ab_and_peer` | — — — | 🟢 7/2/1 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.71 | +0.65 | +0.65 | +0.83 |
| — | sell | `NE` | extra | `blue` | 🔵 — — | 🟡 4/2/4 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🔴 vol🔴 cat🟢 buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🔴 co🟢 set🔴 flw🔴 | -1.57 | -2.04 | -2.09 | -0.14 |

Seats 1d n=22 · p_win=50.0% · p_loss=50.0% · avg_win=+1.17 · avg_loss=-1.56 · mean=-0.19 · clip30=-0.19 · payoff=0.75.

### 2026-09-30 · `blue+ab_and_peer+blue_white` · n=10 (keep 5 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `ab AND peer` (high hit, modest mean) → swing `blue+white` (white only with blue)

Overlay 1d +0.33 · 2d +0.79 · 3d +2.16 · 1w +2.15 · W/L 5/4 · stock-book BUY 1d +0.14 · mine-only 1d +0.63 · universe med +0.05.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `AVPT` | book | `blue` | 🔵 — — | 🟢 6/2/1 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -0.07 | +4.12 | +1.42 |
| 2 | buy | `AMN` | book | `blue` | 🔵 — ⚪ | 🟡 3/6/1 | group leader | join🔴 sect🟡 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.03 | +2.12 | +2.70 | +1.84 |
| 3 | buy | `RELY` | book | `blue` | 🔵 — — | 🟢 5/3/1 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.66 | +2.02 | +7.36 | +7.45 |
| 4 | buy | `MD` | book | `blue` | 🔵 — ⚪ | 🟡 3/5/2 | group leader | join🔴 sect🟡 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.12 | +0.93 | +1.44 | +0.39 |
| 5 | buy | `FTNT` | book | `ab_and_peer` | 🔵 — — | 🟢 4/3/2 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.02 | +1.23 | +3.00 | +5.88 |
| 6 | buy | `MHK` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.32 | +1.35 | +0.17 | -4.44 |
| 7 | buy | `SIG` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.88 | -1.71 | -1.41 | +1.03 |
| 8 | buy | `RCL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟢 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.55 | +4.47 | +3.45 | +6.19 |
| 9 | buy | `ADMA` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/5/1 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.00 | -3.09 | +0.80 | +1.10 |
| 10 | buy | `PCRX` | extra | `blue_white` | 🔵 — ⚪ | 🟡 5/5/0 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.16 | +0.64 | +0.00 | +0.60 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ARHS` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.11 | +4.33 | +8.24 | +4.86 |
| — | sell | `ARQT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.20 | -5.46 | -5.94 | -10.58 |
| — | sell | `BJ` | book | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -3.65 | -1.18 | -0.56 | +0.14 |
| — | sell | `CAKE` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.97 | +0.56 | +2.14 | +0.82 |
| — | sell | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.53 | +3.45 | +4.89 | -0.36 |
| — | sell | `COCO` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.26 | +0.81 | -1.03 | -3.66 |
| — | sell | `CORT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.43 | -0.62 | +1.30 | +4.21 |
| — | sell | `CRON` | book | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.37 | -5.03 | -4.73 | -2.66 |
| — | sell | `CTOS` | book | `blue` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -1.19 | +2.82 | +6.07 | +8.03 |
| — | sell | `DT` | book | `blue` | 🔵 — — | 🟢 6/3/0 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.36 | +3.01 | +3.11 | +6.12 |
| — | sell | `GCT` | book | `blue` | 🔵 — — | 🟢 6/3/0 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.52 | +5.51 | +6.63 | +8.63 |
| — | sell | `GPRK` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.57 | -0.95 | +3.23 | +8.85 |
| — | sell | `OLLI` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.30 | +1.30 | +1.48 | +1.12 |
| — | sell | `PBI` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🔴 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟡 | +0.18 | +1.96 | +2.88 | +1.66 |
| — | sell | `PDFS` | book | `blue` | 🔵 — — | 🟢 6/3/0 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +2.57 | +7.27 | +11.51 | +9.38 |
| — | sell | `SFL` | book | `blue` | 🔵 — — | 🟢 6/2/1 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.77 | +3.22 | +2.99 | +1.84 |
| — | sell | `SHOO` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.82 | +1.22 | +1.84 | +0.97 |
| — | sell | `SN` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.27 | -1.46 | +0.07 | +1.25 |
| — | sell | `SNDR` | book | `blue` | 🔵 — — | 🟢 7/2/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -0.41 | +1.03 | +2.85 | -1.19 |
| — | sell | `SONO` | book | `blue` | 🔵 — — | 🟢 7/2/0 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.22 | -0.56 | -0.84 | -2.35 |
| — | sell | `SPNT` | extra | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.38 | -1.73 | -1.69 | -0.93 |
| — | sell | `TAL` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/3 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +2.90 | +3.67 | +2.81 | +7.42 |

Seats 1d n=10 · p_win=50.0% · p_loss=40.0% · avg_win=+0.91 · avg_loss=-0.30 · mean=+0.33 · clip30=+0.33 · payoff=3.00.

### 2026-10-01 · `blue+ab_and_peer` · n=7 (keep 5 / add 2 / drop 0)

Market: red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +4.06 · 2d +4.60 · 3d +5.52 · 1w -0.10 · W/L 6/1 · stock-book BUY 1d +1.79 · mine-only 1d +1.17 · universe med +0.33.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CNR` | book | `blue` | 🔵 — — | 🟢 6/3/3 | probable | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🟡 cat🟢 buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟢 set🟡 flw🟢 | +1.55 | +3.89 | +2.98 | +1.08 |
| 2 | buy | `BKR` | book | `blue` | 🔵 — — | 🟢 6/3/3 | probable | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🟡 cat🟢 buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟢 set🟢 flw🟢 | +0.68 | +3.16 | +2.71 | +1.22 |
| 3 | buy | `BAND` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | group leader | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.08 | +0.14 | -3.76 | -16.80 |
| 4 | buy | `NTAP` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | group leader | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +5.22 | +4.05 | +6.23 | +7.44 |
| 5 | buy | `CEVA` | extra | `blue` | 🔵 — — | 🟢 6/3/2 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg🟡 AB🟡 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +4.45 | +3.21 | +1.83 | -5.24 |
| 6 | buy | `MXL` | extra | `blue` | 🔵 — — | 🟢 5/3/3 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg🟡 AB🟡 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +14.99 | +14.51 | +18.65 | +1.72 |
| 7 | buy | `NTSK` | book | `none` | — — — | 🟢 5/3/1 | group leader | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer⬛ heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.56 | +3.19 | +10.03 | +9.86 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ADMA` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/5/1 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.00 | -3.09 | +0.80 | +1.10 |
| — | sell | `AMN` | book | `blue` | 🔵 — ⚪ | 🟡 3/6/1 | group leader | join🔴 sect🟡 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.03 | +2.12 | +2.70 | +1.84 |
| — | sell | `AVPT` | book | `blue` | 🔵 — — | 🟢 6/2/1 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -0.07 | +4.12 | +1.42 |
| — | sell | `FTNT` | book | `ab_and_peer` | 🔵 — — | 🟢 4/3/2 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.02 | +1.23 | +3.00 | +5.88 |
| — | sell | `MD` | book | `blue` | 🔵 — ⚪ | 🟡 3/5/2 | group leader | join🔴 sect🟡 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.12 | +0.93 | +1.44 | +0.39 |
| — | sell | `MHK` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.32 | +1.35 | +0.17 | -4.44 |
| — | sell | `PCRX` | extra | `blue_white` | 🔵 — ⚪ | 🟡 5/5/0 | standard | join🟢 sect🟡 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.16 | +0.64 | +0.00 | +0.60 |
| — | sell | `RCL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟢 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.55 | +4.47 | +3.45 | +6.19 |
| — | sell | `RELY` | book | `blue` | 🔵 — — | 🟢 5/3/1 | group leader | join🟢 sect🟢 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.66 | +2.02 | +7.36 | +7.45 |
| — | sell | `SIG` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟢 gen🟡 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.88 | -1.71 | -1.41 | +1.03 |

Seats 1d n=7 · p_win=85.7% · p_loss=14.3% · avg_win=+4.83 · avg_loss=-0.56 · mean=+4.06 · clip30=+4.06 · payoff=8.62.

### 2026-10-02 · `blue_white+blue+ab_and_peer` · n=19 (keep 19 / add 0 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +1.35 · 2d +0.10 · 3d -0.25 · 1w +2.39 · W/L 14/5 · stock-book BUY 1d +1.35 · mine-only 1d +0.64 · universe med +0.43.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 9/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +4.02 | -5.00 | -6.12 | -5.18 |
| 2 | buy | `SHOO` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.63 | -0.85 | -2.98 | -3.63 |
| 3 | buy | `SIG` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.31 | +1.51 | +2.78 | +4.61 |
| 4 | buy | `FIGS` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.81 | +4.29 | +3.99 | +16.72 |
| 5 | buy | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.23 | -0.81 | +0.00 | +1.44 |
| 6 | buy | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -4.59 | -4.47 | -4.65 | -1.80 |
| 7 | buy | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.28 | -0.96 | -0.15 | +2.20 |
| 8 | buy | `IMAX` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.27 | -4.06 | -2.41 | -3.64 |
| 9 | buy | `EZPW` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.99 | +2.15 | +0.80 | +5.83 |
| 10 | buy | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟡 | +3.70 | +3.72 | +3.35 | +8.34 |
| 11 | buy | `CORT` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +4.99 | +2.87 | +2.90 | +4.27 |
| 12 | buy | `ILMN` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +7.56 | +0.18 | -1.93 | +1.88 |
| 13 | buy | `ABX` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.36 | +1.45 | +0.24 | -0.97 |
| 14 | buy | `SN` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.07 | +1.18 | +1.44 | +1.32 |
| 15 | buy | `PEB` | book | `blue` | 🔵 — — | 🟢 5/3/1 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.16 | -0.47 | -1.89 | +0.26 |
| 16 | buy | `AVPT` | book | `ab_and_peer` | — — — | 🟢 9/0/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +4.19 | +3.70 | +1.49 | +3.98 |
| 17 | buy | `MQ` | book | `ab_and_peer` | — — — | 🟢 9/0/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.90 | +0.00 | +3.08 | +9.43 |
| 18 | buy | `SONO` | book | `ab_and_peer` | — — — | 🟢 8/1/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟡 | +1.36 | -1.52 | -4.07 | -2.49 |
| 19 | buy | `EXLS` | book | `ab_and_peer` | — — — | 🟢 7/2/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.42 | -0.95 | -0.67 | +2.91 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BAND` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | group leader | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.08 | +0.14 | -3.76 | -16.80 |
| — | sell | `BKR` | book | `blue` | 🔵 — — | 🟢 6/3/3 | probable | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🟡 cat🟢 buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟢 set🟢 flw🟢 | +0.68 | +3.16 | +2.71 | +1.22 |
| — | sell | `CEVA` | extra | `blue` | 🔵 — — | 🟢 6/3/2 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg🟡 AB🟡 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +4.45 | +3.21 | +1.83 | -5.24 |
| — | sell | `CNR` | book | `blue` | 🔵 — — | 🟢 6/3/3 | probable | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🟡 cat🟢 buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟢 set🟡 flw🟢 | +1.55 | +3.89 | +2.98 | +1.08 |
| — | sell | `MXL` | extra | `blue` | 🔵 — — | 🟢 5/3/3 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg🟡 AB🟡 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +14.99 | +14.51 | +18.65 | +1.72 |
| — | sell | `NTAP` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | group leader | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +5.22 | +4.05 | +6.23 | +7.44 |
| — | sell | `NTSK` | book | `none` | — — — | 🟢 5/3/1 | group leader | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer⬛ heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.56 | +3.19 | +10.03 | +9.86 |

Seats 1d n=19 · p_win=73.7% · p_loss=26.3% · avg_win=+2.27 · avg_loss=-1.23 · mean=+1.35 · clip30=+1.35 · payoff=1.84.

### 2026-10-05 · `blue+ab_and_peer` · n=9 (keep 6 / add 3 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +1.36 · 2d +0.52 · 3d +2.53 · 1w +1.40 · W/L 9/0 · stock-book BUY 1d +1.58 · mine-only 1d -1.28 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `DVN` | book | `blue` | 🔵 — ⚪ | 🟡 4/2/4 | standard | join🟢 sect🔴 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.08 | -0.21 | +1.96 | -2.48 |
| 2 | buy | `COP` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/1 | standard | join🟢 sect🔴 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.74 | +1.12 | +4.51 | -1.23 |
| 3 | buy | `DG` | book | `ab_and_peer` | — — ⚪ | 🟡 3/4/2 | standard | join🟡 sect🟡 gen🟡 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +3.31 | +2.36 | +4.15 | +4.23 |
| 4 | buy | `TMUS` | book | `ab_and_peer` | — — ⚪ | 🔴 2/3/4 | standard | join🔴 sect🔴 gen🟡 news⬛ dig🔴 jdg⬛ AB🔴 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.78 | +1.83 | +4.05 | +0.95 |
| 5 | buy | `SPOT` | book | `ab_and_peer` | — — ⚪ | 🟡 3/4/2 | standard | join🟡 sect🔴 gen🟡 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.05 | +6.18 | +8.98 | +4.95 |
| 6 | buy | `GPRK` | extra | `blue` | 🔵 — ⚪ | 🔴 2/3/4 | standard | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg⬛ AB🔴 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +1.42 | -1.51 | +1.51 | -5.32 |
| 7 | buy | `BETA` | extra | `blue` | 🔵 — — | 🟡 3/3/2 | blocked | join🟢 sect🟢 gen🟡 news⬛ dig🟢 jdg⬛ AB🔴 peer⬛ heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟡 | +0.97 | -2.13 | -0.97 | +10.82 |
| 8 | buy | `MEC` | extra | `blue` | 🔵 — — | 🟡 2/4/3 | blocked | join🟡 sect🟢 gen🟡 news⬛ dig🟢 jdg⬛ AB🔴 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟡 | +0.43 | -5.98 | -6.83 | +2.81 |
| 9 | buy | `RRC` | book | `none` | — — ⚪ | 🟡 4/4/2 | standard | join🟢 sect🔴 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer🟡 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +3.49 | +3.00 | +5.43 | -2.10 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABX` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.36 | +1.45 | +0.24 | -0.97 |
| — | sell | `AVPT` | book | `ab_and_peer` | — — — | 🟢 9/0/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +4.19 | +3.70 | +1.49 | +3.98 |
| — | sell | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 9/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +4.02 | -5.00 | -6.12 | -5.18 |
| — | sell | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -4.59 | -4.47 | -4.65 | -1.80 |
| — | sell | `CORT` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +4.99 | +2.87 | +2.90 | +4.27 |
| — | sell | `EXLS` | book | `ab_and_peer` | — — — | 🟢 7/2/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.42 | -0.95 | -0.67 | +2.91 |
| — | sell | `EZPW` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.99 | +2.15 | +0.80 | +5.83 |
| — | sell | `FIGS` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.81 | +4.29 | +3.99 | +16.72 |
| — | sell | `ILMN` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +7.56 | +0.18 | -1.93 | +1.88 |
| — | sell | `IMAX` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.27 | -4.06 | -2.41 | -3.64 |
| — | sell | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.28 | -0.96 | -0.15 | +2.20 |
| — | sell | `MQ` | book | `ab_and_peer` | — — — | 🟢 9/0/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.90 | +0.00 | +3.08 | +9.43 |
| — | sell | `PEB` | book | `blue` | 🔵 — — | 🟢 5/3/1 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.16 | -0.47 | -1.89 | +0.26 |
| — | sell | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.23 | -0.81 | +0.00 | +1.44 |
| — | sell | `SHOO` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.63 | -0.85 | -2.98 | -3.63 |
| — | sell | `SIG` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.31 | +1.51 | +2.78 | +4.61 |
| — | sell | `SN` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.07 | +1.18 | +1.44 | +1.32 |
| — | sell | `SONO` | book | `ab_and_peer` | — — — | 🟢 8/1/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟡 | +1.36 | -1.52 | -4.07 | -2.49 |
| — | sell | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟡 | +3.70 | +3.72 | +3.35 | +8.34 |

Seats 1d n=9 · p_win=100.0% · p_loss=0.0% · avg_win=+1.36 · avg_loss=— · mean=+1.36 · clip30=+1.36.

### 2026-10-06 · `blue+blue_white` · n=13 (keep 8 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → swing `blue+white` (white only with blue)

Overlay 1d -1.00 · 2d -0.33 · 3d +2.06 · 1w -2.36 · W/L 3/8 · stock-book BUY 1d -0.87 · mine-only 1d -0.34 · universe med -1.18.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `MQ` | book | `blue` | 🔵 — — | 🟢 5/4/1 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +3.08 | +5.38 | +9.43 | +2.05 |
| 2 | buy | `BAND` | book | `blue` | 🔵 — — | 🟢 5/3/2 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -4.36 | -13.55 | -11.35 | +2.08 |
| 3 | buy | `TLS` | book | `blue` | 🔵 — — | 🟢 5/3/2 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🔴 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.69 | +0.69 | +6.68 | -6.68 |
| 4 | buy | `PRTH` | book | `blue` | 🔵 — — | 🟡 5/5/0 | group leader | join🟡 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.26 | +0.39 | -0.13 |
| 5 | buy | `CGNT` | book | `blue` | 🔵 — — | 🟢 5/3/2 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.25 | -1.13 | -0.23 | -3.40 |
| 6 | buy | `NET` | book | `blue` | 🔵 — — | 🟢 5/4/1 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.39 | -3.70 | +1.67 | -0.55 |
| 7 | buy | `NTSK` | book | `blue` | 🔵 — — | 🟢 4/3/2 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -2.04 | -0.15 | +5.65 | -8.04 |
| 8 | buy | `ACN` | book | `blue` | 🔵 — — | 🟢 5/4/2 | group leader | join🟢 sect🟢 gen🟡 news🟢 dig🟢 jdg🟡 AB🔴 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟡 | +1.68 | +7.74 | +8.10 | -9.55 |
| 9 | buy | `BLFS` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟡 sect🟡 gen🟡 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +1.40 |
| 10 | buy | `SG` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | blocked | join🟡 sect🔴 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.22 | +4.71 | +5.36 | -9.85 |
| 11 | buy | `SIBN` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/5/1 | standard | join🟡 sect🟡 gen🟡 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.30 | -3.53 | -0.92 | -2.51 |
| 12 | buy | `BVS` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/3/3 | blocked | join🟢 sect🟡 gen🟡 news⬛ dig🔴 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | -2.52 | -3.13 | -0.30 | +7.56 |
| 13 | buy | `MUR` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/4/3 | standard | join🟡 sect🔴 gen🟡 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.43 | +2.14 | +2.35 | -3.02 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BETA` | extra | `blue` | 🔵 — — | 🟡 3/3/2 | blocked | join🟢 sect🟢 gen🟡 news⬛ dig🟢 jdg⬛ AB🔴 peer⬛ heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟡 | +0.97 | -2.13 | -0.97 | +10.82 |
| — | sell | `COP` | book | `ab_and_peer` | — — ⚪ | 🟢 6/3/1 | standard | join🟢 sect🔴 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.74 | +1.12 | +4.51 | -1.23 |
| — | sell | `DG` | book | `ab_and_peer` | — — ⚪ | 🟡 3/4/2 | standard | join🟡 sect🟡 gen🟡 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +3.31 | +2.36 | +4.15 | +4.23 |
| — | sell | `DVN` | book | `blue` | 🔵 — ⚪ | 🟡 4/2/4 | standard | join🟢 sect🔴 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.08 | -0.21 | +1.96 | -2.48 |
| — | sell | `GPRK` | extra | `blue` | 🔵 — ⚪ | 🔴 2/3/4 | standard | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg⬛ AB🔴 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +1.42 | -1.51 | +1.51 | -5.32 |
| — | sell | `MEC` | extra | `blue` | 🔵 — — | 🟡 2/4/3 | blocked | join🟡 sect🟢 gen🟡 news⬛ dig🟢 jdg⬛ AB🔴 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟡 | +0.43 | -5.98 | -6.83 | +2.81 |
| — | sell | `RRC` | book | `none` | — — ⚪ | 🟡 4/4/2 | standard | join🟢 sect🔴 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer🟡 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +3.49 | +3.00 | +5.43 | -2.10 |
| — | sell | `SPOT` | book | `ab_and_peer` | — — ⚪ | 🟡 3/4/2 | standard | join🟡 sect🔴 gen🟡 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.05 | +6.18 | +8.98 | +4.95 |
| — | sell | `TMUS` | book | `ab_and_peer` | — — ⚪ | 🔴 2/3/4 | standard | join🔴 sect🔴 gen🟡 news⬛ dig🔴 jdg⬛ AB🔴 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.78 | +1.83 | +4.05 | +0.95 |

Seats 1d n=13 · p_win=23.1% · p_loss=61.5% · avg_win=+1.66 · avg_loss=-2.25 · mean=-1.00 · clip30=-1.00 · payoff=0.74.

### 2026-10-07 · `blue` · n=7 (keep 2 / add 5 / drop 0)

Market: red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue`

Overlay 1d +0.81 · 2d +1.17 · 3d -0.17 · 1w -0.17 · W/L 6/1 · stock-book BUY 1d +1.51 · mine-only 1d +0.45 · universe med +0.07.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `WH` | book | `blue` | 🔵 — — | 🟢 5/4/1 | probable | join🟢 sect🔴 gen🟡 news🟢 dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.55 | +2.52 | -1.95 | -1.95 |
| 2 | buy | `SIRI` | book | `blue` | 🔵 — — | 🟡 2/4/3 | probable | join🟢 sect🟡 gen🟡 news⬛ dig🔴 jdg⬛ AB🔴 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +1.46 | +2.16 | -0.04 | -0.04 |
| 3 | buy | `EFXT` | extra | `blue` | 🔵 — — | 🟢 4/3/3 | blocked | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +1.35 | +1.48 | -0.25 | -0.25 |
| 4 | buy | `OKE` | extra | `blue` | 🔵 🚨 — | 🟡 4/4/2 | blocked | join🟢 sect🔴 gen🟡 news⬛ dig🟡 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +2.54 | +1.99 | +1.27 | +1.27 |
| 5 | buy | `CCJ` | extra | `blue` | 🔵 🚨 — | 🟢 5/2/3 | blocked | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🔴 flw🟢 | -2.19 | -1.13 | -2.00 | -2.00 |
| 6 | buy | `AROC` | extra | `blue` | 🔵 — — | 🟢 4/3/3 | blocked | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +0.83 | +0.63 | +1.53 | +1.53 |
| 7 | buy | `SUNB` | extra | `blue` | 🔵 🚨 — | 🟢 4/3/2 | blocked | join🟢 sect🔴 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer⬛ heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟡 | +0.11 | +0.54 | +0.27 | +0.27 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ACN` | book | `blue` | 🔵 — — | 🟢 5/4/2 | group leader | join🟢 sect🟢 gen🟡 news🟢 dig🟢 jdg🟡 AB🔴 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟡 | +1.68 | +7.74 | +8.10 | -9.55 |
| — | sell | `BAND` | book | `blue` | 🔵 — — | 🟢 5/3/2 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -4.36 | -13.55 | -11.35 | +2.08 |
| — | sell | `BLFS` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟡 sect🟡 gen🟡 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +1.40 |
| — | sell | `BVS` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/3/3 | blocked | join🟢 sect🟡 gen🟡 news⬛ dig🔴 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | -2.52 | -3.13 | -0.30 | +7.56 |
| — | sell | `CGNT` | book | `blue` | 🔵 — — | 🟢 5/3/2 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.25 | -1.13 | -0.23 | -3.40 |
| — | sell | `MQ` | book | `blue` | 🔵 — — | 🟢 5/4/1 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +3.08 | +5.38 | +9.43 | +2.05 |
| — | sell | `MUR` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/4/3 | standard | join🟡 sect🔴 gen🟡 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.43 | +2.14 | +2.35 | -3.02 |
| — | sell | `NET` | book | `blue` | 🔵 — — | 🟢 5/4/1 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.39 | -3.70 | +1.67 | -0.55 |
| — | sell | `NTSK` | book | `blue` | 🔵 — — | 🟢 4/3/2 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -2.04 | -0.15 | +5.65 | -8.04 |
| — | sell | `PRTH` | book | `blue` | 🔵 — — | 🟡 5/5/0 | group leader | join🟡 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.26 | +0.39 | -0.13 |
| — | sell | `SG` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/4/1 | blocked | join🟡 sect🔴 gen🟡 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.22 | +4.71 | +5.36 | -9.85 |
| — | sell | `SIBN` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/5/1 | standard | join🟡 sect🟡 gen🟡 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.30 | -3.53 | -0.92 | -2.51 |
| — | sell | `TLS` | book | `blue` | 🔵 — — | 🟢 5/3/2 | group leader | join🔴 sect🟢 gen🟡 news⬛ dig🟢 jdg🟡 AB🔴 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.69 | +0.69 | +6.68 | -6.68 |

Seats 1d n=7 · p_win=85.7% · p_loss=14.3% · avg_win=+1.31 · avg_loss=-2.19 · mean=+0.81 · clip30=+0.81 · payoff=0.60.

### 2026-10-08 · `blue` · n=13 (keep 8 / add 5 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue`

Overlay 1d +0.27 · 2d +0.33 · 3d +0.33 · 1w +0.33 · W/L 9/4 · stock-book BUY 1d +0.10 · mine-only 1d +2.14 · universe med +0.48.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `TBBB` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +4.75 | +5.97 | +5.97 | +5.97 |
| 2 | buy | `PACS` | book | `blue` | 🔵 — — | 🟡 4/4/1 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟡 | -0.98 | -2.04 | -2.04 | -2.04 |
| 3 | buy | `AMN` | book | `blue` | 🔵 — — | 🟡 4/4/1 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +3.05 | -3.33 | -3.33 | -3.33 |
| 4 | buy | `ASTH` | book | `blue` | 🔵 — — | 🟡 4/4/1 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +4.68 | -2.06 | -2.06 | -2.06 |
| 5 | buy | `TDS` | book | `blue` | 🔵 — — | 🟢 4/3/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.76 | +1.82 | +1.82 | +1.82 |
| 6 | buy | `MQ` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +3.84 | -3.15 | -3.15 | -3.15 |
| 7 | buy | `TMUS` | book | `blue` | 🔵 — — | 🟢 4/3/3 | probable | join🟢 sect🟡 gen🔴 news🔴 dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -13.27 | -2.98 | -2.98 | -2.98 |
| 8 | buy | `SPOT` | book | `blue` | 🔵 — — | 🟢 4/3/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.52 | -3.70 | -3.70 | -3.70 |
| 9 | buy | `HLF` | extra | `blue` | 🔵 — — | 🟢 5/2/2 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟡 flw🟢 | +1.64 | -1.72 | -1.72 | -1.72 |
| 10 | buy | `AVO` | extra | `blue` | 🔵 — — | 🟢 5/2/2 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟡 flw🟢 | -0.51 | +11.11 | +11.11 | +11.11 |
| 11 | buy | `KMT` | extra | `blue` | 🔵 — — | 🟢 4/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.66 | +0.28 | +0.28 | +0.28 |
| 12 | buy | `CXW` | extra | `blue` | 🔵 — — | 🟢 4/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.67 | +7.61 | +7.61 | +7.61 |
| 13 | buy | `NOMD` | extra | `blue` | 🔵 — — | 🟢 5/2/2 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🔴 flw🟢 | +0.27 | -3.53 | -3.53 | -3.53 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AROC` | extra | `blue` | 🔵 — — | 🟢 4/3/3 | blocked | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +0.83 | +0.63 | +1.53 | +1.53 |
| — | sell | `CCJ` | extra | `blue` | 🔵 🚨 — | 🟢 5/2/3 | blocked | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🔴 flw🟢 | -2.19 | -1.13 | -2.00 | -2.00 |
| — | sell | `EFXT` | extra | `blue` | 🔵 — — | 🟢 4/3/3 | blocked | join🟢 sect🔴 gen🟡 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +1.35 | +1.48 | -0.25 | -0.25 |
| — | sell | `OKE` | extra | `blue` | 🔵 🚨 — | 🟡 4/4/2 | blocked | join🟢 sect🔴 gen🟡 news⬛ dig🟡 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +2.54 | +1.99 | +1.27 | +1.27 |
| — | sell | `SIRI` | book | `blue` | 🔵 — — | 🟡 2/4/3 | probable | join🟢 sect🟡 gen🟡 news⬛ dig🔴 jdg⬛ AB🔴 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +1.46 | +2.16 | -0.04 | -0.04 |
| — | sell | `SUNB` | extra | `blue` | 🔵 🚨 — | 🟢 4/3/2 | blocked | join🟢 sect🔴 gen🟡 news🟢 dig🟢 jdg⬛ AB🟢 peer⬛ heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟡 | +0.11 | +0.54 | +0.27 | +0.27 |
| — | sell | `WH` | book | `blue` | 🔵 — — | 🟢 5/4/1 | probable | join🟢 sect🔴 gen🟡 news🟢 dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.55 | +2.52 | -1.95 | -1.95 |

Seats 1d n=13 · p_win=69.2% · p_loss=30.8% · avg_win=+2.23 · avg_loss=-4.13 · mean=+0.27 · clip30=+0.27 · payoff=0.54.

### 2026-10-09 · `blue_white+blue` · n=11 (keep 7 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue`

Overlay 1d -3.06 · 2d -3.06 · 3d -3.06 · 1w -3.06 · W/L 2/9 · stock-book BUY 1d -2.91 · mine-only 1d -1.52 · universe med +0.38.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | hold | `PACS` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟡 | -1.06 | -1.06 | -1.06 | -1.06 |
| 2 | buy | `CON` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -4.92 | -4.92 | -4.92 | -4.92 |
| 3 | hold | `AMN` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -6.19 | -6.19 | -6.19 | -6.19 |
| 4 | hold | `MQ` | book | `blue` | 🔵 — — | 🟢 5/1/4 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🔴 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -6.74 | -6.74 | -6.74 | -6.74 |
| 5 | buy | `IT` | book | `blue` | 🔵 — — | 🟡 4/2/4 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🔴 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -2.83 | -2.83 | -2.83 | -2.83 |
| 6 | buy | `BAND` | book | `blue` | 🔵 — — | 🔴 3/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🔴 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +15.15 | +15.15 | +15.15 | +15.15 |
| 7 | buy | `NTAP` | book | `blue` | 🔵 — — | 🔴 3/3/4 | group leader | join🟡 sect🔴 gen🔴 news⬛ dig🔴 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -13.77 | -13.77 | -13.77 | -13.77 |
| 8 | buy | `CBRL` | extra | `blue_white` | 🔵 — ⚪ | 🔴 3/2/4 | standard | join🔴 sect🔴 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -6.49 | -6.49 | -6.49 | -6.49 |
| 9 | buy | `CDNA` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.01 | +2.01 | +2.01 | +2.01 |
| 10 | buy | `PRCH` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/1/4 | standard | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -4.16 | -4.16 | -4.16 | -4.16 |
| 11 | buy | `LAUR` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/2/3 | standard | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -4.69 | -4.69 | -4.69 | -4.69 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ASTH` | book | `blue` | 🔵 — — | 🟡 4/4/1 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +4.68 | -2.06 | -2.06 | -2.06 |
| — | sell | `AVO` | extra | `blue` | 🔵 — — | 🟢 5/2/2 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟡 co🟡 set🟡 flw🟢 | -0.51 | +11.11 | +11.11 | +11.11 |
| — | sell | `CXW` | extra | `blue` | 🔵 — — | 🟢 4/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.67 | +7.61 | +7.61 | +7.61 |
| — | sell | `HLF` | extra | `blue` | 🔵 — — | 🟢 5/2/2 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🟡 flw🟢 | +1.64 | -1.72 | -1.72 | -1.72 |
| — | sell | `KMT` | extra | `blue` | 🔵 — — | 🟢 4/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.66 | +0.28 | +0.28 | +0.28 |
| — | sell | `NOMD` | extra | `blue` | 🔵 — — | 🟢 5/2/2 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟡 co🟡 set🔴 flw🟢 | +0.27 | -3.53 | -3.53 | -3.53 |
| — | sell | `SPOT` | book | `blue` | 🔵 — — | 🟢 4/3/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.52 | -3.70 | -3.70 | -3.70 |
| — | sell | `TBBB` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +4.75 | +5.97 | +5.97 | +5.97 |
| — | sell | `TDS` | book | `blue` | 🔵 — — | 🟢 4/3/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.76 | +1.82 | +1.82 | +1.82 |
| — | sell | `TMUS` | book | `blue` | 🔵 — — | 🟢 4/3/3 | probable | join🟢 sect🟡 gen🔴 news🔴 dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -13.27 | -2.98 | -2.98 | -2.98 |

Seats 1d n=11 · p_win=18.2% · p_loss=81.8% · avg_win=+8.58 · avg_loss=-5.65 · mean=-3.06 · clip30=-3.06 · payoff=1.52.

### 2026-10-12 · `blue+ab_and_peer+blue_white` · n=12 (keep 8 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `ab AND peer` (high hit, modest mean) → swing `blue+white` (white only with blue)

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `PRGS` | book | `blue` | 🔵 — — | 🟡 4/2/4 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | buy | `FIS` | book | `blue` | 🔵 — — | 🔴 4/1/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `KSPI` | book | `blue` | 🔵 — — | 🟢 4/3/3 | group leader | join🟡 sect🔴 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | buy | `NET` | book | `blue` | 🔵 — — | 🔴 3/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg🔴 AB🔴 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | hold | `PACS` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | hold | `CON` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | hold | `AMN` | book | `ab_and_peer` | — — ⚪ | 🟢 6/1/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | buy | `SGRY` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/2/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 9 | buy | `WH` | extra | `blue_white` | 🔵 🚨 ⚪ | 🟢 5/3/2 | blocked | join🟢 sect🔴 gen🔴 news🟢 dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 10 | buy | `CHH` | extra | `blue_white` | 🔵 🚨 ⚪ | 🟢 5/2/3 | blocked | join🟢 sect🔴 gen🔴 news🟢 dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 11 | buy | `AVO` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/1/3 | standard | join🔴 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 12 | buy | `FANG` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/3 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BAND` | book | `blue` | 🔵 — — | 🔴 3/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🔴 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +15.15 | +15.15 | +15.15 | +15.15 |
| — | sell | `CBRL` | extra | `blue_white` | 🔵 — ⚪ | 🔴 3/2/4 | standard | join🔴 sect🔴 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -6.49 | -6.49 | -6.49 | -6.49 |
| — | sell | `CDNA` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.01 | +2.01 | +2.01 | +2.01 |
| — | sell | `IT` | book | `blue` | 🔵 — — | 🟡 4/2/4 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🔴 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -2.83 | -2.83 | -2.83 | -2.83 |
| — | sell | `LAUR` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/2/3 | standard | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -4.69 | -4.69 | -4.69 | -4.69 |
| — | sell | `MQ` | book | `blue` | 🔵 — — | 🟢 5/1/4 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🔴 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -6.74 | -6.74 | -6.74 | -6.74 |
| — | sell | `NTAP` | book | `blue` | 🔵 — — | 🔴 3/3/4 | group leader | join🟡 sect🔴 gen🔴 news⬛ dig🔴 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -13.77 | -13.77 | -13.77 | -13.77 |
| — | sell | `PRCH` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/1/4 | standard | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -4.16 | -4.16 | -4.16 | -4.16 |

Seats 1d n=12 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-13 · `ab_and_peer+blue` · n=8 (keep 7 / add 1 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `ab AND peer` (high hit, modest mean) → baseline `blue`

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | hold | `PACS` | book | `ab_and_peer` | — — — | 🟢 8/0/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | hold | `CON` | book | `ab_and_peer` | — — — | 🟢 8/0/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `ASTH` | book | `ab_and_peer` | — — — | 🟢 7/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | buy | `MD` | book | `ab_and_peer` | — — — | 🟢 7/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | hold | `AMN` | book | `ab_and_peer` | — — — | 🟢 8/0/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | hold | `SGRY` | book | `ab_and_peer` | — — — | 🟢 8/0/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | buy | `HITI` | book | `ab_and_peer` | — — — | 🟢 6/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | buy | `PBF` | extra | `blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AVO` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/1/3 | standard | join🔴 sect🟢 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CHH` | extra | `blue_white` | 🔵 🚨 ⚪ | 🟢 5/2/3 | blocked | join🟢 sect🔴 gen🔴 news🟢 dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `FANG` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/3 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `FIS` | book | `blue` | 🔵 — — | 🔴 4/1/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `KSPI` | book | `blue` | 🔵 — — | 🟢 4/3/3 | group leader | join🟡 sect🔴 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `NET` | book | `blue` | 🔵 — — | 🔴 3/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg🔴 AB🔴 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PRGS` | book | `blue` | 🔵 — — | 🟡 4/2/4 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `WH` | extra | `blue_white` | 🔵 🚨 ⚪ | 🟢 5/3/2 | blocked | join🟢 sect🔴 gen🔴 news🟢 dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=8 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-14 · `blue+ab_and_peer` · n=13 (keep 8 / add 5 / drop 0)

Market: red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CNK` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | buy | `WLY` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `PRCH` | book | `blue` | 🔵 — — | 🟢 5/3/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | buy | `TMUS` | book | `blue` | 🔵 — — | 🟢 4/3/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | buy | `UPWK` | book | `blue` | 🔵 — — | 🟢 4/3/2 | probable | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | buy | `NTAP` | book | `blue` | 🔵 — — | 🟢 5/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | buy | `BAND` | book | `ab_and_peer` | — — — | 🟢 4/3/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | buy | `FIS` | book | `ab_and_peer` | — — — | 🟡 3/4/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟡 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 9 | buy | `SXC` | extra | `blue` | 🔵 — — | 🔴 3/2/4 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 10 | buy | `PWP` | extra | `blue` | 🔵 — — | 🟡 3/4/3 | blocked | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 11 | buy | `AAON` | extra | `blue` | 🔵 — — | 🟡 4/2/4 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 12 | buy | `WT` | extra | `blue` | 🔵 — — | 🟢 4/3/3 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 13 | buy | `VCTR` | extra | `blue` | 🔵 — — | 🟢 4/3/3 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AMN` | book | `ab_and_peer` | — — — | 🟢 8/0/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `ASTH` | book | `ab_and_peer` | — — — | 🟢 7/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CON` | book | `ab_and_peer` | — — — | 🟢 8/0/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `HITI` | book | `ab_and_peer` | — — — | 🟢 6/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `MD` | book | `ab_and_peer` | — — — | 🟢 7/1/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PACS` | book | `ab_and_peer` | — — — | 🟢 8/0/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PBF` | extra | `blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SGRY` | book | `ab_and_peer` | — — — | 🟢 8/0/2 | probable | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=13 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-15 · `blue_white+blue+ab_and_peer` · n=12 (keep 8 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `AMN` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | buy | `MQ` | book | `blue` | 🔵 — — | 🟢 5/2/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `IT` | book | `blue` | 🔵 — — | 🟢 5/3/2 | group leader | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | hold | `NTAP` | book | `blue` | 🔵 — — | 🟢 7/1/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | buy | `CON` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | buy | `SGRY` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | buy | `ASTH` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | buy | `HITI` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 9 | buy | `CBRL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/1/3 | standard | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 10 | buy | `VVV` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/2/3 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 11 | buy | `CAKE` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/1/3 | standard | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 12 | buy | `SIG` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/1/4 | standard | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AAON` | extra | `blue` | 🔵 — — | 🟡 4/2/4 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `BAND` | book | `ab_and_peer` | — — — | 🟢 4/3/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CNK` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `FIS` | book | `ab_and_peer` | — — — | 🟡 3/4/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟡 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PRCH` | book | `blue` | 🔵 — — | 🟢 5/3/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PWP` | extra | `blue` | 🔵 — — | 🟡 3/4/3 | blocked | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SXC` | extra | `blue` | 🔵 — — | 🔴 3/2/4 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `TMUS` | book | `blue` | 🔵 — — | 🟢 4/3/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `UPWK` | book | `blue` | 🔵 — — | 🟢 4/3/2 | probable | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `VCTR` | extra | `blue` | 🔵 — — | 🟢 4/3/3 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `WLY` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `WT` | extra | `blue` | 🔵 — — | 🟢 4/3/3 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=12 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-16 · `blue_white+blue` · n=17 (keep 13 / add 4 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue`

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | buy | `ARQT` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `ETON` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | buy | `WAY` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | buy | `EZPW` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/0/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | buy | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/1/3 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | buy | `ABX` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | buy | `TRU` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 9 | buy | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 10 | buy | `PDFS` | book | `blue` | 🔵 — — | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 11 | hold | `MQ` | book | `blue` | 🔵 — — | 🟢 7/1/2 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 12 | buy | `TOST` | book | `blue` | 🔵 — — | 🟢 6/2/2 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 13 | hold | `IT` | book | `blue` | 🔵 — — | 🟢 7/1/2 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 14 | hold | `CBRL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 15 | buy | `SHOO` | extra | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 16 | hold | `VVV` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | blocked | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 17 | buy | `ARHS` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AMN` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `ASTH` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CAKE` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/1/3 | standard | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CON` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `HITI` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `NTAP` | book | `blue` | 🔵 — — | 🟢 7/1/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SGRY` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SIG` | extra | `blue_white` | 🔵 — ⚪ | 🟡 4/1/4 | standard | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=17 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-18 · `blue_white` · n=12 (keep 8 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CXW` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | buy | `GEO` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `SENS` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | buy | `BTG` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | buy | `TFPM` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | buy | `OR` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | buy | `LOAR` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | buy | `MDA` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 9 | buy | `STTK` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 10 | buy | `DNLI` | extra | `blue_white` | 🔵 🚨 ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 11 | buy | `MEOH` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 12 | buy | `ORKA` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABX` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `ARHS` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `ARQT` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CBRL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `ETON` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `EZPW` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/0/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `IT` | book | `blue` | 🔵 — — | 🟢 7/1/2 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/1/3 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `MQ` | book | `blue` | 🔵 — — | 🟢 7/1/2 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PDFS` | book | `blue` | 🔵 — — | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SHOO` | extra | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `TOST` | book | `blue` | 🔵 — — | 🟢 6/2/2 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `TRU` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `VVV` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | blocked | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `WAY` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=12 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-19 · `blue_white+ab_and_peer` · n=17 (keep 17 / add 0 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | buy | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | buy | `CDNA` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | buy | `BLFS` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | buy | `CBRL` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | buy | `CAKE` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | buy | `SHOO` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 9 | buy | `AVPT` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 10 | buy | `RELY` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 11 | buy | `JXN` | book | `ab_and_peer` | — — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 12 | buy | `PAYS` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 13 | buy | `ABX` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 14 | buy | `TRU` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 15 | buy | `VEEV` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 16 | buy | `ILMN` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 17 | buy | `SN` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BTG` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CXW` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `DNLI` | extra | `blue_white` | 🔵 🚨 ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `GEO` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `LOAR` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `MDA` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `MEOH` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `OR` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `ORKA` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SENS` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `STTK` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `TFPM` | book | `blue_white` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=17 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-20 · `ab_and_peer+blue` · n=6 (keep 1 / add 5 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `ab AND peer` (high hit, modest mean) → baseline `blue`

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `SGRY` | book | `ab_and_peer` | — — — | 🟡 3/3/3 | probable | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | buy | `PCTY` | extra | `blue` | 🔵 🚨 — | 🟢 7/1/2 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `SUN` | extra | `blue` | 🔵 — — | 🔴 3/2/4 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | buy | `Q` | extra | `blue` | 🔵 🚨 — | 🟢 5/1/3 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer⬛ heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | buy | `LION` | extra | `blue` | 🔵 — — | 🟢 4/2/2 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟡 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟡 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | buy | `AU` | extra | `blue` | 🔵 🚨 — | 🔴 2/2/6 | blocked | join🟢 sect🟡 gen🔴 news🟢 dig🔴 jdg⬛ AB🔴 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🔴 co🟡 set🔴 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABX` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `AVPT` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `BLFS` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CAKE` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CBRL` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CDNA` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `ILMN` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `JXN` | book | `ab_and_peer` | — — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PAYS` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `RELY` | book | `ab_and_peer` | — — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟡 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SHOO` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SN` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `TRU` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `VEEV` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=6 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-21 · `blue_white+blue+ab_and_peer` · n=20 (keep 17 / add 3 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | buy | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `ARQT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | buy | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | buy | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/1/3 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | buy | `ABX` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | buy | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | buy | `EZPW` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 9 | buy | `TRU` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 10 | buy | `EDU` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 11 | buy | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 12 | buy | `CORT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 13 | buy | `AVPT` | book | `blue` | 🔵 — — | 🟢 7/1/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 14 | buy | `SONO` | book | `blue` | 🔵 — — | 🟢 7/1/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 15 | buy | `PAYS` | book | `blue` | 🔵 — — | 🟢 7/1/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 16 | buy | `NTAP` | book | `blue` | 🔵 — — | 🟢 7/1/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 17 | buy | `IMAX` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 18 | buy | `CBRL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 19 | buy | `CAKE` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 20 | buy | `VFC` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | blocked | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AU` | extra | `blue` | 🔵 🚨 — | 🔴 2/2/6 | blocked | join🟢 sect🟡 gen🔴 news🟢 dig🔴 jdg⬛ AB🔴 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🔴 co🟡 set🔴 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `LION` | extra | `blue` | 🔵 — — | 🟢 4/2/2 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟡 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟡 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PCTY` | extra | `blue` | 🔵 🚨 — | 🟢 7/1/2 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `Q` | extra | `blue` | 🔵 🚨 — | 🟢 5/1/3 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer⬛ heat🔴 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SGRY` | book | `ab_and_peer` | — — — | 🟡 3/3/3 | probable | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SUN` | extra | `blue` | 🔵 — — | 🔴 3/2/4 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=20 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-22 · `ab_and_peer` · n=6 (keep 1 / add 5 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `NET` | book | `ab_and_peer` | — — — | 🔴 3/2/4 | probable | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | buy | `ECO` | extra | `ab_and_peer` | — 🚨 — | 🟢 5/2/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `PBF` | extra | `ab_and_peer` | — 🚨 — | 🟡 3/3/3 | blocked | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | buy | `PDFS` | extra | `ab_and_peer` | — 🚨 — | 🟢 4/2/3 | blocked | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | buy | `MAN` | extra | `ab_and_peer` | — 🚨 — | 🟢 4/3/2 | blocked | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | buy | `SON` | extra | `ab_and_peer` | — 🚨 — | 🟢 4/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABX` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `ARQT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `AVPT` | book | `blue` | 🔵 — — | 🟢 7/1/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CAKE` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CBRL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/1/3 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CORT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `EDU` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `EZPW` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `IMAX` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `NTAP` | book | `blue` | 🔵 — — | 🟢 7/1/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PAYS` | book | `blue` | 🔵 — — | 🟢 7/1/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SONO` | book | `blue` | 🔵 — — | 🟢 7/1/1 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `TRU` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `VFC` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | blocked | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=6 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-23 · `blue+ab_and_peer` · n=9 (keep 9 / add 0 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `BLFS` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | buy | `MD` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `SGRY` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | buy | `ASTH` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | buy | `CON` | book | `ab_and_peer` | — — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | buy | `AMN` | book | `ab_and_peer` | — — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | buy | `HITI` | book | `ab_and_peer` | — — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | buy | `IT` | book | `ab_and_peer` | — — — | 🟢 5/1/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 9 | buy | `NTAP` | book | `ab_and_peer` | — — — | 🟢 5/1/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ECO` | extra | `ab_and_peer` | — 🚨 — | 🟢 5/2/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `MAN` | extra | `ab_and_peer` | — 🚨 — | 🟢 4/3/2 | blocked | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `NET` | book | `ab_and_peer` | — — — | 🔴 3/2/4 | probable | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PBF` | extra | `ab_and_peer` | — 🚨 — | 🟡 3/3/3 | blocked | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PDFS` | extra | `ab_and_peer` | — 🚨 — | 🟢 4/2/3 | blocked | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SON` | extra | `ab_and_peer` | — 🚨 — | 🟢 4/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=9 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-26 · `ab_and_peer+blue` · n=11 (keep 7 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `ab AND peer` (high hit, modest mean) → baseline `blue`

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `PACS` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | hold | `CON` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | hold | `SGRY` | book | `ab_and_peer` | — — — | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | hold | `ASTH` | book | `ab_and_peer` | — — — | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | hold | `AMN` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | buy | `MQ` | book | `ab_and_peer` | 🔵 — — | 🟢 4/2/3 | probable | join🟡 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | hold | `NTAP` | book | `ab_and_peer` | 🔵 — — | 🟢 6/0/3 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | buy | `VVV` | extra | `blue` | 🔵 — — | 🟢 4/3/2 | blocked | join🟡 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 9 | buy | `CXW` | extra | `blue` | 🔵 — — | 🔴 4/1/5 | blocked | join🔴 sect🟢 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 10 | buy | `CBRL` | extra | `blue` | 🔵 — — | 🟢 4/2/3 | probable | join🔴 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 11 | buy | `PWP` | extra | `blue` | 🔵 — — | 🔴 3/1/5 | blocked | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BLFS` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `HITI` | book | `ab_and_peer` | — — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `IT` | book | `ab_and_peer` | — — — | 🟢 5/1/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `MD` | book | `blue` | 🔵 — — | 🟢 6/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=11 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-27 · `blue_white+blue` · n=13 (keep 13 / add 0 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue`

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | hold | `PACS` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `BLFS` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | hold | `CBRL` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | buy | `SHOO` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | buy | `FIGS` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | buy | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | buy | `COP` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/3 | standard | join🟡 sect🔴 gen🟢 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 9 | buy | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 10 | buy | `SN` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 11 | buy | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 12 | buy | `VLO` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/1/3 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 13 | buy | `PEB` | book | `blue` | 🔵 — — | 🟢 5/3/1 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AMN` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `ASTH` | book | `ab_and_peer` | — — — | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CON` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CXW` | extra | `blue` | 🔵 — — | 🔴 4/1/5 | blocked | join🔴 sect🟢 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `MQ` | book | `ab_and_peer` | 🔵 — — | 🟢 4/2/3 | probable | join🟡 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `NTAP` | book | `ab_and_peer` | 🔵 — — | 🟢 6/0/3 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PWP` | extra | `blue` | 🔵 — — | 🔴 3/1/5 | blocked | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SGRY` | book | `ab_and_peer` | — — — | 🟢 7/1/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `VVV` | extra | `blue` | 🔵 — — | 🟢 4/3/2 | blocked | join🟡 sect🟢 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=13 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-28 · `blue_white+blue+ab_and_peer` · n=16 (keep 15 / add 1 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +0.00 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 2 | buy | `LRN` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 3 | buy | `CTOS` | book | `blue` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 4 | hold | `CDNA` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 5 | hold | `CBRL` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 6 | hold | `BLFS` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 7 | buy | `ARQT` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 8 | hold | `FIGS` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 9 | buy | `CAKE` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 10 | hold | `CHEF` | book | `ab_and_peer` | — — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 11 | hold | `LAUR` | book | `ab_and_peer` | — — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 12 | hold | `SN` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 13 | hold | `VEEV` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| 14 | hold | `COP` | book | `ab_and_peer` | — — ⚪ | 🟢 6/0/3 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 15 | hold | `VLO` | book | `ab_and_peer` | — — ⚪ | 🟢 6/0/3 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| 16 | buy | `OLLI` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `PACS` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/1/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `PEB` | book | `blue` | 🔵 — — | 🟢 5/3/1 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SHOO` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=16 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-29 · `ab_and_peer+blue` · n=6 (keep 1 / add 5 / drop 0)

Market: red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `ab AND peer` (high hit, modest mean) → baseline `blue`

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +5.32 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `FIS` | book | `ab_and_peer` | — — — | 🔴 4/1/5 | group leader | join🔴 sect🟢 gen🔴 news⬛ dig🟢 jdg🔴 AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | -13.79 |
| 2 | buy | `DEC` | extra | `blue` | 🔵 🚨 — | 🟡 5/1/5 | blocked | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟡 co🟡 set🟡 flw🟡 | +0.00 | +0.00 | +0.00 | -1.84 |
| 3 | buy | `TRN` | extra | `blue` | 🔵 — — | 🔴 2/2/7 | blocked | join🔴 sect🔴 gen🔴 news🟢 dig🟢 jdg🔴 AB🔴 peer🔴 heat🟡 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟡 co🟡 set🟡 flw🟡 | +0.00 | +0.00 | +0.00 | +15.62 |
| 4 | buy | `SNDR` | extra | `blue` | 🔵 🚨 — | 🟡 4/3/4 | blocked | join🟡 sect🔴 gen🔴 news🟢 dig🟢 jdg🔴 AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | -5.61 |
| 5 | hold | `CBRL` | extra | `ab_and_peer` | — 🚨 — | 🟢 4/2/3 | blocked | join🔴 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +30.78 |
| 6 | buy | `ECO` | extra | `ab_and_peer` | — 🚨 — | 🟢 5/1/4 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +7.54 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ARQT` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `BLFS` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CAKE` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CDNA` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CHEF` | book | `ab_and_peer` | — — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `COP` | book | `ab_and_peer` | — — ⚪ | 🟢 6/0/3 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `CTOS` | book | `blue` | 🔵 — — | 🟢 6/1/2 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `FIGS` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `LAUR` | book | `ab_and_peer` | — — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `LRN` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `OLLI` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `SN` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `VEEV` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | +0.00 |
| — | sell | `VLO` | book | `ab_and_peer` | — — ⚪ | 🟢 6/0/3 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +0.00 |

Seats 1d n=6 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-10-30 · `blue+ab_and_peer` · n=12 (keep 9 / add 3 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d +0.00 · 3d +0.00 · 1w +16.36 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | hold | `CBRL` | book | `blue` | 🔵 — — | 🟢 4/2/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +26.41 |
| 2 | buy | `PRCH` | book | `blue` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +20.68 |
| 3 | buy | `GDYN` | book | `blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +78.03 |
| 4 | buy | `CON` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +19.20 |
| 5 | buy | `AMN` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +38.41 |
| 6 | buy | `ASTH` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +11.04 |
| 7 | buy | `MD` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +22.79 |
| 8 | buy | `HITI` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | -6.41 |
| 9 | buy | `SGRY` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +57.73 |
| 10 | buy | `PWP` | extra | `blue` | 🔵 — — | 🟢 4/2/3 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | -7.79 |
| 11 | buy | `WYNN` | extra | `blue` | 🔵 — — | 🔴 3/2/4 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | -1.50 |
| 12 | buy | `PVH` | extra | `blue` | 🔵 — — | 🟢 4/2/3 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +21.85 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `DEC` | extra | `blue` | 🔵 🚨 — | 🟡 5/1/5 | blocked | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg🟢 AB🟢 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟡 co🟡 set🟡 flw🟡 | +0.00 | +0.00 | +0.00 | -1.84 |
| — | sell | `ECO` | extra | `ab_and_peer` | — 🚨 — | 🟢 5/1/4 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +7.54 |
| — | sell | `FIS` | book | `ab_and_peer` | — — — | 🔴 4/1/5 | group leader | join🔴 sect🟢 gen🔴 news⬛ dig🟢 jdg🔴 AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | -13.79 |
| — | sell | `SNDR` | extra | `blue` | 🔵 🚨 — | 🟡 4/3/4 | blocked | join🟡 sect🔴 gen🔴 news🟢 dig🟢 jdg🔴 AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +0.00 | -5.61 |
| — | sell | `TRN` | extra | `blue` | 🔵 — — | 🔴 2/2/7 | blocked | join🔴 sect🔴 gen🔴 news🟢 dig🟢 jdg🔴 AB🔴 peer🔴 heat🟡 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟡 co🟡 set🟡 flw🟡 | +0.00 | +0.00 | +0.00 | +15.62 |

Seats 1d n=12 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-11-02 · `blue_white` · n=19 (keep 15 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d +0.00 · 2d +0.00 · 3d +8.60 · 1w +4.18 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +32.19 | +20.95 |
| 2 | buy | `ARQT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +23.24 | -7.53 |
| 3 | hold | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +28.11 | +17.23 |
| 4 | buy | `ETON` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -14.29 | -4.60 |
| 5 | buy | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -6.57 | -10.71 |
| 6 | buy | `AVO` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -10.61 | -10.99 |
| 7 | buy | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +5.21 | +1.35 |
| 8 | buy | `ABX` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +10.10 | +6.81 |
| 9 | buy | `EZPW` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -4.25 | -7.39 |
| 10 | buy | `EDU` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -6.80 | -1.57 |
| 11 | buy | `TRU` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +17.01 | +15.66 |
| 12 | buy | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -4.40 | -7.15 |
| 13 | buy | `FANG` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -1.60 | -3.71 |
| 14 | buy | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +11.52 | +9.04 |
| 15 | buy | `VLO` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -6.28 | -11.12 |
| 16 | buy | `CAKE` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +9.73 | +1.52 |
| 17 | buy | `MHK` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +23.25 | +20.97 |
| 18 | hold | `CBRL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +30.78 | +20.62 |
| 19 | buy | `FIGS` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +61.09 | +45.52 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AMN` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +38.41 |
| — | sell | `ASTH` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +11.04 |
| — | sell | `CON` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +19.20 |
| — | sell | `GDYN` | book | `blue` | 🔵 — — | 🟢 5/1/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +78.03 |
| — | sell | `HITI` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | -6.41 |
| — | sell | `MD` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +22.79 |
| — | sell | `PVH` | extra | `blue` | 🔵 — — | 🟢 4/2/3 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | +21.85 |
| — | sell | `PWP` | extra | `blue` | 🔵 — — | 🟢 4/2/3 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +0.00 | +0.00 | +0.00 | -7.79 |
| — | sell | `SGRY` | book | `ab_and_peer` | — — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | +57.73 |
| — | sell | `WYNN` | extra | `blue` | 🔵 — — | 🔴 3/2/4 | blocked | join🟢 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +0.00 | -1.50 |

Seats 1d n=19 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-11-03 · `blue+ab_and_peer` · n=8 (keep 5 / add 3 / drop 0)

Market: hard_red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d -0.09 · 3d -5.26 · 1w -4.87 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `REPL` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +64.73 | +59.40 | +77.23 |
| 2 | buy | `MXCT` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +19.83 | +12.93 | +12.07 |
| 3 | buy | `SY` | book | `blue` | 🔵 — — | 🟡 4/2/4 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | -22.30 | -22.30 | -26.02 |
| 4 | buy | `CERS` | book | `blue` | 🔵 — — | 🟡 4/2/4 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | -1.63 | -13.06 | -15.51 |
| 5 | buy | `HITI` | book | `ab_and_peer` | — — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -6.41 | -6.76 |
| 6 | buy | `GOLD` | extra | `blue` | 🔵 — — | 🟡 4/2/4 | blocked | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🔴 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +0.00 | -4.96 | -13.95 | -12.04 |
| 7 | buy | `AMAT` | extra | `blue` | 🔵 🚨 — | 🟢 5/2/3 | blocked | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | -24.68 | -34.91 | -24.45 |
| 8 | buy | `ENIC` | extra | `blue` | 🔵 — — | 🟡 1/4/4 | blocked | join🟡 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🔴 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🔴 co🟡 set🟡 flw🟢 | +0.00 | +3.05 | +0.70 | +3.76 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABX` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +10.10 | +6.81 |
| — | sell | `ARQT` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +23.24 | -7.53 |
| — | sell | `AVO` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -10.61 | -10.99 |
| — | sell | `CAKE` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +9.73 | +1.52 |
| — | sell | `CBRL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 6/1/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +30.78 | +20.62 |
| — | sell | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +32.19 | +20.95 |
| — | sell | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -4.40 | -7.15 |
| — | sell | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +5.21 | +1.35 |
| — | sell | `EDU` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟡 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -6.80 | -1.57 |
| — | sell | `ETON` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -14.29 | -4.60 |
| — | sell | `EZPW` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -4.25 | -7.39 |
| — | sell | `FANG` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -1.60 | -3.71 |
| — | sell | `FIGS` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +61.09 | +45.52 |
| — | sell | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -6.57 | -10.71 |
| — | sell | `MHK` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +23.25 | +20.97 |
| — | sell | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +28.11 | +17.23 |
| — | sell | `TRU` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | +17.01 | +15.66 |
| — | sell | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | +0.00 | +11.52 | +9.04 |
| — | sell | `VLO` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -6.28 | -11.12 |

Seats 1d n=8 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-11-04 · `blue_white+blue` · n=13 (keep 12 / add 1 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue`

Overlay 1d +9.35 · 2d +5.11 · 3d +4.50 · 1w +8.19 · W/L 8/4 · stock-book BUY 1d +7.48 · mine-only 1d +7.35 · universe med -0.62.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +32.19 | +17.52 | +20.95 | +24.36 |
| 2 | buy | `BLFS` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | — | — | — | — |
| 3 | buy | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +28.11 | +20.68 | +17.23 | +30.42 |
| 4 | buy | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +5.21 | +4.33 | +1.35 | +7.29 |
| 5 | buy | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -6.57 | -11.51 | -10.71 | -7.07 |
| 6 | buy | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -4.40 | -7.53 | -7.15 | -3.20 |
| 7 | buy | `AVO` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -10.61 | -12.14 | -10.99 | -9.54 |
| 8 | buy | `ABX` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +10.10 | +6.45 | +6.81 | +11.07 |
| 9 | buy | `TRU` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +17.01 | +18.12 | +15.66 | +16.84 |
| 10 | buy | `ILMN` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -16.65 | -23.47 | -21.59 | -20.93 |
| 11 | buy | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +11.52 | +11.33 | +9.04 | +9.70 |
| 12 | buy | `PEB` | book | `blue` | 🔵 — — | 🟢 5/3/1 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +18.53 | +11.11 | +12.76 | +18.63 |
| 13 | buy | `CBRL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +30.78 | +26.41 | +20.62 | +21.18 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AMAT` | extra | `blue` | 🔵 🚨 — | 🟢 5/2/3 | blocked | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +0.00 | -24.68 | -34.91 | -24.45 |
| — | sell | `CERS` | book | `blue` | 🔵 — — | 🟡 4/2/4 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | -1.63 | -13.06 | -15.51 |
| — | sell | `ENIC` | extra | `blue` | 🔵 — — | 🟡 1/4/4 | blocked | join🟡 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🔴 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🔴 co🟡 set🟡 flw🟢 | +0.00 | +3.05 | +0.70 | +3.76 |
| — | sell | `GOLD` | extra | `blue` | 🔵 — — | 🟡 4/2/4 | blocked | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🔴 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🔴 co🟡 set🟡 flw🟢 | +0.00 | -4.96 | -13.95 | -12.04 |
| — | sell | `HITI` | book | `ab_and_peer` | — — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.00 | -6.41 | -6.76 |
| — | sell | `MXCT` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +19.83 | +12.93 | +12.07 |
| — | sell | `REPL` | book | `blue` | 🔵 — — | 🟢 5/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | +64.73 | +59.40 | +77.23 |
| — | sell | `SY` | book | `blue` | 🔵 — — | 🟡 4/2/4 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg🟢 AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +0.00 | -22.30 | -22.30 | -26.02 |

Seats 1d n=12 · p_win=66.7% · p_loss=33.3% · avg_win=+19.18 · avg_loss=-9.56 · mean=+9.60 · clip30=+9.35 · payoff=2.01.

### 2026-11-05 · `hot_ab_peer+blue` · n=13 (keep 8 / add 5 / drop 0)

Market: red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → baseline `blue`

Overlay 1d -1.78 · 2d -3.19 · 3d -2.40 · 1w -1.34 · W/L 2/11 · stock-book BUY 1d -1.44 · mine-only 1d -0.09 · universe med -4.47.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `KD` | book | `hot_ab_peer` | 🔵 — — | 🔴 2/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.92 | -3.27 | -0.24 | +1.72 |
| 2 | buy | `XYZ` | book | `hot_ab_peer` | 🔵 — — | 🔴 4/1/5 | group leader | join🔴 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -4.10 | -2.45 | +1.06 | -2.18 |
| 3 | buy | `CDW` | book | `hot_ab_peer` | 🔵 — — | 🔴 2/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -6.14 | -6.96 | -2.45 | +2.57 |
| 4 | buy | `VRSN` | book | `hot_ab_peer` | 🔵 — — | 🔴 1/3/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟡 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.88 | -2.94 | -3.83 | -1.24 |
| 5 | buy | `JKHY` | book | `hot_ab_peer` | 🔵 — — | 🔴 2/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.61 | -3.31 | -4.44 | -1.82 |
| 6 | buy | `MSFT` | book | `hot_ab_peer` | — — — | 🟢 5/1/4 | group leader | join🔴 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.58 | -4.53 | -1.91 | -6.24 |
| 7 | buy | `DBX` | book | `blue` | 🔵 — — | 🔴 2/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.94 | -3.99 | -9.75 | -8.14 |
| 8 | buy | `APPN` | book | `blue` | 🔵 — — | 🔴 2/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +8.45 | +3.57 | +2.67 | +7.59 |
| 9 | buy | `HLF` | extra | `hot_ab_peer` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.68 | -0.20 | +2.55 | +1.57 |
| 10 | buy | `UPWK` | extra | `hot_ab_peer` | 🔵 🚨 — | 🟢 5/2/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.10 | -3.00 | -5.91 | -5.32 |
| 11 | buy | `COCO` | extra | `hot_ab_peer` | 🔵 — — | 🟢 4/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.81 | -4.61 | -1.50 | -0.24 |
| 12 | buy | `GPK` | extra | `hot_ab_peer` | 🔵 — — | 🟢 4/2/3 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.79 | -4.77 | -7.75 | -5.79 |
| 13 | buy | `CROX` | extra | `hot_ab_peer` | 🔵 — — | 🟡 4/1/4 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.32 | -4.99 | +0.24 | +0.09 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABX` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +10.10 | +6.45 | +6.81 | +11.07 |
| — | sell | `AVO` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -10.61 | -12.14 | -10.99 | -9.54 |
| — | sell | `BLFS` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | — | — | — | — |
| — | sell | `CBRL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +30.78 | +26.41 | +20.62 | +21.18 |
| — | sell | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +32.19 | +17.52 | +20.95 | +24.36 |
| — | sell | `CHEF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -4.40 | -7.53 | -7.15 | -3.20 |
| — | sell | `CNK` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +5.21 | +4.33 | +1.35 | +7.29 |
| — | sell | `ILMN` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -16.65 | -23.47 | -21.59 | -20.93 |
| — | sell | `LAUR` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -6.57 | -11.51 | -10.71 | -7.07 |
| — | sell | `PEB` | book | `blue` | 🔵 — — | 🟢 5/3/1 | probable | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | +18.53 | +11.11 | +12.76 | +18.63 |
| — | sell | `PRCH` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +28.11 | +20.68 | +17.23 | +30.42 |
| — | sell | `TRU` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +17.01 | +18.12 | +15.66 | +16.84 |
| — | sell | `VEEV` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟡 | +11.52 | +11.33 | +9.04 | +9.70 |

Seats 1d n=13 · p_win=15.4% · p_loss=84.6% · avg_win=+4.53 · avg_loss=-2.93 · mean=-1.78 · clip30=-1.78 · payoff=1.55.

### 2026-11-06 · `hot_ab_peer+blue_white+ab_and_peer` · n=13 (keep 8 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.48 · 2d +1.81 · 3d +1.88 · 1w +0.30 · W/L 5/8 · stock-book BUY 1d +0.68 · mine-only 1d -0.11 · universe med +0.69.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `APP` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +9.86 | +15.14 | +11.07 | +10.55 |
| 2 | buy | `KDP` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/2 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.70 | +0.14 | +1.90 | -3.98 |
| 3 | buy | `EHC` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.64 | -0.09 | +0.88 | -0.31 |
| 4 | buy | `ACHC` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/2/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +6.35 | +10.98 | +11.07 | +8.68 |
| 5 | buy | `UHS` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.56 | -0.72 | -1.60 | -2.39 |
| 6 | buy | `AVAH` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟡 | -3.07 | -3.44 | -3.51 | -10.46 |
| 7 | buy | `MD` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.73 | -1.10 | -0.69 | -1.38 |
| 8 | buy | `THC` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.09 | +0.89 | +1.33 | +0.14 |
| 9 | buy | `MGNI` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.47 | +5.52 | +3.63 | +6.61 |
| 10 | hold | `GPK` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -3.03 | -6.07 | -3.47 | -6.50 |
| 11 | buy | `ATAT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.28 | +1.77 | +2.68 | +5.01 |
| 12 | buy | `LRN` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.17 | +1.14 | +2.60 | +0.56 |
| 13 | buy | `EDU` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟡 flw🟢 | +1.91 | -0.65 | -1.48 | -2.67 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `APPN` | book | `blue` | 🔵 — — | 🔴 2/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +8.45 | +3.57 | +2.67 | +7.59 |
| — | sell | `CDW` | book | `hot_ab_peer` | 🔵 — — | 🔴 2/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -6.14 | -6.96 | -2.45 | +2.57 |
| — | sell | `COCO` | extra | `hot_ab_peer` | 🔵 — — | 🟢 4/2/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.81 | -4.61 | -1.50 | -0.24 |
| — | sell | `CROX` | extra | `hot_ab_peer` | 🔵 — — | 🟡 4/1/4 | probable | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.32 | -4.99 | +0.24 | +0.09 |
| — | sell | `DBX` | book | `blue` | 🔵 — — | 🔴 2/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.94 | -3.99 | -9.75 | -8.14 |
| — | sell | `HLF` | extra | `hot_ab_peer` | 🔵 — — | 🟢 5/2/2 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.68 | -0.20 | +2.55 | +1.57 |
| — | sell | `JKHY` | book | `hot_ab_peer` | 🔵 — — | 🔴 2/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.61 | -3.31 | -4.44 | -1.82 |
| — | sell | `KD` | book | `hot_ab_peer` | 🔵 — — | 🔴 2/2/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.92 | -3.27 | -0.24 | +1.72 |
| — | sell | `MSFT` | book | `hot_ab_peer` | — — — | 🟢 5/1/4 | group leader | join🔴 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.58 | -4.53 | -1.91 | -6.24 |
| — | sell | `UPWK` | extra | `hot_ab_peer` | 🔵 🚨 — | 🟢 5/2/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.10 | -3.00 | -5.91 | -5.32 |
| — | sell | `VRSN` | book | `hot_ab_peer` | 🔵 — — | 🔴 1/3/5 | group leader | join🔴 sect🔴 gen🔴 news⬛ dig🟡 jdg⬛ AB🟡 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.88 | -2.94 | -3.83 | -1.24 |
| — | sell | `XYZ` | book | `hot_ab_peer` | 🔵 — — | 🔴 4/1/5 | group leader | join🔴 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -4.10 | -2.45 | +1.06 | -2.18 |

Seats 1d n=13 · p_win=38.5% · p_loss=61.5% · avg_win=+4.12 · avg_loss=-1.79 · mean=+0.48 · clip30=+0.48 · payoff=2.30.

### 2026-11-09 · `hot_ab_peer+blue_white+blue+ab_and_peer` · n=9 (keep 7 / add 2 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +3.50 · 2d +4.79 · 3d +6.49 · 1w +3.45 · W/L 8/1 · stock-book BUY 1d +3.48 · mine-only 1d +1.98 · universe med +3.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | hold | `ACHC` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 9/1/0 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +4.35 | +4.43 | +4.87 | +2.11 |
| 2 | buy | `UIS` | book | `hot_ab_peer` | 🔵 — — | 🔴 3/2/5 | group leader | join🔴 sect🟡 gen🟢 news⬛ dig🔴 jdg🔴 AB🔴 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +1.11 | +8.55 | +9.66 | +5.95 |
| 3 | buy | `GRDN` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer⬛ heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +10.92 | +17.60 | +17.91 | +16.82 |
| 4 | buy | `DLO` | book | `blue` | 🔵 — — | 🔴 3/3/4 | group leader | join🔴 sect🟡 gen🟢 news⬛ dig🔴 jdg🔴 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +3.15 | +0.29 | +0.07 | -1.86 |
| 5 | buy | `PACS` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/2/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.67 | -1.01 | +0.93 | -2.58 |
| 6 | buy | `CON` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/2/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟡 | +0.43 | +1.07 | +2.91 | +0.78 |
| 7 | buy | `PTLO` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.77 | +5.12 | +6.78 | +2.26 |
| 8 | buy | `EVC` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +3.45 | +1.33 | +10.90 | +5.34 |
| 9 | buy | `LFST` | book | `none` | 🔵 — ⚪ | 🟢 7/2/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +6.03 | +5.74 | +4.36 | +2.25 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `APP` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +9.86 | +15.14 | +11.07 | +10.55 |
| — | sell | `ATAT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.28 | +1.77 | +2.68 | +5.01 |
| — | sell | `AVAH` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟡 | -3.07 | -3.44 | -3.51 | -10.46 |
| — | sell | `EDU` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟡 flw🟢 | +1.91 | -0.65 | -1.48 | -2.67 |
| — | sell | `EHC` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.64 | -0.09 | +0.88 | -0.31 |
| — | sell | `GPK` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -3.03 | -6.07 | -3.47 | -6.50 |
| — | sell | `KDP` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/2 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.70 | +0.14 | +1.90 | -3.98 |
| — | sell | `LRN` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.17 | +1.14 | +2.60 | +0.56 |
| — | sell | `MD` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.73 | -1.10 | -0.69 | -1.38 |
| — | sell | `MGNI` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.47 | +5.52 | +3.63 | +6.61 |
| — | sell | `THC` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.09 | +0.89 | +1.33 | +0.14 |
| — | sell | `UHS` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.56 | -0.72 | -1.60 | -2.39 |

Seats 1d n=9 · p_win=88.9% · p_loss=11.1% · avg_win=+4.15 · avg_loss=-1.67 · mean=+3.50 · clip30=+3.50 · payoff=2.48.

### 2026-11-10 · `hot_ab_peer+blue_white+ab_and_peer` · n=24 (keep 24 / add 0 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d -1.67 · 2d -0.89 · 3d -3.62 · 1w -3.82 · W/L 4/20 · stock-book BUY 1d -1.67 · mine-only 1d -0.11 · universe med -0.78.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `TMDX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 9/0/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -3.04 | -1.90 | -1.91 | -1.69 |
| 2 | buy | `WRBY` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.03 | -0.20 | -11.52 | -13.17 |
| 3 | buy | `ETON` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +4.96 | +6.29 | -4.51 | -0.73 |
| 4 | buy | `MGNI` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.79 | +0.58 | +1.03 | -0.86 |
| 5 | buy | `ASO` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.11 | -2.61 | -5.46 | -0.97 |
| 6 | buy | `COMP` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -7.41 | -4.91 | -6.95 | -5.75 |
| 7 | buy | `COLD` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟡 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.50 | +0.75 | -1.00 | +3.67 |
| 8 | buy | `FG` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 10/0/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.15 | -2.94 | -7.55 | -9.71 |
| 9 | buy | `BKSY` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.25 | +0.84 | -2.76 | -3.14 |
| 10 | buy | `VOYA` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.31 | -0.86 | -2.27 | -2.03 |
| 11 | buy | `SEZL` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.03 | +1.20 | +2.54 | +7.35 |
| 12 | buy | `VVV` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.89 | -0.42 | -3.38 | -4.99 |
| 13 | buy | `GXO` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.35 | -1.94 | -3.12 | +1.93 |
| 14 | buy | `XHR` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.28 | +0.78 | -0.73 | +0.96 |
| 15 | buy | `FA` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -8.25 | -8.38 | -9.18 | -8.89 |
| 16 | buy | `RKT` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -4.87 | -4.94 | -9.74 | -9.48 |
| 17 | buy | `CWK` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.54 | -5.29 | -7.29 | -9.21 |
| 18 | buy | `SBLK` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.07 | +3.47 | +5.13 | +1.22 |
| 19 | buy | `ADPT` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.97 | -1.06 | -2.58 | -7.90 |
| 20 | buy | `SG` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 9/0/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.90 | -3.59 | -7.33 | -9.36 |
| 21 | buy | `RDDT` | book | `ab_and_peer` | — — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.10 | +4.83 | -1.23 | -7.86 |
| 22 | buy | `RBLX` | book | `ab_and_peer` | — — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.80 | +1.96 | -0.35 | -10.62 |
| 23 | buy | `EVER` | book | `ab_and_peer` | — — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟡 | -1.37 | +1.86 | -1.86 | +1.79 |
| 24 | buy | `ABNB` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 9/1/0 | standard | join🟢 sect🟢 gen🟢 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.78 | -4.81 | -4.81 | -2.15 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ACHC` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 9/1/0 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +4.35 | +4.43 | +4.87 | +2.11 |
| — | sell | `CON` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/2/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟡 | +0.43 | +1.07 | +2.91 | +0.78 |
| — | sell | `DLO` | book | `blue` | 🔵 — — | 🔴 3/3/4 | group leader | join🔴 sect🟡 gen🟢 news⬛ dig🔴 jdg🔴 AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +3.15 | +0.29 | +0.07 | -1.86 |
| — | sell | `EVC` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +3.45 | +1.33 | +10.90 | +5.34 |
| — | sell | `GRDN` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer⬛ heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +10.92 | +17.60 | +17.91 | +16.82 |
| — | sell | `LFST` | book | `none` | 🔵 — ⚪ | 🟢 7/2/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +6.03 | +5.74 | +4.36 | +2.25 |
| — | sell | `PACS` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 7/2/1 | group leader | join🟢 sect🟡 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.67 | -1.01 | +0.93 | -2.58 |
| — | sell | `PTLO` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🔴 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.77 | +5.12 | +6.78 | +2.26 |
| — | sell | `UIS` | book | `hot_ab_peer` | 🔵 — — | 🔴 3/2/5 | group leader | join🔴 sect🟡 gen🟢 news⬛ dig🔴 jdg🔴 AB🔴 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +1.11 | +8.55 | +9.66 | +5.95 |

Seats 1d n=24 · p_win=16.7% · p_loss=83.3% · avg_win=+1.95 · avg_loss=-2.40 · mean=-1.67 · clip30=-1.67 · payoff=0.81.

### 2026-11-11 · `hot_ab_peer+blue_white+blue+ab_and_peer` · n=15 (keep 15 / add 0 / drop 0)

Market: green · tone `good`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +1.40 · 2d -0.26 · 3d +0.32 · 1w -2.92 · W/L 10/5 · stock-book BUY 1d +1.40 · mine-only 1d +0.01 · universe med +0.68.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `ATAT` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟢 gen🟢 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +4.38 | +2.27 | +5.77 | +6.74 |
| 2 | buy | `CLX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.24 | +1.50 | +2.68 | +0.09 |
| 3 | buy | `ZETA` | book | `hot_ab_peer` | 🔵 — — | 🟢 6/3/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +7.61 | +6.27 | +4.50 | -4.36 |
| 4 | buy | `PRCH` | book | `hot_ab_peer` | — — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.87 | -2.92 | -4.10 | -6.56 |
| 5 | buy | `TTD` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +3.63 | +0.32 | +1.69 | -3.18 |
| 6 | buy | `FWONK` | book | `hot_ab_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +2.05 | +0.46 | +0.09 | -1.50 |
| 7 | buy | `HLF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟡 | -0.26 | -2.44 | +2.37 | -0.13 |
| 8 | buy | `PFGC` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.19 | -0.94 | +0.15 | -0.56 |
| 9 | buy | `GCT` | book | `blue` | 🔵 — — | 🟢 6/3/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +4.70 | +4.89 | +7.87 | +2.88 |
| 10 | buy | `FLYW` | book | `blue` | 🔵 — — | 🟢 6/3/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.45 | -3.94 | -0.40 | -4.56 |
| 11 | buy | `CVLT` | book | `blue` | 🔵 — — | 🟢 6/3/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -0.93 | -1.27 | -9.64 | -15.60 |
| 12 | buy | `HNST` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.92 | -7.69 | -3.65 | -10.00 |
| 13 | buy | `CNK` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.34 | +0.68 | -0.92 | -1.82 |
| 14 | buy | `CHDN` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.29 | -2.29 | -2.20 | -4.59 |
| 15 | buy | `TMUS` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.82 | +1.15 | +0.52 | -0.70 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABNB` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 9/1/0 | standard | join🟢 sect🟢 gen🟢 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.78 | -4.81 | -4.81 | -2.15 |
| — | sell | `ADPT` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.97 | -1.06 | -2.58 | -7.90 |
| — | sell | `ASO` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.11 | -2.61 | -5.46 | -0.97 |
| — | sell | `BKSY` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟡 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.25 | +0.84 | -2.76 | -3.14 |
| — | sell | `COLD` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟡 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.50 | +0.75 | -1.00 | +3.67 |
| — | sell | `COMP` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -7.41 | -4.91 | -6.95 | -5.75 |
| — | sell | `CWK` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.54 | -5.29 | -7.29 | -9.21 |
| — | sell | `ETON` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +4.96 | +6.29 | -4.51 | -0.73 |
| — | sell | `EVER` | book | `ab_and_peer` | — — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟡 | -1.37 | +1.86 | -1.86 | +1.79 |
| — | sell | `FA` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -8.25 | -8.38 | -9.18 | -8.89 |
| — | sell | `FG` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 10/0/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -2.15 | -2.94 | -7.55 | -9.71 |
| — | sell | `GXO` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟡 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.35 | -1.94 | -3.12 | +1.93 |
| — | sell | `MGNI` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.79 | +0.58 | +1.03 | -0.86 |
| — | sell | `RBLX` | book | `ab_and_peer` | — — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -0.80 | +1.96 | -0.35 | -10.62 |
| — | sell | `RDDT` | book | `ab_and_peer` | — — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.10 | +4.83 | -1.23 | -7.86 |
| — | sell | `RKT` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -4.87 | -4.94 | -9.74 | -9.48 |
| — | sell | `SBLK` | book | `blue_white` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.07 | +3.47 | +5.13 | +1.22 |
| — | sell | `SEZL` | book | `blue_white` | 🔵 — ⚪ | 🟢 8/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.03 | +1.20 | +2.54 | +7.35 |
| — | sell | `SG` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 9/0/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.90 | -3.59 | -7.33 | -9.36 |
| — | sell | `TMDX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 9/0/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -3.04 | -1.90 | -1.91 | -1.69 |
| — | sell | `VOYA` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 7/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg🟢 AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.31 | -0.86 | -2.27 | -2.03 |
| — | sell | `VVV` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/1/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -0.89 | -0.42 | -3.38 | -4.99 |
| — | sell | `WRBY` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.03 | -0.20 | -11.52 | -13.17 |
| — | sell | `XHR` | book | `blue_white` | 🔵 — ⚪ | 🟢 7/2/0 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +1.28 | +0.78 | -0.73 | +0.96 |

Seats 1d n=15 · p_win=66.7% · p_loss=33.3% · avg_win=+2.58 · avg_loss=-0.97 · mean=+1.40 · clip30=+1.40 · payoff=2.66.

### 2026-11-12 · `hot_ab_peer+blue+ab_and_peer` · n=8 (keep 4 / add 4 / drop 0)

Market: red · tone `bad`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d -4.43 · 2d -5.70 · 3d -8.76 · 1w -10.19 · W/L 1/7 · stock-book BUY 1d -7.18 · mine-only 1d -2.20 · universe med -1.89.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `SONO` | book | `hot_ab_peer` | — — — | 🟢 6/2/1 | group leader | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -4.98 | -5.72 | -8.60 | -6.82 |
| 2 | buy | `NBIS` | book | `blue` | 🔵 — — | 🟢 5/3/1 | group leader | join🟡 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer⬛ heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -16.84 | -25.09 | -30.75 | -30.86 |
| 3 | buy | `BB` | book | `ab_and_peer` | — — — | 🟢 6/2/1 | group leader | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -2.98 | -5.32 | -6.70 | -8.94 |
| 4 | buy | `TSEM` | extra | `hot_ab_peer` | 🔵 — — | 🟢 5/2/3 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | -0.64 | -7.54 | -16.02 | -16.55 |
| 5 | buy | `SLDB` | extra | `hot_ab_peer` | 🔵 — — | 🟡 3/3/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🔴 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -7.89 | -10.00 | -14.74 | -16.45 |
| 6 | buy | `STVN` | extra | `hot_ab_peer` | 🔵 — — | 🟡 3/3/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.23 | +13.59 | +11.65 | +10.42 |
| 7 | buy | `JCI` | extra | `hot_ab_peer` | 🔵 — — | 🔴 3/2/5 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg🔴 AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | -1.43 | -3.65 | -5.34 | -4.28 |
| 8 | buy | `GMRS` | book | `none` | — — — | 🟢 4/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer⬛ heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -3.91 | -1.87 | -0.34 | -8.93 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ATAT` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 8/1/1 | standard | join🟢 sect🟢 gen🟢 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +4.38 | +2.27 | +5.77 | +6.74 |
| — | sell | `CHDN` | book | `ab_and_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟢 gen🟢 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.29 | -2.29 | -2.20 | -4.59 |
| — | sell | `CLX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.24 | +1.50 | +2.68 | +0.09 |
| — | sell | `CNK` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.34 | +0.68 | -0.92 | -1.82 |
| — | sell | `CVLT` | book | `blue` | 🔵 — — | 🟢 6/3/0 | probable | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -0.93 | -1.27 | -9.64 | -15.60 |
| — | sell | `FLYW` | book | `blue` | 🔵 — — | 🟢 6/3/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.45 | -3.94 | -0.40 | -4.56 |
| — | sell | `FWONK` | book | `hot_ab_peer` | — — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +2.05 | +0.46 | +0.09 | -1.50 |
| — | sell | `GCT` | book | `blue` | 🔵 — — | 🟢 6/3/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +4.70 | +4.89 | +7.87 | +2.88 |
| — | sell | `HLF` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟡 | -0.26 | -2.44 | +2.37 | -0.13 |
| — | sell | `HNST` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 6/3/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | -1.92 | -7.69 | -3.65 | -10.00 |
| — | sell | `PFGC` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/4/0 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟡 co🟡 set🟢 flw🟢 | +0.19 | -0.94 | +0.15 | -0.56 |
| — | sell | `PRCH` | book | `hot_ab_peer` | — — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.87 | -2.92 | -4.10 | -6.56 |
| — | sell | `TMUS` | book | `ab_and_peer` | — — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.82 | +1.15 | +0.52 | -0.70 |
| — | sell | `TTD` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🟢 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +3.63 | +0.32 | +1.69 | -3.18 |
| — | sell | `ZETA` | book | `hot_ab_peer` | 🔵 — — | 🟢 6/3/0 | group leader | join🟢 sect🟢 gen🟢 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟢 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +7.61 | +6.27 | +4.50 | -4.36 |

Seats 1d n=8 · p_win=12.5% · p_loss=87.5% · avg_win=+3.23 · avg_loss=-5.52 · mean=-4.43 · clip30=-4.43 · payoff=0.59.

### 2026-11-13 · `blue_white+blue+ab_and_peer+hot_ab_peer` · n=9 (keep 5 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean) → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d -0.66 · 2d -1.49 · 3d -3.04 · 1w -5.73 · W/L 3/6 · stock-book BUY 1d -1.07 · mine-only 1d +0.98 · universe med -0.08.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CON` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/3/3 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.02 | +1.05 | -1.42 | -3.58 |
| 2 | buy | `PM` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.17 | -0.32 | -1.16 | -5.20 |
| 3 | buy | `ATEN` | book | `blue` | 🔵 — — | 🟢 5/2/2 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -2.18 | -0.75 | -0.07 | +11.06 |
| 4 | buy | `NET` | book | `blue` | 🔵 — — | 🟢 5/3/2 | group leader | join🟡 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.98 | -7.82 | -10.58 | -4.65 |
| 5 | buy | `ARDT` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.68 | +2.38 | +0.40 | -17.99 |
| 6 | buy | `GRNT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/2/3 | standard | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.93 | -5.55 | -9.40 | -13.40 |
| 7 | buy | `ETON` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +4.04 | +3.95 | +3.58 | -0.15 |
| 8 | buy | `HPK` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🔴 2/2/5 | standard | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.32 | -6.36 | -9.12 | -14.77 |
| 9 | buy | `IRWD` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.41 | +0.00 | +0.41 | -2.89 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BB` | book | `ab_and_peer` | — — — | 🟢 6/2/1 | group leader | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -2.98 | -5.32 | -6.70 | -8.94 |
| — | sell | `GMRS` | book | `none` | — — — | 🟢 4/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer⬛ heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -3.91 | -1.87 | -0.34 | -8.93 |
| — | sell | `JCI` | extra | `hot_ab_peer` | 🔵 — — | 🔴 3/2/5 | blocked | join🟢 sect🟢 gen🔴 news⬛ dig🔴 jdg🔴 AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | -1.43 | -3.65 | -5.34 | -4.28 |
| — | sell | `NBIS` | book | `blue` | 🔵 — — | 🟢 5/3/1 | group leader | join🟡 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer⬛ heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -16.84 | -25.09 | -30.75 | -30.86 |
| — | sell | `SLDB` | extra | `hot_ab_peer` | 🔵 — — | 🟡 3/3/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🔴 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -7.89 | -10.00 | -14.74 | -16.45 |
| — | sell | `SONO` | book | `hot_ab_peer` | — — — | 🟢 6/2/1 | group leader | join🟢 sect🟢 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -4.98 | -5.72 | -8.60 | -6.82 |
| — | sell | `STVN` | extra | `hot_ab_peer` | 🔵 — — | 🟡 3/3/3 | probable | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.23 | +13.59 | +11.65 | +10.42 |
| — | sell | `TSEM` | extra | `hot_ab_peer` | 🔵 — — | 🟢 5/2/3 | blocked | join🟢 sect🟢 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🔴 par🔴 chd🔴 co🟡 set🟢 flw🟢 | -0.64 | -7.54 | -16.02 | -16.55 |

Seats 1d n=9 · p_win=33.3% · p_loss=66.7% · avg_win=+1.96 · avg_loss=-1.98 · mean=-0.66 · clip30=-0.66 · payoff=0.99.

### 2026-11-16 · `blue_white+ab_and_peer+hot_ab_peer` · n=9 (keep 5 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean) → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d -0.33 · 2d -2.74 · 3d -6.10 · 1w -11.91 · W/L 5/4 · stock-book BUY 1d +2.56 · mine-only 1d -2.07 · universe med -2.26.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `AMN` | book | `blue_white` | 🔵 — ⚪ | 🔴 3/2/4 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +4.26 | +0.21 | -1.10 | -6.16 |
| 2 | hold | `ARDT` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟡 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.69 | -0.28 | -19.10 | -15.28 |
| 3 | buy | `ACHC` | book | `blue_white` | 🔵 — ⚪ | 🟡 2/4/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟡 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.44 | +0.42 | -0.50 | -8.42 |
| 4 | buy | `GMRS` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer⬛ heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.56 | -3.03 | -7.19 | -12.30 |
| 5 | buy | `LFST` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.84 | +0.64 | -2.20 | -1.85 |
| 6 | buy | `TBBB` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/3/2 | standard | join🔴 sect🟡 gen🔴 news⬛ dig⬛ jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.60 | -3.23 | -2.67 | -7.33 |
| 7 | buy | `SKM` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/1 | standard | join🟡 sect🟡 gen🔴 news⬛ dig⬛ jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -3.62 | -1.74 | -2.00 | -21.90 |
| 8 | buy | `REAL` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/2/3 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -7.36 | -12.94 | -13.14 | -25.81 |
| 9 | buy | `ADM` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig⬛ jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟡 flw🟢 | -3.13 | -4.71 | -7.02 | -8.16 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ATEN` | book | `blue` | 🔵 — — | 🟢 5/2/2 | group leader | join🟢 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -2.18 | -0.75 | -0.07 | +11.06 |
| — | sell | `CON` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/3/3 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.02 | +1.05 | -1.42 | -3.58 |
| — | sell | `ETON` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +4.04 | +3.95 | +3.58 | -0.15 |
| — | sell | `GRNT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/2/3 | standard | join🟢 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.93 | -5.55 | -9.40 | -13.40 |
| — | sell | `HPK` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🔴 2/2/5 | standard | join🔴 sect🔴 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.32 | -6.36 | -9.12 | -14.77 |
| — | sell | `IRWD` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.41 | +0.00 | +0.41 | -2.89 |
| — | sell | `NET` | book | `blue` | 🔵 — — | 🟢 5/3/2 | group leader | join🟡 sect🔴 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.98 | -7.82 | -10.58 | -4.65 |
| — | sell | `PM` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.17 | -0.32 | -1.16 | -5.20 |

Seats 1d n=9 · p_win=55.6% · p_loss=44.4% · avg_win=+2.56 · avg_loss=-3.93 · mean=-0.33 · clip30=-0.33 · payoff=0.65.

### 2026-11-17 · `hot_ab_peer+blue_white+blue` · n=10 (keep 5 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → baseline `blue`

Overlay 1d -2.42 · 2d -3.05 · 3d -6.02 · 1w -5.42 · W/L 1/9 · stock-book BUY 1d -2.90 · mine-only 1d -1.49 · universe med -1.60.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `APPN` | book | `hot_ab_peer` | 🔵 — — | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.80 | -2.73 | -8.29 | -1.60 |
| 2 | buy | `APP` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/3 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -3.92 | -5.86 | -8.72 | -11.60 |
| 3 | buy | `THC` | book | `blue_white` | 🔵 — ⚪ | 🔴 3/2/4 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -3.25 | -6.93 | -9.59 | -6.36 |
| 4 | buy | `DBX` | book | `blue` | 🔵 — — | 🔴 3/2/4 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.03 | +1.11 | -1.40 | +3.18 |
| 5 | buy | `VRSK` | book | `blue` | 🔵 — — | 🔴 2/3/5 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🔴 jdg🔴 AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.50 | -4.91 | -5.75 | -6.04 |
| 6 | buy | `ATAT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.70 | +1.19 | -0.88 | -2.04 |
| 7 | buy | `COLM` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.79 | +0.96 | -1.76 | +0.18 |
| 8 | buy | `MAX` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.15 | -4.71 | -6.86 | -9.96 |
| 9 | buy | `SENS` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -6.79 | -10.64 | -18.35 | -22.57 |
| 10 | buy | `VCEL` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.70 | +2.04 | +1.36 | +2.64 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ACHC` | book | `blue_white` | 🔵 — ⚪ | 🟡 2/4/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟡 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.44 | +0.42 | -0.50 | -8.42 |
| — | sell | `ADM` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig⬛ jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟡 co🟡 set🟡 flw🟢 | -3.13 | -4.71 | -7.02 | -8.16 |
| — | sell | `AMN` | book | `blue_white` | 🔵 — ⚪ | 🔴 3/2/4 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +4.26 | +0.21 | -1.10 | -6.16 |
| — | sell | `ARDT` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟡 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.69 | -0.28 | -19.10 | -15.28 |
| — | sell | `GMRS` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer⬛ heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.56 | -3.03 | -7.19 | -12.30 |
| — | sell | `LFST` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.84 | +0.64 | -2.20 | -1.85 |
| — | sell | `REAL` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/2/3 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -7.36 | -12.94 | -13.14 | -25.81 |
| — | sell | `SKM` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/1 | standard | join🟡 sect🟡 gen🔴 news⬛ dig⬛ jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -3.62 | -1.74 | -2.00 | -21.90 |
| — | sell | `TBBB` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/3/2 | standard | join🔴 sect🟡 gen🔴 news⬛ dig⬛ jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.60 | -3.23 | -2.67 | -7.33 |

Seats 1d n=10 · p_win=10.0% · p_loss=90.0% · avg_win=+0.70 · avg_loss=-2.77 · mean=-2.42 · clip30=-2.42 · payoff=0.25.

### 2026-11-18 · `hot_ab_peer+blue_white+blue+ab_and_peer` · n=12 (keep 7 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +2.95 · 2d +1.00 · 3d -0.87 · 1w +3.05 · W/L 7/5 · stock-book BUY 1d +0.39 · mine-only 1d +1.56 · universe med -0.18.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `PAYS` | book | `hot_ab_peer` | 🔵 — — | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.65 | +2.55 | -0.20 | +10.60 |
| 2 | buy | `TTEC` | book | `hot_ab_peer` | 🔵 — — | 🟡 3/3/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.54 | -12.96 | -19.75 | -15.12 |
| 3 | hold | `VRSK` | book | `hot_ab_peer` | 🔵 — — | 🟢 5/2/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.46 | -2.33 | -1.57 | -0.65 |
| 4 | buy | `UHS` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/4/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟡 | -3.08 | -8.86 | -6.54 | -4.57 |
| 5 | buy | `PSN` | book | `blue` | 🔵 — — | 🟡 3/3/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.78 | +2.59 | -1.17 | +2.03 |
| 6 | buy | `FTNT` | book | `blue` | 🔵 — — | 🟡 4/4/1 | group leader | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +5.87 | +5.59 | +0.05 | +6.43 |
| 7 | buy | `VIV` | book | `ab_and_peer` | 🔵 — ⚪ | 🟡 3/5/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟡 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.49 | -5.22 | -6.19 | -3.86 |
| 8 | buy | `TFX` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/5/1 | standard | join🟡 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.95 | +2.41 | +1.27 | +4.64 |
| 9 | buy | `VCYT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +5.53 | +3.34 | +3.71 | +9.74 |
| 10 | buy | `BRBR` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/3/3 | blocked | join🔴 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟡 flw🟢 | +24.07 | +37.24 | +32.33 | +37.24 |
| 11 | buy | `TIMB` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.97 | -5.28 | -6.41 | -4.77 |
| 12 | buy | `RYTM` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 1/5/3 | standard | join🔴 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟡 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.08 | +0.16 | -3.65 | +2.16 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `APP` | book | `blue_white` | 🔵 — ⚪ | 🟢 5/2/3 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -3.92 | -5.86 | -8.72 | -11.60 |
| — | sell | `APPN` | book | `hot_ab_peer` | 🔵 — — | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.80 | -2.73 | -8.29 | -1.60 |
| — | sell | `ATAT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.70 | +1.19 | -0.88 | -2.04 |
| — | sell | `COLM` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.79 | +0.96 | -1.76 | +0.18 |
| — | sell | `DBX` | book | `blue` | 🔵 — — | 🔴 3/2/4 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -0.03 | +1.11 | -1.40 | +3.18 |
| — | sell | `MAX` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.15 | -4.71 | -6.86 | -9.96 |
| — | sell | `SENS` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/2/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -6.79 | -10.64 | -18.35 | -22.57 |
| — | sell | `THC` | book | `blue_white` | 🔵 — ⚪ | 🔴 3/2/4 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -3.25 | -6.93 | -9.59 | -6.36 |
| — | sell | `VCEL` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.70 | +2.04 | +1.36 | +2.64 |

Seats 1d n=12 · p_win=58.3% · p_loss=41.7% · avg_win=+6.71 · avg_loss=-2.31 · mean=+2.95 · clip30=+2.95 · payoff=2.90.

### 2026-11-19 · `hot_ab_peer+blue_white+blue+ab_and_peer` · n=13 (keep 8 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d -1.41 · 2d -2.92 · 3d -1.53 · 1w +0.10 · W/L 5/8 · stock-book BUY 1d -0.25 · mine-only 1d -3.16 · universe med -2.23.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `TGT` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/3/1 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.92 | -0.06 | +1.78 | +3.79 |
| 2 | buy | `ATEN` | book | `hot_ab_peer` | 🔵 — — | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.56 | -6.18 | -0.99 | -3.89 |
| 3 | buy | `LFST` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/3/3 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟡 | -3.12 | +0.36 | +4.87 | +5.16 |
| 4 | buy | `HCSG` | book | `blue_white` | 🔵 — ⚪ | 🔴 3/2/4 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.31 | -1.51 | -0.20 | +1.31 |
| 5 | buy | `CRWD` | book | `blue` | 🔵 — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.71 | -3.20 | -11.85 | -11.70 |
| 6 | buy | `PANW` | book | `blue` | 🔵 — — | 🟢 4/3/3 | group leader | join🔴 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +6.42 | +1.00 | +2.15 | +4.77 |
| 7 | buy | `APPN` | book | `ab_and_peer` | 🔵 — — | 🟢 5/3/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -5.72 | -4.20 | +1.17 | +1.89 |
| 8 | buy | `DBX` | book | `ab_and_peer` | 🔵 — — | 🟢 4/3/2 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -2.48 | -2.16 | +2.05 | +7.93 |
| 9 | buy | `PRVA` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/3/1 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.37 | +1.83 | +0.45 | +5.04 |
| 10 | buy | `WWW` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -3.40 | -4.29 | -0.31 | -2.05 |
| 11 | buy | `LIVN` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.61 | -4.03 | -2.57 | -0.51 |
| 12 | buy | `CAKE` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -6.50 | -10.09 | -8.44 | -8.65 |
| 13 | buy | `CNX` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/2/3 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.09 | -5.40 | -8.00 | -1.83 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BRBR` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/3/3 | blocked | join🔴 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟡 co🟡 set🟡 flw🟢 | +24.07 | +37.24 | +32.33 | +37.24 |
| — | sell | `FTNT` | book | `blue` | 🔵 — — | 🟡 4/4/1 | group leader | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +5.87 | +5.59 | +0.05 | +6.43 |
| — | sell | `PAYS` | book | `hot_ab_peer` | 🔵 — — | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.65 | +2.55 | -0.20 | +10.60 |
| — | sell | `PSN` | book | `blue` | 🔵 — — | 🟡 3/3/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.78 | +2.59 | -1.17 | +2.03 |
| — | sell | `RYTM` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 1/5/3 | standard | join🔴 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟡 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.08 | +0.16 | -3.65 | +2.16 |
| — | sell | `TFX` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/5/1 | standard | join🟡 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.95 | +2.41 | +1.27 | +4.64 |
| — | sell | `TIMB` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.97 | -5.28 | -6.41 | -4.77 |
| — | sell | `TTEC` | book | `hot_ab_peer` | 🔵 — — | 🟡 3/3/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🔴 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.54 | -12.96 | -19.75 | -15.12 |
| — | sell | `UHS` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/4/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟡 | -3.08 | -8.86 | -6.54 | -4.57 |
| — | sell | `VCYT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +5.53 | +3.34 | +3.71 | +9.74 |
| — | sell | `VIV` | book | `ab_and_peer` | 🔵 — ⚪ | 🟡 3/5/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟡 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -2.49 | -5.22 | -6.19 | -3.86 |
| — | sell | `VRSK` | book | `hot_ab_peer` | 🔵 — — | 🟢 5/2/3 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg🔴 AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -1.46 | -2.33 | -1.57 | -0.65 |

Seats 1d n=13 · p_win=38.5% · p_loss=61.5% · avg_win=+2.19 · avg_loss=-3.65 · mean=-1.41 · clip30=-1.41 · payoff=0.60.

### 2026-11-20 · `hot_ab_peer+blue_white+blue+ab_and_peer` · n=11 (keep 8 / add 3 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → baseline `blue` → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d -2.64 · 2d +1.11 · 3d +1.37 · 1w +2.42 · W/L 2/9 · stock-book BUY 1d -3.29 · mine-only 1d -1.14 · universe med -2.99.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `PM` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/4/2 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.25 | -1.57 | -1.33 | -1.13 |
| 2 | hold | `PANW` | book | `hot_ab_peer` | 🔵 — — | 🟢 6/1/3 | group leader | join🔴 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -5.09 | -4.01 | -2.42 | -1.54 |
| 3 | buy | `CON` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/4/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟡 | +0.94 | +4.15 | +4.34 | +3.88 |
| 4 | buy | `PSN` | book | `blue` | 🔵 — — | 🟢 4/3/2 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.66 | -0.52 | -0.54 | +2.52 |
| 5 | buy | `BOX` | book | `blue` | 🔵 — — | 🟢 6/2/2 | group leader | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +1.88 | +4.99 | +6.59 | +7.64 |
| 6 | buy | `OKTA` | book | `blue` | 🔵 — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -7.44 | -2.56 | -4.22 | -2.46 |
| 7 | buy | `RBRK` | book | `blue` | 🔵 — — | 🟡 4/4/2 | group leader | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟡 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -6.83 | -3.17 | -3.43 | -5.75 |
| 8 | buy | `CLBT` | book | `ab_and_peer` | 🔵 — — | 🟡 3/4/2 | group leader | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -4.86 | -0.80 | +2.74 | +5.21 |
| 9 | buy | `CHH` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/4/2 | standard | join🟡 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.40 | +0.42 | +0.21 | +1.51 |
| 10 | buy | `SKY` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.12 | +2.95 | +5.05 | +6.93 |
| 11 | buy | `IRWD` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.21 | +12.31 | +8.07 | +9.77 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `APPN` | book | `ab_and_peer` | 🔵 — — | 🟢 5/3/1 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -5.72 | -4.20 | +1.17 | +1.89 |
| — | sell | `ATEN` | book | `hot_ab_peer` | 🔵 — — | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +0.56 | -6.18 | -0.99 | -3.89 |
| — | sell | `CAKE` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -6.50 | -10.09 | -8.44 | -8.65 |
| — | sell | `CNX` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/2/3 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -4.09 | -5.40 | -8.00 | -1.83 |
| — | sell | `CRWD` | book | `blue` | 🔵 — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +2.71 | -3.20 | -11.85 | -11.70 |
| — | sell | `DBX` | book | `ab_and_peer` | 🔵 — — | 🟢 4/3/2 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -2.48 | -2.16 | +2.05 | +7.93 |
| — | sell | `HCSG` | book | `blue_white` | 🔵 — ⚪ | 🔴 3/2/4 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.31 | -1.51 | -0.20 | +1.31 |
| — | sell | `LFST` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/3/3 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟡 | -3.12 | +0.36 | +4.87 | +5.16 |
| — | sell | `LIVN` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.61 | -4.03 | -2.57 | -0.51 |
| — | sell | `PRVA` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/3/1 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.37 | +1.83 | +0.45 | +5.04 |
| — | sell | `TGT` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/3/1 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +0.92 | -0.06 | +1.78 | +3.79 |
| — | sell | `WWW` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -3.40 | -4.29 | -0.31 | -2.05 |

Seats 1d n=11 · p_win=18.2% · p_loss=81.8% · avg_win=+1.41 · avg_loss=-3.54 · mean=-2.64 · clip30=-2.64 · payoff=0.40.

### 2026-11-23 · `hot_ab_peer+ab_and_peer` · n=11 (keep 8 / add 3 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +1.31 · 2d +3.00 · 3d +3.11 · 1w +4.10 · W/L 9/2 · stock-book BUY 1d +1.59 · mine-only 1d +1.27 · universe med +3.41.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `TGT` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.84 | +6.17 | +3.85 | +3.70 |
| 2 | buy | `LFST` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +4.49 | +2.46 | +4.78 | +5.72 |
| 3 | hold | `CON` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +3.18 | +3.37 | +2.92 | +4.18 |
| 4 | buy | `MD` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.43 | +1.39 | +0.86 | +1.39 |
| 5 | buy | `AMN` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.22 | -0.22 | -2.63 | -0.59 |
| 6 | buy | `HCSG` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.33 | +3.12 | +2.87 | +3.03 |
| 7 | buy | `EHC` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.39 | +2.19 | +3.01 | +4.17 |
| 8 | buy | `SPNT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.91 | +1.93 | +1.67 | +2.23 |
| 9 | buy | `EOG` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/2 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.19 | -1.35 | -0.20 | +0.07 |
| 10 | buy | `SEZL` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.97 | +6.11 | +6.03 | +8.67 |
| 11 | buy | `GRDN` | book | `none` | 🔵 — ⚪ | 🟡 3/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer⬛ heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.26 | +7.84 | +11.01 | +12.53 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BOX` | book | `blue` | 🔵 — — | 🟢 6/2/2 | group leader | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +1.88 | +4.99 | +6.59 | +7.64 |
| — | sell | `CHH` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/4/2 | standard | join🟡 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.40 | +0.42 | +0.21 | +1.51 |
| — | sell | `CLBT` | book | `ab_and_peer` | 🔵 — — | 🟡 3/4/2 | group leader | join🟡 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -4.86 | -0.80 | +2.74 | +5.21 |
| — | sell | `IRWD` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.21 | +12.31 | +8.07 | +9.77 |
| — | sell | `OKTA` | book | `blue` | 🔵 — — | 🟢 6/3/1 | group leader | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -7.44 | -2.56 | -4.22 | -2.46 |
| — | sell | `PANW` | book | `hot_ab_peer` | 🔵 — — | 🟢 6/1/3 | group leader | join🔴 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -5.09 | -4.01 | -2.42 | -1.54 |
| — | sell | `PM` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟡 3/4/2 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | -1.25 | -1.57 | -1.33 | -1.13 |
| — | sell | `PSN` | book | `blue` | 🔵 — — | 🟢 4/3/2 | group leader | join🔴 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -3.66 | -0.52 | -0.54 | +2.52 |
| — | sell | `RBRK` | book | `blue` | 🔵 — — | 🟡 4/4/2 | group leader | join🟢 sect🟡 gen🔴 news🟢 dig🟢 jdg⬛ AB🟡 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | -6.83 | -3.17 | -3.43 | -5.75 |
| — | sell | `SKY` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.12 | +2.95 | +5.05 | +6.93 |

Seats 1d n=11 · p_win=81.8% · p_loss=18.2% · avg_win=+1.87 · avg_loss=-1.21 · mean=+1.31 · clip30=+1.31 · payoff=1.54.

### 2026-11-24 · `blue_white+hot_ab_peer` · n=6 (keep 2 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d +2.34 · 2d +4.51 · 3d +4.51 · 1w +5.78 · W/L 4/2 · stock-book BUY 1d +4.31 · mine-only 1d +1.42 · universe med +0.50.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `SRRK` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/4/2 | group leader | join🟡 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +5.17 | +4.91 | +4.91 | +6.80 |
| 2 | buy | `RZLT` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +3.46 | +5.53 | +5.53 | +13.13 |
| 3 | buy | `TIGR` | extra | `hot_ab_peer` | — — — | 🟢 4/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🔴 co🟡 set🟢 flw🟢 | -0.75 | +7.77 | +7.77 | +10.03 |
| 4 | buy | `VCEL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +3.69 | +3.41 | +3.41 | +4.24 |
| 5 | buy | `ADMA` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.96 | +5.41 | +5.41 | -1.93 |
| 6 | buy | `TNK` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.47 | +0.06 | +0.06 | +2.42 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AMN` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.22 | -0.22 | -2.63 | -0.59 |
| — | sell | `CON` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +3.18 | +3.37 | +2.92 | +4.18 |
| — | sell | `EHC` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.39 | +2.19 | +3.01 | +4.17 |
| — | sell | `EOG` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/3/2 | standard | join🟢 sect🟡 gen🔴 news🟢 dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.19 | -1.35 | -0.20 | +0.07 |
| — | sell | `GRDN` | book | `none` | 🔵 — ⚪ | 🟡 3/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer⬛ heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.26 | +7.84 | +11.01 | +12.53 |
| — | sell | `HCSG` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.33 | +3.12 | +2.87 | +3.03 |
| — | sell | `LFST` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +4.49 | +2.46 | +4.78 | +5.72 |
| — | sell | `MD` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.43 | +1.39 | +0.86 | +1.39 |
| — | sell | `SEZL` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.97 | +6.11 | +6.03 | +8.67 |
| — | sell | `SPNT` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/2/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.91 | +1.93 | +1.67 | +2.23 |
| — | sell | `TGT` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟡 4/4/1 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟢 chd🟢 co🟡 set🟢 flw🟢 | +1.84 | +6.17 | +3.85 | +3.70 |

Seats 1d n=6 · p_win=66.7% · p_loss=33.3% · avg_win=+3.82 · avg_loss=-0.61 · mean=+2.34 · clip30=+2.34 · payoff=6.27.

### 2026-11-25 · `hot_ab_peer+blue_white` · n=8 (keep 8 / add 0 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue)

Overlay 1d +0.98 · 2d +0.98 · 3d +2.88 · 1w +4.21 · W/L 4/4 · stock-book BUY 1d +0.98 · mine-only 1d +1.63 · universe med +1.07.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | hold | `VCEL` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/0/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.28 | -0.28 | +0.31 | +1.18 |
| 2 | buy | `TGTX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.51 | -2.51 | -0.95 | +0.39 |
| 3 | buy | `PLX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/1/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.89 | +1.89 | +4.42 | +0.63 |
| 4 | buy | `BBIO` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟡 2/3/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟡 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +4.57 | +4.57 | +6.11 | +2.42 |
| 5 | buy | `ANF` | book | `hot_ab_peer` | 🔵 — — | 🟢 5/1/2 | group leader | join🟢 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +5.27 | +5.27 | +9.71 | +11.31 |
| 6 | buy | `EWTX` | book | `blue_white` | 🔵 — ⚪ | 🟢 3/2/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.78 | +1.78 | +3.30 | +4.75 |
| 7 | buy | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.53 | -2.53 | -0.86 | +11.79 |
| 8 | buy | `IDXX` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.37 | -0.37 | +1.00 | +1.24 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ADMA` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.96 | +5.41 | +5.41 | -1.93 |
| — | sell | `RZLT` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | group leader | join🟢 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +3.46 | +5.53 | +5.53 | +13.13 |
| — | sell | `SRRK` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/4/2 | group leader | join🟡 sect🟡 gen🔴 news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +5.17 | +4.91 | +4.91 | +6.80 |
| — | sell | `TIGR` | extra | `hot_ab_peer` | — — — | 🟢 4/3/2 | blocked | join🟢 sect🟡 gen🔴 news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🔴 co🟡 set🟢 flw🟢 | -0.75 | +7.77 | +7.77 | +10.03 |
| — | sell | `TNK` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/2 | standard | join🟢 sect🟡 gen🔴 news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.47 | +0.06 | +0.06 | +2.42 |

Seats 1d n=8 · p_win=50.0% · p_loss=50.0% · avg_win=+3.38 · avg_loss=-1.42 · mean=+0.98 · clip30=+0.98 · payoff=2.37.

### 2026-11-26 · `hot_ab_peer+blue_white+ab_and_peer` · n=10 (keep 8 / add 2 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +0.00 · 2d +0.83 · 3d +1.80 · 1w +3.08 · W/L 0/0 · stock-book BUY 1d +0.00 · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `RKT` | book | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -1.57 | -2.88 | +1.83 |
| 2 | buy | `ALNY` | book | `blue_white` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -1.23 | -1.29 | -0.04 |
| 3 | buy | `AURA` | book | `blue_white` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.42 | +3.74 | +6.45 |
| 4 | hold | `EWTX` | book | `ab_and_peer` | — — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.49 | +0.63 | +2.92 |
| 5 | buy | `ADMA` | book | `ab_and_peer` | — — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -0.14 | -6.96 | -6.39 |
| 6 | buy | `XNCR` | book | `ab_and_peer` | — — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +0.99 | +8.73 | +11.75 |
| 7 | buy | `ALEC` | book | `ab_and_peer` | — — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.47 | +4.03 | +7.33 |
| 8 | buy | `RZLT` | book | `ab_and_peer` | — — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +2.18 | +7.21 | +4.80 |
| 9 | buy | `MKC` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.38 | -2.15 | -3.59 |
| 10 | buy | `KEP` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.00 | +4.08 | +6.97 | +5.69 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ANF` | book | `hot_ab_peer` | 🔵 — — | 🟢 5/1/2 | group leader | join🟢 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +5.27 | +5.27 | +9.71 | +11.31 |
| — | sell | `BBIO` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟡 2/3/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟡 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +4.57 | +4.57 | +6.11 | +2.42 |
| — | sell | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.53 | -2.53 | -0.86 | +11.79 |
| — | sell | `IDXX` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.37 | -0.37 | +1.00 | +1.24 |
| — | sell | `PLX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/1/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.89 | +1.89 | +4.42 | +0.63 |
| — | sell | `TGTX` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.51 | -2.51 | -0.95 | +0.39 |
| — | sell | `VCEL` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/0/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟢 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.28 | -0.28 | +0.31 | +1.18 |

Seats 1d n=10 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-11-27 · `hot_ab_peer+ab_and_peer` · n=11 (keep 8 / add 3 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d +1.70 · 2d +2.42 · 3d +2.59 · 1w +2.37 · W/L 9/2 · stock-book BUY 1d +1.19 · mine-only 1d +1.75 · universe med +1.80.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | hold | `RKT` | book | `hot_ab_peer` | — — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.57 | -2.88 | +1.83 | -2.42 |
| 2 | hold | `EWTX` | book | `ab_and_peer` | — — ⚪ | 🟢 6/1/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.49 | +0.63 | +2.92 | +2.25 |
| 3 | buy | `ANF` | book | `ab_and_peer` | — — — | 🟢 8/0/0 | group leader | join🟢 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +4.22 | +7.42 | +5.74 | +0.74 |
| 4 | hold | `ADMA` | book | `ab_and_peer` | — — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.14 | -6.96 | -6.39 | -7.66 |
| 5 | hold | `XNCR` | book | `ab_and_peer` | — — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.99 | +8.73 | +11.75 | +6.70 |
| 6 | hold | `ALEC` | book | `ab_and_peer` | — — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.47 | +4.03 | +7.33 | +20.15 |
| 7 | hold | `RZLT` | book | `ab_and_peer` | — — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.18 | +7.21 | +4.80 | +3.06 |
| 8 | buy | `A` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/0 | group leader | join🟢 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟡 | +0.90 | +2.06 | +3.07 | +1.83 |
| 9 | buy | `BRBR` | extra | `hot_ab_peer` | — — ⚪ | 🟢 3/2/2 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +2.68 | +4.66 | +3.38 | +8.17 |
| 10 | buy | `GLOB` | extra | `hot_ab_peer` | — — — | 🟡 3/1/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +2.41 | -3.17 | -5.66 | -8.41 |
| 11 | buy | `KSS` | extra | `hot_ab_peer` | — — — | 🟢 4/2/1 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +4.01 | +4.91 | -0.30 | +1.61 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ALNY` | book | `blue_white` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | -1.23 | -1.29 | -0.04 |
| — | sell | `AURA` | book | `blue_white` | 🔵 — ⚪ | ⬜ | group leader | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.00 | +1.42 | +3.74 | +6.45 |
| — | sell | `KEP` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.00 | +4.08 | +6.97 | +5.69 |
| — | sell | `MKC` | extra | `hot_ab_peer` | 🔵 — ⚪ | ⬜ | standard | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.00 | -0.38 | -2.15 | -3.59 |

Seats 1d n=11 · p_win=81.8% · p_loss=18.2% · avg_win=+2.26 · avg_loss=-0.85 · mean=+1.70 · clip30=+1.70 · payoff=2.65.

### 2026-11-30 · `hot_ab_peer` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d +0.24 · 2d -1.01 · 3d -1.01 · 1w -3.12 · W/L 2/2 · stock-book BUY 1d — · mine-only 1d +1.76 · universe med +1.26.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `KNTK` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/1/2 | standard | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.07 | +0.22 | +0.22 | -1.12 |
| 2 | buy | `BBD` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/2/1 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.00 | -5.71 | -5.71 | -10.71 |
| 3 | buy | `VRSN` | extra | `hot_ab_peer` | 🔵 — — | 🔴 2/2/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +1.85 | +4.33 | +4.33 | +5.38 |
| 4 | buy | `ATAT` | extra | `hot_ab_peer` | — — — | 🟢 5/1/1 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -0.73 | -0.41 | -0.41 | -2.57 |
| 5 | buy | `RIG` | extra | `hot_ab_peer` | — — — | 🟢 4/1/2 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +1.16 | -3.48 | -3.48 | -6.56 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `A` | book | `ab_and_peer` | — — ⚪ | 🟢 7/1/0 | group leader | join🟢 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟡 | +0.90 | +2.06 | +3.07 | +1.83 |
| — | sell | `ADMA` | book | `ab_and_peer` | — — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.14 | -6.96 | -6.39 | -7.66 |
| — | sell | `ALEC` | book | `ab_and_peer` | — — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.47 | +4.03 | +7.33 | +20.15 |
| — | sell | `ANF` | book | `ab_and_peer` | — — — | 🟢 8/0/0 | group leader | join🟢 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🔴 chd🟢 co🟡 set🟢 flw🟢 | +4.22 | +7.42 | +5.74 | +0.74 |
| — | sell | `BRBR` | extra | `hot_ab_peer` | — — ⚪ | 🟢 3/2/2 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +2.68 | +4.66 | +3.38 | +8.17 |
| — | sell | `EWTX` | book | `ab_and_peer` | — — ⚪ | 🟢 6/1/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟢 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +1.49 | +0.63 | +2.92 | +2.25 |
| — | sell | `GLOB` | extra | `hot_ab_peer` | — — — | 🟡 3/1/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +2.41 | -3.17 | -5.66 | -8.41 |
| — | sell | `KSS` | extra | `hot_ab_peer` | — — — | 🟢 4/2/1 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +4.01 | +4.91 | -0.30 | +1.61 |
| — | sell | `RKT` | book | `hot_ab_peer` | — — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -1.57 | -2.88 | +1.83 | -2.42 |
| — | sell | `RZLT` | book | `ab_and_peer` | — — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +2.18 | +7.21 | +4.80 | +3.06 |
| — | sell | `XNCR` | book | `ab_and_peer` | — — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.99 | +8.73 | +11.75 | +6.70 |

Seats 1d n=5 · p_win=40.0% · p_loss=40.0% · avg_win=+1.50 · avg_loss=-0.90 · mean=+0.24 · clip30=+0.24 · payoff=1.67.

### 2026-12-01 · `blue_white` · n=4 (keep 0 / add 4 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d +2.01 · 2d +2.01 · 3d +0.52 · 1w +0.18 · W/L 3/1 · stock-book BUY 1d — · mine-only 1d +0.25 · universe med +0.17.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `SM` | extra | `blue_white` | 🔵 — ⚪ | 🔴 3/1/4 | blocked | join🟢 sect⬛ gen⬛ news🟢 dig🔴 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | -0.94 | -0.94 | -5.49 | +2.55 |
| 2 | buy | `CORT` | extra | `blue_white` | 🔵 — ⚪ | 🟢 3/2/2 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟢 | +5.54 | +5.54 | +6.98 | +2.70 |
| 3 | buy | `TRAX` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/2 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟢 | +2.74 | +2.74 | +0.99 | -1.36 |
| 4 | buy | `IOVA` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/2/3 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟢 | +0.69 | +0.69 | -0.42 | -3.19 |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ATAT` | extra | `hot_ab_peer` | — — — | 🟢 5/1/1 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🟡 co🟡 set🟢 flw🟢 | -0.73 | -0.41 | -0.41 | -2.57 |
| — | sell | `BBD` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/2/1 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +0.00 | -5.71 | -5.71 | -10.71 |
| — | sell | `KNTK` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/1/2 | standard | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -1.07 | +0.22 | +0.22 | -1.12 |
| — | sell | `RIG` | extra | `hot_ab_peer` | — — — | 🟢 4/1/2 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟢 | +1.16 | -3.48 | -3.48 | -6.56 |
| — | sell | `VRSN` | extra | `hot_ab_peer` | 🔵 — — | 🔴 2/2/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🔴 chd🔴 co🟡 set🟢 flw🟢 | +1.85 | +4.33 | +4.33 | +5.38 |

Seats 1d n=4 · p_win=75.0% · p_loss=25.0% · avg_win=+2.99 · avg_loss=-0.94 · mean=+2.01 · clip30=+2.01 · payoff=3.19.

### 2026-12-02 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d +0.00 · 2d +0.08 · 3d +1.43 · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d +0.00 · universe med +0.00.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `CHRD` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/1 | blocked | join🟢 sect⬛ gen⬛ news🟢 dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | -1.28 | -2.21 | — |
| 2 | buy | `DEC` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/3 | blocked | join🔴 sect⬛ gen⬛ news🟢 dig🔴 jdg⬛ AB🔴 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | -2.72 | -2.41 | — |
| 3 | buy | `FANG` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/2/2 | blocked | join🟡 sect⬛ gen⬛ news🟢 dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | -3.34 | -2.88 | — |
| 4 | buy | `WD` | extra | `blue_white` | 🔵 🚨 ⚪ | 🔴 2/2/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | +0.00 | +0.75 | +2.62 | — |
| 5 | buy | `LFST` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/1/1 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +6.99 | +12.03 | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `CORT` | extra | `blue_white` | 🔵 — ⚪ | 🟢 3/2/2 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟢 | +5.54 | +5.54 | +6.98 | +2.70 |
| — | sell | `IOVA` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/2/3 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟢 | +0.69 | +0.69 | -0.42 | -3.19 |
| — | sell | `SM` | extra | `blue_white` | 🔵 — ⚪ | 🔴 3/1/4 | blocked | join🟢 sect⬛ gen⬛ news🟢 dig🔴 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | -0.94 | -0.94 | -5.49 | +2.55 |
| — | sell | `TRAX` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/2 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟢 | +2.74 | +2.74 | +0.99 | -1.36 |

Seats 1d n=5 · p_win=0.0% · p_loss=0.0% · avg_win=— · avg_loss=— · mean=+0.00 · clip30=+0.00.

### 2026-12-03 · `hot_ab_peer+blue_white` · n=7 (keep 5 / add 2 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue)

Overlay 1d +0.32 · 2d -0.01 · 3d +0.19 · 1w — · W/L 2/5 · stock-book BUY 1d +0.82 · mine-only 1d -1.73 · universe med +0.12.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `RKT` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/1/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -4.17 | -2.31 | -1.03 | — |
| 2 | buy | `ALEC` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +11.95 | +12.29 | +12.29 | — |
| 3 | buy | `VCYT` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.26 | -1.85 | -3.97 | — |
| 4 | buy | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.64 | -4.33 | -1.67 | — |
| 5 | buy | `CRL` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/3/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.77 | +0.26 | -5.12 | — |
| 6 | buy | `KNTK` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/2/0 | standard | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.82 | -1.34 | -1.80 | — |
| 7 | buy | `SEZL` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/1/1 | standard | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.98 | -2.76 | +2.65 | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `CHRD` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/2/1 | blocked | join🟢 sect⬛ gen⬛ news🟢 dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | -1.28 | -2.21 | — |
| — | sell | `DEC` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/3 | blocked | join🔴 sect⬛ gen⬛ news🟢 dig🔴 jdg⬛ AB🔴 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | -2.72 | -2.41 | — |
| — | sell | `FANG` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/2/2 | blocked | join🟡 sect⬛ gen⬛ news🟢 dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | -3.34 | -2.88 | — |
| — | sell | `LFST` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/1/1 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +0.00 | +6.99 | +12.03 | — |
| — | sell | `WD` | extra | `blue_white` | 🔵 🚨 ⚪ | 🔴 2/2/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | +0.00 | +0.75 | +2.62 | — |

Seats 1d n=7 · p_win=28.6% · p_loss=71.4% · avg_win=+6.46 · avg_loss=-2.13 · mean=+0.32 · clip30=+0.32 · payoff=3.03.

### 2026-12-04 · `hot_ab_peer+blue_white+ab_and_peer` · n=7 (keep 5 / add 2 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → scalp `hot+ab+peer` (70.6% hit, small n) → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d -0.53 · 2d +0.32 · 3d — · 1w — · W/L 2/5 · stock-book BUY 1d -1.30 · mine-only 1d +0.21 · universe med -0.58.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `VOR` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟡 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +5.54 | +5.22 | — | — |
| 2 | buy | `ALNY` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 3/2/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.15 | +0.33 | — | — |
| 3 | buy | `CORT` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.75 | -4.01 | — | — |
| 4 | buy | `DMRA` | book | `blue_white` | 🔵 — ⚪ | 🟢 3/1/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -5.82 | -3.32 | — | — |
| 5 | buy | `ACRS` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/1/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -5.30 | +1.93 | — | — |
| 6 | buy | `WMB` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/0 | standard | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.99 | -1.68 | — | — |
| 7 | buy | `KR` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/1 | standard | join🟢 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟡 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.75 | +3.78 | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ALEC` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +11.95 | +12.29 | +12.29 | — |
| — | sell | `CDNA` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.64 | -4.33 | -1.67 | — |
| — | sell | `CRL` | book | `blue_white` | 🔵 — ⚪ | 🟡 3/3/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.77 | +0.26 | -5.12 | — |
| — | sell | `KNTK` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/2/0 | standard | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -2.82 | -1.34 | -1.80 | — |
| — | sell | `RKT` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 6/1/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -4.17 | -2.31 | -1.03 | — |
| — | sell | `SEZL` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 5/1/1 | standard | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +0.98 | -2.76 | +2.65 | — |
| — | sell | `VCYT` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.26 | -1.85 | -3.97 | — |

Seats 1d n=7 · p_win=28.6% · p_loss=71.4% · avg_win=+4.65 · avg_loss=-2.60 · mean=-0.53 · clip30=-0.53 · payoff=1.79.

### 2026-12-07 · `blue_white+ab_and_peer+hot_ab_peer` · n=7 (keep 5 / add 2 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean) → scalp `hot+ab+peer` (70.6% hit, small n)

Overlay 1d -0.52 · 2d — · 3d — · 1w — · W/L 4/3 · stock-book BUY 1d -1.64 · mine-only 1d -1.18 · universe med -1.46.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `TMO` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.58 | — | — | — |
| 2 | buy | `AGEN` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/1/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -6.19 | — | — | — |
| 3 | buy | `PTGX` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.83 | — | — | — |
| 4 | buy | `PRAX` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.66 | — | — | — |
| 5 | buy | `ICLR` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.39 | — | — | — |
| 6 | buy | `HLF` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/0 | standard | join🟡 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.29 | — | — | — |
| 7 | buy | `YPF` | extra | `hot_ab_peer` | 🔵 🚨 ⚪ | 🟢 5/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +2.26 | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ACRS` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 4/1/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -5.30 | +1.93 | — | — |
| — | sell | `ALNY` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 3/2/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.15 | +0.33 | — | — |
| — | sell | `CORT` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.75 | -4.01 | — | — |
| — | sell | `DMRA` | book | `blue_white` | 🔵 — ⚪ | 🟢 3/1/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -5.82 | -3.32 | — | — |
| — | sell | `KR` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/1 | standard | join🟢 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟡 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +3.75 | +3.78 | — | — |
| — | sell | `VOR` | book | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟡 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +5.54 | +5.22 | — | — |
| — | sell | `WMB` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/0 | standard | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | -0.99 | -1.68 | — | — |

Seats 1d n=7 · p_win=57.1% · p_loss=42.9% · avg_win=+1.45 · avg_loss=-3.14 · mean=-0.52 · clip30=-0.52 · payoff=0.46.

### 2026-12-08 · `blue_white+ab_and_peer` · n=8 (keep 6 / add 2 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue) → scalp `ab AND peer` (high hit, modest mean)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `ACRS` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/1/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |
| 2 | buy | `PLX` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |
| 3 | buy | `REGN` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |
| 4 | buy | `VCYT` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/1/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |
| 5 | buy | `CDNA` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |
| 6 | buy | `ADPT` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/1/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |
| 7 | buy | `NWL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/3/0 | standard | join🟡 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | — | — | — | — |
| 8 | buy | `BRBR` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/0 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `AGEN` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/1/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -6.19 | — | — | — |
| — | sell | `HLF` | extra | `hot_ab_peer` | 🔵 — ⚪ | 🟢 4/3/0 | standard | join🟡 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | +2.29 | — | — | — |
| — | sell | `ICLR` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -2.39 | — | — | — |
| — | sell | `PRAX` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.66 | — | — | — |
| — | sell | `PTGX` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | -0.83 | — | — | — |
| — | sell | `TMO` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | +0.58 | — | — | — |
| — | sell | `YPF` | extra | `hot_ab_peer` | 🔵 🚨 ⚪ | 🟢 5/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟢 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | +2.26 | — | — | — |

1d not settled — names only.

### 2026-12-09 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `DEC` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | blocked | join🟢 sect⬛ gen⬛ news🟢 dig⬛ jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| 2 | buy | `KOS` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | blocked | join🟢 sect⬛ gen⬛ news🟢 dig⬛ jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| 3 | buy | `ABUS` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/2/3 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| 4 | buy | `INSW` | extra | `blue_white` | 🔵 — ⚪ | 🟢 3/1/2 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| 5 | buy | `IRON` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/2/3 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ACRS` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/1/2 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |
| — | sell | `ADPT` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/1/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |
| — | sell | `BRBR` | extra | `blue_white` | 🔵 — ⚪ | 🟢 4/3/0 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| — | sell | `CDNA` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/2/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |
| — | sell | `NWL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/3/0 | standard | join🟡 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🟢 flw🟢 | — | — | — | — |
| — | sell | `PLX` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/2/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |
| — | sell | `REGN` | book | `blue_white` | 🔵 — ⚪ | 🟢 4/3/0 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🟡 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |
| — | sell | `VCYT` | book | `ab_and_peer` | 🔵 — ⚪ | 🟢 5/1/1 | group leader | join🟢 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟢 flw🟢 | — | — | — | — |

1d not settled — names only.

### 2026-12-10 · `blue+alarm_rebound` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue` → rebound `alarm AND NOT white`

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `PL` | extra | `blue` | 🔵 — — | 🔴 0/1/7 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg🔴 AB🔴 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟡 set🟡 flw🟢 | — | — | — | — |
| 2 | buy | `RH` | extra | `blue` | 🔵 — — | 🔴 2/2/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟡 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| 3 | buy | `SUNB` | extra | `blue` | 🔵 — — | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg🔴 AB🟢 peer⬛ heat🔴 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟡 set🟡 flw🟢 | — | — | — | — |
| 4 | buy | `GIII` | extra | `alarm_rebound` | — 🚨 — | 🔴 2/1/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 5 | buy | `WOOF` | extra | `alarm_rebound` | — 🚨 — | 🟢 4/1/2 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABUS` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/2/3 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟡 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `DEC` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | blocked | join🟢 sect⬛ gen⬛ news🟢 dig⬛ jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| — | sell | `INSW` | extra | `blue_white` | 🔵 — ⚪ | 🟢 3/1/2 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🟢 | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| — | sell | `IRON` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/2/3 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `KOS` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | blocked | join🟢 sect⬛ gen⬛ news🟢 dig⬛ jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ🔴 | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |

1d not settled — names only.

### 2026-12-11 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `PTCT` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟡 | — | — | — | — |
| 2 | buy | `GBCI` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/3/1 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 3 | buy | `COLB` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 4 | buy | `CALM` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/2/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| 5 | buy | `FMS` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/1/2 | blocked | join🔴 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `GIII` | extra | `alarm_rebound` | — 🚨 — | 🔴 2/1/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `PL` | extra | `blue` | 🔵 — — | 🔴 0/1/7 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg🔴 AB🔴 peer🔴 heat🔴 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟡 set🟡 flw🟢 | — | — | — | — |
| — | sell | `RH` | extra | `blue` | 🔵 — — | 🔴 2/2/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟡 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| — | sell | `SUNB` | extra | `blue` | 🔵 — — | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg🔴 AB🟢 peer⬛ heat🔴 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟡 set🟡 flw🟢 | — | — | — | — |
| — | sell | `WOOF` | extra | `alarm_rebound` | — 🚨 — | 🟢 4/1/2 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |

1d not settled — names only.

### 2026-12-15 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `OBX` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/1 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| 2 | buy | `PACB` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| 3 | buy | `HNST` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 4 | buy | `BFLY` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| 5 | buy | `IMNM` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `CALM` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/2/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| — | sell | `COLB` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `FMS` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/1/2 | blocked | join🔴 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| — | sell | `GBCI` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/3/1 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🟡 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `PTCT` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟡 | — | — | — | — |

1d not settled — names only.

### 2026-12-16 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `VVVV` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| 2 | buy | `DNTH` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| 3 | buy | `IDYA` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟡 | — | — | — | — |
| 4 | buy | `DOLE` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| 5 | buy | `TAP` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `BFLY` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `HNST` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `IMNM` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `OBX` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/1 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `PACB` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |

1d not settled — names only.

### 2026-12-17 · `blue` · n=2 (keep 0 / add 2 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → baseline `blue`

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `KMX` | extra | `blue` | 🔵 — — | 🟡 1/3/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟡 peer🟡 heat🔴 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟡 set🟡 flw🟡 | — | — | — | — |
| 2 | buy | `ACN` | extra | `blue` | 🔵 — — | 🔴 2/1/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟡 set🟡 flw🟡 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `DNTH` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `DOLE` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| — | sell | `IDYA` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟡 | — | — | — | — |
| — | sell | `TAP` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| — | sell | `VVVV` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |

1d not settled — names only.

### 2026-12-18 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `TXCP` | extra | `blue_white` | 🔵 — ⚪ | 🟢 3/1/2 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 2 | buy | `FMS` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/1/2 | blocked | join🔴 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| 3 | buy | `OCUL` | extra | `blue_white` | 🔵 — ⚪ | 🔴 1/2/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟢 | — | — | — | — |
| 4 | buy | `WAL` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 5 | buy | `FNB` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/1/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ACN` | extra | `blue` | 🔵 — — | 🔴 2/1/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🟢 heat🔴 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `KMX` | extra | `blue` | 🔵 — — | 🟡 1/3/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟡 peer🟡 heat🔴 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🔴 chd🔴 co🟡 set🟡 flw🟡 | — | — | — | — |

1d not settled — names only.

### 2026-12-21 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `HE` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/2/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| 2 | buy | `VSTM` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟢 | — | — | — | — |
| 3 | buy | `IRTC` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟡 | — | — | — | — |
| 4 | buy | `TNDM` | extra | `blue_white` | 🔵 — ⚪ | 🔴 1/2/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| 5 | buy | `DEC` | extra | `blue_white` | 🔵 — ⚪ | 🔴 1/1/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `FMS` | extra | `blue_white` | 🔵 — ⚪ | 🟢 5/1/2 | blocked | join🔴 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB🟢 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| — | sell | `FNB` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/1/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `OCUL` | extra | `blue_white` | 🔵 — ⚪ | 🔴 1/2/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟢 | — | — | — | — |
| — | sell | `TXCP` | extra | `blue_white` | 🔵 — ⚪ | 🟢 3/1/2 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer⬛ heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `WAL` | extra | `blue_white` | 🔵 — ⚪ | 🟡 3/1/3 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |

1d not settled — names only.

### 2026-12-22 · `empty` · n=0 (keep 0 / add 0 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → no mined long stack printed

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

_empty overlay_

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `DEC` | extra | `blue_white` | 🔵 — ⚪ | 🔴 1/1/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| — | sell | `HE` | extra | `blue_white` | 🔵 — ⚪ | 🔴 2/2/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB🟢 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| — | sell | `IRTC` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/3/2 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🟢 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟡 | — | — | — | — |
| — | sell | `TNDM` | extra | `blue_white` | 🔵 — ⚪ | 🔴 1/2/4 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `VSTM` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/3 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB🔴 peer🔴 heat🟢 vol🔴 cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟢 | — | — | — | — |

1d not settled — names only.

### 2026-12-23 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `TXCP` | extra | `blue_white` | 🔵 — ⚪ | 🟢 2/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 2 | buy | `FMS` | extra | `blue_white` | 🔵 — ⚪ | 🟢 3/1/1 | blocked | join🔴 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| 3 | buy | `OCUL` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/2/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟢 | — | — | — | — |
| 4 | buy | `WAL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 2/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 5 | buy | `FNB` | extra | `blue_white` | 🔵 — ⚪ | 🟢 2/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |

1d not settled — names only.

### 2026-12-24 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `HE` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/2/1 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| 2 | buy | `VSTM` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/0 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟢 | — | — | — | — |
| 3 | buy | `IRTC` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/0 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟡 | — | — | — | — |
| 4 | buy | `TNDM` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/2/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| 5 | buy | `DEC` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `FMS` | extra | `blue_white` | 🔵 — ⚪ | 🟢 3/1/1 | blocked | join🔴 sect⬛ gen⬛ news🟢 dig🟢 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🔴 flw🟡 | — | — | — | — |
| — | sell | `FNB` | extra | `blue_white` | 🔵 — ⚪ | 🟢 2/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `OCUL` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/2/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟢 | — | — | — | — |
| — | sell | `TXCP` | extra | `blue_white` | 🔵 — ⚪ | 🟢 2/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `WAL` | extra | `blue_white` | 🔵 — ⚪ | 🟢 2/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟢 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |

1d not settled — names only.

### 2026-12-25 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `MEOH` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 2 | buy | `SCZM` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 3 | buy | `HTO` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 4 | buy | `CGAU` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 5 | buy | `FLOC` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `DEC` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| — | sell | `HE` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/2/1 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🔴 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| — | sell | `IRTC` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/0 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟡 | — | — | — | — |
| — | sell | `TNDM` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/2/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `VSTM` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/3/0 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟢 | — | — | — | — |

1d not settled — names only.

### 2026-12-28 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `PODD` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| 2 | buy | `ABUS` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| 3 | buy | `ADMA` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| 4 | buy | `CDNA` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| 5 | buy | `CELH` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `CGAU` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `FLOC` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `HTO` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `MEOH` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `SCZM` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |

1d not settled — names only.

### 2026-12-29 · `empty` · n=0 (keep 0 / add 0 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → no mined long stack printed

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

_empty overlay_

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `ABUS` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `ADMA` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `CDNA` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `CELH` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `PODD` | extra | `blue_white` | 🔵 — ⚪ | 🟡 2/2/0 | blocked | join🟢 sect⬛ gen⬛ news⬛ dig🟡 jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🟡 flw🟡 | — | — | — | — |

1d not settled — names only.

### 2026-12-30 · `empty` · n=0 (keep 0 / add 0 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → no mined long stack printed

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

_empty overlay_

1d not settled — names only.

### 2026-12-31 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `TXCP` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 2 | buy | `OCUL` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟢 | — | — | — | — |
| 3 | buy | `WAL` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 4 | buy | `FNB` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 5 | buy | `OPFI` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/2/0 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |

1d not settled — names only.

### 2027-01-01 · `blue_white` · n=5 (keep 0 / add 5 / drop 0)

Market: yellow · tone `neutral`

1d BUY walk × mined stacks: keep / drop fade / swap stack-less / add gated extras → swing `blue+white` (white only with blue)

Overlay 1d — · 2d — · 3d — · 1w — · W/L 0/0 · stock-book BUY 1d — · mine-only 1d — · universe med —.

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| 1 | buy | `MEOH` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 2 | buy | `SCZM` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 3 | buy | `HTO` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 4 | buy | `CGAU` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| 5 | buy | `FLOC` | extra | `blue_white` | 🔵 — ⚪ | ⬜ | blocked | join⬛ sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat⬛ vol⬛ cat⬛ buy⬛ yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |

Sold overnight:

| # | action | Ticker | src | stack | Marks | Cond | Hall-pass | cameras | coaches | 1d | 2d | 3d | 1w |
|---:|---|---|---|---|---|---|---|---|---|---:|---:|---:|---:|
| — | sell | `FNB` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `OCUL` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟢 co🟡 set🔴 flw🟢 | — | — | — | — |
| — | sell | `OPFI` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/2/0 | blocked | join🟡 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟢 | — | — | — | — |
| — | sell | `TXCP` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |
| — | sell | `WAL` | extra | `blue_white` | 🔵 — ⚪ | 🟡 1/1/1 | blocked | join🔴 sect⬛ gen⬛ news⬛ dig⬛ jdg⬛ AB⬛ peer⬛ heat🟢 vol⬛ cat⬛ buy🟡 yΔ⬛ | mkt🟡 par🟡 chd🟡 co🟡 set🟡 flw🟡 | — | — | — | — |

1d not settled — names only.

## Notes

1. The point is the combination: book quality gates + mined stacks + as-of cameras. Mine-only lost to stock-book BUY on the priced window. Overlay should track the book and beat it when a stack adds or a fade drops.
2. `blue` board mean +4.46 is squeeze-contaminated. Book lines clip ±30.
3. HARD_RED / thin BUY mornings stay thin. We do not backfill 25 lottery names.
4. A cameras (`ab` / `peer`) only print from **2026-08-20**. Before that, extras cannot fire `hot+ab+peer` / `ab+peer`.
5. 1d after 8/20 comes from the next Finviz tape we already parse every morning. Same close-to-close idea as the panel; not a parquet rebuild.

