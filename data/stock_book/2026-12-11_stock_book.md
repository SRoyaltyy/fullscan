# Stock book — 2026-12-11

_Generated 2026-12-11T09:15:58.284404-05:00_

This file is the **human read** of one run. CSV/JSON next to it are the machine files.

## How today's action is built

**BUY is the green pile when it is thick enough** (every horizon, including 1d). A name is all-green when join / general / AB / peer are each ≥ +0.05, sector and news are yellow or missing (not red), and Finviz relvol is not in (0, 0.7) when printed. 1d still requires lattice `bull_eligible` so a hard-red market can empty the sleeve. SELL is core weights on the non-green remainder. The lattice is the thin-pile fallback and still writes the watch list:

1. **Market gate** — raw general factor scoreboard + risk state sets exposure. An extreme confirmed red day closes ordinary longs.
2. **Parent / child route** — sector tape/essay and independent industry/theme absolute + relative strength decide where.
3. **Company route** — News Judge adjudicates; actions, Finviz digest and dossiers form one deduplicated direct-event decision.
4. **Setup / flow gate** — intrinsic AB + join structure, peer RS, price/gap and time-aware relative volume decide whether now.
5. **Rank inside the lane** — standard, group-leader or catalyst. mid_opp cannot grant permission.

The existing red/yellow/green source graph remains visible. Its digest, judge and catalyst cells are now populated before selection. 🔵 / 🚨 / ⚪, Cond, region and featured fades remain gates. A second six-domain row prevents duplicate headlines from voting three times. Longer horizons use the same pile; they do not wait on a separate 1d lattice experiment.

## Today's regime

- Weather risk: **unknown**
- General predict (same-day): +0.00  (MISSING → 0)
- Stand-down: **no** — 0 names qualified through standard,group_leader,catalyst
- Sector predicts this date: 0/11 (missing → sector layer is 0; Finviz week tape still sits in join)
- News tickers in play: 107
- AB coverage: 0 names · peer RS: 0
- Universe after liquidity: 2154
- BUY window: $80M ADV, opportunity $400M–$20B, max 4/sector, 3/industry, 4 large/mega
- News names after digest+judge: 75

## All-green BUY / SELL

- Mode: **weighted_fallback** · SELL **core_weights**
- Pile: **0** liquid all-green names (need ≥ 8) of 2154
- Core fired: join=yes, AB=NO, peer=NO
- pile 0 < 8 — AB, peer did not fire (family all ~0). Fallback weighted walk; SELL stays on core

## Decision lattice — gate → route → rank

The weighted score is now a tie-breaker inside an eligible lane. It cannot average away a market, group, company, or setup veto.

### MARKET: 🟡 YELLOW

- YELLOW: general flat score=+0.00; good=+0.0 vs bad=+0.0; risk=unknown; red pillars=0
- Allowed long lanes: **standard, group_leader, catalyst** · max slots 8 · size ×0.60

Decision domains: **MKT · parent · child · company · setup · flow**. Measured parent/child tape is kept separate from the LLM essay; direct company events must be price-confirmed on a hard-red day.

### Bull decisions (eligible or closest blocked cases)

| # | Ticker | Domains | Lane | Company / group | Decision |
|---:|--------|---------|------|-----------------|----------|
| 1 | **AURA** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 2 | **RKT** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Mortgage Finance +0.7% d1 / +4.2% 1w / +6.7% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 3 | **PRAX** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 4 | **OPK** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Diagnostics & Research +1.1% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 5 | **MYGN** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Diagnostics & Research +1.1% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 6 | **VIR** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 7 | **MRVI** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 8 | **ZYME** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 9 | **MRNA** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 10 | **CLYM** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 11 | **ZLAB** | 🟡🟡🟢🟡🟡🟢 | blocked | digest is non-directional: Zai Lab says the FDA granted Breakthrough Therapy Designation to zocilurtatug pelitecan for extrapulmonary neuroendocrine carcinomas progressing on or after platinum-based chemotherapy; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 12 | **NAUT** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 13 | **ANVS** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 14 | **RZLT** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |
| 15 | **SANA** | 🟡🟡🟢🟡🟡🟢 | blocked | no direct company event; Biotechnology +0.8% d1 / +1.6% 1w / +3.4% vs parent | BLOCK BUY — setup YELLOW / market=YELLOW; parent=YELLOW; child=GREEN/rel=GREEN; company=YELLOW(0.00); setup=YELLOW; flow=GREEN |

### Bear decisions

| # | Ticker | Domains | Industry | Decision |
|---:|--------|---------|----------|----------|
| 1 | **ENPH** | 🟡🔴🔴🟡🔴🟢 | Solar | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.6% |
| 2 | **DKNG** | 🟡🔴🔴🟡🔴🟡 | Gambling | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -7.5% |
| 3 | **ARRY** | 🟡🔴🔴🟡🔴🟡 | Solar | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.6% |
| 4 | **SECZ** | 🟡🔴🔴🟡🔴🟢 | Software - Application | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4% |
| 5 | **BTDR** | 🟡🔴🔴🟡🔴🟢 | Software - Application | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4% |
| 6 | **FLUT** | 🟡🔴🔴🟡🔴🟡 | Gambling | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -7.5% |
| 7 | **GTM** | 🟡🔴🔴🟡🔴🟡 | Software - Application | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4% |
| 8 | **ADEA** | 🟡🔴🔴🟡🔴🟡 | Software - Application | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4% |
| 9 | **PEGA** | 🟡🔴🔴🟡🔴🟡 | Software - Application | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4% |
| 10 | **HUCK** | 🟡🔴🔴🟡🔴🟢 | Software - Application | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4% |
| 11 | **CSIQ** | 🟡🔴🔴🟡🔴🟢 | Solar | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.6% |
| 12 | **AIOT** | 🟡🔴🔴🟡🔴🟡 | Software - Application | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4% |
| 13 | **IE** | 🟡🔴🔴🟡🔴🟡 | Copper | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -6.6% |
| 14 | **GLOO** | 🟡🔴🔴🟡🔴🟡 | Software - Application | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4% |
| 15 | **WRD** | 🟡🔴🔴🟡🔴🟡 | Software - Application | SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4% |

## Finviz outperform board (industry + theme)

This is the live Finviz groups tape — child industry vs parent sector, plus theme joins. Sector LLM essays are a separate (and often disagreeing) layer.

- Heat into the ranker today: **finviz_tape** (37 captains, 15 industries → s_heat).
- Board file: `01_daily/map_heat/2026-12-11_map_heat.json` · generated 2026-12-11T04:50:52.129055-05:00

### Sector RS vs same-day LLM essay

| Sector | Finviz 1d | Finviz 1w | LLM 1d | Tape vs essay |
|--------|----------:|----------:|-------:|---------------|
| Basic Materials | -1.5% | -5.6% | — |  |
| Communication Services | -0.7% | -1.8% | — |  |
| Consumer Cyclical | -0.6% | -0.8% | — |  |
| Consumer Defensive | +0.7% | -0.7% | — |  |
| Energy | +0.3% | -5.5% | — |  |
| Financial | +0.2% | -2.5% | — |  |
| Healthcare | +0.8% | -1.8% | — |  |
| Industrials | -0.8% | -2.7% | — |  |
| Real Estate | +0.2% | -1.1% | — |  |
| Technology | -2.3% | -3.1% | — |  |
| Utilities | -0.1% | -0.8% | — |  |

### Industry heat (1w vs parent)

**HOT**

- **Mortgage Finance** (Financial) +0.7% 1d · +4.2% 1w · vs parent +6.7% · PFSI, WD
- **Metal Fabrication** (Industrials) +2.7% 1d · +3.8% 1w · vs parent +6.5% · CMC, GPGI
- **Apparel Retail** (Consumer Cyclical) +0.2% 1d · +3.7% 1w · vs parent +4.6% · TJX, ROST, VSXY, URBN
- **Furnishings, Fixtures & Appliances** (Consumer Cyclical) +0.7% 1d · +3.6% 1w · vs parent +4.5% · ALH, HNI
- **Real Estate - Development** (Real Estate) +1.8% 1d · +2.9% 1w · vs parent +4.1% · CCS
- **Home Improvement Retail** (Consumer Cyclical) -0.0% 1d · +2.2% 1w · vs parent +3.1% · HD, LOW
- **Residential Construction** (Consumer Cyclical) +0.7% 1d · +2.2% 1w · vs parent +3.0% · DHI, PHM, IBP, CVCO
- **Building Materials** (Basic Materials) +0.1% 1d · +1.9% 1w · vs parent +7.6% · CRH, MLM, USLM, KNF

**COLD**

- **Shell Companies** (Financial) -26.5% 1d · -26.4% 1w · vs parent -24.0% · —
- **Silver** (Basic Materials) -2.0% 1d · -13.9% 1w · vs parent -8.2% · —
- **Other Precious Metals & Mining** (Basic Materials) -2.4% 1d · -12.9% 1w · vs parent -7.3% · PPTA, MUX
- **Copper** (Basic Materials) -4.0% 1d · -12.2% 1w · vs parent -6.6% · FCX, IE
- **Healthcare Plans** (Healthcare) +0.5% 1d · -11.5% 1w · vs parent -9.7% · UNH, CVS, OSCR, PGNY
- **Gold** (Basic Materials) -1.6% 1d · -9.6% 1w · vs parent -4.0% · NEM, SSRM, NG
- **Oil & Gas Refining & Marketing** (Energy) -0.3% 1d · -9.2% 1w · vs parent -3.7% · MPC, PSX, PBF, DK
- **Solar** (Technology) -1.2% 1d · -8.7% 1w · vs parent -5.6% · FSLR, RUN, SHLS

### Overrides (child 1w residual ≥ 3pp)

| Action | Industry | 1w | Parent 1w | Gap | Captains |
|--------|----------|---:|----------:|----:|----------|
| SPLIT | Shell Companies | -26.4% | -2.5% | -24.0% | — |
| SPLIT | Healthcare Plans | -11.5% | -1.8% | -9.7% | UNH, CVS, OSCR, PGNY |
| SPLIT | Silver | -13.9% | -5.6% | -8.2% | — |
| SPLIT | Gambling | -8.3% | -0.8% | -7.5% | SGHC, RSI |
| SPLIT | Other Precious Metals & Mining | -12.9% | -5.6% | -7.3% | PPTA, MUX |
| OVERRIDE | Mortgage Finance | +4.2% | -2.5% | +6.7% | PFSI, WD |
| SPLIT | Copper | -12.2% | -5.6% | -6.6% | FCX, IE |
| OVERRIDE | Metal Fabrication | +3.8% | -2.7% | +6.5% | CMC, GPGI |
| SPLIT | Solar | -8.7% | -3.1% | -5.6% | FSLR, RUN, SHLS |
| SPLIT | Software - Application | -8.4% | -3.1% | -5.4% | CRM, UBER, FROG, TTAN |
| SPLIT | Health Information Services | -6.8% | -1.8% | -5.0% | VEEV, BTSG, HNGE |
| SPLIT | Advertising Agencies | -6.4% | -1.8% | -4.6% | APP, OMC, LFTO, MGNI |
| OVERRIDE | Apparel Retail | +3.7% | -0.8% | +4.6% | TJX, ROST, VSXY, URBN |
| OVERRIDE | Furnishings, Fixtures & Appliances | +3.6% | -0.8% | +4.5% | ALH, HNI |
| SPLIT | Utilities - Independent Power Producers | -4.8% | -0.8% | -4.1% | CEG, VST, HNRG |

### Theme join (sub-sector vs GICS parent)

- **Energy Traditional** — Oil / Majors: -4.6% 1w vs parent -5.5% → AGREE; Oil E&P: -5.6% 1w vs parent -5.5% → AGREE; Oil Services: -5.2% 1w vs parent -5.5% → AGREE; Nuclear: -5.5% 1w vs parent -5.5% → AGREE
- **Commodities Energy** — Uranium: -6.3% 1w vs parent -5.5% → AGREE; Oil (commodity): -5.7% 1w vs parent -5.5% → AGREE
- **Energy Renewable** — Solar: -8.7% 1w vs parent -3.1% → AGREE; Renewable utilities: -4.7% 1w vs parent -3.1% → AGREE
- **Commodities Metals** — Gold: -9.6% 1w vs parent -5.6% → AGREE; Silver: -13.9% 1w vs parent -5.6% → AGREE; Copper: -12.2% 1w vs parent -5.6% → AGREE; Other precious: -12.9% 1w vs parent -5.6% → AGREE
- **Semiconductors** — Semis: -3.8% 1w vs parent -3.1% → AGREE; Semi equipment: -3.3% 1w vs parent -3.1% → AGREE
- **Artificial Intelligence** — AI compute / semis: -3.8% 1w vs parent -3.1% → AGREE; Software infra: -1.6% 1w vs parent -3.1% → AGREE
- **Defense & Aerospace** — Aero / defense: -4.3% 1w vs parent -2.7% → AGREE

### Theme ETF tape (biggest |1w| moves)

| Theme | 1d | 1w | Leaders |
|-------|---:|---:|---------|
| Cannabis Based Businesses | +0.0% | -11.2% | MSOS, MJ, CNBS |
| Materials | +0.0% | -7.1% | GDX, XLB, GDXJ |
| Space Exploration & Technology | +0.0% | -6.6% | NASA, ARKX, UFO |
| Energy | +0.0% | -5.9% | XLE, AMLP, VDE |
| Fintech | +0.0% | -5.9% | ARKF, BLOK, BITQ |
| Battery and Energy Storage | +0.0% | -5.6% | LIT, BATT, IBAT |
| Natural Resources | +0.0% | -5.4% | GUNR, GNR, PHO |
| Financials | +0.0% | -4.7% | XLF, VFH, KBWB |
| Future Mobility Production & Tech | +0.0% | -4.1% | DRIV, ROKT, IDRV |
| Agri-business | +0.0% | -4.0% | MOO, VEGI, KROP |
| Technology | +0.0% | -3.8% | VGT, XLK, SMH |
| Industrials | +0.0% | -3.8% | XLI, ITA, VIS |

## Inputs this run — every resource

If a row says **missing**, that layer scored 0 today. If it says **found**, it moved the rank.

| Resource | This run | Where it lands in the score |
|----------|----------|-----------------------------|
| Finviz Elite export | **missing / not in ranker** | liquidity + labels + AB proxy + digest |
| Labels / membership | **found** | join + mid_opp + earnings/range |
| Weather (tape + FRED/DXY/VIX) | **found** | join × weather |
| Channel 1 raw | **found** | via weather |
| Join ranked universe | **found** | s_join |
| News parse + actions | **found** | s_news |
| News judge | **found** | s_news ticker tilts |
| Finviz daily digest | **found** | s_news company headlines |
| General predict | **missing / not in ranker** | s_general × beta |
| Sector LLM essays | **missing / not in ranker** | s_sector (0 if essays missing) |
| AB checklist + P01–P04 | **missing / not in ranker** | s_ab |
| Peer RS | **missing / not in ranker** | s_peer |
| Ticker checklist (rebound) | **found** | rebound_floor (dated file, else latest — can be stale) |
| Event scanner | **found** | sector tilt + weather |
| Finviz map heat (industry RS / themes) | **found** | industry residual + theme tape → s_heat when research is gone |
| Map heat captain research | **missing / not in ranker** | Grok captain essays (strict morning_refresh; else Finviz tape) |
| Catalyst overlays | **missing / not in ranker** | not in ranker — separate chart workflow |
| Insider / politician flow | **missing / not in ranker** | no daily file in repo |
| Industry predict | **found** | not scored (ad-hoc only) |
| Learnings / mutable policy | **missing / not in ranker** | next predict prompt, not a ticker score |

### Sector LLM bias (1d) — 0 / empty means that essay was not run today

| Sector | bias |
|--------|------|
| — | none today |

### How much each predictor is trusted (graded hit rate)

| Topic | hit rate | n | weight |
|-------|----------|---|--------|
| general | 55% | 64 | ×0.85 |
| sector:Basic Materials | 41% | 34 | ×0.50 |
| sector:Communication Services | 21% | 33 | ×0.50 |
| sector:Consumer Cyclical | 44% | 34 | ×0.50 |
| sector:Consumer Defensive | 52% | 31 | ×0.85 |
| sector:Energy | 53% | 32 | ×0.85 |
| sector:Financial | 48% | 31 | ×0.85 |
| sector:Healthcare | 46% | 28 | ×0.85 |
| sector:Industrials | 36% | 31 | ×0.50 |
| sector:Real Estate | 52% | 31 | ×0.85 |
| sector:Technology | 36% | 31 | ×0.50 |
| sector:Utilities | 40% | 30 | ×0.50 |

## Horizon weights — book_policy.json v20 · renormalized (absent: sector, general, ab, peer)

| Horizon | join | sector | general | news | AB | peer | + opportunity |
|---------|------|--------|---------|------|----|------|----------------|
| 1d | 0.32 | 0.00 | 0.00 | 0.68 | 0.00 | 0.00 | additive |
| 3d | 0.50 | 0.00 | 0.00 | 0.50 | 0.00 | 0.00 | additive |
| 1w | 0.64 | 0.00 | 0.00 | 0.36 | 0.00 | 0.00 | additive |
| 2w | 0.77 | 0.00 | 0.00 | 0.23 | 0.00 | 0.00 | additive |
| 1m | 1.00 | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 | additive |

## 1d BUY — why these names

_no names passed the BUY mask_


## 1d AVOID — bottom of the same rank

- **ENPH** (mid, Technology, $2.8B) score -0.617. SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.6%
- **DKNG** (large, Consumer Cyclical, $15.7B) score -0.234. SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -7.5%
- **ARRY** (small, Technology, $660M) score -0.615. SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.6%
- **SECZ** (small, Technology, $984M) score -0.366. SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4%
- **BTDR** (small, Technology, $870M) score -0.134. SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4%
- **FLUT** (large, Consumer Cyclical, $12.2B) score -0.231. SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -7.5%
- **GTM** (small, Technology, $938M) score -0.133. SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4%
- **ADEA** (small, Technology, $1.7B) score -0.122. SELL/AVOID — market=YELLOW; red domains=parent,child,setup; child lags parent -5.4%

## 3d BUY (compact — same names, different weights)

_no names passed the BUY mask_


## 1w BUY (compact — same names, different weights)

_no names passed the BUY mask_


## 2w BUY (compact — same names, different weights)

_no names passed the BUY mask_


## 1m BUY — why these names

_no names passed the BUY mask_


## 1m AVOID — bottom of the same rank

- **TSLA** (mega, Consumer Cyclical, $1428.4B) score -1.067. join=-0.97; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red; v2 domain region red
- **NTSK** (large, Technology, $14.4B) score -1.040. join=-0.87; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red; v2 domain region red
- **INTC** (mega, Technology, $303.1B) score -1.034. join=-0.97; news=-0.31; ev=finviz_digest; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; direct catalyst lacks price confirmation; legacy region red
- **JAN** (large, Real Estate, $11.9B) score -1.031. join=-0.86; cond=neutral; lane=blocked; blocked=setup YELLOW
- **ANT** (mega, Technology, $1558.1B) score -1.018. join=-0.78; news=-0.34; ev=fed_rate_path,weak_labor_print; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red
- **SWKS** (large, Technology, $18.4B) score -1.010. join=-0.96; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red; v2 domain region red
- **SNOW** (large, Technology, $101.6B) score -0.984. join=-0.92; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red
- **TSM** (mega, Technology, $1793.0B) score -0.970. join=-0.87; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red
- **TROW** (large, Financial, $21.9B) score -0.948. join=-0.98; cond=neutral; lane=blocked; blocked=setup YELLOW
- **MGA** (large, Consumer Cyclical, $15.8B) score -0.928. join=-0.96; cond=neutral; lane=blocked; blocked=parent sector RED; setup YELLOW; legacy region red
- **DELL** (mega, Technology, $217.3B) score -0.927. join=-0.79; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red
- **SPCX** (mega, Industrials, $1771.1B) score -0.921. join=-0.86; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red
- **UMC** (large, Technology, $33.7B) score -0.910. join=-0.98; mid_opp=+0.07; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red
- **NET** (large, Technology, $131.3B) score -0.904. join=-0.73; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red
- **DKNG** (large, Consumer Cyclical, $15.7B) score -0.898. join=-0.98; mid_opp=+0.11; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup RED; legacy region red; v2 domain region red
- **FLUT** (large, Consumer Cyclical, $12.2B) score -0.890. join=-0.98; mid_opp=+0.11; cond=bad; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup RED; direct catalyst lacks price confirmation; legacy Cond red; legacy region red; v2 domain region red
- **QCOM** (large, Technology, $169.0B) score -0.884. join=-0.95; mid_opp=+0.07; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red
- **W** (large, Consumer Cyclical, $13.5B) score -0.883. join=-0.91; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red; v2 domain region red
- **GME** (large, Consumer Cyclical, $12.9B) score -0.880. join=-0.83; cond=neutral; lane=blocked; blocked=parent sector RED; setup YELLOW; legacy region red
- **STT** (large, Financial, $43.7B) score -0.877. join=-0.91; cond=neutral; lane=blocked; blocked=setup YELLOW
- **LEN** (large, Consumer Cyclical, $18.5B) score -0.877. join=-0.99; mid_opp=+0.11; cond=neutral; lane=blocked; blocked=parent sector RED; setup RED
- **ASTS** (large, Technology, $10.7B) score -0.875. join=-0.99; mid_opp=+0.11; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup RED; legacy region red; v2 domain region red
- **ROK** (large, Industrials, $42.9B) score -0.871. join=-0.94; mid_opp=+0.07; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red; v2 domain region red
- **STRC** (large, Technology, $27.9B) score -0.868. join=-0.80; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red
- **DDOG** (large, Technology, $63.8B) score -0.862. join=-0.87; cond=neutral; lane=blocked; blocked=parent sector RED; child industry/theme RED; setup YELLOW; legacy region red

## Files for this run

- This rationale: `01_daily/2026-12-11_stock_book.md`
- Machine table: `data/stock_book/2026-12-11_stock_book.csv`
- Machine book: `data/stock_book/2026-12-11_stock_book.json`
- Join rank: `data/join/2026-12-11_ranked.csv`
- Weather: `01_daily/weather/2026-12-11_weather.md`
- AB enrich: `data/ab_checklist/2026-12-11_ab_checklist_enriched.md`
- Peer RS: `01_daily/2026-12-11_peer_rs.md`
- Finviz map heat: `01_daily/map_heat/2026-12-11_map_heat.md`
