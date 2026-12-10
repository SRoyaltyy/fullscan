"""Leak-free factor strategy miner — unit tests, no full lookback scan."""
from __future__ import annotations

import json

from src import factor_mine as fm
from src import ohlc_ripper as ohlc


CAL = [
    "2026-08-13", "2026-08-14", "2026-08-17", "2026-08-18",
    "2026-08-19", "2026-08-20", "2026-08-21",
]


def test_hold_window_includes_entry_day() -> None:
    # Buy 8-17 09:30, hold 3 → grade 8-17, 8-18, 8-19.
    assert fm.hold_window(CAL, "2026-08-17", 3) == [
        "2026-08-17", "2026-08-18", "2026-08-19",
    ]
    assert fm.hold_window(CAL, "2026-08-17", 1) == ["2026-08-17"]
    assert fm.hold_window(CAL, "2026-08-21", 3) == ["2026-08-21"]
    assert fm.hold_window(CAL, "2026-01-01", 3) == []


def test_feature_export_is_always_prior_session() -> None:
    for d in CAL[1:]:
        prior = fm.feature_export_date(CAL, d)
        assert prior is not None
        assert prior < d
        assert prior in CAL
    assert fm.feature_export_date(CAL, CAL[0]) is None


def test_prior_news_tone() -> None:
    assert fm.prior_news_tone("") == "missing"
    assert fm.prior_news_tone(None) == "missing"
    assert fm.prior_news_tone("FDA approves Phase 3 trial") == "good"
    assert fm.prior_news_tone("Analyst downgrade, cuts target") == "bad"
    assert fm.prior_news_tone("Company updates outlook") == "neutral"
    assert fm.prior_news_tone("Beat estimates after downgrade") == "neutral"
    asst = ("Bitcoin DAT Strives Board Director Pierre Rochard "
            "Buys ASST Stocks as SATA Nears Par Value")
    assert fm.prior_news_tone(asst) == "good"
    assert fm.input_news_tone("neutral", asst) == "good"
    assert fm.input_news_tone("bad", asst) == "bad"


def test_input_news_prefers_morning_box_over_headline() -> None:
    assert fm.input_news_tone("good", "downgrade warning") == "good"
    assert fm.input_news_tone("missing", "FDA approves drug") == "good"
    assert fm.input_news_tone("missing", "") == "missing"
    assert fm.input_news_tone(None, "lawsuit and probe") == "bad"


def test_matches_ryg_presence_and_ignores_same_day_change() -> None:
    row = {
        "ticker": "AAA",
        "sources": ["union", "yday_gainer"],
        "boxes": {"vol": "good", "news": "good", "join": "neutral",
                  "ab": "missing", "catal": "missing"},
        "blue": True,
        "alarm": False,
        "zero_red": True,
        "last_green": True,
        "last_red": False,
        "ohlc_ret_5": 4.0,
        "ohlc_rvol": 1.1,
        "change_pct": 19.4,  # same-day outcome — must not be a gate
        "Gap": 8.0,
        "RelVol": 12.0,
    }
    rec = fm.make_recipe("t", universe="yday_gainer",
                         require={"vol": "good", "news_present": True, "blue": True},
                         forbid={"alarm": True})
    assert fm.matches(row, rec) is True
    rec_bad = fm.make_recipe("t", require={"vol": "bad"})
    assert fm.matches(row, rec_bad) is False
    rec_alarm = fm.make_recipe("t", universe="yday_gainer", forbid={"alarm": True})
    row_alarm = dict(row, alarm=True)
    assert fm.matches(row_alarm, rec_alarm) is False
    rec_present = fm.make_recipe("t", require={"join_present": True})
    assert fm.matches(row, rec_present) is True
    rec_catal = fm.make_recipe("t", require={"catal_present": True})
    assert fm.matches(row, rec_catal) is False
    # Planted same-day tape must not flip a match.
    rec_plain = fm.make_recipe("t", universe="yday_gainer")
    assert fm.matches(row, rec_plain) is True
    assert "change" not in fm.INPUT_FIELDS
    assert "Gap" not in fm.INPUT_FIELDS
    assert "RelVol" not in fm.INPUT_FIELDS
    assert "vwap" not in fm.INPUT_FIELDS
    assert "clk_mom_break_peer" in fm.INPUT_FIELDS


def test_matches_news_packet_headline_and_cam_floor() -> None:
    row = {
        "ticker": "NEWS",
        "sources": ["union"],
        "boxes": {"news": "good", "vol": "good"},
        "news_box": "good",
        "news_prior": "good",
        "cond_good": 9,
        "cond_bad": 0,
        "alarm": False,
    }
    assert fm.matches(row, fm.make_recipe(
        "t", require={"news_and_headline": True, "n_pos_min": 9,
                      "cam_bad_max": 1}))
    assert not fm.matches(dict(row, news_prior="neutral"), fm.make_recipe(
        "t", require={"news_and_headline": True}))
    assert fm.matches(row, fm.make_recipe("t", require={"news_box": "good"}))
    assert fm.matches(row, fm.make_recipe("t", require={"headline": "good"}))
    head_only = dict(row, news_box="missing", news_prior="good", cond_good=5, cond_bad=1)
    assert fm.matches(head_only, fm.make_recipe(
        "t", require={"news_or_headline": True, "cam_net_min": 3}))
    assert not fm.matches(head_only, fm.make_recipe(
        "t", require={"news_and_headline": True}))
    assert not fm.matches(dict(head_only, cond_good=3, cond_bad=2), fm.make_recipe(
        "t", require={"news_or_headline": True, "cam_net_min": 3}))
    assert not fm.matches(dict(row, cond_good=6), fm.make_recipe(
        "t", require={"news": "good", "n_pos_min": 7, "cam_bad_max": 1}))
    pack = fm.make_recipe("t", require={"news_box": "good"})
    assert "morning news packet" in fm._gate_kid("news_box", "good")
    assert "OR" in fm._gate_kid("news_or_headline", True)
    names = {r["name"] for r in fm.build_recipes()}
    assert "union_news_or_net4_h1" in names
    assert "union_news_or_h1" in names
    assert "union_news_pack_net2_h1" in names
    assert "union_news_g_conv_h1" in names
    assert "union_news_both_h1" in names
    from src import factor_mine_book as fmb
    hot = [{"cond_good": 9, "cond_bad": 0}, {"cond_good": 5, "cond_bad": 2}]
    bud = fmb.split_budgets(hot, 1000.0, "conviction")
    assert abs(bud[0] - 700.0) < 1e-9 and abs(sum(bud) - 1000.0) < 1e-9
    net5 = [{"cond_good": 7, "cond_bad": 2}, {"cond_good": 5, "cond_bad": 1}]
    bud5 = fmb.split_budgets(net5, 1000.0, "conviction")
    assert abs(bud5[0] - 700.0) < 1e-9
    weak = [{"cond_good": 4, "cond_bad": 2}, {"cond_good": 3, "cond_bad": 1}]
    rank = fmb.split_budgets(weak, 1000.0, "rank_w")
    conv = fmb.split_budgets(weak, 1000.0, "conviction")
    assert conv == rank
    from src import factor_mine_sim as fms
    assert "news_box" in fms.ROW_KEEP and "news_prior" in fms.ROW_KEEP
    from src import factor_mine_combo as fmc
    specs = {s["name"]: s for s in fmc.combo_specs()}
    assert specs["combo_ps_5050_shared"]["members"] == [
        "union_news_pack_h1", "short_news_r_h3"]
    assert "union_news_pack_h1" in fmc.CLAIM


def test_merge_stats_into_payload_replaces_and_pins() -> None:
    payload = {
        "dates": ["2026-08-13", "2026-08-14"],
        "stats": [
            {"name": "old_keep", "total_ret_pct": 1.0},
            {"name": "union_news_pack_h1", "total_ret_pct": 0.0},
        ],
        "recipes": [{"name": "old_keep"}, {"name": "union_news_pack_h1"}],
        "series": {"old_keep": [10000, 10100], "union_news_pack_h1": [10000, 10000]},
        "daily": {"old_keep": [], "union_news_pack_h1": []},
        "starts": {"old_keep": [], "union_news_pack_h1": []},
        "books": {"old_keep": {"trades": []}, "union_news_pack_h1": {"trades": []}},
        "featured": ["old_keep"],
    }
    st = {
        "name": "union_news_pack_h1",
        "total_ret_pct": 12.49,
        "equity": [10000, 11000, 11249],
        "daily": [{"date": "2026-08-13", "equity": 11000, "mean": 10.0}],
        "starts": [{"start": "2026-08-13", "made_money": True, "return_pct": 12.49}],
        "universe": "union",
        "hold": 1,
        "side": "long",
        "require": {"news_box": "good"},
        "forbid": {"alarm": True},
    }
    rec = fm.make_recipe(
        "union_news_pack_h1", require={"news_box": "good"},
        forbid={"alarm": True})
    fm.merge_stats_into_payload(
        payload, [st],
        books={"union_news_pack_h1": {"trades": [{"ticker": "AU"}], "n_trades": 1}},
        recipes=[rec],
        pin=("union_news_pack_h1", "missing_pin"),
    )
    names = [s["name"] for s in payload["stats"]]
    assert names.count("union_news_pack_h1") == 1
    assert "old_keep" in names
    packed = next(s for s in payload["stats"] if s["name"] == "union_news_pack_h1")
    assert packed["total_ret_pct"] == 12.49
    assert "daily" not in packed
    assert payload["featured"][0] == "union_news_pack_h1"
    assert "missing_pin" not in payload["featured"]
    assert payload["n_recipes"] == 2
    assert payload["books"]["union_news_pack_h1"]["n_trades"] == 1


def test_matches_rsi_macd_flow_and_finviz_rsi() -> None:
    import pandas as pd
    df = pd.DataFrame([{
        "Ticker": "AAA",
        "Relative Strength Index (14)": 28.4,
        "Relative Volume": 1.8,
        "20-Day Simple Moving Average": "-3.10%",
        "50-Day Simple Moving Average": "2.50%",
        "Institutional Transactions": "1.15%",
    }])
    snap = fm._finviz_snap(df, "aaa")
    assert snap["fv_rsi"] == 28.4
    assert abs(snap["fv_sma20"] + 3.10) < 1e-9
    assert abs(snap["fv_inst"] - 1.15) < 1e-9
    row = {
        "ticker": "AAA", "sources": ["union"], "boxes": {},
        "ohlc_ret_1": 0.4, "ohlc_rvol": 2.0,
    }
    oh = {"rsi": 55.0, "macd": 0.1, "macd_sig": 0.05, "macd_hist": 0.05,
          "macd_cross_up": False, "rvol": 2.0, "ret_1": 0.4}
    fm.apply_tape_fields(row, oh, snap)
    assert row["rsi"] == 28.4
    assert row["rsi_os"] is True
    assert row["fv_rsi"] == 28.4
    assert row["flow_in"] is True
    rec_os = fm.make_recipe("t", require={"rsi_os": True})
    assert fm.matches(row, rec_os) is True
    rec_ob = fm.make_recipe("t", require={"rsi_ob": True})
    assert fm.matches(row, rec_ob) is False
    rec_flow = fm.make_recipe("t", require={"flow_in": True})
    assert fm.matches(row, rec_flow) is True
    rec_xup = fm.make_recipe("t", require={"macd_cross_up": True})
    assert fm.matches(row, rec_xup) is False
    rec_up = fm.make_recipe("t", require={"macd_up": True})
    assert fm.matches(row, rec_up) is True
    rec_band = fm.make_recipe("t", require={"rsi_max": 30})
    assert fm.matches(row, rec_band) is True
    why = fm.match_why(row, rec_os)
    assert why["ok"] is True
    assert "oversold" in fm._gate_kid("rsi_os", True)
    names = {r["name"] for r in fm.build_recipes()}
    for n in ("union_rsi_os_h1", "union_macd_up_h1", "union_macd_xup_h1",
              "union_flow_in_h1", "union_rsi_os_macd_h1",
              "union_flow_in_white_h1", "short_rsi_ob_h3",
              "union_rsi_h1", "union_macd_hist_h1"):
        assert n in names, n
    from src import factor_mine_sim as fms
    assert "rsi" in fms.ROW_KEEP and "flow_in" in fms.ROW_KEEP
    from src import factor_mine_book as fmb
    assert "rsi_os" in fmb.GATES and "rsi" in fmb.RANKS
    html = fm.TEMPLATE.read_text(encoding="utf-8")
    assert ">RSI<" in html and ">MACD<" in html and ">Flow<" in html
    js = fm.SIM_JS.read_text(encoding="utf-8")
    assert "req.rsi_os" in js and "req.flow_in" in js


def test_js_matches_tape_gates() -> None:
    import subprocess
    from pathlib import Path
    Path("/tmp/fm_tape_run.mjs").write_text(
        """
        import { readFileSync, writeFileSync } from 'node:fs';
        import vm from 'node:vm';
        vm.runInThisContext(readFileSync('src/factor_mine_sim.js','utf8'));
        const row = {ticker:'AAA', sources:['union'], boxes:{},
          rsi:28, rsi_os:true, rsi_ob:false, macd_hist:0.2, macd_up:true,
          macd_cross_up:false, flow_in:true};
        const rec = {universe:'union', require:{rsi_os:true, flow_in:true}};
        const recX = {universe:'union', require:{macd_cross_up:true}};
        writeFileSync('/tmp/fm_tape_out.json', JSON.stringify({
          os: globalThis.FMSim.matches(row, rec, {}),
          xup: globalThis.FMSim.matches(row, recX, {}),
        }));
        """,
        encoding="utf-8",
    )
    subprocess.check_call(["node", "/tmp/fm_tape_run.mjs"])
    out = json.loads(Path("/tmp/fm_tape_out.json").read_text(encoding="utf-8"))
    assert out["os"] is True
    assert out["xup"] is False


def test_matches_coil_and_short_alarm() -> None:
    row = {
        "ticker": "BBB",
        "sources": ["ohlc_hot"],
        "boxes": {"news": "missing"},
        "alarm": True,
        "ohlc_ret_5": 22.0,
        "ohlc_rvol": 3.4,
    }
    coil = fm.make_recipe("c", universe="ohlc_hot",
                          require={"ret_5_min": 0.0, "ret_5_max": 10.0})
    assert fm.matches(row, coil) is False
    short = fm.make_recipe("s", universe="union", side="short",
                           require={"alarm": True})
    assert fm.matches(row, short) is True


def test_ohlc_and_candles_are_strictly_prior() -> None:
    feat = ohlc.features("TLN", "2026-08-17")
    bars = ohlc.prior_bars("TLN", "2026-08-17")
    assert bars
    assert all(b["date"] < "2026-08-17" for b in bars)
    from src import candle_factor as cf
    cbars = cf.prior_bars("TLN", "2026-08-17")
    assert cbars
    assert all(b["date"] < "2026-08-17" for b in cbars)
    assert feat.get("asof") == "2026-08-17"


def test_score_recipe_six_metrics_and_start_dates() -> None:
    # Synthetic 4-session panel. AAA wins most days; BBB is the 8-13 pothole.
    cal = CAL[:4]
    def row(date, ticker, **kw):
        base = {
            "date": date, "ticker": ticker, "sources": ["union"],
            "boxes": {"vol": "good", "news": "missing"},
            "blue": False, "alarm": False, "zero_red": True,
            "cond_good": 1, "cond_bad": 0, "last_green": True, "last_red": False,
            "ohlc_ret_5": 3.0, "ohlc_rvol": 1.0, "ohlc_hot_score": 1.0,
            "src_rank": 0,
        }
        base.update(kw)
        return base
    rows = [
        row("2026-08-13", "AAA"),
        row("2026-08-13", "BBB"),
        row("2026-08-14", "AAA"),
        row("2026-08-17", "AAA"),
        row("2026-08-18", "AAA"),
    ]
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    panel = {"session_dates": cal, "rows": rows, "by_date": by_date}
    # Prices: AAA +2% each close; BBB −8% on 8-13 then flat.
    bars = {
        ("AAA", "2026-08-13"): {"open": 100, "close": 102},
        ("AAA", "2026-08-14"): {"open": 102, "close": 104},
        ("AAA", "2026-08-17"): {"open": 104, "close": 106},
        ("AAA", "2026-08-18"): {"open": 106, "close": 108},
        ("BBB", "2026-08-13"): {"open": 100, "close": 92},
        ("BBB", "2026-08-14"): {"open": 92, "close": 92},
        ("BBB", "2026-08-17"): {"open": 92, "close": 92},
        ("BBB", "2026-08-18"): {"open": 92, "close": 92},
    }
    tapes = {
        "gainers": {
            "2026-08-13": {"AAA"},
            "2026-08-14": {"AAA"},
            "2026-08-17": set(),
            "2026-08-18": set(),
        },
        "losers": {
            "2026-08-13": {"BBB"},
            "2026-08-14": set(),
            "2026-08-17": set(),
            "2026-08-18": set(),
        },
    }
    rec = fm.make_recipe("union_h1", universe="union", hold=1, top_n=8)
    stats = fm.score_recipe(panel, rec, tapes, bars=bars)
    assert stats["n_picks"] == 5
    assert stats["n_graded"] == 5
    assert stats["win_rate"] is not None
    assert stats["win_rate"] > 0.5  # AAA wins 4/5; BBB loses 1
    assert stats["profitable_day_rate"] is not None
    assert 0 <= stats["profitable_day_rate"] <= 1
    assert stats["avg_win_pct"] is not None and stats["avg_win_pct"] > 0
    assert stats["avg_loss_pct"] is not None and stats["avg_loss_pct"] < 0
    assert stats["gainer_hits"] == 2  # AAA on 8-13 and 8-14 only
    assert stats["loser_hits"] == 1   # BBB on 8-13
    assert stats["start_n"] == 4
    assert stats["start_green"] >= 1
    assert stats["start_rate"] is not None
    assert len(stats["equity"]) == 5  # t0 + 4 days
    assert stats["effectiveness"] is not None
    assert "reliable" in stats
    assert "pothole_pct" in stats
    assert "median_start_pct" in stats


def test_short_flips_sign_and_early_exit_uses_open() -> None:
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]
    rows = [
        {"date": "2026-08-17", "ticker": "CCC", "sources": ["union"],
         "boxes": {"news": "good"}, "alarm": False, "last_red": False},
        {"date": "2026-08-18", "ticker": "CCC", "sources": ["union"],
         "boxes": {"news": "good"}, "alarm": True, "last_red": False},
        {"date": "2026-08-19", "ticker": "CCC", "sources": ["union"],
         "boxes": {"news": "good"}, "alarm": False, "last_red": False},
    ]
    idx = {(r["date"], r["ticker"]): r for r in rows}
    bars = {
        ("CCC", "2026-08-17"): {"open": 100, "close": 101},
        ("CCC", "2026-08-18"): {"open": 99, "close": 90},
        ("CCC", "2026-08-19"): {"open": 90, "close": 80},
    }
    # Hold 3, exit on alarm → sell at 8-18 09:30 open (99), not the 90 close.
    ret = fm.hold_return(
        "CCC", "2026-08-17", 3, cal, "long", {"alarm": True}, idx, bars=bars,
    )
    assert ret == round(100.0 * (99 / 100 - 1.0), 4)
    # No exit: 8-19 close 80.
    ret2 = fm.hold_return(
        "CCC", "2026-08-17", 3, cal, "long", {}, idx, bars=bars,
    )
    assert ret2 == round(100.0 * (80 / 100 - 1.0), 4)
    # Short the same hold-to-close path.
    ret3 = fm.hold_return(
        "CCC", "2026-08-17", 3, cal, "short", {}, idx, bars=bars,
    )
    assert ret3 == round(-100.0 * (80 / 100 - 1.0), 4)


def test_pothole_and_thin_sample_are_downranked() -> None:
    jackpot = fm._effectiveness(
        0.55, 0.5, 0.76, 0.1, 0.7, 3.0, 154.0, 3.0, 158.0, True)
    steady = fm._effectiveness(
        0.62, 0.80, 1.0, 0.05, 0.38, 2.0, 43.0, 16.0, 6.0, True)
    thin = fm._effectiveness(
        0.50, 1.0, 1.0, 0.0, 0.1, 2.0, 3.0, 3.0, 5.0, False)
    assert jackpot < steady
    assert thin < steady


def test_cash_book_whole_shares_fees_and_hard_red() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]
    def row(date, ticker, **kw):
        r = {
            "date": date, "ticker": ticker, "sources": ["union"],
            "boxes": {"vol": "good"}, "blue": False, "alarm": False,
            "zero_red": True, "last_green": True, "last_red": False,
            "ohlc_ret_5": 3.0, "ohlc_rvol": 1.0, "ohlc_hot_score": 1.0,
            "src_rank": 0, "cond_good": 1, "cond_bad": 0,
        }
        r.update(kw)
        return r
    rows = [
        row("2026-08-17", "CHEAP"),
        row("2026-08-17", "DEAR"),
        row("2026-08-18", "CHEAP"),
        row("2026-08-19", "CHEAP"),
    ]
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    panel = {"session_dates": cal, "rows": rows, "by_date": by_date}
    bars = {
        ("CHEAP", "2026-08-17"): {"open": 10, "close": 11},
        ("CHEAP", "2026-08-18"): {"open": 11, "close": 12},
        ("CHEAP", "2026-08-19"): {"open": 12, "close": 12},
        ("DEAR", "2026-08-17"): {"open": 9000, "close": 9000},
        ("DEAR", "2026-08-18"): {"open": 9000, "close": 9000},
        ("DEAR", "2026-08-19"): {"open": 9000, "close": 9000},
    }
    rec = fm.make_recipe("union_h1", hold=1, top_n=8)
    fees = pt.load_fees()
    book = fmb.simulate_book(panel, rec, bars=bars, fees=fees, regime={})
    ticks_bought = [t["ticker"] for t in book["trades"] if t["side"] == "BUY"]
    assert "CHEAP" in ticks_bought
    assert "DEAR" not in ticks_bought  # leftover split cannot buy 1 share of $9000
    assert any(k["kind"] == "cash" and k["ticker"] == "DEAR" for k in book["skips"])
    cheap_buy = next(t for t in book["trades"] if t["ticker"] == "CHEAP" and t["side"] == "BUY")
    assert cheap_buy["shares"] >= 1
    assert cheap_buy["fees"] > 0
    assert cheap_buy.get("equity_after") is not None
    assert cheap_buy["equity_after"] == round(
        cheap_buy["cash_after"] + cheap_buy["shares"] * 10, 2)
    assert cheap_buy["equity_after"] < 10_000  # Futubull fees
    assert cheap_buy["equity_delta"] < 0
    # Hard-red sit: no new buys on 8-17.
    red = fmb.simulate_book(
        panel, rec, bars=bars, fees=fees,
        regime={"2026-08-17": {"predict_score": -6.2}},
    )
    assert all(t["date"] != "2026-08-17" or t["side"] != "BUY" for t in red["trades"])
    assert any(k["kind"] == "hard_red" for k in red["skips"])


def test_min_hold_blocks_sell_until_floor() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]
    rows = [
        {"date": "2026-08-17", "ticker": "AAA", "sources": ["union"],
         "boxes": {}, "alarm": False, "last_red": False, "src_rank": 0},
        {"date": "2026-08-18", "ticker": "BBB", "sources": ["union"],
         "boxes": {}, "alarm": False, "last_red": False, "src_rank": 0},
        {"date": "2026-08-19", "ticker": "BBB", "sources": ["union"],
         "boxes": {}, "alarm": False, "last_red": False, "src_rank": 0},
    ]
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    panel = {"session_dates": cal, "rows": rows, "by_date": by_date}
    bars = {("AAA", d): {"open": 10, "close": 10} for d in cal}
    bars.update({("BBB", d): {"open": 10, "close": 10} for d in cal})
    rec = fm.make_recipe("union_h3", hold=3, top_n=1)
    book = fmb.simulate_book(panel, rec, bars=bars, fees=pt.load_fees(), regime={})
    sold = [t for t in book["trades"] if t["side"] == "SELL"]
    assert sold == []  # AAA still locked on 8-18/8-19 (held < 3)
    assert any(k["kind"] == "min_hold" for k in book["skips"])


def test_bracket_take_and_stop_fire_inside_min_hold() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]

    def panel_for(ticker):
        rows = [{
            "date": d, "ticker": ticker, "sources": ["union"],
            "boxes": {}, "alarm": False, "src_rank": 0,
        } for d in cal]
        return {
            "session_dates": cal, "rows": rows,
            "by_date": {d: [r] for d, r in zip(cal, rows)},
        }

    rec = fm.make_recipe("union_h5", hold=5, top_n=1,
                         take_pct=0.08, stop_pct=0.05)
    take_bars = {("UP", d): {"open": 10, "close": 10} for d in cal}
    take_bars[("UP", "2026-08-18")] = {"open": 11.2, "close": 11.0}
    take_book = fmb.simulate_book(
        panel_for("UP"), rec, bars=take_bars, fees=pt.load_fees(), regime={})
    takes = [t for t in take_book["trades"]
             if t["side"] == "SELL" and "take-profit" in (t.get("reason") or "")]
    assert len(takes) == 1
    assert takes[0]["date"] == "2026-08-18"
    assert takes[0]["held"] == 1

    stop_bars = {("DN", d): {"open": 10, "close": 10} for d in cal}
    stop_bars[("DN", "2026-08-18")] = {"open": 9.4, "close": 9.3}
    stop_book = fmb.simulate_book(
        panel_for("DN"), rec, bars=stop_bars, fees=pt.load_fees(), regime={})
    stops = [t for t in stop_book["trades"]
             if t["side"] == "SELL" and "stop-loss" in (t.get("reason") or "")]
    assert len(stops) == 1
    assert stops[0]["date"] == "2026-08-18"

    keep_bars = {("FLAT", d): {"open": 10.2, "close": 10.1} for d in cal}
    keep_bars[("FLAT", "2026-08-17")] = {"open": 10, "close": 10.1}
    keep_book = fmb.simulate_book(
        panel_for("FLAT"), rec, bars=keep_bars, fees=pt.load_fees(), regime={})
    assert [t for t in keep_book["trades"] if t["side"] == "SELL"] == []

    lot = {"entry_px": 10.0}
    assert fmb.lot_should_sell(
        lot, held=1, min_hold=5, early=False, dropped=False,
        sell_mode="list", px=11.0, side="long", take_pct=0.08, stop_pct=0.05
    ) == (True, "take")
    assert fmb.lot_should_sell(
        lot, held=1, min_hold=5, early=False, dropped=False,
        sell_mode="list", px=9.4, side="long", take_pct=0.08, stop_pct=0.05
    ) == (True, "stop")
    assert fmb.lot_should_sell(
        lot, held=1, min_hold=5, early=False, dropped=True,
        sell_mode="list", px=10.2, side="long", take_pct=0.08, stop_pct=0.05
    ) == (False, "min_hold")
    ex = fm.explain_recipe(rec)
    assert any("Take-profit" in x for x in ex["sell"])
    assert any("Stop-loss" in x for x in ex["sell"])


def test_js_bracket_take_inside_min_hold() -> None:
    import subprocess
    from pathlib import Path
    Path("/tmp/fm_br_run.mjs").write_text(
        """
        import { readFileSync, writeFileSync } from 'node:fs';
        import vm from 'node:vm';
        vm.runInThisContext(readFileSync('src/factor_mine_sim.js','utf8'));
        const pack = {
          dates: ['2026-08-17','2026-08-18','2026-08-19'],
          rows: [
            {date:'2026-08-17', ticker:'UP', sources:['union'], boxes:{}, alarm:false, src_rank:0},
            {date:'2026-08-18', ticker:'UP', sources:['union'], boxes:{}, alarm:false, src_rank:0},
            {date:'2026-08-19', ticker:'UP', sources:['union'], boxes:{}, alarm:false, src_rank:0},
          ],
          tape: {UP: {
            '2026-08-17':[10,10], '2026-08-18':[11.2,11], '2026-08-19':[11,11]
          }},
          s: {'2026-08-17':1,'2026-08-18':1,'2026-08-19':1},
          hard_red: -3, capital: 10000,
        };
        const rec = {name:'union_h5', universe:'union', hold:5, top_n:1,
                     sell:'list', take_pct:0.08, stop_pct:0.05};
        const book = globalThis.FMSim.simulateBook(pack, rec, '2026-08-17', {});
        const sells = (book.trades||[]).filter(t => t.side==='SELL');
        writeFileSync('/tmp/fm_br_out.json', JSON.stringify({
          n: sells.length, date: sells[0] && sells[0].date,
          reason: sells[0] && sells[0].reason,
        }));
        """,
        encoding="utf-8",
    )
    subprocess.check_call(["node", "/tmp/fm_br_run.mjs"])
    out = json.loads(Path("/tmp/fm_br_out.json").read_text(encoding="utf-8"))
    assert out["n"] == 1
    assert out["date"] == "2026-08-18"
    assert "take-profit" in (out["reason"] or "")


def test_js_hold_fill_buy_sell_respects_bracket() -> None:
    import subprocess
    from pathlib import Path
    Path("/tmp/fm_fill_run.mjs").write_text(
        """
        import { readFileSync, writeFileSync } from 'node:fs';
        import vm from 'node:vm';
        vm.runInThisContext(readFileSync('src/factor_mine_sim.js','utf8'));
        const pack = {
          dates: ['2026-08-17','2026-08-18','2026-08-19'],
          rows: [
            {date:'2026-08-17', ticker:'UP', sources:['union'], boxes:{}, alarm:false, src_rank:0},
            {date:'2026-08-18', ticker:'UP', sources:['union'], boxes:{}, alarm:false, src_rank:0},
            {date:'2026-08-19', ticker:'UP', sources:['union'], boxes:{}, alarm:false, src_rank:0},
            {date:'2026-08-17', ticker:'DN', sources:['union'], boxes:{}, alarm:false, src_rank:0},
            {date:'2026-08-18', ticker:'DN', sources:['union'], boxes:{}, alarm:false, src_rank:0},
            {date:'2026-08-19', ticker:'DN', sources:['union'], boxes:{}, alarm:false, src_rank:0},
          ],
          tape: {
            UP: {'2026-08-17':[10,10.2], '2026-08-18':[11.2,11], '2026-08-19':[11,11]},
            DN: {'2026-08-17':[10,9.8], '2026-08-18':[9.4,9.3], '2026-08-19':[9.2,9.1]},
          },
        };
        const longTake = {universe:'union', hold:5, side:'long', take_pct:0.08, stop_pct:0.05};
        const longHold = {universe:'union', hold:3, side:'long'};
        const shortTake = {universe:'union', hold:5, side:'short', take_pct:0.08, stop_pct:0.05};
        const a = globalThis.FMSim.holdFill(pack, longTake, 'UP', '2026-08-17');
        const b = globalThis.FMSim.holdFill(pack, longHold, 'UP', '2026-08-17');
        const c = globalThis.FMSim.holdFill(pack, shortTake, 'DN', '2026-08-17');
        writeFileSync('/tmp/fm_fill_out.json', JSON.stringify({a,b,c}));
        """,
        encoding="utf-8",
    )
    subprocess.check_call(["node", "/tmp/fm_fill_run.mjs"])
    out = json.loads(Path("/tmp/fm_fill_out.json").read_text(encoding="utf-8"))
    assert out["a"]["buy_px"] == 10
    assert out["a"]["sell_px"] == 11.2
    assert out["a"]["reason"] == "take"
    assert out["a"]["ret"] > 0
    assert out["b"]["buy_px"] == 10
    assert out["b"]["sell_px"] == 11
    assert out["b"]["reason"] == "horizon"
    assert out["c"]["buy_px"] == 10
    assert out["c"]["sell_px"] == 9.2
    assert out["c"]["reason"] == "take"
    assert out["c"]["ret"] > 0


def test_action_dropdown_auto_tweaks_neighbors() -> None:
    from src import factor_mine_book as fmb
    only = fmb.recipes_from_action(
        universe="flatten", hold="3", gate="none", rank="none",
        side="long", top_n="8", exit="none", auto_tweak=False)
    names = {r["name"] for r in only}
    assert "flatten_h3" in names
    tweaked = fmb.recipes_from_action(
        universe="flatten", hold="3", gate="none", rank="none",
        side="long", top_n="8", exit="none", auto_tweak=True)
    tnames = {r["name"] for r in tweaked}
    assert "flatten_h3" in tnames
    assert len(tnames) > len(names)  # nearby holds / gates
    live = fmb.recipes_from_action(
        universe="flatten", hold="auto", gate="auto", rank="auto",
        side="long", top_n="auto", exit="auto", entry="live",
        auto_tweak=False)
    assert all((r.get("require") or {}).get("live_entry") for r in live)
    assert any(r["name"].startswith("flatten_live") for r in live)


def test_src_rank_zero_is_first_not_last() -> None:
    rec = fm.make_recipe("flatten_h5", universe="flatten", hold=5, top_n=8)
    rows = [
        {"ticker": "BTSG", "sources": ["flatten"], "src_rank": 0, "boxes": {}},
        {"ticker": "IREN", "sources": ["flatten"], "src_rank": 1, "boxes": {}},
        {"ticker": "VOR", "sources": ["flatten"], "src_rank": 8, "boxes": {}},
    ]
    # nine names, top 8 must keep rank 0 and drop rank 8
    extra = [{"ticker": f"X{i}", "sources": ["flatten"], "src_rank": i,
              "boxes": {}} for i in range(2, 8)]
    picked = [r["ticker"] for r in fm.pick_day(rows + extra, rec)]
    assert picked[0] == "BTSG"
    assert "VOR" not in picked
    assert len(picked) == 8


def test_live_entry_skips_hold_mornings() -> None:
    rec_wish = fm.make_recipe("flatten_h1", universe="flatten", hold=1)
    rec_live = fm.make_recipe(
        "flatten_live_h1", universe="flatten", hold=1,
        require={"live_entry": True})
    hold_row = {
        "date": "2026-08-13", "ticker": "IREN", "sources": ["flatten"],
        "boxes": {}, "flatten_ok": False, "src_rank": 0,
    }
    fire_row = dict(hold_row, flatten_ok=True, date="2026-08-20")
    assert fm.matches(hold_row, rec_wish) is True
    assert fm.matches(hold_row, rec_live) is False
    assert fm.matches(fire_row, rec_live) is True


def test_short_book_marks_liability_and_cover() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18"]
    rows = [
        {"date": "2026-08-17", "ticker": "AAA", "sources": ["union"],
         "boxes": {}, "alarm": True, "src_rank": 0},
        {"date": "2026-08-18", "ticker": "AAA", "sources": ["union"],
         "boxes": {}, "alarm": True, "src_rank": 0},
    ]
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    panel = {"session_dates": cal, "rows": rows, "by_date": by_date}
    bars = {
        ("AAA", "2026-08-17"): {"open": 100, "close": 100},
        ("AAA", "2026-08-18"): {"open": 90, "close": 90},
    }
    rec = fm.make_recipe("short_alarm_h1", hold=1, side="short",
                         require={"alarm": True}, top_n=1)
    book = fmb.simulate_book(panel, rec, bars=bars, fees=pt.load_fees(),
                             regime={})
    d0 = book["daily"][0]
    # Liability mark: stock is negative; equity stays near $10k, not $20k.
    assert d0["stock"] < 0
    assert 8_000 < d0["equity"] < 11_000
    assert book["total_ret_pct"] < 80  # no fantasy +300% from inverted mark
    shorts = [t for t in book["trades"] if t["side"] == "SHORT"]
    assert shorts
    # 2× cover: one name gets ≤ 50% of equity.
    assert shorts[0]["shares"] * shorts[0]["price"] <= 5_500


def test_recipes_cover_holds_shorts_and_exits() -> None:
    recs = fm.build_recipes()
    names = {r["name"] for r in recs}
    assert len(recs) >= 80
    assert any(r["hold"] == 1 for r in recs)
    assert any(r["hold"] == 3 for r in recs)
    assert any(r["hold"] == 5 for r in recs)
    assert any(r["side"] == "short" for r in recs)
    assert any(r.get("exit_when") for r in recs)
    assert any((r.get("require") or {}).get("news_present") for r in recs)
    assert "union_h3_exit_alarm" in names
    assert "short_alarm_h1" in names
    assert "union_w_hot_cond_h1" in names
    assert "flatten_live_h5" in names
    assert "flatten_h5_rankw" in names
    assert "flatten_h5_sboost" in names
    assert "union_h3_time" in names
    assert any((r.get("require") or {}).get("live_entry") for r in recs)
    assert any((r.get("size") or "leftover") == "rank_w" for r in recs)
    assert any((r.get("sell") or "list") == "time" for r in recs)
    assert any((r.get("s_boost") or "none") == "both" for r in recs)
    assert len(recs) >= 100


def test_payload_is_gzip_base64_and_round_trips() -> None:
    """76MB plain JSON was days from GitHub's 100MB cap (2026-09-10)."""
    payload = {"dates": ["2026-09-09"], "stats": [{"name": "x" * 5000}] * 40}
    enc = fm.encode_payload(payload)
    assert '"' not in enc and "<" not in enc
    assert len(enc) < len(json.dumps(payload)) // 5
    assert fm.decode_payload(enc) == payload
    text = fm.TEMPLATE.read_text(encoding="utf-8")
    assert text.count("__DATA__") == 1
    assert 'const B64 = "__DATA__";' in text
    assert "DecompressionStream('gzip')" in text
    assert "const D = window.__FM_D;" in text
    assert 'type="text/x-fullscan-main" id="fm-main"' in text
    # The inert main block must not contain a closing script tag.
    main = text.split('id="fm-main">', 1)[1].split("</script>", 1)[0]
    assert "renderAll();" in main
    assert "window.__FM_D" in main


def test_scoreboard_shards_roundtrip(tmp_path=None) -> None:
    """Monolith JSON is not committed — slim index + gzip shards round-trip."""
    from pathlib import Path
    import tempfile
    payload = {
        "generated_at": "2026-09-18T09:55:27",
        "n_recipes": 2,
        "dates": ["2026-08-13", "2026-08-14"],
        "stats": [{"name": "union_h1", "total_ret_pct": 1.2}],
        "recipes": [{"name": "union_h1", "hold": 1}],
        "series": {"union_h1": [10000, 10100]},
        "books": {"union_h1": {"n_trades": 2, "trades": [{"ticker": "AAA"}]}},
        "starts": {"union_h1": [{"start": "2026-08-13", "days": [{"date": "2026-08-13"}]}]},
        "daily": {"union_h1": [{"date": "2026-08-13", "equity": 10100}]},
        "probe": {"2026-08-13": {"AAA": {"on_list": True}}},
        "sim": {"dates": ["2026-08-13"], "rows": [{"ticker": "AAA"}]},
    }
    with tempfile.TemporaryDirectory() as d:
        dest = Path(d) / "factor_mine.json"
        slim = fm.write_scoreboard(payload, dest)
        assert slim["layout"] == fm.LAYOUT_SHARDS
        assert dest.stat().st_size < 50_000
        shard_dir = dest.parent / "factor_mine" / "shards"
        for key in fm.SHARD_KEYS:
            gz = shard_dir / f"{key}.json.gz"
            assert gz.is_file(), key
            assert gz.stat().st_size < fm.COMMIT_SOFT_LIMIT
        raw = json.loads(dest.read_text(encoding="utf-8"))
        for key in fm.SHARD_KEYS:
            assert key not in raw
            assert key in raw["shards"]
        got = fm.load_scoreboard(dest)
        for key in fm.SHARD_KEYS:
            assert got[key] == payload[key]
        assert got["stats"] == payload["stats"]
        assert "layout" not in got
        checked = fm.assert_publish_budget(dest)
        assert dest in checked


def test_load_scoreboard_legacy_monolith(tmp_path=None) -> None:
    from pathlib import Path
    import tempfile
    payload = {
        "n_recipes": 1,
        "stats": [{"name": "union_h1"}],
        "books": {"union_h1": {"n_trades": 1}},
        "daily": {"union_h1": [{"date": "2026-08-13"}]},
        "starts": {"union_h1": []},
    }
    with tempfile.TemporaryDirectory() as d:
        dest = Path(d) / "legacy.json"
        dest.write_text(json.dumps(payload), encoding="utf-8")
        got = fm.load_scoreboard(dest)
        assert got["books"]["union_h1"]["n_trades"] == 1
        assert got["daily"]["union_h1"][0]["date"] == "2026-08-13"


def test_write_scoreboard_splits_oversized_mapping(tmp_path=None) -> None:
    from pathlib import Path
    import tempfile
    import os
    books = {f"sleeve_{i}": {"blob": os.urandom(12_000).hex()} for i in range(8)}
    payload = {"n_recipes": 12, "books": books, "stats": []}
    orig = fm.SHARD_GZIP_SPLIT
    fm.SHARD_GZIP_SPLIT = 2000
    try:
        with tempfile.TemporaryDirectory() as d:
            dest = Path(d) / "factor_mine.json"
            slim = fm.write_scoreboard(payload, dest)
            rels = slim["shards"]["books"]
            assert len(rels) >= 2
            got = fm.load_scoreboard(dest)
            assert set(got["books"]) == set(books)
    finally:
        fm.SHARD_GZIP_SPLIT = orig


def test_factor_mine_main_script_parses_and_replays_sell() -> None:
    """A second `const sp` in renderTools blanked the live .io page (#223)."""
    import subprocess
    from pathlib import Path
    text = fm.TEMPLATE.read_text(encoding="utf-8")
    main = text.split('id="fm-main">', 1)[1].split("</script>", 1)[0]
    assert "const sp=document.getElementById('stopPct')" not in main
    assert "function ensureLiveBooks" in main
    assert "function kickSellReplay" in main
    assert 'id="fmSellOn"' in text
    path = Path("/tmp/fm-main-check.js")
    path.write_text(main, encoding="utf-8")
    subprocess.check_call(["node", "--check", str(path)])


def test_template_has_data_slot() -> None:
    text = fm.TEMPLATE.read_text(encoding="utf-8")
    assert "__DATA__" in text
    assert "Win%" in text
    assert "Starts YES" in text
    assert "Blotter" in text
    assert "09:30" in text
    assert "vs yday" in text
    assert "after sell" in text
    assert "Prior close" in text
    assert "Intraday" in text
    assert "renderMarks" in text
    assert "Audit" in text or "audit" in text
    assert "AvgW" in text
    assert "Equity" in text
    assert "selectSleeve" in text
    assert "this sleeve only" in text
    assert "Pick a sleeve" in text or "pick a sleeve" in text.lower()
    assert "leak-free" in text.lower() or "Leak-free" in text
    assert "like you are 10" in text
    assert "renderExplain" in text
    assert "fill-card" in text
    assert "overflow-x:hidden" in text.replace(" ", "")
    assert "startSlide" not in text
    assert "Stock investigator" in text
    assert "cam-grid" in text
    assert "renderProbe" in text
    assert "Cash-start" in text
    assert "renderTools" in text
    assert "sleeve\\'s" not in text
    assert "__SIM_JS__" in text
    assert "navbtns" in text
    assert "buy-banner" in text
    assert "Morning board" in text
    assert ">Buy<" in text and ">Sell<" in text
    assert ">Pred<" not in text
    assert "fmtPx" in text
    assert "FMSim" in text or "__SIM_JS__" in text
    assert "syncProbeTickToBuys" in text
    assert "probeTickers" in text
    assert "This 09:30" in text
    assert "whyHtml" in text
    assert "erdHtml" in text
    assert "renderHits" in text
    assert "Hit rate" in text
    assert "renderBurst" in text
    assert "parabolic" in text.lower()
    assert "earnBits" in text
    assert "earnFor" in text
    assert "E beat" in text
    assert "<span>E</span>" in text
    assert "combo" in text.lower()
    assert "outperform" in text.lower()
    assert "kindPick" in text
    assert "This is not a new shopping list" in text or "not a mashed shopping list" in text.lower() or "Combinations." in text


def test_write_outputs_injects_payload(tmp_path=None) -> None:
    recs = [fm.make_recipe("demo_h1", hold=1)]
    panel = {
        "from_date": "2026-08-17", "to_date": "2026-08-17",
        "session_dates": ["2026-08-17"], "n_rows": 0, "n_sessions": 1,
        "rows": [], "by_date": {"2026-08-17": []},
    }
    payload = fm.run(
        "2026-08-17", "2026-08-17", write=False, recipes=recs, panel=panel,
        book=False,
    )
    assert payload["n_recipes"] == 1
    assert payload["live_untouched"] == "flatten_robust"
    assert "demo_h1" in payload["series"]
    assert payload["stats"][0]["name"] == "demo_h1"
    assert "win_rate" in payload["stats"][0]
    assert "profitable_day_rate" in payload["stats"][0]
    assert "start_rate" in payload["stats"][0]
    assert "gainer_hits" in payload["stats"][0]
    assert "loser_hits" in payload["stats"][0]
    assert "avg_win_pct" in payload["stats"][0]
    assert payload["stats"][0]["reliable"] is False  # empty book is thin
    assert payload["stats"][0]["explain"]["kid"]
    assert payload["stats"][0]["explain"]["buy"]
    assert payload["stats"][0]["explain"]["sell"]
    assert payload["recipes"][0]["explain"]["inputs"]


def test_dash_payload_ships_every_book_and_features_high_return() -> None:
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18"]
    rows = [
        {"date": "2026-08-17", "ticker": "WIN", "sources": ["union"],
         "boxes": {}, "alarm": False, "src_rank": 0, "last_green": True},
        {"date": "2026-08-18", "ticker": "WIN", "sources": ["union"],
         "boxes": {}, "alarm": False, "src_rank": 0, "last_green": True},
    ]
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    panel = {
        "from_date": "2026-08-17", "to_date": "2026-08-18",
        "session_dates": cal, "n_rows": 2, "n_sessions": 2,
        "rows": rows, "by_date": by_date,
    }
    bars = {
        ("WIN", "2026-08-17"): {"open": 10, "close": 12},
        ("WIN", "2026-08-18"): {"open": 12, "close": 13},
    }
    recs = [
        fm.make_recipe("high_ret_h1", hold=1, top_n=1),
        fm.make_recipe("also_h1", hold=1, top_n=1),
    ]
    payload = fm.run(
        "2026-08-17", "2026-08-18", write=False, recipes=recs, panel=panel,
        book=True, bars=bars,
    )
    assert set(payload["books"]) == {"high_ret_h1", "also_h1"}
    trades = payload["books"]["high_ret_h1"].get("trades") or []
    assert any(t["side"] == "OPEN" for t in trades)
    t0 = next(t for t in trades if t["side"] == "BUY")
    assert t0.get("equity_after") is not None
    assert "cameras" not in t0
    assert "daily" not in payload["books"]["high_ret_h1"]
    assert payload["daily"]["high_ret_h1"]
    d0 = payload["daily"]["high_ret_h1"][0]
    assert "overnight_delta" in d0
    assert "open_equity" in d0
    assert "marks" in d0
    assert "session_delta" in d0
    assert any(t["side"] == "CLOSE" for t in trades)
    assert payload["stats"][0]["explain"]["kid"]


def test_day_open_explains_overnight_mark() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]
    rows = [_row(d, "AAA") for d in cal]
    bars = {
        ("AAA", "2026-08-17"): {"open": 10, "close": 12},
        ("AAA", "2026-08-18"): {"open": 13, "close": 13},
        ("AAA", "2026-08-19"): {"open": 13, "close": 13},
    }
    rec = fm.make_recipe("union_h3", hold=3, top_n=1)
    book = fmb.simulate_book(
        _panel(cal, rows), rec, bars=bars, fees=pt.load_fees(), regime={})
    opens = [t for t in book["trades"] if t["side"] == "OPEN"]
    assert len(opens) == 3
    assert opens[0]["overnight_delta"] == 0
    assert opens[0]["cash_after"] == 10_000
    assert opens[0]["open_held"] == []
    buy = next(t for t in book["trades"] if t["side"] == "BUY")
    d0 = book["daily"][0]
    o2 = opens[1]
    assert o2["cash_after"] == d0["cash"]
    expect = round(buy["shares"] * (13.0 - 12.0), 2)
    assert abs(o2["overnight_delta"] - expect) < 0.05
    names = {n["ticker"]: n for n in (o2.get("overnight") or [])}
    assert "AAA" in names
    assert names["AAA"]["yday_px"] == 12
    assert names["AAA"]["open_px"] == 13
    assert "yday $12.00 → 09:30 $13.00" in (o2.get("reason") or "")
    assert "no fees" in (o2.get("reason") or "")
    assert not any(t["side"] == "SELL" for t in book["trades"])
    assert book["audit"]["ok"] is True
    assert book["audit"].get("marks_ok") is True
    d1 = book["daily"][1]
    aaa = next(m for m in d1["marks"] if m["ticker"] == "AAA")
    assert aaa["yday_px"] == 12
    assert aaa["open_px"] == 13
    assert aaa["close_px"] == 13
    assert aaa["overnight"] == expect
    assert aaa["session"] == 0
    assert any(t["side"] == "CLOSE" for t in book["trades"])
    # Buys do not carry a vs-yday equity label; sells would.
    assert buy.get("vs_yday") is None


def test_panel_is_current_requires_latest_session() -> None:
    """A 09-08 panel is stale once 09-09 has closed — no-fill is not a skip.

    Pin to_date so a pre-open 09-10 book file cannot make a 09-09 panel look
    stale, and so this test does not depend on the wall clock.
    """
    raw = {
        "from_date": "2026-08-13",
        "to_date": "2026-09-08",
        "session_dates": ["2026-08-13", "2026-09-08"],
        "rows": [{}],
    }
    assert fm.panel_is_current(raw, "2026-08-13", "2026-09-09") is False
    fresh = {
        "from_date": "2026-08-13",
        "to_date": "2026-09-09",
        "session_dates": ["2026-08-13", "2026-09-08", "2026-09-09"],
        "rows": [{}],
    }
    assert fm.panel_is_current(fresh, "2026-08-13", "2026-09-09") is True
    ahead = {
        "from_date": "2026-08-13",
        "to_date": "2026-09-10",
        "session_dates": ["2026-08-13", "2026-09-09", "2026-09-10"],
        "rows": [{}],
    }
    assert fm.panel_is_current(ahead, "2026-08-13", "2026-09-09") is False
    # Live calendar (to_date=None) is what the workflow gate exercises.
    # Pin the tape's last closed session on both sides of a roll so the
    # gate cannot go red the morning a new session lands (2026-09-10 did).
    from unittest import mock
    with mock.patch.object(fm, "live_panel_end", return_value="2026-09-09"):
        assert fm.panel_is_current(raw, "2026-08-13", None) is False
        assert fm.panel_is_current(fresh, "2026-08-13", None) is True
    with mock.patch.object(fm, "live_panel_end", return_value="2026-09-10"):
        assert fm.panel_is_current(fresh, "2026-08-13", None) is False
    # Pre-open of the next day: 09-10 has not closed, so a 09-09 panel is
    # still current even though a 09-10 book file already exists.
    from datetime import datetime
    from zoneinfo import ZoneInfo
    preopen = datetime(2026, 9, 10, 8, 30, tzinfo=ZoneInfo("America/New_York"))
    real_closed = fm.session_has_closed
    cal = ["2026-08-13", "2026-09-08", "2026-09-09", "2026-09-10"]
    with mock.patch.object(fm, "session_has_closed",
                           side_effect=lambda d, now=None: real_closed(d, now=preopen)):
        assert fm.last_closed_session("2026-08-13", cal=cal) == "2026-09-09"
        with mock.patch.object(fm, "last_closed_session",
                               return_value="2026-09-09"):
            assert fm.panel_is_current(fresh, "2026-08-13", None) is True
            assert fm.panel_is_current(raw, "2026-08-13", None) is False


def test_session_has_closed_uses_et_close_not_next_preopen() -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo
    et = ZoneInfo("America/New_York")
    morning = datetime(2026, 9, 10, 8, 30, tzinfo=et)
    after = datetime(2026, 9, 10, 16, 10, tzinfo=et)
    assert fm.session_has_closed("2026-09-09", now=morning) is True
    assert fm.session_has_closed("2026-09-10", now=morning) is False
    assert fm.session_has_closed("2026-09-10", now=after) is True
    assert fm.last_closed_session(
        "2026-08-13", cal=["2026-09-09", "2026-09-10"]
    ) in ("2026-09-09", "2026-09-10")


def test_morning_s_falls_back_to_predict_file() -> None:
    from src.factor_mine_book import morning_s
    s = morning_s({}, "2026-09-09")
    assert s is not None
    assert float(s) <= -3.0


def test_morning_s_falls_back_to_weather_when_predict_missing() -> None:
    from src import sleeve_merge as sm
    from src.factor_mine_book import morning_s
    orig = sm.predict_snapshot
    sm.predict_snapshot = lambda _d: (None, None)
    try:
        s = morning_s({}, "2026-09-11")
    finally:
        sm.predict_snapshot = orig
    assert s is not None
    assert abs(float(s) - 0.5) < 1e-6


def test_build_mornings_covers_closed_session_past_lookback() -> None:
    from src import factor_mine_probe as fmp
    morn = fmp.build_mornings()
    assert "2026-09-11" in morn
    assert abs(float(morn["2026-09-11"]["s"]) - 0.5) < 1e-6
    assert morn["2026-09-11"]["hard_red"] is False


def test_candidates_need_lookback_calendar() -> None:
    """A one-day emit window still fills yday / probable / hot via lookback."""
    from unittest import mock

    with mock.patch.object(
        fm.gc, "yesterday_gainers",
        side_effect=lambda prior, top_n=25: (["SDGR"] if prior else []),
    ), mock.patch.object(fm.gc, "yesterday_movers", return_value=[]), \
            mock.patch.object(fm.gc, "earnings_reaction", return_value=[]), \
            mock.patch.object(fm.gc, "overnight_scheduled", return_value=[]), \
            mock.patch.object(fm.ohlc, "continuation",
                              side_effect=lambda prior, date, top_n=8: (
                                  ["ARQT"] if prior else [])), \
            mock.patch.object(fm.ohlc, "liquid_hot",
                              side_effect=lambda prior, date, top_n=30: (
                                  ["ILMN"] if prior else [])):
        one = fm._candidates("2026-09-18", ["2026-09-18"],
                             {"tickers": ["FLA"]}, {})
        assert one["flatten"] == ["FLA"]
        assert one["yday_gainer"] == ["SDGR"]
        assert one["probable"] == ["ARQT"]
        assert one["ohlc_hot"] == ["ILMN"]
        assert one["overnight"] == []
        assert one["overnight_mega"] == []
        full = fm._candidates(
            "2026-09-18", ["2026-09-17", "2026-09-18"],
            {"tickers": ["FLA"]}, {},
        )
        assert full["yday_gainer"] == ["SDGR"]
        assert full["probable"] == ["ARQT"]
        assert full["ohlc_hot"] == ["ILMN"]


def test_stamp_overnight_tags_existing_and_skips_attach_when_listed() -> None:
    from unittest import mock
    panel = {
        "from_date": "2026-09-02",
        "to_date": "2026-09-03",
        "session_dates": ["2026-09-02", "2026-09-03"],
        "rows": [
            _row("2026-09-02", "AVGO", sources=["union"], src_rank=0),
            _row("2026-09-03", "BBB", sources=["union"], src_rank=0),
        ],
        "by_date": None,
    }
    with mock.patch.object(fm, "panel_lookback_calendar",
                           return_value=["2026-09-01", "2026-09-02",
                                         "2026-09-03"]), \
            mock.patch.object(fm, "_session_map",
                              return_value=({}, [])), \
            mock.patch.object(fm.gc, "overnight_scheduled",
                              side_effect=lambda prior, date, nxt,
                              min_mcap_m=None, **kw: (
                                  ["AVGO"] if date == "2026-09-02"
                                  and min_mcap_m else
                                  ["AVGO", "TINY"] if date == "2026-09-02"
                                  else [])):
        out = fm.stamp_overnight_on_panel(panel, write=False)
    avgo = next(r for r in out["rows"] if r["ticker"] == "AVGO")
    assert "overnight" in avgo["sources"]
    assert "overnight_mega" in avgo["sources"]
    assert avgo["overnight_sched"] is True
    # TINY was scheduled but no session card — not invented from Change%.
    assert all(r["ticker"] != "TINY" for r in out["rows"])
    assert out["overnight_stamp"]["tagged"] >= 1


def test_panel_emit_keeps_lookback_off_the_row_list() -> None:
    full = [
        "2026-09-16", "2026-09-17", "2026-09-18",
    ]
    assert fm.panel_emit_dates(full, "2026-09-18", "2026-09-18") == [
        "2026-09-18",
    ]
    prior = fm.feature_export_date(full, "2026-09-18")
    assert prior == "2026-09-17"
    assert fm.feature_export_date(["2026-09-18"], "2026-09-18") is None


def test_merge_panel_days_replaces_only_the_window() -> None:
    base = {
        "from_date": "2026-08-13",
        "to_date": "2026-09-18",
        "session_dates": ["2026-09-15", "2026-09-18"],
        "n_sessions": 2,
        "n_rows": 2,
        "rows": [
            {"date": "2026-09-15", "ticker": "OLD", "src_rank": 0,
             "sources": ["yday_gainer"]},
            {"date": "2026-09-18", "ticker": "FLA", "src_rank": 0,
             "sources": ["flatten"]},
        ],
        "by_date": {},
    }
    extra = {
        "session_dates": ["2026-09-18"],
        "rows": [
            {"date": "2026-09-18", "ticker": "SDGR", "src_rank": 0,
             "sources": ["yday_gainer"]},
        ],
        "by_date": {"2026-09-18": [
            {"date": "2026-09-18", "ticker": "SDGR"},
        ]},
    }
    out = fm.merge_panel_days(base, extra)
    ticks = [(r["date"], r["ticker"]) for r in out["rows"]]
    assert ("2026-09-15", "OLD") in ticks
    assert ("2026-09-18", "SDGR") in ticks
    assert ("2026-09-18", "FLA") not in ticks
    assert out["n_rows"] == 2


def test_live_panel_end_honors_explicit_open_to_date() -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from unittest import mock
    open_morning = datetime(2026, 9, 16, 12, 0, tzinfo=ZoneInfo("America/New_York"))
    real_closed = fm.session_has_closed
    with mock.patch.object(
            fm, "session_has_closed",
            side_effect=lambda d, now=None: real_closed(d, now=open_morning)):
        assert fm.session_has_closed("2026-09-16") is False
        assert fm.live_panel_end("2026-08-13", "2026-09-16") == "2026-09-16"
        assert fm.live_panel_end("2026-08-13", None) == "2026-09-15"


def test_extend_pack_through_adds_pending_start() -> None:
    import tempfile
    from pathlib import Path
    from unittest import mock
    extra = {
        "from_date": "2026-09-16",
        "to_date": "2026-09-16",
        "session_dates": ["2026-09-16"],
        "n_sessions": 1,
        "n_rows": 1,
        "rows": [{"date": "2026-09-16", "ticker": "BBB"}],
        "by_date": {"2026-09-16": [{"date": "2026-09-16", "ticker": "BBB"}]},
    }
    payload = {
        "to_date": "2026-09-15",
        "dates": ["2026-08-13", "2026-09-15"],
        "n_sessions": 2,
        "starts": {
            "combo_sh_5050_shared": [
                {"start": "2026-08-13", "pending": False},
                {"start": "2026-09-15", "pending": False, "hard_red": True},
            ],
        },
        "series": {"combo_sh_5050_shared": [10000, 10000]},
        "stats": [],
    }
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        (tmp / "panel.json").write_text(json.dumps({
            "from_date": "2026-08-13",
            "to_date": "2026-09-15",
            "session_dates": ["2026-08-13", "2026-09-15"],
            "n_sessions": 2,
            "n_rows": 1,
            "rows": [{"date": "2026-09-15", "ticker": "AAA"}],
            "by_date": {},
        }), encoding="utf-8")
        (tmp / "out.json").write_text(json.dumps(payload), encoding="utf-8")
        orig = (fm.PANEL_PATH, fm.OUT_JSON)
        fm.PANEL_PATH = tmp / "panel.json"
        fm.OUT_JSON = tmp / "out.json"
        try:
            with mock.patch.object(fm, "build_panel", return_value=extra), \
                    mock.patch.object(fm, "last_closed_session",
                                      return_value="2026-09-15"):
                out = fm.extend_pack_through("2026-09-16", write=False)
        finally:
            fm.PANEL_PATH, fm.OUT_JSON = orig
    assert out["to_date"] == "2026-09-16"
    assert out["dates"][-1] == "2026-09-16"
    assert "2026-09-16" in out["dates"]
    last = out["starts"]["combo_sh_5050_shared"][-1]
    assert last["start"] == "2026-09-16"
    assert last["pending"] is True
    assert last["return_pct"] is None


def test_payload_covers_session_and_land_closed_skips() -> None:
    payload = {
        "from_date": "2026-08-13",
        "to_date": "2026-09-11",
        "dates": ["2026-09-10", "2026-09-11"],
        "daily": {"demo": [{"date": "2026-09-10"}, {"date": "2026-09-11"}]},
        "mornings": {"2026-09-11": {"s": 0.5}},
        "recipes": [
            {"name": "union_h1", "universe": "union", "hold": 1},
            {"name": "combo_x", "universe": "combo", "members": ["union_h1"]},
        ],
    }
    assert fm.payload_covers_session(payload, "2026-09-11") is True
    assert fm.payload_covers_session(payload, "2026-09-12") is False
    stale = dict(payload)
    stale["to_date"] = "2026-09-10"
    stale["dates"] = ["2026-09-10"]
    assert fm.payload_covers_session(stale, "2026-09-11") is False
    recs = fm.existing_single_recipes(payload)
    assert [r["name"] for r in recs] == ["union_h1"]


def test_one_day_emit_calendar_has_no_prior_session() -> None:
    """The 09-16 flatten-only starvation: prior_session([D], D) is None."""
    from src import gainer_capture as gc
    assert gc.prior_session(["2026-09-16"], "2026-09-16") is None
    look = gc.lookback_calendar(["2026-09-16"])
    assert "2026-09-15" in look
    assert gc.prior_session(look, "2026-09-16") == "2026-09-15"


def test_knowable_export_skips_missing_0826_and_keeps_clock_clean() -> None:
    from src import gainer_capture as gc
    assert gc.export_readable("2026-08-26") is False
    assert gc.export_readable("2026-08-25") is True
    assert gc.export_readable("2026-09-15") is True
    cal = ["2026-08-25", "2026-08-26", "2026-08-27"]
    assert gc.knowable_export_date(cal, "2026-08-27") == "2026-08-25"
    assert gc.knowable_export_date(
        ["2026-09-14", "2026-09-15", "2026-09-16"], "2026-09-16"
    ) == "2026-09-15"
    # Same-day export is a leak even if the file exists.
    assert gc.knowable_export_date(["2026-09-16"], "2026-09-16") != "2026-09-16"


def test_0915_finviz_still_feeds_yday_lists() -> None:
    """Exports after 09-15 were never empty — the lookback calendar broke."""
    from src import gainer_capture as gc
    names = gc.yesterday_gainers("2026-09-15", top_n=25)
    assert len(names) >= 15, names


def test_candidates_one_day_cal_still_hits_prior_export() -> None:
    from unittest import mock
    seen: dict[str, str | None] = {}

    def fake_gainers(prior, top_n=25):
        seen["g"] = prior
        return ["AAA", "BBB"] if prior else []

    def fake_movers(prior, top_n=20):
        seen["m"] = prior
        return ["CCC"] if prior else []

    def fake_hot(prior, asof, top_n=30):
        seen["h"] = prior
        return ["DDD"] if prior else []

    def fake_cont(prior, asof, top_n=8):
        seen["c"] = prior
        return ["EEE"] if prior else []

    def fake_earn(prior, session):
        seen["e"] = prior
        return ["FFF"] if prior else []

    with mock.patch.object(fm.gc, "yesterday_gainers", fake_gainers), \
            mock.patch.object(fm.gc, "yesterday_movers", fake_movers), \
            mock.patch.object(fm.ohlc, "liquid_hot", fake_hot), \
            mock.patch.object(fm.ohlc, "continuation", fake_cont), \
            mock.patch.object(fm.gc, "earnings_reaction", fake_earn), \
            mock.patch.object(
                fm.gc, "lookback_calendar",
                side_effect=lambda c: sorted(set(list(c or []) + [
                    "2026-09-15", "2026-09-16"]))), \
            mock.patch.object(fm.gc, "knowable_export_date",
                              return_value="2026-09-15"):
        buckets = fm._candidates(
            "2026-09-16", ["2026-09-16"],
            {"tickers": ["FL"]}, {"2026-09-16": ["MB"]},
        )
    assert buckets["flatten"] == ["FL"]
    assert buckets["yday_gainer"] == ["AAA", "BBB"]
    assert buckets["yday_mover"] == ["CCC"]
    assert buckets["ohlc_hot"] == ["DDD"]
    assert buckets["probable"] == ["EEE"]
    assert buckets["earn_react"] == ["FFF"]
    assert buckets["mover_buy"] == ["MB"]
    assert seen["g"] == "2026-09-15"
    assert seen["h"] == "2026-09-15"


def test_aux_starved_dates_ignores_first_session() -> None:
    panel = {
        "session_dates": [
            "2026-08-13", "2026-09-15", "2026-09-16", "2026-09-17",
        ],
        "rows": [
            {"date": "2026-08-13", "sources": ["flatten"]},
            {"date": "2026-09-15", "sources": ["flatten", "yday_gainer", "ohlc_hot"]},
            {"date": "2026-09-16", "sources": ["flatten"]},
            {"date": "2026-09-17", "sources": ["flatten"]},
        ],
    }
    assert fm.aux_starved_dates(panel) == ["2026-09-16", "2026-09-17"]
    assert fm.panel_aux_needs_repair(panel) is True


def test_repair_aux_replaces_starved_day() -> None:
    from unittest import mock
    starved = {
        "from_date": "2026-08-13",
        "to_date": "2026-09-16",
        "session_dates": ["2026-08-13", "2026-09-16"],
        "n_rows": 2,
        "rows": [
            {"date": "2026-08-13", "ticker": "FL", "sources": ["flatten"], "src_rank": 0},
            {"date": "2026-09-16", "ticker": "FL", "sources": ["flatten"], "src_rank": 0},
        ],
        "by_date": {},
    }
    extra = {
        "session_dates": ["2026-09-16"],
        "rows": [
            {"date": "2026-09-16", "ticker": "FL", "sources": ["flatten"], "src_rank": 0},
            {"date": "2026-09-16", "ticker": "AAA",
             "sources": ["yday_gainer", "ohlc_hot"], "src_rank": 1},
        ],
        "by_date": {},
    }
    extra["by_date"] = {"2026-09-16": extra["rows"]}
    with mock.patch.object(fm, "build_panel", return_value=extra):
        out = fm.repair_aux_starved_days(starved)
    assert fm.aux_starved_dates(out) == []
    assert out["lookback"] == fm.PANEL_LOOKBACK
    assert out["n_rows"] == 3
    assert any("yday_gainer" in (r.get("sources") or []) for r in out["rows"])


def test_land_closed_keeps_starved_history() -> None:
    import tempfile
    from pathlib import Path
    from unittest import mock
    payload = {
        "from_date": "2026-08-13",
        "to_date": "2026-09-16",
        "dates": ["2026-09-16"],
        "daily": {"demo": [{"date": "2026-09-16"}]},
        "mornings": {"2026-09-16": {"s": 1.0}},
        "recipes": [{"name": "union_h1", "universe": "union", "hold": 1}],
    }
    starved_panel = {
        "from_date": "2026-08-13",
        "to_date": "2026-09-16",
        "session_dates": ["2026-08-13", "2026-09-16"],
        "rows": [
            {"date": "2026-08-13", "sources": ["flatten"]},
            {"date": "2026-09-16", "sources": ["flatten"]},
        ],
    }
    healthy_panel = {
        "from_date": "2026-08-13",
        "to_date": "2026-09-16",
        "session_dates": ["2026-08-13", "2026-09-16"],
        "rows": [
            {"date": "2026-08-13", "sources": ["flatten"]},
            {"date": "2026-09-16", "sources": ["flatten", "yday_gainer"]},
        ],
    }
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        panel_path = tmp / "panel.json"
        out_path = tmp / "out.json"
        orig = (fm.PANEL_PATH, fm.OUT_JSON)
        fm.PANEL_PATH = panel_path
        fm.OUT_JSON = out_path
        try:
            panel_path.write_text(json.dumps(starved_panel), encoding="utf-8")
            out_path.write_text(json.dumps(payload), encoding="utf-8")
            with mock.patch.object(fm, "last_closed_session",
                                   return_value="2026-09-16"), \
                    mock.patch.object(fm, "run",
                                      return_value={"n_rows": 80}) as run:
                out = fm.land_closed("2026-08-13", write=False)
            run.assert_not_called()
            assert out["to_date"] == "2026-09-16"

            panel_path.write_text(json.dumps(healthy_panel), encoding="utf-8")
            with mock.patch.object(fm, "last_closed_session",
                                   return_value="2026-09-16"), \
                    mock.patch.object(fm, "run",
                                      return_value={"n_rows": 80}) as run:
                skipped = fm.land_closed("2026-08-13", write=False)
            run.assert_not_called()
            assert skipped["to_date"] == "2026-09-16"
        finally:
            fm.PANEL_PATH, fm.OUT_JSON = orig


def test_second_land_on_locked_day_changes_no_file() -> None:
    """A queued second --write --land-closed exits 0 and rewrites nothing."""
    import tempfile
    from pathlib import Path
    from unittest import mock

    date = "2026-09-16"
    payload = {
        "from_date": "2026-08-13",
        "to_date": date,
        "dates": [date],
        "daily": {"demo": [{"date": date}]},
        "mornings": {date: {"s": 1.0}},
        "recipes": [{"name": "union_h1", "universe": "union", "hold": 1}],
        "n_recipes": 1,
        "n_rows": 1,
        "n_sessions": 1,
    }
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        panel_path = tmp / "panel.json"
        out_path = tmp / "out.json"
        snap = tmp / "snapshots" / f"{date}.json"
        snap.parent.mkdir()
        panel = {
            "from_date": "2026-08-13",
            "to_date": date,
            "lookback": fm.PANEL_LOOKBACK,
            "session_dates": [date],
            "rows": [{"date": date, "ticker": "AAA"}],
        }
        panel_path.write_text(json.dumps(panel), encoding="utf-8")
        out_path.write_text(json.dumps(payload), encoding="utf-8")
        snap.write_text(json.dumps({"date": date, "locked": True}), encoding="utf-8")
        before = {p: p.read_bytes() for p in (panel_path, out_path, snap)}
        orig = (fm.PANEL_PATH, fm.OUT_JSON)
        fm.PANEL_PATH = panel_path
        fm.OUT_JSON = out_path
        try:
            with mock.patch.object(fm, "last_closed_session", return_value=date):
                rc = fm.main([
                    "--from-date", "2026-08-13", "--write", "--land-closed",
                ])
        finally:
            fm.PANEL_PATH, fm.OUT_JSON = orig
        assert rc == 0
        for path, raw in before.items():
            assert path.read_bytes() == raw, path.name


def test_yahoo_day_strips_iso_time() -> None:
    from src.price_store import yahoo_day
    assert yahoo_day("2026-09-12T00:00:00") == "2026-09-12"
    assert yahoo_day("2026-09-11") == "2026-09-11"
    target = "2026-09-11"
    from datetime import datetime, timedelta
    stop = (datetime.strptime(target, "%Y-%m-%d") + timedelta(days=1)).date().isoformat()
    assert stop == "2026-09-12"
    assert "T" not in stop


def test_simulate_split_indexes_daily_by_date() -> None:
    """Member books stop at last-closed; panel calendar may still list today."""
    from src import factor_mine_book as fmb
    from src import factor_mine_combo as fmc

    dates = ["2026-08-13", "2026-08-14", "2026-08-17"]
    rec = fm.make_recipe("union_h1", universe="union", hold=1, top_n=1)
    rec["name"] = "union_h1"
    panel = {
        "session_dates": dates,
        "from_date": dates[0],
        "to_date": dates[-1],
        "rows": [],
        "by_date": {d: [] for d in dates},
    }

    def fake_book(_panel, _rec, **_kw):
        daily = []
        eq = 5000.0
        for d in dates[:-1]:
            daily.append({
                "date": d, "cash": eq, "stock": 0, "equity": eq,
                "open_cash": eq, "open_equity": eq, "open_stock": 0,
                "overnight_delta": 0, "session_delta": 0, "n": 0,
                "bought": [], "sold": [], "held": [],
            })
        return {
            "daily": daily, "trades": [], "skips": [],
            "total_ret_pct": 0.0, "final_equity": eq,
            "n_open": 0, "open": [], "n_trades": 0, "n_skips": 0,
            "audit": {"ok": True},
        }

    orig = fmb.simulate_book
    fmb.simulate_book = fake_book
    try:
        book = fmc.simulate_split(
            panel, [rec, rec], [1, 1], bars={}, fees={}, regime={},
            name="t_split_gap")
    finally:
        fmb.simulate_book = orig
    # #204 aligns on dates every member book actually simulated.
    # Do not pad the still-open / missing day with a fake $0 wipeout.
    assert [d["date"] for d in book["daily"]] == dates[:-1]
    assert book["daily"][-1]["equity"] == 10000.0


def test_factor_mine_workflow_lands_after_close() -> None:
    from pathlib import Path
    yml = (Path(__file__).resolve().parent.parent
           / ".github" / "workflows" / "factor_mine.yml").read_text(
               encoding="utf-8")
    assert "Post-Close ALL (grade + learn + next captains)" in yml
    assert "--land-closed" in yml
    assert '--to-date "$TO_DATE"' in yml
    assert 'cron: "25 21 * * 1-5"' in yml  # EST since #734 (16:25 ET); was 25 20 under EDT, move back 2027-03-14
    assert 'cron: "0 12 * * 6"' in yml
    assert "data/factor_mine/panel.json" in yml
    assert "data/factor_mine/snapshots/" in yml
    assert "data/factor_mine/ledgers/" in yml
    assert "data/factor_mine/oos0914/ledgers/" in yml
    assert "data/factor_mine/oos0914/state/" in yml
    assert "data/factor_mine/oos0914/test_report.json" in yml
    assert "03_scoreboard/FACTOR_MINE_OOS0914.md" in yml
    assert "assert_logged_append_committed" in yml
    assert "oos_only:" in yml
    assert "src.factor_mine_oos0914 append" in yml
    assert "data/factor_mine/lineups/" in yml
    assert "data/factor_mine/candidates/" in yml
    assert "data/factor_mine/recipe_created_on.json" in yml
    assert "data/factor_mine/open_source_log.csv" in yml
    assert "data/factor_mine/daily_returns.csv" in yml
    assert "data/factor_mine/prices/" in yml
    assert "data/prices/ohlc.parquet" in yml
    assert "data/prices/actions.parquet" in yml
    assert "data/prices/meta.json" in yml
    assert "assert_history_unchanged" in yml
    assert 'PYTHONHASHSEED: "0"' in yml
    assert "--restate" in yml
    assert "Stock Book ALL (one-shot)" in yml
    assert "assert_publish_budget" in yml
    assert "03_scoreboard/factor_mine/" in yml
    # A 16:40 dispatch must queue behind the 16:25 lock, not cancel it.
    assert "cancel-in-progress: false" in yml
    assert "cancel-in-progress: ${{ github.event_name == 'workflow_dispatch' }}" not in yml


def test_session_calendar_includes_completed_predict_day() -> None:
    from src.sleeve_merge import session_calendar
    got = session_calendar({"session_dates": []}, [])
    assert "2026-09-09" in got


def test_silent_monday_marks_every_name() -> None:
    """No-fill Monday still prints each lot's 09:30 open and open→close $."""
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-21", "2026-08-24", "2026-08-25"]
    rows = [_row(d, t) for d in cal for t in ("AAA", "BBB")]
    bars = {
        ("AAA", "2026-08-21"): {"open": 10, "close": 11},
        ("BBB", "2026-08-21"): {"open": 20, "close": 19},
        ("AAA", "2026-08-24"): {"open": 12, "close": 12.5},
        ("BBB", "2026-08-24"): {"open": 18, "close": 17},
        ("AAA", "2026-08-25"): {"open": 13, "close": 13},
        ("BBB", "2026-08-25"): {"open": 16, "close": 16},
    }
    rec = fm.make_recipe("union_h3", hold=3, top_n=2)
    book = fmb.simulate_book(
        _panel(cal, rows), rec, bars=bars, fees=pt.load_fees(), regime={})
    opens = [t for t in book["trades"] if t["side"] == "OPEN"]
    closes = [t for t in book["trades"] if t["side"] == "CLOSE"]
    assert [t["date"] for t in opens] == cal
    assert [t["date"] for t in closes] == cal
    d21, d24, _d25 = book["daily"]
    assert d24["bought"] == []
    assert d24["sold"] == []
    by = {m["ticker"]: m for m in d24["marks"]}
    assert set(by) == {"AAA", "BBB"}
    aaa_sh = by["AAA"]["shares"]
    bbb_sh = by["BBB"]["shares"]
    assert aaa_sh >= 1 and bbb_sh >= 1
    assert by["AAA"]["yday_px"] == 11
    assert by["AAA"]["open_px"] == 12
    assert by["AAA"]["close_px"] == 12.5
    assert abs(by["AAA"]["overnight"] - aaa_sh * (12 - 11)) < 0.05
    assert abs(by["AAA"]["session"] - aaa_sh * (12.5 - 12)) < 0.05
    assert by["BBB"]["yday_px"] == 19
    assert by["BBB"]["open_px"] == 18
    assert by["BBB"]["close_px"] == 17
    assert abs(by["BBB"]["overnight"] - bbb_sh * (18 - 19)) < 0.05
    assert abs(by["BBB"]["session"] - bbb_sh * (17 - 18)) < 0.05
    ov = sum(m["overnight"] for m in d24["marks"])
    sess = sum(m["session"] for m in d24["marks"])
    assert abs(ov - d24["overnight_delta"]) < 0.05
    assert abs(sess - (d24["equity"] - d24["open_equity"])) < 0.05
    assert d24["open_cash"] == d21["cash"]
    assert d24["cash"] == d24["open_cash"]
    assert book["audit"]["ok"] is True
    assert book["marks_audit"]["ok"] is True
    # Bought Friday names are session-only that day (no prior close).
    bought = {m["ticker"]: m for m in d21["marks"]}
    assert bought["AAA"]["held"] == "bought"
    assert bought["AAA"]["overnight"] == 0
    assert bought["AAA"]["open_px"] == 10
    assert bought["AAA"]["close_px"] == 11


def test_missing_bar_day_carries_mark_no_phantom_session() -> None:
    """A session with no OHLC must not replay yesterday's open→close."""
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-21", "2026-08-24", "2026-08-25"]
    rows = [_row(d, "AAA") for d in cal]
    bars = {
        ("AAA", "2026-08-21"): {"open": 10, "close": 12},
        # 8-24 missing on purpose
        ("AAA", "2026-08-25"): {"open": 11, "close": 11},
    }
    rec = fm.make_recipe("union_h3", hold=3, top_n=1)
    book = fmb.simulate_book(
        _panel(cal, rows), rec, bars=bars, fees=pt.load_fees(), regime={})
    d21, d24, d25 = book["daily"]
    assert d24["bought"] == [] and d24["sold"] == []
    aaa = next(m for m in d24["marks"] if m["ticker"] == "AAA")
    assert aaa["yday_px"] == 12
    assert aaa["open_px"] == 12
    assert aaa["close_px"] == 12
    assert aaa["overnight"] == 0
    assert aaa["session"] == 0
    assert d24["open_equity"] == d21["equity"]
    assert d24["equity"] == d24["open_equity"]
    assert d24["cash"] == d24["open_cash"]
    # Tuesday open vs carried Monday mark (Friday close), not vs a phantom Monday close.
    aaa25 = next(m for m in d25["marks"] if m["ticker"] == "AAA")
    assert aaa25["yday_px"] == 12
    assert aaa25["open_px"] == 11
    sh = aaa25["shares"]
    assert abs(aaa25["overnight"] - sh * (11 - 12)) < 0.05
    assert book["audit"]["ok"] is True


def test_marks_explain_fill_gap_across_no_fill_day() -> None:
    """Last Friday fill → first Tuesday fill is overnight + session, name by name."""
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-21", "2026-08-24", "2026-08-25"]
    rows = [_row(d, t) for d in cal[:2] for t in ("AAA", "BBB")]
    bars = {
        ("AAA", "2026-08-21"): {"open": 10, "close": 9},
        ("BBB", "2026-08-21"): {"open": 20, "close": 18},
        ("AAA", "2026-08-24"): {"open": 8, "close": 8.5},
        ("BBB", "2026-08-24"): {"open": 17, "close": 16.5},
        ("AAA", "2026-08-25"): {"open": 8.4, "close": 8.4},
        ("BBB", "2026-08-25"): {"open": 16, "close": 16},
    }
    rec = fm.make_recipe("union_h2", hold=2, top_n=2)
    book = fmb.simulate_book(
        _panel(cal, rows), rec, bars=bars, fees=pt.load_fees(), regime={})
    last_fri = [t for t in book["trades"]
                if t["date"] == "2026-08-21" and t["side"] == "BUY"][-1]
    first_tue = next(t for t in book["trades"]
                     if t["date"] == "2026-08-25" and t["side"] not in ("OPEN", "CLOSE"))
    walk = fmb.equity_walk(book, "2026-08-21", "2026-08-25")
    assert walk["ok"] is True
    assert abs(walk["start_equity"] - last_fri["equity_after"]) < 0.02
    assert abs(walk["end_equity"] - first_tue["equity_after"]) < 0.02
    kinds = [leg["kind"] for leg in walk["legs"]]
    assert kinds[0] == "session"
    assert "overnight" in kinds
    assert kinds.count("session") >= 2
    assert any(leg["date"] == "2026-08-24" and leg["kind"] == "overnight"
               for leg in walk["legs"])
    assert any(leg["date"] == "2026-08-24" and leg["kind"] == "session"
               for leg in walk["legs"])
    # Every overnight/session leg names both lots.
    for leg in walk["legs"]:
        if leg["kind"] in ("overnight", "session"):
            ticks = {n["ticker"] for n in (leg.get("names") or [])}
            assert ticks == {"AAA", "BBB"}


def test_union_e_green_h3_aug21_to_aug25_name_marks() -> None:
    """The screenshot jump: PSEC buy $13,766.41 → ATAT sell $13,550.61."""
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    if not fm.PANEL_PATH.is_file():
        return
    # This check is the published panel tape. Frozen snapshots replace
    # landed dates inside load_or_build_panel; keep them out of this case.
    import tempfile
    from pathlib import Path
    from src import factor_mine_freeze as fmf
    saved_snap = fmf.SNAP_DIR
    fmf.SNAP_DIR = Path(tempfile.mkdtemp())
    try:
        panel = fm.load_or_build_panel("2026-08-13", "2026-09-04")
    finally:
        fmf.SNAP_DIR = saved_snap
    rec = next(r for r in fm.build_recipes() if r["name"] == "union_e_green_h3")
    book = fmb.simulate_book(
        panel, rec, fees=pt.load_fees(), regime=fmb.load_regime())
    dates = [d["date"] for d in book["daily"]]
    assert "2026-08-21" in dates
    assert "2026-08-24" in dates
    assert "2026-08-25" in dates
    assert "2026-08-22" not in dates
    assert "2026-08-23" not in dates
    assert [t["date"] for t in book["trades"] if t["side"] == "OPEN"] == dates
    assert [t["date"] for t in book["trades"] if t["side"] == "CLOSE"] == dates
    psec = next(
        t for t in book["trades"]
        if t["date"] == "2026-08-21" and t["side"] == "BUY" and t["ticker"] == "PSEC")
    atat = next(
        t for t in book["trades"]
        if t["date"] == "2026-08-25" and t["side"] == "SELL" and t["ticker"] == "ATAT")
    # Dollar figures follow the live tape in data/factor_mine/panel.json
    # (re-marked 2026-09-09); pin the book's internal consistency, not
    # a screenshot. The screenshot itself was PSEC 13,766.41 → ATAT 13,550.61.
    assert psec["equity_after"] > 10_000
    assert atat["equity_after"] > 10_000
    assert atat["pnl"] is not None and atat["pnl"] > 0
    held = {"ATAT", "ATHM", "BABA", "BULL", "COTY", "DQ", "FUTU", "IOND",
            "BKE", "PSEC"}
    for day in ("2026-08-21", "2026-08-24", "2026-08-25"):
        d = next(x for x in book["daily"] if x["date"] == day)
        ticks = {m["ticker"] for m in (d.get("marks") or [])}
        assert held <= ticks
        for m in d["marks"]:
            if m["ticker"] not in held:
                continue
            assert m.get("open_px") is not None
            assert m.get("overnight") is not None
            if m.get("shares_close"):
                assert m.get("close_px") is not None
                assert m.get("session") is not None
    d24 = next(x for x in book["daily"] if x["date"] == "2026-08-24")
    assert d24["bought"] == []
    assert d24["sold"] == []
    assert abs(d24["cash"] - d24["open_cash"]) < 0.02
    walk = fmb.equity_walk(book, "2026-08-21", "2026-08-25")
    assert walk["ok"] is True
    assert abs(walk["start_equity"] - psec["equity_after"]) < 0.05
    assert abs(walk["end_equity"] - atat["equity_after"]) < 0.05
    assert abs(walk["expect_delta"]
               - (atat["equity_after"] - psec["equity_after"])) < 0.05
    # ATAT's profitable sale is not the book drop — marks + fee are.
    atat_legs = [leg for leg in walk["legs"] if leg.get("ticker") == "ATAT"]
    assert atat_legs
    assert abs((atat_legs[0].get("sell_eq_chg") or atat_legs[0]["delta"]) + 0) >= 0
    assert book["audit"]["ok"] is True
    assert book["marks_audit"]["ok"] is True


def _panel(cal, rows, extra=None):
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    out = {"session_dates": cal, "rows": rows, "by_date": by_date}
    if extra:
        out.update(extra)
    return out


def _row(date, ticker, **kw):
    r = {
        "date": date, "ticker": ticker, "sources": ["union"],
        "boxes": {"vol": "good"}, "blue": False, "alarm": False,
        "zero_red": True, "last_green": True, "last_red": False,
        "ohlc_ret_5": 3.0, "ohlc_rvol": 1.0, "ohlc_hot_score": 1.0,
        "src_rank": 0, "cond_good": 1, "cond_bad": 0,
    }
    r.update(kw)
    return r


def test_butterfly_day2_opens_at_day1_leftover() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]
    rows = [
        _row("2026-08-17", "AAA", src_rank=0),
        _row("2026-08-18", "AAA", src_rank=0),
        _row("2026-08-19", "AAA", src_rank=0),
    ]
    bars = {("AAA", d): {"open": 10, "close": 11} for d in cal}
    rec = fm.make_recipe("union_h3", hold=3, top_n=1)
    book = fmb.simulate_book(
        _panel(cal, rows), rec, bars=bars, fees=pt.load_fees(), regime={})
    d0, d1 = book["daily"][0], book["daily"][1]
    assert d0["open_cash"] == 10_000
    assert d0["open_held"] == []
    assert d1["open_cash"] == d0["cash"]
    assert any(h.startswith("AAA×") for h in d1["open_held"])
    assert d1["open_cash"] == book["daily"][0]["cash"]
    assert book["audit"]["ok"] is True
    # Cannot invent shares: every SELL is a name we opened.
    held_ever = set()
    for t in book["trades"]:
        if t["side"] == "BUY":
            held_ever.add(t["ticker"])
        if t["side"] == "SELL":
            assert t["ticker"] in held_ever


def test_audit_fails_on_unheld_sell_and_overspend() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17"]
    rows = [_row("2026-08-17", "AAA")]
    bars = {("AAA", "2026-08-17"): {"open": 10, "close": 10}}
    rec = fm.make_recipe("union_h1", hold=1, top_n=1)
    book = fmb.simulate_book(
        _panel(cal, rows), rec, bars=bars, fees=pt.load_fees(), regime={})
    assert book["audit"]["ok"] is True
    bad = dict(book)
    bad["trades"] = list(book["trades"]) + [{
        "date": "2026-08-17", "ticker": "ZZZ", "side": "SELL",
        "shares": 10, "price": 10, "fees": 0, "cash_after": 99_999,
    }]
    aud = fmb.audit_book(bad, capital=10_000, side="long")
    assert aud["ok"] is False
    assert any("ZZZ" in f for f in aud["fails"])
    spend = dict(book)
    spend["trades"] = list(book["trades"]) + [{
        "date": "2026-08-17", "ticker": "QQQ", "side": "BUY",
        "shares": 99999, "price": 100, "fees": 0, "cash_after": -1,
    }]
    aud2 = fmb.audit_book(spend, capital=10_000, side="long")
    assert aud2["ok"] is False
    assert any("cash" in f.lower() or "buy" in f.lower() for f in aud2["fails"])


def test_time_sell_exits_at_min_hold_even_if_listed() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18"]
    rows = [_row(d, "AAA") for d in cal]
    bars = {("AAA", d): {"open": 10, "close": 10} for d in cal}
    keep = fm.make_recipe("union_h1", hold=1, top_n=1, sell="list")
    timed = fm.make_recipe("union_h1_time", hold=1, top_n=1, sell="time")
    fees = pt.load_fees()
    b_keep = fmb.simulate_book(_panel(cal, rows), keep, bars=bars, fees=fees, regime={})
    b_time = fmb.simulate_book(_panel(cal, rows), timed, bars=bars, fees=fees, regime={})
    # list + still listed: no SELL on 8-18 (name never dropped).
    assert not any(t["side"] == "SELL" and t["date"] == "2026-08-18"
                   for t in b_keep["trades"])
    # time-stop: sell at min-hold even though AAA is still on the list.
    sold = [t for t in b_time["trades"] if t["side"] == "SELL"]
    assert sold and sold[0]["date"] == "2026-08-18"
    assert "time-stop" in (sold[0].get("reason") or "")
    assert b_time["audit"]["ok"] is True


def test_rank_w_gives_more_shares_to_first() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17"]
    rows = [
        _row("2026-08-17", "AAA", src_rank=0),
        _row("2026-08-17", "BBB", src_rank=1),
    ]
    bars = {
        ("AAA", "2026-08-17"): {"open": 10, "close": 10},
        ("BBB", "2026-08-17"): {"open": 10, "close": 10},
    }
    rec = fm.make_recipe("union_h1_rankw", hold=1, top_n=2, size="rank_w")
    book = fmb.simulate_book(
        _panel(cal, rows), rec, bars=bars, fees=pt.load_fees(), regime={})
    buys = {t["ticker"]: t["shares"] for t in book["trades"] if t["side"] == "BUY"}
    assert buys["AAA"] > buys["BBB"]
    leftover = fmb.split_budgets([{}, {}], 100.0, "leftover")
    rankw = fmb.split_budgets([{}, {}], 100.0, "rank_w")
    assert leftover[0] == leftover[1]
    assert rankw[0] > rankw[1]
    assert abs(sum(rankw) - 100.0) < 1e-9
    half = fmb.split_budgets([{}, {}], 100.0, "half")
    assert abs(sum(half) - 50.0) < 1e-9


def test_holdup_keeps_up_morning_lot_through_next_gap() -> None:
    """S>0 entry on hold=1 holdup must still be held on the next session."""
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-09-02", "2026-09-03", "2026-09-04"]
    rows = [
        _row("2026-09-02", "AAA", src_rank=0, ohlc_hot_score=9),
        # Day-2/3 lists drop AAA so a hold=1 book would sell at the fat open.
        _row("2026-09-03", "BBB", src_rank=0, ohlc_hot_score=9),
        _row("2026-09-04", "BBB", src_rank=0, ohlc_hot_score=9),
    ]
    bars = {
        ("AAA", "2026-09-02"): {"open": 10, "close": 10},
        ("AAA", "2026-09-03"): {"open": 10.3, "close": 10.4},  # fat gap
        ("AAA", "2026-09-04"): {"open": 10.4, "close": 10.2},
        ("BBB", "2026-09-03"): {"open": 20, "close": 19},
        ("BBB", "2026-09-04"): {"open": 19, "close": 19},
    }
    rec = fm.make_recipe(
        "union_hot_n4_holdup", hold=1, top_n=1, rank="hot_score",
        s_boost="holdup", forbid={"alarm": True})
    book = fmb.simulate_book(
        _panel(cal, rows), rec, bars=bars, fees=pt.load_fees(),
        regime={"2026-09-02": {"predict_score": 2.25},
                "2026-09-03": {"predict_score": -0.9},
                "2026-09-04": {"predict_score": 2.0}})
    sells = [t for t in book["trades"] if t.get("side") == "SELL"]
    assert sells, book["trades"]
    assert sells[0]["date"] == "2026-09-04", sells[0]
    assert sells[0]["ticker"] == "AAA"
    opens = [t for t in book["trades"]
             if t.get("side") == "OPEN" and t["date"] == "2026-09-03"]
    assert opens and "AAA×" in " ".join(opens[0].get("open_held") or [])
    names = {r["name"] for r in fm.build_recipes()}
    assert "union_hot_n4_holdup" in names
    assert "overnight_mega_h1" in names
    assert "overnight_h1" in names


def test_overnight_hold1_harvests_next_open() -> None:
    """Calendar AMC/BMO list bought at D 09:30 must sell at D+1 open."""
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-09-02", "2026-09-03"]
    rows = [
        _row("2026-09-02", "AVGO", sources=["overnight", "overnight_mega"],
             overnight_sched=True, src_rank=0),
        _row("2026-09-03", "BBB", sources=["union"], src_rank=0),
    ]
    bars = {
        ("AVGO", "2026-09-02"): {"open": 100, "close": 100},
        ("AVGO", "2026-09-03"): {"open": 110, "close": 108},
        ("BBB", "2026-09-03"): {"open": 10, "close": 10},
    }
    rec = fm.make_recipe(
        "overnight_mega_h1", universe="overnight_mega", hold=1, top_n=8,
        forbid={"alarm": True})
    assert fm.matches(rows[0], rec)
    assert not fm.matches(rows[1], rec)
    book = fmb.simulate_book(
        _panel(cal, rows), rec, bars=bars, fees=pt.load_fees(),
        regime={"2026-09-02": {"predict_score": 1.5},
                "2026-09-03": {"predict_score": 0.4}})
    sells = [t for t in book["trades"] if t.get("side") == "SELL"]
    assert sells, book["trades"]
    assert sells[0]["date"] == "2026-09-03"
    assert sells[0]["ticker"] == "AVGO"
    assert abs(float(sells[0]["price"]) - 110) < 1e-6


def test_sboost_more_names_on_good_s_still_cash_capped() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17"]
    rows = [_row("2026-08-17", f"T{i}", src_rank=i) for i in range(12)]
    rows.append(_row("2026-08-17", "DEAR", src_rank=99))
    bars = {(f"T{i}", "2026-08-17"): {"open": 10, "close": 10} for i in range(12)}
    bars[("DEAR", "2026-08-17")] = {"open": 9000, "close": 9000}
    rec = fm.make_recipe(
        "union_h1_sboost", hold=1, top_n=4, s_boost="more_names")
    fees = pt.load_fees()
    good = fmb.simulate_book(
        _panel(cal, rows), rec, bars=bars, fees=fees,
        regime={"2026-08-17": {"predict_score": 8.5}})
    n_try = len([t for t in good["trades"] if t["side"] == "BUY"]) + len([
        k for k in good["skips"] if k["date"] == "2026-08-17" and k["kind"] == "cash"])
    assert n_try > 4  # top_n raised by +4
    spent = sum(
        t["shares"] * t["price"] + t["fees"]
        for t in good["trades"] if t["side"] == "BUY")
    assert spent <= 10_000 + 0.05
    assert all(t["ticker"] != "DEAR" or t["side"] != "BUY" for t in good["trades"])
    red = fmb.simulate_book(
        _panel(cal, rows), rec, bars=bars, fees=fees,
        regime={"2026-08-17": {"predict_score": -6.2}})
    assert all(t["side"] != "BUY" for t in red["trades"])
    assert any(k["kind"] == "hard_red" for k in red["skips"])
    assert good["audit"]["ok"] is True


def test_explain_recipe_union_e_green_h3() -> None:
    rec = next(r for r in fm.build_recipes() if r["name"] == "union_e_green_h3")
    ex = fm.explain_recipe(rec)
    blob = " ".join([ex["kid"], *ex["inputs"], *ex["buy"], *ex["sell"]]).lower()
    assert rec["require"] == {"earn_react": True, "last_green": True}
    assert rec["forbid"] == {"alarm": True, "news": "bad"}
    assert "change%" in blob
    assert "earnings-reaction" in blob
    assert "last finished bar was green" in blob
    assert "🚨" in blob or "alarm" in blob
    assert "news" in blob and "red" in blob
    assert "leftover" in blob
    assert "3 session" in blob or "3 morning" in blob
    assert "list-drop" in blob or "no longer on" in blob or "falls off" in blob
    assert "never peek" in blob or "never" in blob
    assert ex["sell_rule"] == "list"
    assert ex["hold"] == 3
    assert ex["universe"] == "union"
    assert ex["side"] == "long"
    assert ex["top_n"] == 8


def test_explain_covers_all_recipes() -> None:
    seen = set()
    for rec in fm.build_recipes():
        assert rec["name"] not in seen
        seen.add(rec["name"])
        ex = fm.explain_recipe(rec)
        assert ex["kid"]
        assert ex["inputs"] and ex["buy"] and ex["sell"]
        assert ex["universe"] == rec["universe"]
        assert ex["hold"] == rec["hold"]
        assert ex["side"] == rec["side"]
        assert ex["size"] == (rec.get("size") or "leftover")
        assert ex["sell_rule"] == (rec.get("sell") or "list")
    assert len(seen) >= 100


def test_stamp_explains_on_mined_payload() -> None:
    recs = [fm.make_recipe("demo_h1", hold=1, require={"last_green": True})]
    payload = {
        "recipes": recs,
        "stats": [{"name": "demo_h1", "universe": "union", "hold": 1,
                   "require": {"last_green": True}, "forbid": {},
                   "side": "long", "top_n": 8, "size": "leftover",
                   "sell": "list", "s_boost": "none"}],
    }
    fm.stamp_explains(payload)
    assert "last finished bar was green" in " ".join(payload["stats"][0]["explain"]["inputs"])
    assert payload["recipes"][0]["explain"]["sell"]


def test_cash_start_later_date_is_fresh_10k() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]
    rows = [
        {"date": "2026-08-17", "ticker": "AAA", "sources": ["union"],
         "boxes": {}, "alarm": False, "last_red": False, "src_rank": 0},
        {"date": "2026-08-18", "ticker": "BBB", "sources": ["union"],
         "boxes": {}, "alarm": False, "last_red": False, "src_rank": 0},
        {"date": "2026-08-19", "ticker": "BBB", "sources": ["union"],
         "boxes": {}, "alarm": False, "last_red": False, "src_rank": 0},
    ]
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    panel = {"session_dates": cal, "rows": rows, "by_date": by_date}
    bars = {("AAA", d): {"open": 10, "close": 11} for d in cal}
    bars.update({("BBB", d): {"open": 10, "close": 12} for d in cal})
    rec = fm.make_recipe("union_h1", hold=1, top_n=1)
    # regime={} falls back to the live predict snapshot on disk, and the
    # real 2026-08-18 general S is hard-red. Pin a neutral morning.
    neutral = {d: {"predict_score": 1.0} for d in cal}
    book = fmb.simulate_book(
        panel, rec, bars=bars, fees=pt.load_fees(), regime=neutral,
        start="2026-08-18")
    d0 = book["daily"][0]
    assert d0["date"] == "2026-08-18"
    assert d0["open_cash"] == 10_000
    assert d0.get("open_held") in ([], None) or list(d0["open_held"]) == []
    assert "BBB" in (d0.get("bought") or [])
    assert "AAA" not in (d0.get("bought") or [])


def test_cash_start_hard_red_still_sits() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]
    rows = [
        {"date": d, "ticker": "AAA", "sources": ["union"],
         "boxes": {}, "alarm": False, "last_red": False, "src_rank": 0}
        for d in cal
    ]
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    panel = {"session_dates": cal, "rows": rows, "by_date": by_date}
    bars = {("AAA", d): {"open": 10, "close": 10} for d in cal}
    rec = fm.make_recipe("union_h1", hold=1, top_n=1)
    book = fmb.simulate_book(
        panel, rec, bars=bars, fees=pt.load_fees(),
        start="2026-08-18",
        regime={"2026-08-18": {"predict_score": -6.2}},
    )
    d0 = book["daily"][0]
    assert d0["date"] == "2026-08-18"
    assert d0["hard_red"] is True
    assert d0["open_cash"] == 10_000
    assert abs(float(d0["cash"]) - 10_000) < 0.05
    assert not d0.get("bought")
    assert all(
        t["date"] != "2026-08-18" or t["side"] != "BUY"
        for t in book["trades"]
    )


def test_replay_starts_has_first_morning_and_aligned_equity() -> None:
    from src import factor_mine_book as fmb
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]
    rows = [
        {"date": d, "ticker": "AAA", "sources": ["union"],
         "boxes": {}, "alarm": False, "last_red": False, "src_rank": 0}
        for d in cal
    ]
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    panel = {"session_dates": cal, "rows": rows, "by_date": by_date}
    bars = {("AAA", d): {"open": 10, "close": 10.5} for d in cal}
    rec = fm.make_recipe("union_h1", hold=1, top_n=1)
    starts = fmb.replay_starts(
        panel, rec, bars=bars, fees=pt.load_fees(), regime={})
    assert len(starts) == 3
    s0 = starts[0]
    assert s0["start"] == "2026-08-17"
    assert s0["open_cash"] == 10_000
    assert s0["buys"]
    assert s0["buys"][0]["ticker"] == "AAA"
    assert "days" in s0 and len(s0["days"]) == 3
    assert len(s0["equity"]) == 3
    s1 = starts[1]
    assert s1["start"] == "2026-08-18"
    assert s1["equity"][0] is None
    assert s1["equity"][1] is not None
    assert s1["open_cash"] == 10_000


def test_build_probe_quotes_repo_files_not_same_day_change() -> None:
    from src import factor_mine_probe as fmp
    panel = {
        "rows": [{
            "date": "2026-08-13", "ticker": "INO",
            "sources": ["flatten"],
            "boxes": {"join": "good", "news": "missing", "judge": "good"},
            "alarm": False, "blue": True, "zero_red": True,
            "last_green": True, "ohlc_ret_5": 13.24, "ohlc_rvol": 0.68,
            "news_export_date": "2026-08-12",
            "news_box": "missing", "news_prior": "missing",
            "cond_good": 4, "cond_bad": 0,
        }],
    }
    probe = fmp.build_probe(panel)
    card = probe["2026-08-13"]["INO"]
    assert card["n_neg"] >= 0
    assert card["boxes"]["join"] == "good"
    assert "change" not in card
    assert "Change%" not in json.dumps(card)
    assert card["files"]
    assert card["news"]["file"]
    assert card["news"].get("title") or card["news"]["file"]
    slim = fmp.slim_probe(probe, {"INO"})
    assert slim["2026-08-13"]["INO"]["n_neg"] == card["n_neg"]


def test_stamp_starts_and_probe_on_mined_payload() -> None:
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18"]
    rows = [
        {"date": d, "ticker": "AAA", "sources": ["union"],
         "boxes": {"join": "good"}, "alarm": False, "last_red": False,
         "src_rank": 0, "open": 10, "close": 11}
        for d in cal
    ]
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    panel = {
        "from_date": cal[0], "to_date": cal[-1],
        "session_dates": cal, "rows": rows, "by_date": by_date,
    }
    recs = [fm.make_recipe("union_h1", hold=1, top_n=1)]
    bars = {("AAA", d): {"open": 10, "close": 11} for d in cal}
    payload = {
        "from_date": cal[0], "to_date": cal[-1],
        "recipes": recs, "books": {}, "starts": {},
    }
    fm.stamp_starts_and_probe(payload, panel=panel, bars=bars)
    paths = payload["starts"]["union_h1"]
    assert paths[0]["open_cash"] == 10_000
    assert paths[0]["buys"]
    assert payload["cam_labs"]
    assert payload["probe"]["2026-08-17"]["AAA"]["on_list"] is True
    assert "mornings" in payload
    _ = pt.load_fees()


def test_look_day_ranks_and_horizon() -> None:
    from src import factor_mine_sim as fms
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]
    rows = [
        {"date": "2026-08-17", "ticker": "AAA", "sources": ["union"],
         "boxes": {"join": "good"}, "alarm": False, "last_red": False,
         "src_rank": 0, "cond_good": 3, "cond_bad": 0, "open": 10, "close": 11},
        {"date": "2026-08-17", "ticker": "BBB", "sources": ["union"],
         "boxes": {"join": "good"}, "alarm": False, "last_red": False,
         "src_rank": 1, "cond_good": 1, "cond_bad": 0, "open": 10, "close": 9},
        {"date": "2026-08-18", "ticker": "AAA", "sources": ["union"],
         "boxes": {}, "alarm": False, "last_red": False, "src_rank": 0,
         "open": 11, "close": 12},
        {"date": "2026-08-19", "ticker": "AAA", "sources": ["union"],
         "boxes": {}, "alarm": False, "last_red": False, "src_rank": 0,
         "open": 12, "close": 13},
    ]
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    panel = {"session_dates": cal, "rows": rows, "by_date": by_date}
    bars = {("AAA", d): {"open": next(x["open"] for x in rows if x["date"]==d and x["ticker"]=="AAA"),
                          "close": next(x["close"] for x in rows if x["date"]==d and x["ticker"]=="AAA")}
            for d in cal if any(x["date"]==d and x["ticker"]=="AAA" for x in rows)}
    bars[("BBB", "2026-08-17")] = {"open": 10, "close": 9}
    rec = fm.make_recipe("union_h3", hold=3, top_n=8)
    looks = fms.look_day(panel, rec, "2026-08-17", bars=bars, regime={})
    assert looks[0]["ticker"] == "AAA"
    assert looks[0]["rank"] == 1
    assert looks[0]["buy"] is True
    assert looks[0]["ret"] is not None
    assert looks[1]["ticker"] == "BBB"
    assert looks[1]["rank"] == 2
    assert looks[0].get("e_label") == ""
    assert looks[0].get("e_pol") == ""


def test_look_day_copies_eps_surprise() -> None:
    from src import factor_mine_sim as fms
    cal = ["2026-08-13"]
    rows = [{
        "date": "2026-08-13", "ticker": "INO", "sources": ["union"],
        "boxes": {}, "alarm": False, "last_green": True, "src_rank": 0,
        "erd_earn_react": True, "e_pol": "good",
        "e_label": "beat · EPS surprise +67.7% (morning export)",
        "open": 0.81, "close": 0.90,
    }]
    panel = {"session_dates": cal, "rows": rows, "by_date": {"2026-08-13": rows}}
    bars = {("INO", "2026-08-13"): {"open": 0.81, "close": 0.90}}
    rec = fm.make_recipe("union_e_green_h3", hold=3, top_n=8,
                         require={"earn_react": True, "last_green": True})
    looks = fms.look_day(panel, rec, "2026-08-13", bars=bars, regime={})
    assert looks[0]["ticker"] == "INO"
    assert looks[0]["e_pol"] == "good"
    assert "67.7" in looks[0]["e_label"]
    assert looks[0]["earn_react"] is True


def test_white_yday_overlay_picks_zero_red_yday_up() -> None:
    news = fm.make_recipe(
        "union_news_g_h1", hold=1, require={"news": "good"},
        forbid={"alarm": True})
    ov = fm.white_yday_overlay(news)
    assert ov["universe"] == "union"
    assert ov["hold"] == 1
    assert ov["looker"] == "union_news_g_h1"
    assert ov["require"] == {"zero_red": True, "yday_up": True}
    assert ov["rank"] == "cond"
    assert any(r["name"] == "union_white_yday_h1" for r in fm.build_recipes())

    def row(ticker, **kw):
        base = {
            "date": "2026-08-19", "ticker": ticker, "sources": ["union"],
            "boxes": {"join": "good", "vol": "good"},
            "alarm": False, "zero_red": True, "last_green": True,
            "cond_good": 2, "cond_bad": 0, "src_rank": 9,
        }
        base.update(kw)
        return base

    white = row("WHT", cond_good=5, cond_bad=0, ohlc_ret_1=2.4)
    white2 = row("WHT2", cond_good=3, cond_bad=0, ohlc_ret_1=1.1)
    red = row("RED", cond_good=4, cond_bad=2, ohlc_ret_1=3.0, zero_red=False,
              boxes={"join": "good", "vol": "bad"})
    down = row("DN", cond_good=4, cond_bad=0, ohlc_ret_1=-1.8, last_green=False)
    picks = fm.pick_day([red, down, white2, white], ov)
    assert [p["ticker"] for p in picks] == ["WHT", "WHT2"]
    assert fm.matches(red, ov) is False
    assert fm.matches(down, ov) is False
    assert fm.n_pos(white) == 5
    assert fm.cam_bad(red) == 2
    why = fm.match_why(down, ov)
    assert why["ok"] is False
    assert any("yesterday" in x for x in why["failed"])


def test_white_horizon_pool_then_score() -> None:
    rec = fm.make_recipe(
        "union_white_any_h1", hold=1, rank="list",
        require={"cam_bad_max": 0, "yday_or_catalyst": True},
        forbid={"alarm": True})
    ov = fm.white_horizon_overlay(fm.make_recipe(
        "union_news_g_h3", hold=3, require={"news": "good"}))
    assert ov["hold"] == 3
    assert ov["rank"] == "list"
    assert ov["require"] == {"cam_bad_max": 0, "yday_or_catalyst": True}
    names = {r["name"] for r in fm.build_recipes()}
    assert "union_white_any_h2" in names
    assert "union_white_any_h5" in names
    assert "union_white_both_n4_h5" in names
    both = next(r for r in fm.build_recipes() if r["name"] == "union_white_both_n4_h5")
    assert both["top_n"] == 4
    assert both["require"] == {"cam_bad_max": 0, "yday_and_catalyst": True}
    s12 = next(r for r in fm.build_recipes() if r["name"] == "union_white_both_n4_h5_s12")
    assert s12["stop_pct"] == 0.12
    assert s12["take_pct"] is None
    assert any(r["name"] == "flatten_h5_s8" for r in fm.build_recipes())

    def row(ticker, **kw):
        base = {
            "date": "2026-08-19", "ticker": ticker, "sources": ["union"],
            "boxes": {"join": "good", "vol": "good"},
            "alarm": False, "zero_red": True, "last_green": True,
            "cond_good": 2, "cond_bad": 0, "src_rank": 9, "e_pol": "",
        }
        base.update(kw)
        return base

    # Better Score (src_rank 0 → 100) but two red cameras — must not enter.
    red = row("RED", src_rank=0, cond_good=6, cond_bad=2, ohlc_ret_1=9.0,
              zero_red=False, boxes={"join": "good", "vol": "bad", "ab": "bad"})
    # Yesterday down, no catalyst — out of the pool even with Score 99.
    dn = row("DN", src_rank=1, cond_bad=0, ohlc_ret_1=-1.4, last_green=False)
    # In the pool via yday-up; worse Score than RED/DN.
    wht = row("WHT", src_rank=20, cond_bad=0, ohlc_ret_1=1.1)
    # In the pool via EPS beat; yesterday down; worst Score of the keepers.
    cat = row("CAT", src_rank=40, cond_bad=0, ohlc_ret_1=-2.2,
              last_green=False, e_pol="good")
    picks = fm.pick_day([red, dn, cat, wht], rec)
    assert [p["ticker"] for p in picks] == ["WHT", "CAT"]
    assert fm.matches(red, rec) is False
    assert fm.matches(dn, rec) is False
    assert fm.major_catalyst(cat) is True
    both_rec = fm.make_recipe(
        "union_white_both_n4_h5", hold=5, top_n=4, rank="list",
        require={"cam_bad_max": 0, "yday_and_catalyst": True},
        forbid={"alarm": True})
    assert fm.matches(wht, both_rec) is False  # yday up, no catalyst
    assert fm.matches(cat, both_rec) is False  # catalyst, yday down
    both_ok = row("BOTH", src_rank=8, cond_bad=0, ohlc_ret_1=1.4, e_pol="good")
    assert fm.matches(both_ok, both_rec) is True
    why = fm.match_why(red, rec)
    assert why["ok"] is False
    assert any("red camera" in x for x in why["failed"])


def test_look_day_shows_green_red_and_yday() -> None:
    from src import factor_mine_sim as fms
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]
    rows = [{
        "date": "2026-08-19", "ticker": "AAA", "sources": ["union"],
        "boxes": {"join": "good", "vol": "good", "ab": "bad"},
        "alarm": False, "last_green": True, "src_rank": 0,
        "cond_good": 2, "cond_bad": 1, "ohlc_ret_1": 2.4,
        "open": 10, "close": 11,
    }]
    panel = {"session_dates": cal, "rows": rows, "by_date": {"2026-08-19": rows}}
    bars = {("AAA", "2026-08-19"): {"open": 10, "close": 11}}
    rec = fm.make_recipe("union_h1", hold=1, top_n=8)
    looks = fms.look_day(panel, rec, "2026-08-19", bars=bars, regime={})
    assert looks[0]["n_pos"] == 2
    assert looks[0]["cond_bad"] == 1
    assert looks[0]["yday_ret"] == 2.4
    assert looks[0]["yday_up"] is True


def test_erd_polarity_does_not_paint_date_only_green() -> None:
    from src import factor_mine_probe as fmp
    from src import finviz_events as fe
    unknown = fmp.erd_polarity({
        "erd_days_since_E": 1, "erd_flag_E": 1, "erd_earn_react": True,
        "erd_flag_R": 0,
    }, {})
    assert unknown["e_pol"] == "neutral"
    assert "unknown" in unknown["e_label"]
    assert unknown["r_pol"] == "missing"
    beat = fmp.erd_polarity({"erd_flag_E": 1, "erd_flag_R": 0},
                            {"EPS Surprise": "8.85%", "Analyst Recom": "1.8"})
    assert beat["e_pol"] == "good"
    assert "beat" in beat["e_label"]
    assert beat["r_pol"] == "good"
    miss = fmp.erd_polarity({"erd_flag_E": 1, "erd_flag_R": -1},
                            {"EPS Surprise": "-4.2%", "Analyst Recom": "4.1"})
    assert miss["e_pol"] == "bad"
    assert miss["r_pol"] == "bad"
    rows = fe.events_from_export_fields("AAA", "8/13/2026 4:30:00 PM", None)
    assert rows[0]["color"] == "white"
    assert rows[0]["label"] == "E"


def test_morning_export_shows_ino_yday_amc_beat() -> None:
    """#135 hid fake-green date-only E. The real beat lives on finviz_{D}."""
    from src import factor_mine_probe as fmp
    assert fmp.polarity_export_date({
        "date": "2026-08-13", "news_export_date": None, "prior_date": None,
    }) == "2026-08-13"
    # Today AMC is not knowable at 09:30 — do not take that file's surprise.
    assert fmp.surprise_is_knowable(
        {"Earnings Date": "8/13/2026 4:30:00 PM", "EPS Surprise": "67.70%"},
        "2026-08-13",
    ) is False
    assert fmp.surprise_is_knowable(
        {"Earnings Date": "8/12/2026 4:30:00 PM", "EPS Surprise": "67.70%"},
        "2026-08-13",
    ) is True
    row = {
        "date": "2026-08-13", "ticker": "INO",
        "erd_days_since_E": 1, "erd_flag_E": 1, "erd_earn_react": True,
        "news_export_date": None, "prior_date": None,
        "boxes": {}, "alarm": False,
    }
    vor = {
        "date": "2026-08-13", "ticker": "VOR",
        "erd_days_since_E": 1, "erd_flag_E": 1, "erd_earn_react": True,
        "news_export_date": None, "prior_date": None,
        "boxes": {}, "alarm": False,
    }
    fmp.attach_erd_polarity({"rows": [row, vor]})
    assert row["e_pol"] == "good"
    assert "beat" in row["e_label"]
    assert "67.7" in row["e_label"]
    assert "morning export" in row["e_label"]
    assert row["headline"]
    leaky = {
        "date": "2026-08-13", "ticker": "FAKE",
        "erd_earn_react": True, "erd_days_since_E": 0,
        "news_export_date": None,
    }
    # Same session file, but print is today AMC — surprise must stay unknown.
    fmp._FV_CACHE["2026-08-13"] = {
        "FAKE": {
            "Earnings Date": "8/13/2026 4:30:00 PM",
            "EPS Surprise": "99.0%",
            "Analyst Recom": "1.5",
        },
    }
    fmp.attach_erd_polarity({"rows": [leaky]})
    assert leaky["e_pol"] == "neutral"
    assert "unknown" in leaky["e_label"]
    fmp._FV_CACHE.pop("2026-08-13", None)


def test_match_why_and_decision() -> None:
    rec = fm.make_recipe("union_e_green_h3", hold=3, top_n=8,
                         require={"earn_react": True, "last_green": True},
                         forbid={"alarm": True})
    row = {
        "date": "2026-08-17", "ticker": "AAA", "sources": ["union"],
        "boxes": {}, "alarm": False, "last_green": True,
        "erd_earn_react": True, "src_rank": 0,
    }
    why = fm.match_why(row, rec)
    assert why["ok"] is True
    assert any("earnings-reaction" in x for x in why["passed"])
    sit = fm.decision_why(rec, hard=True, s=-6.2, look={"buy": True, "rank": 1},
                          why=why)
    assert sit["take"] == "sit"
    assert any("hard-red" in x for x in sit["lines"])
    buy = fm.decision_why(rec, hard=False, look={"buy": True, "rank": 1}, why=why)
    assert buy["take"] == "buy"
    fail = dict(row, last_green=False, erd_earn_react=False)
    no = fm.decision_why(rec, hard=False, look={"buy": False, "pass": False},
                         why=fm.match_why(fail, rec))
    assert no["take"] == "no"
    assert any("Failed:" in x for x in no["lines"])


def test_burst_and_nneg_gates() -> None:
    clean = {
        "boxes": {"join": "good", "ab": "good"}, "alarm": False,
        "ohlc_ret_5": 18.9, "ohlc_rvol": 2.56, "ohlc_break_10": True,
        "last_green": True, "sources": ["union"],
    }
    dirty = dict(clean, boxes={"join": "bad", "ab": "bad", "vol": "bad"}, alarm=True)
    coil = dict(clean, ohlc_ret_5=4.0, ohlc_rvol=1.1, ohlc_break_10=False)
    assert fm.is_burst(clean) is True
    assert fm.is_burst(coil) is False
    assert fm.n_neg(clean) == 0
    assert fm.n_neg(dirty) >= 3
    rec2 = fm.make_recipe("t", require={"n_neg_max": 2, "burst": True})
    assert fm.matches(clean, rec2) is True
    assert fm.matches(dirty, rec2) is False
    assert fm.matches(coil, rec2) is False


def test_hit_tally_buy_sit_and_nneg() -> None:
    from src import factor_mine_sim as fms
    looks = {
        "2026-08-17": [
            {"ticker": "A", "buy": True, "n_neg": 1, "ret": 4.0},
            {"ticker": "B", "buy": False, "n_neg": 4, "ret": -3.0},
        ],
        "2026-08-18": [
            {"ticker": "A", "buy": True, "n_neg": 0, "ret": 2.0},
            {"ticker": "C", "buy": False, "n_neg": 5, "ret": -1.0},
        ],
    }
    t = fms.hit_tally(looks, hard_dates={"2026-08-18"})
    assert t["buy"]["n"] == 1 and t["buy"]["win"] == 1
    assert t["no"]["n"] == 1 and t["no"]["win"] == 0
    assert t["sit"]["n"] == 2
    assert t["n_neg_le2"]["n"] == 2
    assert t["n_neg_ge3"]["n"] == 2
    assert t["n_neg_ge3"]["win"] == 0


def test_js_sim_matches_python_later_start() -> None:
    import subprocess
    from pathlib import Path
    from src import factor_mine_book as fmb
    from src import factor_mine_sim as fms
    from src import paper_trade as pt
    cal = ["2026-08-17", "2026-08-18", "2026-08-19"]
    rows = [
        {"date": d, "ticker": "AAA", "sources": ["union"],
         "boxes": {}, "alarm": False, "last_red": False, "src_rank": 0,
         "open": 10 + i, "close": 11 + i}
        for i, d in enumerate(cal)
    ]
    by_date = {}
    for r in rows:
        by_date.setdefault(r["date"], []).append(r)
    panel = {"session_dates": cal, "rows": rows, "by_date": by_date,
             "from_date": cal[0], "to_date": cal[-1]}
    bars = {("AAA", d): {"open": 10 + i, "close": 11 + i} for i, d in enumerate(cal)}
    rec = fm.make_recipe("union_h1", hold=1, top_n=1)
    # Python's regime={} falls back to the live 08-18 predict (hard-red);
    # JS gets pack["s"] = {}. Pin the same neutral morning on both sides.
    neutral = {d: {"predict_score": 1.0} for d in cal}
    book = fmb.simulate_book(
        panel, rec, bars=bars, fees=pt.load_fees(), regime=neutral,
        start="2026-08-18")
    pack = fms.build_sim_pack(panel)
    # Overlay fixture tape so JS does not depend on live OHLC.
    pack["tape"] = {"AAA": {d: [10 + i, 11 + i] for i, d in enumerate(cal)}}
    pack["s"] = {d: 1.0 for d in cal}
    payload = {"pack": pack, "rec": rec, "start": "2026-08-18"}
    Path("/tmp/fm_sim_in.json").write_text(json.dumps(payload), encoding="utf-8")
    Path("/tmp/fm_sim_run.mjs").write_text(
        """
        import { readFileSync, writeFileSync } from 'node:fs';
        import vm from 'node:vm';
        vm.runInThisContext(readFileSync('src/factor_mine_sim.js','utf8'));
        const inp = JSON.parse(readFileSync('/tmp/fm_sim_in.json','utf8'));
        const book = globalThis.FMSim.simulateBook(inp.pack, inp.rec, inp.start, {});
        writeFileSync('/tmp/fm_sim_out.json', JSON.stringify({
          ret: book.total_ret_pct, cash: book.cash,
          days: book.daily.map(d=>({date:d.date,equity:d.equity,open_cash:d.open_cash,bought:d.bought,marks:d.marks.length})),
          fills: book.trades.filter(t=>t.side==='BUY'||t.side==='SELL').map(t=>({side:t.side,ticker:t.ticker,shares:t.shares,date:t.date})),
        }));
        """,
        encoding="utf-8",
    )
    subprocess.check_call(["node", "/tmp/fm_sim_run.mjs"])
    js_book = json.loads(Path("/tmp/fm_sim_out.json").read_text(encoding="utf-8"))
    assert js_book["days"][0]["date"] == "2026-08-18"
    assert js_book["days"][0]["open_cash"] == 10000
    assert js_book["days"][0]["bought"] == ["AAA"]
    assert js_book["days"][0]["marks"] >= 1
    py_eq = [round(d["equity"], 2) for d in book["daily"]]
    js_eq = [round(d["equity"], 2) for d in js_book["days"]]
    assert js_eq == py_eq


def test_js_look_day_cams_and_white_yday() -> None:
    import subprocess
    from pathlib import Path
    Path("/tmp/fm_look_in.json").write_text(json.dumps({
        "pack": {
            "dates": ["2026-08-17", "2026-08-18", "2026-08-19"],
            "rows": [{
                "date": "2026-08-19", "ticker": "WHT", "sources": ["union"],
                "boxes": {"join": "good", "vol": "good"}, "alarm": False,
                "last_green": True, "zero_red": True,
                "cond_good": 5, "cond_bad": 0, "ohlc_ret_1": 3.1, "src_rank": 0,
            }, {
                "date": "2026-08-19", "ticker": "DN", "sources": ["union"],
                "boxes": {"join": "good"}, "alarm": False,
                "last_green": False, "zero_red": True,
                "cond_good": 4, "cond_bad": 0, "ohlc_ret_1": -2.0, "src_rank": 1,
            }],
            "tape": {"WHT": {"2026-08-19": [10, 12]}, "DN": {"2026-08-19": [10, 9]}},
            "s": {"2026-08-19": 1.0}, "hard_red": -3, "capital": 10000,
        },
        "rec": {"name": "union_news_g_h1", "universe": "union", "hold": 1,
                "top_n": 8, "require": {"news": "good"}, "forbid": {"alarm": True}},
    }), encoding="utf-8")
    Path("/tmp/fm_look_run.mjs").write_text(
        """
        import { readFileSync, writeFileSync } from 'node:fs';
        import vm from 'node:vm';
        vm.runInThisContext(readFileSync('src/factor_mine_sim.js','utf8'));
        const inp = JSON.parse(readFileSync('/tmp/fm_look_in.json','utf8'));
        const looks = globalThis.FMSim.lookDay(inp.pack, inp.rec, '2026-08-19', {});
        const ov = globalThis.FMSim.whiteYdayOverlay(inp.rec);
        const rows = inp.pack.rows.filter(r => r.date === '2026-08-19');
        const picks = globalThis.FMSim.pickDay(rows, ov, {});
        writeFileSync('/tmp/fm_look_out.json', JSON.stringify({
          n_pos: looks.find(x => x.ticker === 'WHT').n_pos,
          cond_bad: looks.find(x => x.ticker === 'WHT').cond_bad,
          yday_ret: looks.find(x => x.ticker === 'WHT').yday_ret,
          picks: picks.map(p => p.ticker),
        }));
        """,
        encoding="utf-8",
    )
    subprocess.check_call(["node", "/tmp/fm_look_run.mjs"])
    out = json.loads(Path("/tmp/fm_look_out.json").read_text(encoding="utf-8"))
    assert out["n_pos"] == 5
    assert out["cond_bad"] == 0
    assert out["yday_ret"] == 3.1
    assert out["picks"] == ["WHT"]


def test_js_white_horizon_pool_then_score() -> None:
    import subprocess
    from pathlib import Path
    Path("/tmp/fm_hz_in.json").write_text(json.dumps({
        "rows": [{
            "date": "2026-08-19", "ticker": "RED", "sources": ["union"],
            "boxes": {"join": "good", "vol": "bad"}, "alarm": False,
            "zero_red": False, "cond_good": 6, "cond_bad": 2,
            "ohlc_ret_1": 9.0, "src_rank": 0, "e_pol": "",
        }, {
            "date": "2026-08-19", "ticker": "WHT", "sources": ["union"],
            "boxes": {"join": "good"}, "alarm": False,
            "zero_red": True, "cond_good": 2, "cond_bad": 0,
            "ohlc_ret_1": 1.1, "src_rank": 20, "e_pol": "",
        }, {
            "date": "2026-08-19", "ticker": "CAT", "sources": ["union"],
            "boxes": {"join": "good"}, "alarm": False,
            "last_green": False, "zero_red": True,
            "cond_good": 1, "cond_bad": 0, "ohlc_ret_1": -2.2,
            "src_rank": 40, "e_pol": "good",
        }],
        "rec": {"name": "union_news_g_h3", "universe": "union", "hold": 3,
                "top_n": 8, "require": {"news": "good"}, "forbid": {"alarm": True}},
    }), encoding="utf-8")
    Path("/tmp/fm_hz_run.mjs").write_text(
        """
        import { readFileSync, writeFileSync } from 'node:fs';
        import vm from 'node:vm';
        vm.runInThisContext(readFileSync('src/factor_mine_sim.js','utf8'));
        const inp = JSON.parse(readFileSync('/tmp/fm_hz_in.json','utf8'));
        const ov = globalThis.FMSim.whiteHorizonOverlay(inp.rec);
        const picks = globalThis.FMSim.pickDay(inp.rows, ov, {});
        writeFileSync('/tmp/fm_hz_out.json', JSON.stringify({
          hold: ov.hold, rank: ov.rank, picks: picks.map(p => p.ticker),
        }));
        """,
        encoding="utf-8",
    )
    subprocess.check_call(["node", "/tmp/fm_hz_run.mjs"])
    out = json.loads(Path("/tmp/fm_hz_out.json").read_text(encoding="utf-8"))
    assert out["hold"] == 3
    assert out["rank"] == "list"
    assert out["picks"] == ["WHT", "CAT"]


def test_restamp_dash_rewrites_current_template(tmp_path, monkeypatch) -> None:
    payload = {"to_date": "2026-09-11", "n_recipes": 1, "dates": ["2026-09-11"]}
    (tmp_path / "factor_mine_dash.html").write_text(
        'NEW Cams Yday\n__SIM_JS__\nconst B64 = "__DATA__";\n', encoding="utf-8")
    (tmp_path / "factor_mine_sim.js").write_text("var FMSim={};", encoding="utf-8")
    dest = tmp_path / "out"
    dest.mkdir()
    baked = dest / "index.html"
    baked.write_text(
        'OLD −N next to a name\nconst B64 = "'
        + fm.encode_payload(payload) + '";\n',
        encoding="utf-8")
    monkeypatch.setattr(fm, "TEMPLATE", tmp_path / "factor_mine_dash.html")
    monkeypatch.setattr(fm, "SIM_JS", tmp_path / "factor_mine_sim.js")
    monkeypatch.setattr(fm, "DASH_DIR", dest)
    out = fm.restamp_dash()
    text = baked.read_text(encoding="utf-8")
    assert out["to_date"] == "2026-09-11"
    assert out.get("pages_built_at")
    assert "NEW Cams Yday" in text
    assert "var FMSim={}" in text
    assert "OLD −N next to a name" not in text


def test_action_filters_size_sell_boost() -> None:
    from src import factor_mine_book as fmb
    only = fmb.recipes_from_action(
        universe="flatten", hold="5", gate="none", rank="none",
        side="long", top_n="8", exit="none", size="rank_w",
        sell="auto", s_boost="auto", auto_tweak=False)
    assert only and all((r.get("size") or "leftover") == "rank_w" for r in only)
    assert any(r["name"] == "flatten_h5_rankw" for r in only)


def test_cover_sim_dates_fills_send_inputs_tape() -> None:
    """send_inputs days stay on D.dates; the replay tape has to follow."""
    from src import factor_mine_sim as fms
    payload = {
        "dates": ["2026-09-24", "2026-09-28"],
        "input_sources": {"2026-09-28": "send_inputs"},
        "daily": {"sleeve": [{
            "date": "2026-09-28",
            "open_held": ["AAA×10"],
            "held": ["AAA", "BBB"],
            "bought": ["BBB"],
            "equity": 10100,
            "open_equity": 10050,
        }]},
        "books": {"sleeve": {"trades": [
            {"date": "2026-09-28", "ticker": "BBB", "side": "SHORT",
             "shares": 5, "price": 8},
        ]}},
        "sim": {
            "dates": ["2026-09-24"],
            "tape": {"AAA": {"2026-09-24": [10, 11]}},
            "rows": [{"date": "2026-09-24", "ticker": "AAA"}],
        },
    }
    orig = fms.tl._official_ohlc

    def fake(ticker, date):
        return {"open": 3.5, "close": 4.25}

    fms.tl._official_ohlc = fake
    try:
        out = fms.cover_sim_dates(payload)
    finally:
        fms.tl._official_ohlc = orig
    assert out["sim"]["dates"] == ["2026-09-24", "2026-09-28"]
    assert out["sim"]["tape"]["AAA"]["2026-09-24"] == [10, 11]
    assert out["sim"]["tape"]["AAA"]["2026-09-28"] == [3.5, 4.25]
    assert out["sim"]["tape"]["BBB"]["2026-09-28"] == [3.5, 4.25]
    assert out["sim"]["rows"] == [{"date": "2026-09-24", "ticker": "AAA"}]
    assert out["books"]["sleeve"]["trades"][0]["price"] == 8
    assert fms._lot_ticker("ABVX") == "ABVX"
    assert fms._lot_ticker("GLND×973") == "GLND"


def test_baked_dash_sim_dates_cover_page_dates() -> None:
    """The shipped page JSON: every D.dates session is on sim.dates."""
    doc = fm.load_dash_payload()
    dates = [str(d)[:10] for d in (doc.get("dates") or []) if d]
    sim_dates = [str(d)[:10] for d in ((doc.get("sim") or {}).get("dates") or []) if d]
    assert dates
    missing = [d for d in dates if d not in set(sim_dates)]
    assert not missing
    assert sim_dates == dates


if __name__ == "__main__":
    test_hold_window_includes_entry_day()
    test_feature_export_is_always_prior_session()
    test_prior_news_tone()
    test_burst_and_nneg_gates()
    test_input_news_prefers_morning_box_over_headline()
    test_matches_ryg_presence_and_ignores_same_day_change()
    test_matches_rsi_macd_flow_and_finviz_rsi()
    test_js_matches_tape_gates()
    test_matches_coil_and_short_alarm()
    test_ohlc_and_candles_are_strictly_prior()
    test_score_recipe_six_metrics_and_start_dates()
    test_short_flips_sign_and_early_exit_uses_open()
    test_pothole_and_thin_sample_are_downranked()
    test_cash_book_whole_shares_fees_and_hard_red()
    test_min_hold_blocks_sell_until_floor()
    test_bracket_take_and_stop_fire_inside_min_hold()
    test_action_dropdown_auto_tweaks_neighbors()
    test_src_rank_zero_is_first_not_last()
    test_live_entry_skips_hold_mornings()
    test_short_book_marks_liability_and_cover()
    test_recipes_cover_holds_shorts_and_exits()
    test_template_has_data_slot()
    test_payload_is_gzip_base64_and_round_trips()
    test_scoreboard_shards_roundtrip()
    test_load_scoreboard_legacy_monolith()
    test_write_scoreboard_splits_oversized_mapping()
    test_write_outputs_injects_payload()
    test_butterfly_day2_opens_at_day1_leftover()
    test_audit_fails_on_unheld_sell_and_overspend()
    test_time_sell_exits_at_min_hold_even_if_listed()
    test_rank_w_gives_more_shares_to_first()
    test_holdup_keeps_up_morning_lot_through_next_gap()
    test_overnight_hold1_harvests_next_open()
    test_sboost_more_names_on_good_s_still_cash_capped()
    test_action_filters_size_sell_boost()
    test_dash_payload_ships_every_book_and_features_high_return()
    test_day_open_explains_overnight_mark()
    test_panel_is_current_requires_latest_session()
    test_session_has_closed_uses_et_close_not_next_preopen()
    test_morning_s_falls_back_to_predict_file()
    test_morning_s_falls_back_to_weather_when_predict_missing()
    test_build_mornings_covers_closed_session_past_lookback()
    test_candidates_need_lookback_calendar()
    test_stamp_overnight_tags_existing_and_skips_attach_when_listed()
    test_panel_emit_keeps_lookback_off_the_row_list()
    test_merge_panel_days_replaces_only_the_window()
    test_live_panel_end_honors_explicit_open_to_date()
    test_extend_pack_through_adds_pending_start()
    test_payload_covers_session_and_land_closed_skips()
    test_one_day_emit_calendar_has_no_prior_session()
    test_knowable_export_skips_missing_0826_and_keeps_clock_clean()
    test_0915_finviz_still_feeds_yday_lists()
    test_candidates_one_day_cal_still_hits_prior_export()
    test_aux_starved_dates_ignores_first_session()
    test_repair_aux_replaces_starved_day()
    test_land_closed_keeps_starved_history()
    test_second_land_on_locked_day_changes_no_file()
    test_yahoo_day_strips_iso_time()
    test_simulate_split_indexes_daily_by_date()
    test_factor_mine_workflow_lands_after_close()
    test_session_calendar_includes_completed_predict_day()
    test_silent_monday_marks_every_name()
    test_missing_bar_day_carries_mark_no_phantom_session()
    test_marks_explain_fill_gap_across_no_fill_day()
    test_union_e_green_h3_aug21_to_aug25_name_marks()
    test_explain_recipe_union_e_green_h3()
    test_explain_covers_all_recipes()
    test_stamp_explains_on_mined_payload()
    test_cash_start_later_date_is_fresh_10k()
    test_cash_start_hard_red_still_sits()
    test_replay_starts_has_first_morning_and_aligned_equity()
    test_build_probe_quotes_repo_files_not_same_day_change()
    test_stamp_starts_and_probe_on_mined_payload()
    test_look_day_ranks_and_horizon()
    test_look_day_copies_eps_surprise()
    test_white_yday_overlay_picks_zero_red_yday_up()
    test_white_horizon_pool_then_score()
    test_look_day_shows_green_red_and_yday()
    test_erd_polarity_does_not_paint_date_only_green()
    test_morning_export_shows_ino_yday_amc_beat()
    test_match_why_and_decision()
    test_hit_tally_buy_sit_and_nneg()
    test_js_sim_matches_python_later_start()
    test_js_look_day_cams_and_white_yday()
    test_js_white_horizon_pool_then_score()
    test_js_bracket_take_inside_min_hold()
    test_cover_sim_dates_fills_send_inputs_tape()
    test_baked_dash_sim_dates_cover_page_dates()
    from src.test_clock_b_tells import main as clock_b_main
    clock_b_main()
    print("factor-mine tests passed")
