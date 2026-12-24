"""Measure entry opportunities, independently of signal rules. Run with the project venv."""
import csv
from datetime import datetime
import json
from pathlib import Path

import duckdb
import numpy as np
from pyarrow.parquet import ParquetFile

from research.instruments import Instrument, expected_bars

OUT = Path(__file__).parent.resolve()
ROOT = OUT.parents[1]
RUN = ROOT / "runs" / "234348f8fba243919a26332f4a49b2f4"
SOURCE = ROOT / "data"


def write_table(name, rows):
    with (OUT / name).open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


def prior_window(mask, n):
    """Result j checks observations j through j+n-1 for an execution at j+n."""
    counts = np.r_[0, np.cumsum(~mask)]
    return counts[n:] == counts[:-n]


def schedule(start, end):
    return expected_bars(Instrument("AIP"), start=start, end=end, timeframe="15m", lookback=62)


def load_sources(manifest):
    with duckdb.connect(str(SOURCE / "metadata/catalog.duckdb"), read_only=True) as db:
        records = db.execute("""
            SELECT symbol, timeframe, dataset_id, metadata_json FROM datasets
            WHERE provider = 'massive' AND timeframe IN ('15m','1d')
                AND (layer = 'raw' OR (active AND pipeline_id = ?))
        """, [manifest["pipeline_id"]]).fetchall()
    raw, output = {}, {}
    for symbol, tf, key, text in records:
        meta = json.loads(text)
        if meta["layer"] == "raw":
            raw[key] = meta
        else:
            assert (symbol, tf) not in output
            output[symbol, tf] = meta
    for symbol in manifest["requested_tickers"]:
        pair = {}
        for tf in ("15m", "1d"):
            processed = output[symbol, tf]
            parent_id, = processed["parent_ids"]
            parent = raw[parent_id]
            assert parent["request"]["symbol"] == symbol and parent["request"]["timeframe"] == tf
            assert not parent["quality"]["omitted_bars"] and not processed["quality"]["omitted_bars"]
            assert datetime.fromisoformat(processed["created_at"]) <= datetime.fromisoformat(manifest["as_of"])
            feed = manifest if tf == "15m" else manifest["additional_feeds"][tf]
            if symbol in feed["sources"]:
                assert [processed["dataset_id"]] == [x["dataset_id"] for x in feed["sources"][symbol]]
            pair[tf] = (parent, processed)
        yield symbol, pair


def observations(pair, grid):
    parent, output = pair
    with ParquetFile(SOURCE / parent["relative_path"]) as file:
        raw = file.read(columns=["timestamp"], use_threads=False)
    with ParquetFile(SOURCE / output["relative_path"]) as file:
        frame = file.read(columns=["timestamp", "volume"], use_threads=False)
    assert raw["timestamp"].equals(frame["timestamp"])
    labels = frame["timestamp"].to_numpy().astype("datetime64[ms]").astype("int64")
    assert (np.diff(labels) > 0).all()
    indices = np.searchsorted(labels, grid).clip(max=len(labels) - 1)
    present = labels[indices] == grid
    return present, present & (frame["volume"].to_numpy()[indices] > 0)


def millis(bars):
    return np.array([int(b.timestamp.timestamp()) * 1000 for b in bars])


def audit():
    manifest = json.loads((RUN / "manifest.json").read_bytes())
    assert manifest["lookbacks"] == {"15m": 62, "1d": 62} and manifest["fill_isolated_intraday_bars"]
    start, end = [datetime.fromisoformat(manifest[key]) for key in ("start", "end")]
    bars = schedule(start, end)
    days = expected_bars(Instrument("AIP"), start=start, end=end, timeframe="1d", lookback=62)
    dates = [b.open.date() for b in days[62:]]
    sessions = {date: i for i, date in enumerate(dates)}
    day_id = np.array([sessions[b.open.date()] for b in bars[62:]])
    first = np.r_[0, np.flatnonzero(np.diff(day_id)) + 1]
    regular = np.ones(len(day_id), dtype=bool)
    regular[first] = False  # No overnight signal entries.
    intraday, daily = millis(bars), millis(days[:-1])
    consecutive = np.array([a.close == b.open for a, b in zip(bars, bars[1:])])
    totals = {k: np.zeros(len(day_id), dtype=int) for k in ("saved", "real_only", "stretches")}
    per_day = {k: np.zeros(len(dates), dtype=int) for k in totals}
    rows = []
    daily_opens = {}
    for sym, pair in load_sources(manifest):
        present, positive = observations(pair["15m"], intraday)
        observed_days, _ = observations(pair["1d"], daily)
        daily_ready = prior_window(observed_days, 62)[day_id]
        can_fill = positive[62:] & regular
        real_only = can_fill & daily_ready & prior_window(present, 62)[:-1]
        bridges = np.zeros_like(present)
        bridges[1:-1] = (present[:-2] & ~present[1:-1] & present[2:]
                         & consecutive[:-1] & consecutive[1:])
        # An absent bar is only known to be isolated once its successor closes.
        # A decision must therefore use a real preceding bar. Current volume
        # can reject execution but never informs a signal or a ranking.
        complete = prior_window(present | bridges, 62)[:-1]
        ready = daily_ready & complete & present[61:-1]
        stretches = can_fill & ready
        saved = np.zeros_like(stretches)
        if sym in manifest["effective_starts"]:
            admitted = datetime.fromisoformat(manifest["effective_starts"][sym])
            saved = can_fill & (intraday[62:] >= int(admitted.timestamp()) * 1000)
            assert [b.timestamp.isoformat() for i, b in enumerate(bars) if bridges[i]] == manifest["synthetic_bars"].get(sym, [])
        assert not (real_only & ~stretches).any()
        counts = {}
        for k, slot in (("saved", saved), ("real_only", real_only), ("stretches", stretches)):
            totals[k] += slot
            seen = np.logical_or.reduceat(slot, first)
            per_day[k] += seen
            counts[k + "_sessions"] = int(seen.sum())
            counts[k + "_opens"] = int(slot.sum())
        daily_opens[sym] = tuple(np.add.reduceat(mask, first) for mask in (saved, stretches))
        ix = np.flatnonzero(stretches)
        def stamp(i):
            return bars[62 + int(i)].open.isoformat()
        last_valid = np.flatnonzero(positive[62:])
        rows.append(dict(
            ticker=sym, included_in_run=int(sym in manifest["effective_starts"]), **counts,
            first_possible_open_utc=stamp(ix[0]) if ix.size else "",
            last_possible_open_utc=stamp(ix[-1]) if ix.size else "",
            sessions_after_final_positive_volume=(
                len(dates) - 1 - int(day_id[last_valid[-1]]) if last_valid.size else len(dates)),
            missing_15m_in_test=int((~present[62:]).sum()),
            isolated_15m_in_test=int(bridges[62:].sum()),
            daily_sessions_ready=int(daily_ready[first].sum()),
            intraday_sessions_ready=int(np.logical_or.reduceat(can_fill & complete & present[61:-1], first).sum()),
            processed_15m_id=pair["15m"][1]["dataset_id"], processed_1d_id=pair["1d"][1]["dataset_id"],
        ))
    write_table("tickers.csv", rows)
    daily_rows = []
    for i, date in enumerate(dates):
        daily_rows.append(dict(session=date, **{k: int(per_day[k][i]) for k in per_day},
                               possible_opens_per_ticker=int((day_id == i).sum())-1))
    write_table("sessions.csv", daily_rows)
    for k in totals:
        print(k, "ever", sum(row[k + "_opens"] > 0 for row in rows), "ticker-opens", totals[k].sum(),
              "mean per open", totals[k][regular].mean(), "per session", per_day[k].mean(),
              "median per open", np.median(totals[k][regular]))
    print(len(dates), "sessions,", regular.sum(), "potential intraday opens per ticker")
    return daily_opens


if __name__ == "__main__":
    audit()
