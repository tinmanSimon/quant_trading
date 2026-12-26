"""Configure local backtests and present their results."""

from collections import Counter, defaultdict
from dataclasses import replace
from datetime import timedelta
from hashlib import sha256
import json

import polars as pl
import streamlit as st

from dashboard.backtest_tables import local_datasets, paged_table
from dashboard.charts import CHART_CONFIG, line_chart
from dashboard.components.decision_audit import order_evidence, rebalance_evidence
from dashboard.components.entry_decisions import ENTRY_REPORT_HELP, entry_policy, show_entry_decisions
from dashboard.components.listing_status import listing_dates
from dashboard.components.security_histories import (
    catalog_labels, dated_names, master_labels, period_labels, raw_universe, selected_master, show_periods,
    ticker_label, ticker_text,
)
from data_pipeline.exceptions import DataPipelineError
from dashboard.components.order_rejections import rejection_columns, show_rejections
from dashboard.components.research_mode import research_mode_control, show_research_mode
from dashboard.components.run_archive import run_downloads
from dashboard.components.simulation_results import simulation_snapshot_caption
from dashboard.components.source_controls import _date_fields, _provider_choice, _tickers
from dashboard.components.strategy_controls import strategy_controls
from dashboard.pages.processing import backtest_memory, pipeline_label
from research import PreflightError, Research, ResearchError, ResearchRun
from research.backtesting import ExecutionSettings
from research.backtesting.compare import strategy_name
from research.backtesting.native_backend import ENGINE_CHOICES
from research.backtesting.reporting import REPORT_MODES
from research.strategies import PortfolioStrategy, UnifiedStrategy, strategy_spec
from research.simulation.clock import completed_end
from dashboard.backtest_progress import BacktestProgressDisplay
from dashboard.return_columns import account_returns, completed_trade_returns, summary_returns
from dashboard.trade_summary import most_traded_tickers
from research.timeframes import BACKTEST_TIMEFRAMES, INTRADAY_DURATIONS


_ENGINE_LABELS = {"auto": "Auto", "python": "Python", "native": "Native (C++)"}
_REPORT_LABELS = {"full": "Full audit", "standard": "Standard", "research": "Research"}
_REPORT_HELP = {
    "full": "Save every order and all signal evidence.",
    "standard": "Save every order and keep signal evidence for executed orders only.",
    "research": "Keep executed orders and rejection totals by reason. Omit rejected rows and all signal evidence.",
}


def _show_profile(ui, manifest):
    if engine := manifest.get("execution_engine_used"):
        caption = f"Execution engine · {_ENGINE_LABELS.get(engine, engine)}"
        if requested := manifest.get("execution_engine"):
            caption += f" · Requested {_ENGINE_LABELS.get(requested, requested)}"
        if reason := manifest.get("engine_fallback"):
            caption += f" · {reason}"
        ui.caption(caption)
    if cache := manifest.get("snapshot_cache"):
        if not cache["enabled"]:
            ui.caption("Market snapshot cache off")
        elif cache["feeds"]:
            labels = {"hit": "reused", "built": "saved"}
            statuses = [f"{tf} {labels.get(feed['status'], feed['status'])}"
                        for tf, feed in cache["feeds"].items()]
            ui.caption("Market snapshots · " + " · ".join(statuses))
    profile = manifest.get("profile")
    if not profile:
        return
    with ui.expander("Backtest performance"):
        ui.caption(f"Planning {profile['planning_s']:,.2f} s · Validation {profile['validation_s']:,.2f} s · "
                   f"Execution {profile['execution_s']:,.2f} s · Main process peak "
                   f"{profile['peak_rss_bytes'] / 2**20:,.0f} MiB")
        ui.caption("Run times include worker setup and checkpoints through the start of final publication.")
        if account := manifest.get("account_profile"):
            times = account["seconds"]
            ui.write("Selected strategy")
            ui.dataframe(pl.DataFrame([{"Stage": stage.replace("_", " ").capitalize(), "Seconds": value}
                                       for stage, value in times.items()]).sort("Seconds", descending=True),
                         hide_index=True)
            ui.caption(f"Worker process peak {account['peak_rss_bytes'] / 2**20:,.0f} MiB. "
                       "This can include earlier work in the same process. Strategy times can overlap.")


def _short_account_caption():
    return ("Short entries reserve their entry notional and fees from available cash; sale proceeds stay locked until buyback. "
            "Borrow availability, borrow fees, and maintenance margin are not modeled. "
            "Losses can exceed the reserved amount and block new entries until cash recovers.")


def _gap_count(stamps):
    return stamps["count"] if isinstance(stamps, dict) else len(stamps)


def _show_entry_windows(manifest, key, ui, labels=None):
    windows = manifest["entry_windows"]
    feeds = {manifest["timeframe"]: manifest, **manifest.get("additional_feeds", {})}
    symbols = sorted(windows, key=lambda s: (windows[s], s))
    columns = {"ticker": [ticker_label(s, labels) for s in symbols], "Potential opens": [windows[s] for s in symbols]}
    for tf, feed in feeds.items():
        for field, title in (("unavailable_bars", "Missing"), ("synthetic_bars", "Filled"),
                             ("partial_bars", "Partial"), ("stale_closes", "Missing final 15m")):
            if field in feed:
                gaps = feed[field]
                columns[f"{title} · {tf}"] = [_gap_count(gaps.get(s, ())) for s in symbols]
    ui.caption("Potential opens have enough completed history and a tradable next bar. "
               "Counts precede strategy decisions. Missing and filled bars include warm-up after the first observation.")
    search = ui.text_input("Find a ticker", key=f"entry-window-filter-{key}").strip().upper()
    frame = pl.DataFrame(columns)
    if search:
        frame = frame.filter(pl.col("ticker").str.contains(search, literal=True))
    paged_table(ui, frame, key=f"entry-window-page-{key}", label="Data availability",
                column_config={"ticker": "Ticker"})


def _show_bar_coverage(manifest, ui):
    tickers = set(manifest["tickers"])
    status = "validated" if manifest.get("trade_valid_stretches") else "eligible"
    feeds = {manifest["timeframe"]: manifest, **manifest.get("additional_feeds", {})}

    def counts(field):
        affected = set()
        totals = Counter()
        for tf, feed in feeds.items():
            for ticker, stamps in feed.get(field, {}).items():
                count = _gap_count(stamps)
                if ticker in tickers and count:
                    affected.add(ticker)
                    totals[tf] += count
        return totals, len(affected)

    if manifest.get("trade_valid_stretches"):
        if "entry_windows" in manifest:
            ready = sum(manifest["entry_windows"].get(ticker, 0) > 0 for ticker in tickers)
            before = "filters and the rebalance schedule" if manifest.get("mode") == "portfolio" else "filters and signals"
            ui.caption(f"Tickers with at least one potential entry · {ready:,} of {len(tickers):,} validated. "
                       f"This requires enough history and a tradable next bar, before applying {before}.")
        missing, affected = counts("unavailable_bars")
        details = ", ".join(f"{count:,} on {tf}" for tf, count in missing.items()) or "0"
        ui.caption(f"Trading during valid stretches · {affected:,} validated "
                   f"{'ticker' if affected == 1 else 'tickers'} had gaps. "
                   f"Unavailable bars including warm-up · {details}. "
                   "During gaps, open positions use the last known price, which may be stale.")
        partial, affected = counts("partial_bars")
        if partial:
            stale, _ = counts("stale_closes")
            ui.caption(f"Partial signal bars · {partial.total():,} across {affected:,} "
                       f"{'ticker' if affected == 1 else 'tickers'} including warm-up. "
                       f"Of these, {stale.total():,} lacked the final 15m bar. They count toward indicator "
                       "history but cannot trigger a new signal. Empty intervals restart the affected history.")
    if manifest.get("fill_isolated_intraday_bars"):
        filled, affected = counts("synthetic_bars")
        ui.caption(f"Synthetic intraday bars including warm-up · {filled.total():,} across {affected:,} "
                   f"{status} {'ticker' if affected == 1 else 'tickers'}. "
                   "These bars use the previous close and zero volume. Orders cannot fill on them.")

    failed = defaultdict(set)
    for issue in manifest.get("ticker_errors", []):
        # Multi-feed errors carry the interval in a prefix. A missing or
        # unfamiliar prefix makes the whole ticker's combination uncertain.
        interval, _, detail = str(issue.get("message", "")).partition(" · ")
        failed[issue["ticker"]].add(interval if interval in feeds and detail.strip() else None)
    short_history = set(manifest.get("skipped_tickers", {})) - failed.keys()
    summary = [f"{status.title()} tickers · {len(tickers):,} of {len(manifest['requested_tickers']):,} requested."]
    if failed:
        groups = Counter()
        for intervals in failed.values():
            label = "on " + " and ".join(tf for tf in feeds if tf in intervals)
            if None in intervals:
                label = "with unclear intervals"
            elif len(intervals) == 1 and len(feeds) > 1:
                label += " only"
            groups[label] += 1
        details = ", ".join(f"{count:,} {label}" for label, count in groups.most_common())
        summary.append(f"Failed validation · {len(failed):,} ({details}).")
    if short_history:
        summary.append(f"Insufficient history · {len(short_history):,}.")
    if failed or short_history:
        ui.warning(" ".join(summary))
    else:
        ui.caption(summary[0])


def _show_strategy_ranking(run, ui):
    """Keep the original result index for drill-down, even when P&L reorders the rows."""
    ranking = summary_returns(run.comparison)
    if "max_drawdown" in ranking.columns:
        ranking = ranking.with_columns((100 * pl.col("max_drawdown")).alias("max_drawdown_pct"))
    indices = ranking["result_index"].to_list()
    labels = dict(zip(indices, ranking["strategy"]))
    winners = ranking.filter(pl.col("rank") == 1)["strategy"].to_list()
    ui.subheader("Strategy ranking")
    ui.metric("Highest total P&L", f"${ranking['total_pnl'][0]:,.2f}")
    ui.caption(("Leading strategy" if len(winners) == 1 else "Tied for first") + " · " + ", ".join(winners))
    ui.caption("Each strategy starts with its own account and the same initial capital. "
               "Total P&L is final equity less initial capital, including open positions and trading costs. "
               "Ranks use unrounded P&L. Equal results share a rank.")
    if details := run.manifest.get("strategy_runs"):
        ranking = ranking.with_columns(pl.Series("timeframe", [details[i]["timeframe"] for i in indices]))
        engines = [details[i].get("execution_engine_used") for i in indices]
        if len(set(engines)) > 1:
            ranking = ranking.with_columns(pl.Series("execution_engine_used", [
                _ENGINE_LABELS.get(engine, engine) for engine in engines]))
        stale = [len(details[i].get("stale_positions", {})) for i in indices]
        if any(stale):
            ranking = ranking.with_columns(pl.Series("stale_positions", stale))
            ui.warning("Some final account values use stale prices. Inspect those strategies for the last observed closes.")
    columns = {
        "rank": "Rank", "strategy": "Strategy", "timeframe": "Interval",
        "total_pnl": ui.column_config.NumberColumn("Total P&L ($)", format="$%.2f"),
        "total_return_pct": ui.column_config.NumberColumn("Return (%)", format="%.2f%%"),
        "final_equity": ui.column_config.NumberColumn("Final equity ($)", format="$%.2f"),
        "max_drawdown_pct": ui.column_config.NumberColumn("Max drawdown (%)", format="%.2f%%"),
        "trade_count": "Fills", "total_fees": ui.column_config.NumberColumn("Fees ($)", format="$%.2f"),
        **rejection_columns(ui),
        "execution_engine_used": "Engine", "stale_positions": "Stale positions",
    }
    ui.dataframe(ranking.select([c for c in columns if c in ranking.columns]),
                 hide_index=True, column_config=columns)
    if {"order_count", "rejected_order_count"} <= set(ranking.columns) and not ranking["order_count"].null_count():
        if total := ranking["order_count"].sum():
            rejected = ranking["rejected_order_count"].sum()
            ui.caption(f"All strategies · {rejected:,} of {total:,} orders rejected ({rejected / total:.2%}).")
    return ui.selectbox("Inspect result", indices, format_func=labels.__getitem__, key=f"result-{run.run_id}")


def _named_columns(frame, labels):
    """Translate display rows after portfolio grouping and pagination."""
    if not labels:
        return frame
    fields = {"ticker", "symbol", "message", "reason", "policy_reason", "signal_evidence"}
    return frame.with_columns(pl.Series(name, [ticker_text(value, labels) for value in frame[name]], dtype=pl.String)
                              for name in fields.intersection(frame.columns) if frame.schema[name] == pl.String)


def _show_result(run, *, ui=st):
    st = ui
    st.subheader(f"Run {run.run_id}")
    simulation_snapshot_caption(run.manifest, ui=st)
    if isinstance(run, ResearchRun):
        run_downloads(run, st)
    show_research_mode(run.manifest, ui=st)
    manifest = run.manifest
    histories = manifest.get("security_history", {})
    labels = period_labels(set(manifest.get("requested_tickers", manifest.get("tickers", ()))) | set(histories), {
        sid: [(p["start"], p["end"], p["ticker"]) for p in path] for sid, path in histories.items()
    })

    def label_trades(page):
        return _named_columns(dated_names(page, manifest), labels)

    if histories:
        with st.expander("Ticker history during this run"):
            st.dataframe([{"Security": ticker_label(sid, labels), "Ticker": p["ticker"], "From": p["start"],
                           "Through": p["end"], "Market": p["market"]}
                          for sid, periods in histories.items() for p in periods],
                         hide_index=True)
    batch = "rank" in run.comparison.columns and "result_index" in run.comparison.columns
    detail_key = run.run_id
    if batch:
        if stats := manifest.get("batch_execution"):
            backend = stats["backend"]
            if backend == "checkpoints":
                execution = "Recovered all strategies"
            elif backend == "sequential":
                execution = "Sequential"
            else:
                execution = f"{stats['workers']} {backend}"
            if stats.get("resumed"):
                execution += f" · Reused {stats['resumed']:,} completed strategies"
            if "minimum_workers" in stats:
                execution += f" · Memory limit reduced concurrency to {stats['minimum_workers']}"
            if stats["shared_alphas"]:
                st.caption(f"{execution} · Shared indicators {stats['shared_alphas']:,} · "
                           f"Series computed {stats['alpha_misses']:,} · Cache hits {stats['alpha_hits']:,}")
            else:
                status = "No matching indicators" if stats["share_alphas"] else "Indicator sharing off"
                st.caption(f"{execution} · {status}")
            if stats.get("shared_signals"):
                st.caption(f"Shared market rules {stats['shared_signals']:,} · Evaluations "
                           f"{stats['signal_misses']:,} · Reuses {stats['signal_hits']:,}")
            if reason := stats.get("fallback"):
                st.warning(f"Used local threads for this comparison. {reason}")
            if reason := stats.get("resume_unavailable"):
                st.warning(f"Checkpoint recovery was unavailable. {reason}")
        selected = _show_strategy_ranking(run, st)
        detail_key = f"{run.run_id}-{selected}"
        if details := manifest.get("strategy_runs"):
            overrides = details[selected]
            st.caption(f"Execution interval · {overrides['timeframe']}")
            warnings = [*manifest.get("warnings", []), *overrides.get("warnings", [])]
            # The primary feed's gap records cover the shared validation clock.
            manifest = {**manifest, **overrides, "timeframe": manifest["timeframe"], "warnings": warnings}
    _show_profile(st, manifest)
    if len(set(run.manifest.get("pipeline_ids", {}).values())) > 1:
        with st.expander("Processing pipelines used"):
            for tf in (*INTRADAY_DURATIONS, "1d"):
                if tf in manifest["pipeline_ids"]:
                    st.caption(f"{tf} · {manifest['pipeline_ids'][tf]}")
    show_coverage = manifest.get("trade_valid_stretches") or manifest.get("fill_isolated_intraday_bars")
    if show_coverage:
        if batch:
            st.caption("Gap counts include the shared warm-up for all strategies. "
                       "Potential entry counts use the selected strategy's own history requirements.")
        _show_bar_coverage(manifest, st)
    if stale := manifest.get("stale_positions"):
        st.warning(f"Open positions with stale prices at the end of the run · {len(stale):,}. "
                   "Final equity uses the last observed close for each of these positions.")
        values = pl.DataFrame([{"ticker": ticker_label(ticker, labels), **mark} for ticker, mark in stale.items()]).sort(
            "age_bars", descending=True,
        )
        paged_table(st, values, key=f"stale-positions-{detail_key}", label="Stale positions",
                    column_config={"ticker": "Ticker", "last_close_time": "Last observed close (UTC)",
                                   "age_bars": "Bars since close", "price": "Last price ($)",
                                   "market_value": st.column_config.NumberColumn("Signed market value ($)", format="%.2f")})
    warnings = manifest.get("warnings", [])
    if warnings:
        if any(item.get("code") == "early_close" for item in warnings):
            st.warning("Early-close sessions were handled with a shorter trading period. See warnings below.")
        else:
            st.warning("Review the backtest warnings and research assumptions below.")
        with st.expander("Backtest warnings", expanded=True):
            st.dataframe(_named_columns(pl.DataFrame(warnings, infer_schema_length=None), labels), hide_index=True)
    ticker_errors = manifest.get("ticker_errors", [])
    if ticker_errors:
        if not show_coverage:
            count = len({issue["ticker"] for issue in ticker_errors})
            st.warning(f"Skipped {count} problematic ticker(s). Results and capital allocation include only tickers that passed validation.")
        st.subheader("Skipped ticker errors")
        st.dataframe(_named_columns(pl.DataFrame(ticker_errors).select("ticker", "code", "message"), labels),
                     hide_index=True)
    if (manifest.get("research_mode", "strict") != "adjusted_price"
            and manifest.get("price_basis") == "processed_transformed_prices"):
        st.info("This run executes at transformed prices. Cash, trade sizes, and account values use those transformed price units.")
    return_caption = ("Cash-dividend adjustments are reflected in the price series; no additional dividend cash is credited."
                      if manifest.get("research_mode") == "adjusted_price"
                      else "Price returns exclude dividends.")
    inspected = [run.results[selected]] if batch else run.results
    if any("long_short" in result.metadata.get("account_model", "") for result in inspected):
        st.caption(_short_account_caption())
    st.caption("The strategy uses one shared cash account across all selected tickers. " + return_caption)
    if not batch:
        st.dataframe(_named_columns(summary_returns(run.comparison), labels), hide_index=True, column_config={
            "total_return_pct": st.column_config.NumberColumn("Total return (%)", format="%.2f%%"),
            **rejection_columns(st),
        })
        st.caption("Return and drawdown metrics are fractions: 0.10 means 10%.")
    ticker_summary = most_traded_tickers(inspected)
    if ticker_summary.height:
        st.subheader("Most traded tickers")
        if batch:
            ticker_summary = ticker_summary.drop("strategy")
        paged_table(st, ticker_summary, key=f"ticker-summary-page-{detail_key}", label="Ticker summary",
                    transform=label_trades,
                    column_config={
                        "completed_trades": st.column_config.NumberColumn("Completed trades", format="%d"),
                        "profit": st.column_config.NumberColumn("Profit ($)", format="$%.2f"),
                        "loss": st.column_config.NumberColumn("Loss ($)", format="$%.2f"),
                        "net_pnl": st.column_config.NumberColumn("Net P&L ($)", format="$%.2f"),
                    })
        st.caption("Counts completed trades once per entry/exit pair. Profit and loss include trading costs; "
                   "open positions are excluded. Different strategy configurations are summarized separately.")
    if (manifest.get("trade_valid_stretches") or manifest.get("skip_initial_missing_bars")
            or manifest.get("skip_problematic_tickers")):
        earliest = manifest.get("first_execution_open", manifest["start"])
        delayed = {symbol: stamp for symbol, stamp in manifest.get("effective_starts", {}).items()
                   if stamp > earliest}
        skipped = manifest.get("skipped_tickers", {})
        if delayed or skipped or manifest.get("entry_windows"):
            with st.expander("Data availability"):
                if manifest.get("entry_windows"):
                    _show_entry_windows(manifest, detail_key, st, labels)
                if delayed:
                    if manifest.get("trade_valid_stretches"):
                        st.write("These tickers start late. Gaps can delay or prevent entries even after the initial warm-up.")
                        label = "earliest_possible_start"
                    else:
                        st.write("These tickers begin trading after their available history provides enough warm-up bars.")
                        label = "trading_start"
                    st.dataframe(pl.DataFrame({"ticker": [ticker_label(s, labels) for s in delayed],
                                               label: list(delayed.values())}), hide_index=True)
                if skipped:
                    st.write("These tickers were excluded from the run and its capital allocation.")
                    exclusions = pl.DataFrame({"ticker": list(skipped), "reason": list(skipped.values())})
                    st.dataframe(_named_columns(exclusions, labels), hide_index=True)
    if not run.results:
        return
    if not batch:
        def result_label(index):
            item = run.results[index]
            return f"{ticker_label(item.symbol, labels)} · {strategy_name(item.strategy_spec)}"

        selected = st.selectbox("Inspect result", list(range(len(run.results))),
                                format_func=result_label, key=f"result-{run.run_id}")
    result = run.results[selected]
    if result.strategy_spec.get("name") == "file_strategy":
        source = result.strategy_spec["config"]
        st.caption(f"{source['strategy_id']} · {source['strategy_file']} · {source['alpha_file']}")
        if "screen_id" in source:
            st.caption(f"Universe screen · {source['screen_id']} · {source['screen_file']} · "
                       f"{source['screen_timeframe']} · v{source['screen_version']}")
    if result.metadata.get("strategy_owned_execution"):
        st.caption(result.metadata.get("allocation_summary") or
                   "Position sizing and execution are controlled by this portfolio strategy.")
    if "wins" in result.metrics:
        policy = entry_policy(result.strategy_spec)
        if policy and policy.get("kind") == "rank_by_alpha":
            priority = "Entries follow alpha rank, with ties broken by ticker."
        elif policy or result.metadata.get("simultaneous_entry_priority") == "entry_policy":
            priority = "The strategy sets entry priority."
        else:
            priority = "Simultaneous entries use ticker order."
        if result.metadata.get("strategy_owned_execution"):
            pass
        elif manifest.get("allocation_mode") == "fixed_tenth":
            st.caption(f"Each entry budgets {manifest.get('entry_percentage', '10')}% of initial capital, including costs. "
                       f"Unfunded signals are skipped. Later signals can trade after exits replenish cash. {priority}")
        elif manifest.get("allocation_mode") == "holding_slots":
            st.caption(f"Entry budget = current available cash ÷ available holdings ({manifest.get('initial_available_holdings', 25)} initially). "
                       f"Filled entries consume one slot. Closed positions release one. {priority}")
        else:
            st.caption("Entry budget = available cash ÷ eligible tickers not currently held. "
                       f"Same-open entries use the same cash snapshot. Entry sizing leaves existing holdings unchanged. {priority}")
        counts = [("Wins", "wins"), ("Losses", "losses"), ("Inconclusive stops", "inconclusive")]
        if "breakeven" in result.metrics:
            counts.append(("Breakeven", "breakeven"))
        for column, (label, key) in zip(st.columns(len(counts)), counts):
            column.metric(label, result.metrics[key])
        profits = st.columns(3)
        for column, label, key in zip(profits, ("Realized P&L", "Unrealized P&L", "Total P&L"),
                                      ("realized_pnl", "unrealized_pnl", "total_pnl")):
            column.metric(label, f"${result.metrics[key]:,.2f}")
        st.caption("Inconclusive stops are counted separately and closed at the modeled stop price. "
                   "P&L includes commissions and slippage. Open positions are valued at their final close.")
    equity = result.scan_table("equity")
    # A closing valuation is known at the bar's close, not at its source
    # start/date label. Keep the original labels in the account table below.
    curve = equity.select(pl.col("valuation_time").alias("timestamp"), "equity").collect()
    st.caption("Equity and drawdown are plotted at their actual valuation times in UTC.")
    st.plotly_chart(line_chart(curve, columns=["equity"], title="Account equity", timeframe="1h"),
                    config=CHART_CONFIG, width="stretch", key=f"equity-{run.run_id}-{selected}")
    drawdown = curve.select("timestamp", (pl.col("equity") / pl.col("equity").cum_max() - 1).alias("drawdown"))
    st.plotly_chart(line_chart(drawdown, columns=["drawdown"], title="Drawdown", timeframe="1h",
                               y_title="Fraction below prior peak"), config=CHART_CONFIG, width="stretch",
                    key=f"drawdown-{run.run_id}-{selected}")
    reporting = result.metadata.get("report_mode", "full")
    if reporting != "full":
        st.caption(f"Saved report · {_REPORT_LABELS[reporting]} · {_REPORT_HELP[reporting]}")
    show_entry_decisions(st, result, key=f"{run.run_id}-{selected}", histories=histories, transform=label_trades)
    orders = result.scan_table("orders")
    schema = orders.collect_schema()
    if "status" in schema or "signal_evidence" in schema:
        # Every inspector uses the original row number, including after filtering.
        if "order_number" in schema:
            orders = orders.rename({"order_number": "source_order_number"})
        orders = orders.with_row_index("order_number", offset=1)
    audit_orders = (orders.with_columns(pl.col("symbol").replace(labels))
                    if labels and "symbol" in schema else orders)
    if "status" in schema:
        show_rejections(st, result, audit_orders, key=f"{run.run_id}-{selected}")
    if result.scan_table("rebalances").collect_schema() or manifest.get("mode") == "portfolio":
        rebalance_evidence(st, result, detail_key, transform=label_trades)
        with st.expander("All factor values, targets and holdings"):
            for name in ("factor_values", "targets", "positions"):
                title = name.replace("_", " ").title()
                st.write(title)
                paged_table(st, result.scan_table(name), key=f"{name}-{run.run_id}-{selected}", label=title,
                            transform=label_trades)
    with st.expander("Trades and orders"):
        completed = result.scan_table("completed_trades")
        if completed.collect_schema():
            st.write("Completed trades")
            paged_table(st, completed, transform=lambda page: label_trades(completed_trade_returns(page)),
                        key=f"completed-page-{run.run_id}-{selected}", label="Completed trades", column_config={
                "net_return_pct": st.column_config.NumberColumn("Net return (%)", format="%.2f%%"),
            })
            st.caption("Net return (%) = trade P&L after entry and exit fees ÷ "
                       "(entry notional + entry fees). Short-trade P&L retains its direction.")
            if "exit_reason" in completed.collect_schema():
                st.caption("Exit reason identifies the trigger. Wins and losses reflect P&L after fees.")
        positions = result.scan_table("open_positions")
        if positions.collect_schema():
            st.write("Open positions")
            paged_table(st, positions, key=f"positions-page-{run.run_id}-{selected}", label="Open positions",
                        transform=label_trades)
        st.write("Executed trades")
        paged_table(st, result.scan_table("trades"), key=f"trades-page-{run.run_id}-{selected}", label="Executed trades",
                    transform=label_trades)
        st.write("Orders" if reporting != "research" else "Orders excluding rejections")
        paged_table(st, orders, key=f"orders-page-{run.run_id}-{selected}", label="Orders", transform=label_trades)
        if "signal_evidence" in schema and reporting != "research":
            order_evidence(st, orders, key=f"order-evidence-{run.run_id}-{selected}", transform=label_trades)
    with st.expander("Account values and metrics"):
        initial_cash = float(result.settings.initial_cash)
        if curve.height:
            change = account_returns(curve.tail(1), initial_cash)["total_change_pct"][-1]
            st.metric("Account change (%)", f"{change:+.2f}%")
        paged_table(st, equity, preceding=1, transform=lambda page: account_returns(page, initial_cash),
                    key=f"account-page-{run.run_id}-{selected}", label="Account values", column_config={
            "period_change_pct": st.column_config.NumberColumn("Change since previous valuation (%)", format="%.2f%%"),
            "total_change_pct": st.column_config.NumberColumn("Change since start (%)", format="%.2f%%"),
        })
        st.caption("Account percentages include trading costs. Period change compares consecutive valuations; "
                   "change since start compares account equity with initial capital.")
        st.json(result.metrics)
    with st.expander("Reproducibility manifest"):
        if st.checkbox("Show full manifest", key=f"show-manifest-{run.run_id}"):
            path = run.path / "manifest.json"
            if path.is_file() and path.stat().st_size > 10 * 1024**2:
                st.caption("This manifest is too large to render in the browser. Open the saved file locally.")
                st.code(str(path))
            else:
                if labels:
                    st.caption("This preview uses ticker names. The saved manifest retains the original keys.")
                    st.json(ticker_text(json.dumps(run.manifest, default=str), labels))
                else:
                    st.json(run.manifest)


def _backtest_page(research: Research):
    memory = backtest_memory(research)
    try:
        _render_backtest_page(research, memory)
    finally:
        memory.save()
        if memory.warning:
            st.warning(memory.warning)


def common_tickers(memory, local, required, *, master=None, labels=None):
    """Only bulk-select the intersection. Preflight still validates every selected range."""
    present = {tf: set() for tf in required}
    for item in local:
        if item.request.timeframe in present:
            present[item.request.timeframe].add(item.request.symbol)

    def display(symbol):
        return ticker_label(symbol, labels)

    common = sorted(set.intersection(*present.values()), key=display)
    missing = len(set.union(*present.values())) - len(common)
    st.caption("Local coverage · " + " · ".join(
        f"{tf} {len(present[tf]):,}" for tf in sorted(required)) +
        f" · {len(common):,} tickers with all required intervals · {missing:,} missing an interval")
    if not common:
        st.warning("No local tickers have every required timeframe for this source.")
        return []
    if memory.widget(st.checkbox, "Select all matching tickers", key="backtest-all"):
        return common
    if master and memory.widget(st.checkbox, "Paste a ticker list", key="backtest-paste-tickers"):
        names = memory.widget(st.text_area, "Tickers or dated names",
                              key="backtest-ticker-list", placeholder="AACI_2025, AAPL, MSFT")
        return _tickers(names, "massive")
    return memory.widget(st.multiselect, "Local tickers", options=common, default=common[:1],
                         format_func=display, key="backtest-security-tickers" if master else "backtest-tickers")


def _timeframe_pipelines(research, memory, provider, local, required):
    """Choose from this provider's active outputs only, after resolving strategy dependencies."""
    st.subheader("Processing pipelines")
    st.caption("Choose a pipeline for each required timeframe. Preflight checks for a common price basis "
               "and, for adjusted prices, the same corporate-action snapshot.")
    outputs = {tf: {} for tf in (*INTRADAY_DURATIONS, "1d") if tf in required}
    for item in local:
        tf = item.request.timeframe
        if tf in outputs:
            outputs[tf].setdefault(item.pipeline_id, item)
    selected = {}
    saved = memory.values["widgets"]
    shared = saved.get("backtest-pipeline")
    for tf, examples in outputs.items():
        key = f"backtest-pipeline-{provider}-{tf}"
        choices = sorted(examples)
        labels = {p: pipeline_label(research, p, items=[examples[p]]) for p in choices}
        # A removed selection needs an explicit replacement, even if only one recipe remains.
        index = choices.index(shared) if shared in choices else 0
        if key in saved or not choices:
            index = None
        chosen = memory.widget(
            st.selectbox, f"Processing pipeline · {tf}", options=choices, key=key, format_func=labels.get,
            index=index, disabled=not choices,
            placeholder="Choose a pipeline" if choices else f"No processed {tf} data for {provider}",
        )
        if chosen in examples:
            selected[tf] = chosen
        elif choices:
            st.warning(f"Choose an available {tf} pipeline before running.")
    return selected


def _snapshot_conflict(items):
    """Compare the selected pipelines' small catalog records before reading bars."""
    adjustments = defaultdict(set)
    for item in items:
        adjustments[item.request.timeframe].add(item.adjustment_json)
    checksums = {}
    for tf, records in adjustments.items():
        # Leave missing or inconsistent individual revisions to normal preflight.
        if len(records) == 1 and "" not in records:
            checksum = json.loads(next(iter(records))).get("snapshot_checksum")
            if isinstance(checksum, str) and checksum:
                checksums[tf] = checksum
    if len(set(checksums.values())) > 1:
        details = ", ".join(f"{tf} {checksum[:12]}" for tf, checksum in sorted(checksums.items()))
        return (f"The selected pipelines use different corporate-action snapshots ({details}). "
                "Choose or rebuild the pipelines with the same saved adjustment snapshot for every timeframe.")
    return None


def _native_entry_error(strategies, policies, allocation):
    if any(p.get("kind") != "rank_by_alpha" for p in policies):
        return "Custom entry policies require Python execution."
    if allocation != "holding_slots":
        return "Native execution requires the available holdings (slots) allocation."
    for strategy in strategies:
        worker = getattr(strategy, "worker", strategy)
        if not isinstance(worker, UnifiedStrategy) or worker.mode != "signals" or hasattr(worker, "functions"):
            return "Native execution requires structured signal rules for every selected strategy."
    return None


def _execution(memory, mode):
    st.subheader("Execution and costs")
    allocation_mode = "per_entry"
    if mode == "signals":
        allocation_mode = memory.widget(
            st.radio, "Capital allocation", options=["holding_slots", "per_entry", "fixed_tenth"],
            format_func={"per_entry": "Allocate at each entry (shared cash)",
                         "fixed_tenth": "Fixed percentage of initial capital per entry",
                         "holding_slots": "Available holdings (slots)"}.get,
            key="backtest-allocation-mode",
        )
    initial_available_holdings = 25
    if allocation_mode == "holding_slots":
        initial_available_holdings = memory.widget(
            st.number_input, "Initial holding slots", min_value=1, value=25, step=1,
            key="backtest-holding-slots",
        )
    entry_percentage = 10.0
    if allocation_mode == "fixed_tenth":
        entry_percentage = memory.widget(st.number_input, "Initial capital per entry (%)", min_value=0.01,
                                         max_value=100.0, value=10.0, step=1.0,
                                         key="backtest-entry-percentage")
    cash = memory.widget(st.number_input, "Initial capital", min_value=1.0, value=10000.0,
                         key="backtest-initial-capital")
    if mode == "custom":
        st.caption("Position sizing and execution are controlled by the selected portfolio strategy's configuration.")
    elif mode == "portfolio":
        st.caption("Portfolio weights use this shared capital. Trades use the next eligible open.")
    elif allocation_mode == "per_entry":
        st.caption("The portfolio shares cash across tickers. Available cash is divided among eligible unheld tickers "
                   "at each open. A large universe may reduce individual budgets below the minimum order size.")
    elif allocation_mode == "fixed_tenth":
        st.caption(f"Each entry budgets {entry_percentage:g}% of initial capital, including fees and slippage. "
                   "Skip signals when cash cannot cover the full allocation. Later signals can use cash released by exits. "
                   "Simultaneous signals use ticker order unless the strategy sets entry priority.")
    elif allocation_mode == "holding_slots":
        st.caption(f"Start with {initial_available_holdings} available holdings. Each filled entry budgets current cash divided by remaining slots, "
                   "including costs, and consumes one slot. Each closed position releases a slot. "
                   "Full capacity or rejected orders skip the entry without consuming a slot. "
                   "Simultaneous entries use ticker order unless the strategy sets entry priority.")
    fractional_shares = memory.widget(st.checkbox, "Allow fractional shares", value=True,
                                      key="backtest-fractional-shares",
                                      help="New entries need at least a $5 budget, including fees. No $5 cash reserve is required.")
    first, second, third = st.columns(3)
    fixed = memory.widget(first.number_input, "Fixed commission per trade", min_value=0.0, value=0.0,
                          key="backtest-commission-fixed")
    bps = memory.widget(second.number_input, "Commission (basis points)", min_value=0.0, value=0.0,
                        key="backtest-commission-bps")
    slippage = memory.widget(third.number_input, "Slippage (basis points)", min_value=0.0, max_value=9999.0, value=0.0,
                             key="backtest-slippage-bps")
    return dict(allocation_mode=allocation_mode, initial_available_holdings=initial_available_holdings,
                entry_percentage=entry_percentage, settings=ExecutionSettings(
                    initial_cash=cash, commission_fixed=fixed, commission_bps=bps,
                    slippage_bps=slippage, fractional_shares=fractional_shares))


def _render_backtest_page(research: Research, memory):
    st.title("Backtest")
    st.subheader("Data selection")
    st.caption("Local-data and warm-up checks run before any strategy. You can exclude tickers that fail these checks. "
               "Entries use the next bar's open. Stops and targets can exit within a bar. "
               "This screen never fetches missing data.")
    simulation = getattr(research, "simulation", None)
    layer = memory.widget(st.radio, "Data source", options=[simulation.layer] if simulation else ["raw", "processed"],
                          horizontal=True, key="backtest-layer", format_func=str.title)
    local = research.pipeline.choices() if simulation else local_datasets(research, layer, st.session_state)
    if not local:
        st.session_state.pop("backtest-run", None)
        st.info("No bars have closed yet. Advance time in the sidebar." if simulation else
                "No active processed datasets. Open Process data to create one." if layer == "processed"
                else "No local raw datasets. Open Fetch to download data.")
        return
    provider = _provider_choice((item.request.provider for item in local),
                                key="backtest-provider", result_key="backtest-run", memory=memory)
    if provider is None:
        return
    local = [item for item in local if item.request.provider == provider]
    if not simulation and layer == "raw" and provider == "massive":
        local = raw_universe(memory, local, key="backtest-permanent-ids")
    pipeline_id = None
    separate_pipelines = False
    research_mode = "strict"
    if layer == "processed":
        separate_pipelines = memory.widget(
            st.checkbox, "Choose pipelines by timeframe", value=False, key="backtest-separate-pipelines",
            help="Use this when the strategy needs different processing steps for different intervals. "
                 "Choose the strategy below to see its required timeframes.",
        )
        if not separate_pipelines:
            choices = sorted({item.pipeline_id for item in local})
            pipeline_labels = {value: pipeline_label(research, value, items=local) for value in choices}
            pipeline_id = memory.widget(st.selectbox, "Processing pipeline", options=choices,
                                        key="backtest-pipeline", format_func=pipeline_labels.get)
            local = [item for item in local if item.pipeline_id == pipeline_id]
            st.caption(f"Pipeline ID · {pipeline_id}. Preflight verifies its processors and raw-source lineage.")
        research_mode = research_mode_control(memory, key="backtest-research-mode", simulation=bool(simulation))
    available = {item.request.timeframe for item in local} & set(BACKTEST_TIMEFRAMES)
    if not available:
        st.session_state.pop("backtest-run", None)
        st.info("This source has no output intervals supported by backtesting.")
        return
    st.caption("Use USD equities on the XNYS calendar, including holidays and early closes. "
               "Filtering a historical test by today's tickers can bias your results.")
    selection = strategy_controls(research, memory, available)
    if selection is None:
        st.session_state.pop("backtest-run", None)
        st.button("Validate all data and run", type="primary", key="backtest-submit", disabled=True)
        return
    strategy, timeframe, required, mode = selection
    strategies = strategy if isinstance(strategy, list) else [strategy]
    workers = "Auto"
    share_alphas = True
    share_signals = True
    resume = True
    if len(strategies) > 1:
        scheduling, caching = st.columns([1, 2], vertical_alignment="bottom")
        workers = memory.widget(
            scheduling.selectbox, "Strategy workers", options=["Auto", *range(1, len(strategies) + 1)],
            key="backtest-workers", width=220,
            help="Auto uses CPU cores and available RAM. A manual selection is an upper limit. "
                 "The engine may lower concurrency to protect memory. Choose 1 for sequential runs.",
        )
        share_alphas = memory.widget(
            caching.checkbox, "Share indicator calculations", value=True, key="backtest-share-alphas",
            help="Reuse indicator values across strategies when identical inputs give identical results. "
                 "Turn this off for custom alphas that depend on mutable state. "
                 "For a sequential reference run, also set Strategy workers to 1.",
        )
        if share_alphas:
            share_signals = memory.widget(
                caching.checkbox, "Share market signals", value=True, key="backtest-share-signals",
                help="Reuse matching structured rules on the same market history. Python callbacks and "
                     "account decisions still run independently. Requires shared indicators.",
            )
        resume = memory.widget(
            caching.checkbox, "Resume interrupted comparisons", value=True, key="backtest-resume",
            help="Rerun the same comparison to reuse completed strategies after validation. "
                 "Changing the worker limit is fine. Turn this off to run from scratch without checkpoints.",
        )
    specs = [strategy_spec(item) for item in strategies]
    spec = specs if len(specs) > 1 else specs[0]
    fingerprints = {path: digest for item in specs
                    for path, digest in item["config"].get("fingerprints", {}).items()}
    custom = mode == "custom" or any(isinstance(item, PortfolioStrategy)
                                     or getattr(item, "mode", None) == "custom" for item in strategies)
    previous = st.session_state.get("backtest-source-fingerprints")
    st.session_state["backtest-source-fingerprints"] = fingerprints
    trading_period = "regular"
    if timeframe == "1h" and len(required) == 1:
        trading_period = memory.widget(
            st.radio, "Trading period", options=["regular", "09:00-15:00"], key="backtest-trading-period",
            format_func={"regular": "Regular session (09:30–16:00)",
                         "09:00-15:00": "Hourly bar starts 09:00–15:00 (New York)"}.get,
            help="Includes bar starts 09:00 through 15:00; the final bar ends at 16:00. Bars outside this window are excluded. Early-close days end at the official close; later bars are excluded and reported as warnings.",
        )
    pipeline_ids = None
    snapshot_conflict = None
    if separate_pipelines:
        pipeline_ids = _timeframe_pipelines(research, memory, provider, local, required)
        available = set(pipeline_ids)
        local = [item for item in local if item.pipeline_id == pipeline_ids.get(item.request.timeframe)]
        if not simulation and research_mode == "adjusted_price" and len(pipeline_ids) > 1:
            snapshot_conflict = _snapshot_conflict(local)
            if snapshot_conflict:
                st.error(snapshot_conflict)
    st.subheader("Trading universe")
    master = None
    labels = {}
    if provider == "massive":
        try:
            feeds = [i for i in local if i.request.timeframe in required]
            master = selected_master(research, feeds)
            labels = (master_labels(master, (i.request.symbol for i in feeds), dated=True) if master
                      else catalog_labels(research, feeds))
        except (DataPipelineError, ResearchError) as error:
            st.error(ticker_text(error))
            st.session_state.pop("backtest-run", None)
            return
    if master:
        st.caption("Search by an old or new ticker. Open orders, positions and indicator history "
                   "stay with the same security across symbol changes. "
                   "Names and dates shown here are retrospective.")
        if layer == "raw":
            st.warning("These histories are unadjusted. For split and dividend adjustments, "
                       "choose the matching processed pipelines and Adjusted-price research.")
        elif research_mode == "adjusted_price":
            st.caption("The adjusted series includes priced distributions. Some use the ex-date open "
                       "or the closing value of a remaining stake. Those values become available during "
                       "the session. The backtest does not issue extra securities or settle mergers for cash.")
    tickers = common_tickers(memory, local, required, master=master, labels=labels)
    extra = "" if simulation else memory.widget(
        st.text_input, "Additional required tickers", key="backtest-extra",
        help="Missing tickers abort preflight unless skipping problematic tickers or allowing missing history at start is enabled.")
    chosen = list(dict.fromkeys(tickers + _tickers(extra, provider)))
    clocks = {timeframe} if timeframe else {item.execution_timeframe for item in strategies}
    intraday = bool(clocks.intersection(INTRADAY_DURATIONS))
    cutoff = completed_end(simulation.now, clocks, trading_period=trading_period) if simulation else None
    start, end = _date_fields("backtest", intraday="1d" not in clocks, memory=memory, cutoff=cutoff)
    invalid_name = False
    if master and chosen and start < end:
        try:
            names = len(chosen)
            chosen = list(master.resolve(chosen, start=start.date(), end=(end - timedelta(microseconds=1)).date()))
            if names != len(chosen):
                noun = "holding" if len(chosen) == 1 else "holdings"
                st.caption(f"{names:,} names resolved to {len(chosen):,} distinct {noun}.")
        except DataPipelineError as error:
            st.error(ticker_text(error, labels))
            chosen = []
            invalid_name = True
    chosen_set = set(chosen)
    selected_items = [item for item in local
                      if item.request.timeframe in required and item.request.symbol in chosen_set]
    if master:
        show_periods(research, master, chosen)
    elif dates := listing_dates(research, selected_items):
        with st.expander(f"Delisting and OTC dates · {len(dates):,} selected"):
            st.caption("These dates are retrospective. They do not change eligibility or trade execution.")
            st.dataframe([{"Ticker": symbol, "Delisted on": delisted, "First known OTC date": otc}
                          for symbol, (delisted, otc) in sorted(dates.items())], hide_index=True)
    if len(clocks) > 1:
        st.caption("Each strategy trades on its own interval within the same date range. "
                   "All accounts use the tickers that pass the combined data checks.")
    if custom and len(strategies) > 1:
        st.caption("Custom portfolio code controls its own fills, so gap handling is unavailable for this comparison.")
    trade_valid_stretches = not custom and memory.widget(
        st.checkbox, "Trade only during valid stretches", value=False, key="backtest-trade-valid-stretches",
        help="Keep a ticker in the backtest when part of its history is missing. "
             "Each ticker can start late and resume after gaps once the required history is available.",
    )
    if trade_valid_stretches:
        st.caption("Late starts are allowed. Unfilled gaps suspend new entries until enough history is available again. "
                   "Orders require a real execution bar. Open positions use the last known price during gaps, "
                   "so valuations can be stale.")
        if layer == "processed" and (set(required) - clocks) & {"1h", "4h"}:
            st.caption("For 1h and 4h signals built from available 15m bars, partial intervals count toward "
                       "history. The latest interval must include its final 15m bar. A completely empty "
                       "interval restarts that signal's warm-up.")
    skip_initial_missing_bars = trade_valid_stretches or memory.widget(
        st.checkbox, "Allow missing history at start", value=False, key="backtest-skip-initial-missing",
        help="Tickers with missing history at the start can begin trading once enough warm-up bars are available.",
    )
    fill_isolated_intraday_bars = intraday and not custom and memory.widget(
        st.checkbox, "Fill isolated missing intraday bars", value=False, key="backtest-fill-isolated-intraday-bars",
        help="Fill a single missing interval between two observed bars in the same trading session. "
             "Daily bars, longer gaps and gaps at session boundaries remain unfilled.",
    )
    if fill_isolated_intraday_bars:
        st.caption("Synthetic bars use the previous close for all four prices and zero volume. "
                   "They count toward indicator history but cannot fill orders. Stored data stays unchanged.")
        if trade_valid_stretches:
            st.caption("A filled slot counts toward history only after the next real bar closes.")
    skip_problematic_tickers = memory.widget(
        st.checkbox, "Skip problematic tickers", value=False, key="backtest-skip-problematic",
        help="Exclude tickers that fail data validation and report their errors in the summary. "
             "Capital is allocated only among valid tickers. If none pass, the run stops. Strategy execution errors still stop the run.",
    )
    if skip_problematic_tickers:
        st.warning("Exclusions use checks spanning the entire test. A later data problem can change earlier "
                   "rankings and introduce selection bias.")
    if layer == "processed" and not separate_pipelines:
        st.caption("Every interval uses this pipeline. Preflight checks raw parents, bar coverage and warm-up.")
    if len(required) > 1:
        st.caption("Regular sessions only. Preflight excludes bars outside trading hours and checks the session grid.")
    pipeline_selection = pipeline_id if pipeline_ids is None else tuple(sorted(pipeline_ids.items()))
    source_identity = (layer, provider, pipeline_selection, research_mode, timeframe, tuple(chosen), start, end,
                       skip_initial_missing_bars, skip_problematic_tickers, trading_period,
                       tuple(sorted(item.dataset_id for item in selected_items)))
    st.session_state["backtest-source-identity"] = source_identity
    options = _execution(memory, mode)
    reports, engines, snapshots, timings = st.columns(4, vertical_alignment="bottom")
    report_mode = memory.widget(reports.selectbox, "Report detail", options=list(REPORT_MODES),
                                format_func=_REPORT_LABELS.get, key="backtest-report-mode")
    execution_engine = memory.widget(
        engines.selectbox, "Execution engine", options=list(ENGINE_CHOICES),
        format_func=_ENGINE_LABELS.get, key="backtest-execution-engine",
        help="Auto uses C++ for supported signal strategies with holding slots and falls back to Python. "
             "Native requires C++ for every selected strategy. Python disables native execution.",
    )
    reuse_snapshot = memory.widget(
        snapshots.checkbox, "Reuse market snapshots", value=True, key="backtest-reuse-snapshot",
        help="Save validated market data locally for matching runs. Each reuse checks the source and "
             "parent file checksums again. Turn this off to skip reading and writing snapshots.",
    )
    profile = memory.widget(timings.checkbox, "Profile performance", value=False, key="backtest-profile",
                            help="Record stage timings and peak process memory. Adds some overhead.")
    st.caption(_REPORT_HELP[report_mode] + " Every mode counts all order attempts.")
    policies = [policy for item in specs if (policy := entry_policy(item))]
    native_error = None
    if policies:
        st.caption("Entry policies rank signals at the close. The selected allocation sizes orders after "
                   "next-open exits. " + ENTRY_REPORT_HELP[report_mode])
        if execution_engine == "native":
            native_error = _native_entry_error(strategies, policies, options["allocation_mode"])
            if native_error:
                st.warning(native_error + " Choose Auto or Python to run these strategies.")
    if report_mode != "full":
        options["report_mode"] = report_mode
    if profile:
        options["profile"] = True
    if not share_alphas:
        options["share_alphas"] = False
    if not share_signals:
        options["share_signals"] = False
    if fill_isolated_intraday_bars:
        options["fill_isolated_intraday_bars"] = True
    if trade_valid_stretches:
        options["trade_valid_stretches"] = True
    signature = sha256(json.dumps([source_identity, spec, {
        **options, "settings": options["settings"].to_dict(),
    }], sort_keys=True, default=str).encode()).hexdigest()
    blocked = bool(required - available or snapshot_conflict or invalid_name or native_error)
    submitted = st.button("Validate all data and run", type="primary", key="backtest-submit", disabled=blocked)
    if signature != memory.values.get("last_run_signature") or submitted:
        st.session_state.pop("backtest-run", None)
        if memory.values.pop("last_run_id", None) and not submitted:
            st.info("Settings changed. Your previous result is available in Saved runs.")
    if submitted and not blocked:
        # Keep the last result visible when changing performance preferences
        # that leave the trading rules and reports unchanged.
        if workers != "Auto":
            options["workers"] = workers
        if execution_engine != "auto":
            options["execution_engine"] = execution_engine
        if not reuse_snapshot:
            options["reuse_snapshot"] = False
        if not resume:
            options["resume"] = False
        if pipeline_ids is not None:
            options["pipeline_ids"] = pipeline_ids
        if fingerprints and previous and previous != fingerprints:
            st.warning("The selected Python files changed. Check the updated strategy before running again.")
            return
        if not chosen or start >= end:
            st.error("Choose tickers, a strategy and a valid date range.")
            return
        # Do not reuse Python module globals from one simulation in another.
        st.session_state.pop("backtest-file-catalog", None)
        st.session_state.pop("backtest-batch-catalogs", None)
        st.session_state.pop("backtest-screen-catalog", None)
        progress_display = BacktestProgressDisplay(st)

        def display_progress(event):
            progress_display(replace(event, symbol=ticker_label(event.symbol, labels)) if event.symbol else event)

        try:
            with st.spinner("Checking local data and running the backtest…"):
                run = research.backtest(chosen, strategies=strategies, start=start, end=end,
                                        timeframe=timeframe, provider=provider, calendar="XNYS",
                                        layer=layer, pipeline_id=pipeline_id, research_mode=research_mode,
                                        skip_initial_missing_bars=skip_initial_missing_bars,
                                        skip_problematic_tickers=skip_problematic_tickers, trading_period=trading_period,
                                        progress=display_progress, **options)
            st.session_state["backtest-run"] = run
            memory.values.update(last_run_id=run.run_id, last_run_signature=signature)
        except PreflightError as error:
            progress_display.stop()
            st.session_state.pop("backtest-run", None)
            st.error("Backtest aborted: the required data did not pass preflight.")
            report = getattr(error, "report", None)
            if report is not None:
                st.dataframe(_named_columns(report.to_frame(), labels), hide_index=True)
                if report.warnings:
                    st.warning("Preflight warnings")
                    st.dataframe(_named_columns(pl.DataFrame(report.warnings), labels), hide_index=True)
            else:
                st.error(ticker_text(error, labels))
        except (ResearchError, ValueError, TypeError) as error:
            progress_display.stop()
            st.session_state.pop("backtest-run", None)
            st.error(f"Backtest aborted: {ticker_text(error, labels)}")
    run_id = memory.values.get("last_run_id")
    if run_id:
        run = st.session_state.get("backtest-run")
        if run is None or run.run_id != run_id:
            try:
                run = research.load_run(run_id)
            except (ResearchError, OSError, ValueError) as error:
                st.warning(f"Could not reopen the last completed run. {error}")
                return
            st.session_state["backtest-run"] = run
        st.divider()
        st.caption("Latest completed run for these settings.")
        _show_result(run)
