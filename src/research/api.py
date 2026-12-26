"""Research preflight, simulations and saved runs."""

from dataclasses import dataclass
from datetime import UTC, timedelta
from copy import deepcopy
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from time import perf_counter
from typing import NamedTuple

import numpy as np
import polars as pl

from data_pipeline import DataPipeline
from data_pipeline.security_master import load_master

from .backtesting import BacktestResult, ExecutionSettings, run_portfolio_backtest
from .backtesting.compare import strategy_labels
from .backtesting.engine import _PreflightFrames
from .backtesting import native_backend, native_build
from .backtesting.portfolio import DEFAULT_HOLDING_SLOTS, validate_entry_percentage, validate_holding_slots
from .backtesting.reporting import apply_custom_report, validate_report_mode
from .batch import run_accounts
from .checkpoints import account_writer, finish_account, publish, resume_key, workspace
from .errors import PreflightError, ResearchError
from .files.library import entry_policy_for
from .instruments import Instrument
from .multi_timeframe import combined_inputs, prepare_multi_snapshot
from .portfolio.entries import EntryRanking
from .runs import ResearchRun, _open_run, comparison_identity, list_runs, load_run, save_run
from .strategies import StrategyRegistry, UnifiedStrategy, load_registry, load_strategy, strategy_spec
from .strategies.bracket import BracketStrategy
from .strategies.portfolio import PortfolioStrategy
from .progress import report_progress
from .profiling import measure, peak_rss_bytes, profile_account
from .snapshot_cache import SnapshotCache


def _engine_environment() -> dict:
    source_root = Path(__file__).parent
    digest = sha256()
    for source in sorted(source_root.rglob("*.py")):
        digest.update(str(source.relative_to(source_root)).encode())
        digest.update(source.read_bytes())
    digest.update(native_build.source_fingerprint().encode())
    return {
        "engine_sha256": digest.hexdigest(),
        "packages": {name: version(name) for name in ("polars", "pandas", "exchange-calendars")},
    }


class _Plan(NamedTuple):
    worker: object
    inputs: object
    allocation: object
    spec: dict


@dataclass(frozen=True)
class _SingleFeed:
    execution_timeframe: str
    lookbacks: dict[str, int]
    mode: str
    same_session_entries = False


def _record_stale_positions(snapshot, result, manifest):
    """Report unresolved marks without manufacturing a closing trade."""
    stale = {}
    for row in result.open_positions.iter_rows(named=True):
        symbol = row["symbol"]
        observed = snapshot.observed[symbol]
        if observed[-1]:
            continue
        last = int(np.flatnonzero(observed)[-1])
        stamp = snapshot.bars[symbol][last].close.isoformat()
        age = len(observed) - last - 1
        value = row["market_value"] if "market_value" in row else row["value"]
        stale[symbol] = dict(last_close_time=stamp, age_bars=age, market_value=value,
                             price=snapshot.frames[symbol]["close"][last])
        manifest["warnings"].append({
            "ticker": symbol, "code": "stale_valuation",
            "message": f"Open position valued at {value:,.2f} USD using the last observed close "
                       f"at {stamp}, {age} execution bars before the end.",
        })
    manifest["stale_positions"] = stale


def _price_assumptions(manifest: dict) -> dict:
    """Describe the units actually traded, without inventing a cash-action ledger."""
    adjusted = manifest.get("research_mode", "strict") == "adjusted_price"
    return {
        "research_mode": manifest.get("research_mode", "strict"),
        "price_basis": manifest["price_basis"],
        "return_basis": manifest["return_basis"],
        "corporate_actions": (
            "Historical splits and cash dividends are reflected in the processed price series. "
            "No additional corporate-action position accounting; other event types remain unadjusted."
            if adjusted else "No automatic split adjustment or corporate-action position accounting."
        ),
        "dividends": (
            "Reflected in adjusted prices and returns; no additional dividend cash credit."
            if adjusted else "Excluded from cash and returns."
        ),
        **({"execution_units": "Prices, share quantities, whole-share rounding and per-share fees use "
                                  "adjusted units, not historical quoted prices or share counts."}
           if adjusted else {}),
    }


def _set_result_price_metadata(result, manifest: dict, assumptions: dict) -> None:
    result.metadata.update(
        layer=manifest["layer"], price_basis=manifest["price_basis"],
        return_basis=manifest["return_basis"], research_mode=manifest.get("research_mode", "strict"),
        assumptions=assumptions,
    )
    if manifest.get("research_mode", "strict") == "adjusted_price":
        # Execution engines have no dividend ledger. Their default "excluded"
        # label must not misdescribe dividend-adjusted input returns.
        result.metadata["dividends"] = "reflected_in_adjusted_prices_no_additional_cash_credit"
        result.metrics["return_basis"] = manifest["return_basis"]
    if manifest["layer"] == "processed":
        result.metadata["pipeline_id"] = manifest["pipeline_id"]
        result.metadata["pipeline_ids"] = dict(manifest["pipeline_ids"])


class Research:
    def __init__(self, data_dir="data", runs_dir="runs", *, providers=None, instruments=None,
                 strategies: StrategyRegistry | None = None, screen_cache_bytes=512 * 1024**2):
        if type(screen_cache_bytes) is not int or screen_cache_bytes < 0:
            raise ValueError("screen_cache_bytes must be a nonnegative integer.")
        self.screen_cache_bytes = screen_cache_bytes
        data_root = Path(data_dir).expanduser().resolve()
        self.runs_dir = Path(runs_dir).expanduser().resolve()
        if data_root == self.runs_dir or data_root in self.runs_dir.parents or self.runs_dir in data_root.parents:
            raise ResearchError("Market data and research results must use separate, non-overlapping directories.")
        self.pipeline = DataPipeline(data_root, providers=providers)
        self.instruments = dict(instruments or {})
        self.strategies = strategies
        self._screen_cache = {}
        self._screen_history_cache = {}

    def screen_cache_info(self):
        """Report disk use for this workspace or pinned simulation."""
        from .screening.storage import ScreenStore

        return ScreenStore(self).info()

    def clear_screen_cache(self):
        """Forget calculation checkpoints in this view. Keep the saved dashboard selection."""
        from .screening.storage import ScreenStore

        simulation = getattr(self, "simulation", None) is not None
        self._screen_cache.pop(("batch", simulation), None)
        self._screen_cache.pop(simulation, None)
        self._screen_history_cache.pop(("batch", simulation), None)
        return ScreenStore(self).clear()

    def screen(self, plan, *, tickers, provider=None, layer=None, pipeline_ids=None,
               as_of=None, research_mode="strict", progress=None, incremental=True, record_history=False):
        """Evaluate a resolved screen once, using this workspace's market clock.

        Normal research defaults to raw Yahoo data and the latest local close.
        Simulation research defaults to the pinned source and simulation cutoff.
        Set incremental=False to run the independent full-history reference.
        """
        from .screening.engine import run_screen

        if type(record_history) is not bool:
            raise TypeError("record_history must be a boolean.")
        if record_history:
            return self.screen_many([plan], tickers=tickers, provider=provider, layer=layer,
                                    pipeline_ids=pipeline_ids, as_of=as_of, research_mode=research_mode,
                                    progress=progress, incremental=incremental, record_history=True)[plan.id]
        return run_screen(self, plan, tickers=tickers, provider=provider, layer=layer,
                          pipeline_ids=pipeline_ids, as_of=as_of, research_mode=research_mode,
                          progress=progress, incremental=incremental)

    def screen_many(self, plans, *, tickers, provider=None, layer=None, pipeline_ids=None,
                    as_of=None, research_mode="strict", progress=None, incremental=True, record_history=False):
        """Evaluate resolved screens on one universe and return results by screen ID.

        Supply unique IDs and, for processed data, a pipeline for each timeframe
        used across the batch. Each screen keeps its own completed decision clock
        and eligible universe. All results share one physical-work stats dict.
        Set record_history=True to journal this decision and intervening closes.
        """
        from .screening.batch import run_batch

        if type(record_history) is not bool:
            raise TypeError("record_history must be a boolean.")
        if record_history:
            if incremental is not True:
                raise ValueError("Recording requires incremental screening.")
            from .screening.history import prepare_recording

            results, recording = prepare_recording(self, plans, tickers=tickers, provider=provider, layer=layer,
                                                   pipeline_ids=pipeline_ids, as_of=as_of,
                                                   research_mode=research_mode, progress=progress)
            recording.commit()
            return results
        return run_batch(self, plans, tickers=tickers, provider=provider, layer=layer,
                         pipeline_ids=pipeline_ids, as_of=as_of, research_mode=research_mode,
                         progress=progress, incremental=incremental)

    def screen_history(self, plans, *, start, end, tickers, provider=None, layer=None,
                       pipeline_ids=None, research_mode="strict", progress=None, rebuild=False):
        """Record all primary closes in [start, end]. Extend a study by increasing end."""
        from .screening.history import replay

        return replay(self, plans, start=start, end=end, tickers=tickers, provider=provider,
                      layer=layer, pipeline_ids=pipeline_ids, research_mode=research_mode,
                      progress=progress, rebuild=rebuild)

    def list_screen_histories(self):
        """List saved studies and recorded screens visible in this workspace and run."""
        from .screening.archive import list_histories

        return list_histories(self)

    def load_screen_history(self, history_id):
        """Read a saved history without loading its Python definitions."""
        from .screening.archive import ScreenHistory

        history = ScreenHistory(self, history_id)
        history.info()
        return history

    def delete_screen_history(self, history_id):
        """Delete a single saved history, independently of the calculation cache."""
        from .screening.archive import delete_history

        return delete_history(self, history_id)

    @property
    def strategy_registry(self):
        """Load local strategy code only when discovery or construction needs it."""
        if self.strategies is None:
            self.strategies = load_registry()
        return self.strategies

    def _plan(self, request, timeframe, portfolio_registry, *, isolate):
        """Resolve the public specification before accessing a market dataset."""
        from .strategies import StrategyTemplate
        from .files import FileStrategy
        from .timeframes import normalize_timeframe

        if isinstance(request, dict):
            request = load_strategy(request, registry=self.strategy_registry)
        # File callbacks may share module globals even across distinct IDs.
        # A stateful entry policy also needs fresh globals on repeated single runs.
        if isinstance(request, FileStrategy) and (
                isolate or request.has_screen or entry_policy_for(request.worker) is not None):
            request = request.fresh()
        original = strategy_spec(request)
        worker = request
        if isinstance(request, FileStrategy):
            worker = request.worker
            if timeframe is not None and normalize_timeframe(timeframe) != request.execution_timeframe:
                raise ResearchError(f"Choose {request.execution_timeframe} as the execution timeframe for this strategy.")
            timeframe = request.execution_timeframe
            if strategy_spec(worker) != original["config"]["worker"]:
                raise ResearchError("Strategy definition changed after loading. Reload the files.")
        if isinstance(request, StrategyTemplate):
            worker = request.build(normalize_timeframe(timeframe or "1d"))
            if not isinstance(worker, UnifiedStrategy):
                raise TypeError("A strategy template must build a UnifiedStrategy.")
        if not isinstance(request, FileStrategy):
            policy = entry_policy_for(worker)
            if policy is not None and not isinstance(policy, EntryRanking):
                from .files.isolation import isolate_callbacks
                worker = isolate_callbacks(worker)
        allocation = None
        if isinstance(worker, UnifiedStrategy):
            execution = worker.execution_timeframe
            if timeframe is not None and normalize_timeframe(timeframe) != execution:
                raise ResearchError(f"Choose {execution} as the execution timeframe for this strategy.")
            if worker.mode == "portfolio":
                from .backtesting.factor_engine import portfolio_configuration
                allocation = portfolio_configuration(worker, portfolio_registry)
            inputs = worker
        elif isinstance(worker, (PortfolioStrategy, BracketStrategy)):
            execution = normalize_timeframe(timeframe or "1d")
            allowed = getattr(worker, "supported_timeframes", None)
            if allowed is not None and execution not in allowed:
                raise ValueError(f"Strategy {worker.name} supports timeframes: {', '.join(allowed)}.")
            inputs = _SingleFeed(execution, {execution: worker.lookback},
                                 "custom" if isinstance(worker, PortfolioStrategy) else "signals")
        else:
            raise ResearchError("Choose a registered rule graph, strategy template or portfolio hook.")
        return _Plan(worker, inputs, allocation, original)

    def _plans(self, strategies, timeframe, portfolio_registry):
        if not isinstance(strategies, (list, tuple)) or not strategies:
            raise ResearchError("Choose at least one strategy.")
        plans = [self._plan(request, timeframe, portfolio_registry, isolate=len(strategies) > 1)
                 for request in strategies]
        return plans, combined_inputs([plan.inputs for plan in plans])

    def _snapshot(self, tickers, inputs, **kwargs):
        return prepare_multi_snapshot(self.pipeline, tickers=tickers, strategy=inputs,
                                      timeframe=inputs.execution_timeframe, instruments=self.instruments, **kwargs)

    def preflight(self, tickers, *, strategies, start, end, timeframe=None, provider="yahoo",
                  calendar="XNYS", as_of=None, layer="raw", pipeline_id=None, pipeline_ids=None,
                  skip_initial_missing_bars=False, skip_problematic_tickers=False, trading_period="regular",
                  research_mode="strict", portfolio_registry=None, fill_isolated_intraday_bars=False,
                  trade_valid_stretches=False):
        """Check the same feeds and pipeline selections used by backtest."""
        _, inputs = self._plans(strategies, timeframe, portfolio_registry)
        try:
            return self._snapshot(tickers, inputs, start=start, end=end,
                                  provider=provider, calendar=calendar, as_of=as_of, layer=layer,
                                  pipeline_id=pipeline_id, pipeline_ids=pipeline_ids, research_mode=research_mode,
                                  fill_isolated_intraday_bars=fill_isolated_intraday_bars,
                                  trade_valid_stretches=trade_valid_stretches,
                                  skip_initial_missing_bars=skip_initial_missing_bars,
                                  skip_problematic_tickers=skip_problematic_tickers, trading_period=trading_period).report
        except PreflightError as exc:
            return exc.report

    def backtest(self, tickers, *, strategies, start, end, timeframe=None, provider="yahoo",
                 calendar="XNYS", as_of=None, settings: ExecutionSettings | None = None,
                 layer="raw", pipeline_id=None, pipeline_ids=None, allocation_mode="per_entry",
                 skip_initial_missing_bars=False, skip_problematic_tickers=False, trading_period="regular",
                 entry_percentage=10, research_mode="strict", initial_available_holdings=DEFAULT_HOLDING_SLOTS,
                 portfolio_registry=None, progress=None, fill_isolated_intraday_bars=False,
                 trade_valid_stretches=False, workers=None, share_alphas=True, resume=True,
                 report_mode="full", profile=False, share_signals=True, reuse_snapshot=True,
                 execution_engine="auto") -> ResearchRun:
        """Verify the required data once, then simulate one account per strategy.

        For processed data, choose a shared pipeline_id or supply pipeline_ids
        mapping every timeframe used by the selected strategies to an exact ID.
        Workers default to automatic sizing. Set workers=1 and share_alphas=False
        for a sequential reference run without cross-account reuse. By default
        an interrupted comparison resumes at completed account boundaries after
        revalidating its inputs. Set resume=False for an independent attempt.
        Standard reports omit rejected order evidence. Research reports also
        omit rejected rows and all signal evidence. Totals always count every
        attempt. Set profile=True for timing and process memory in the manifest.
        Identical market rules share results only when both sharing flags are on.
        Set reuse_snapshot=False to skip reading and writing prepared market
        feeds. Reuse always requires fresh source and raw-parent verification.
        Auto uses C++ for supported holding-slot signals. Choose python for the
        reference loop or native to require C++ for every account.
        """
        started = perf_counter()
        validate_report_mode(report_mode)
        native_backend.validate_engine(execution_engine)
        if type(profile) is not bool:
            raise ResearchError("profile must be a boolean.")
        if workers is not None and (type(workers) is not int or workers < 1):
            raise ResearchError("workers must be a positive integer or None.")
        if type(share_alphas) is not bool:
            raise ResearchError("share_alphas must be a boolean.")
        if type(share_signals) is not bool:
            raise ResearchError("share_signals must be a boolean.")
        if type(reuse_snapshot) is not bool:
            raise ResearchError("reuse_snapshot must be a boolean.")
        share_signals = share_signals and share_alphas
        if type(resume) is not bool:
            raise ResearchError("resume must be a boolean.")
        plans, inputs = self._plans(strategies, timeframe, portfolio_registry)
        modes = {p.inputs.mode for p in plans}
        if allocation_mode not in ("per_entry", "fixed_tenth", "holding_slots"):
            raise ResearchError("Choose a shared allocation mode: per_entry, fixed_tenth or holding_slots.")
        if execution_engine == "native" and any(
                (policy := entry_policy_for(p.worker)) is not None
                and not isinstance(policy, EntryRanking) for p in plans):
            raise ResearchError("Native execution does not support custom entry policies. Choose auto or python.")
        if execution_engine == "native" and (
                allocation_mode != "holding_slots" or modes != {"signals"} or
                any(not isinstance(p.worker, UnifiedStrategy) or hasattr(p.worker, "functions") for p in plans)):
            raise ResearchError("Native execution requires prepared signals and holding_slots allocation.")
        if "signals" not in modes and allocation_mode != "per_entry":
            raise ValueError("Portfolio strategies own capital allocation. Use allocation_mode='per_entry'.")
        initial_available_holdings = validate_holding_slots(initial_available_holdings)
        entry_percentage = validate_entry_percentage(entry_percentage)
        if settings is None:
            settings = ExecutionSettings(fractional_shares="portfolio" in modes)
        if not isinstance(settings, ExecutionSettings):
            raise TypeError("settings must be ExecutionSettings.")
        if progress is not None and not callable(progress):
            raise TypeError("progress must be callable.")
        validating = perf_counter()
        report_progress(progress, "validation")
        cache = SnapshotCache(self.runs_dir) if reuse_snapshot else None
        snapshot = self._snapshot(tickers, inputs, start=start, end=end, provider=provider, calendar=calendar,
                                  as_of=as_of, layer=layer, pipeline_id=pipeline_id, pipeline_ids=pipeline_ids,
                                  research_mode=research_mode,
                                  fill_isolated_intraday_bars=fill_isolated_intraday_bars,
                                  trade_valid_stretches=trade_valid_stretches,
                                  skip_initial_missing_bars=skip_initial_missing_bars,
                                  skip_problematic_tickers=skip_problematic_tickers,
                                  trading_period=trading_period, progress=progress, snapshot_cache=cache)
        executing = perf_counter()
        report_progress(progress, "preparation")
        specs = [plan.spec for plan in plans]
        labels = strategy_labels(specs)
        batch = len(plans) > 1

        options = dict(start=start, end=end, settings=settings, portfolio_registry=portfolio_registry,
                       allocation_mode=allocation_mode, entry_percentage=entry_percentage,
                       initial_available_holdings=initial_available_holdings, report_mode=report_mode,
                       profile=profile, execution_engine=execution_engine)
        manifest = dict(snapshot.manifest, strategies=specs, execution_settings=settings.to_dict(),
                        report_mode=report_mode, execution_engine=execution_engine, **_engine_environment())
        # Retain human-readable dated names alongside the reproducible ID
        # keys. Clip to the actual test. Never expose a replay's future map.
        master_key = (manifest.get("corporate_action_adjustment") or {}).get("security_master")
        if master_key and getattr(self, "simulation", None) is None:
            master = load_master(self.pipeline.store.data_dir, master_key)
            begin = start.astimezone(UTC).date()
            last = (end.astimezone(UTC) - timedelta(microseconds=1)).date()
            manifest["security_history"] = {
                sid: [dict(ticker=p.ticker, market=p.market, start=max(p.start, begin).isoformat(),
                           end=min(p.end, last).isoformat()) for p in master.by_id[sid]
                      if p.start <= last and p.end >= begin]
                for sid in manifest["tickers"]
            }

        def saving():
            # Operational diagnostics must not affect checkpoint identities.
            manifest["snapshot_cache"] = {"enabled": reuse_snapshot, "feeds": cache.stats if cache else {}}
            if profile:
                manifest["profile"] = dict(planning_s=validating - started, validation_s=executing - validating,
                                           execution_s=perf_counter() - executing, peak_rss_bytes=peak_rss_bytes())
            report_progress(progress, "saving")

        if not batch and plans[0].inputs.mode == "custom":
            # A user-owned execution hook may consume its own engine outputs.
            result, details = self._simulate(plans[0], snapshot, **options, progress=progress)
            manifest["warnings"] = [*manifest["warnings"], *details.pop("warnings")]
            manifest.update(details)
            saving()
            saved = save_run(self.runs_dir, [result], manifest)
        else:
            key = (resume_key(manifest, plans, options, as_of=as_of, share_alphas=share_alphas,
                              share_signals=share_signals)
                   if batch and resume else None)
            with workspace(self.runs_dir, key) as work:
                stats = None
                if batch:
                    stats = run_accounts(labels, plans, snapshot, self._simulate, options, progress,
                                         workers=workers, share_alphas=share_alphas, share_signals=share_signals, work=work)
                    if resume and key is None:
                        stats["resume_unavailable"] = "A custom callback could not be fingerprinted."
                else:
                    with account_writer(work, 0, stream=True) as (directory, written):
                        result, details = self._simulate(plans[0], snapshot, **options, progress=progress)
                    finish_account(directory, 0, written, result, details)
                del snapshot
                saving()
                final, document = publish(work, manifest, stats=stats)
            # Removing the private hard links updates ctime. Capture file
            # identities only after cleanup so lazy readers can detect edits.
            saved = _open_run(final, document, verified=True)
        report_progress(progress, "complete", completed=1, total=1)
        return saved

    @staticmethod
    @profile_account
    def _simulate(plan, snapshot, *, start, end, settings, portfolio_registry, allocation_mode,
                  entry_percentage, initial_available_holdings, progress, alpha_cache=None, report_mode="full",
                  execution_engine="auto"):
        """Keep all decisions, account state and valuation warnings local to this strategy."""
        worker, inputs, allocation, original = plan
        trade_valid_stretches = snapshot.manifest.get("trade_valid_stretches", False)
        skip_problematic_tickers = snapshot.manifest.get("skip_problematic_tickers", False)
        manifest = dict(mode=inputs.mode, allocation_mode=allocation_mode, warnings=[])
        if inputs.mode != "signals":
            native_backend.python_only(execution_engine, manifest, "This strategy owns its portfolio execution.")
        if original["name"] == "file_strategy":
            keys = ("alpha_file", "strategy_file", "strategy_id", "fingerprints", "screen_id",
                    "screen_file", "screen_version", "screen_timeframe", "screen_exit_on_failure")
            manifest["strategy_files"] = {key: original["config"][key] for key in keys if key in original["config"]}
        common = dict(start=start, end=end, settings=settings, effective_starts=dict(snapshot.effective_starts))
        frames = _PreflightFrames(snapshot.frames)
        if isinstance(worker, UnifiedStrategy):
            from .strategies.rules import prepare_portfolio, prepare_signals
            feeds = {inputs.execution_timeframe: snapshot, **snapshot.additional_feeds}
            times = snapshot.bars
            manifest["graph"] = strategy_spec(worker)
        else:
            times = {symbol: {bar.timestamp: (bar.open, bar.close) for bar in bars}
                     for symbol, bars in snapshot.bars.items()}
        if inputs.mode == "portfolio":
            from .backtesting.factor_engine import run_target_portfolio
            if trade_valid_stretches:
                common["observed"] = snapshot.observed
            with measure("signal_preparation"):
                features = prepare_portfolio(worker, feeds, progress=progress, alpha_cache=alpha_cache)
            result = run_target_portfolio(frames, allocation, features=features, strategy=worker,
                                          bar_times=times, portfolio_registry=portfolio_registry,
                                          progress=progress, report_mode=report_mode, **common)
            manifest.update(allocation_mode="factor_targets",
                            factor_execution={"sale_proceeds": allocation.sale_proceeds,
                                              "funding": allocation.funding,
                                              "unfilled_orders": "expire_after_intended_open"})
        elif inputs.mode == "custom":
            isolated = deepcopy(worker)
            isolated._progress_callback = progress
            result = isolated.run_backtest({s: f.clone() for s, f in snapshot.frames.items()},
                                           bar_times=times, **common)
            if not isinstance(result, BacktestResult):
                raise TypeError("Portfolio strategy must return a BacktestResult.")
            if (result.symbol != "PORTFOLIO" or result.strategy_spec != strategy_spec(worker)
                    or strategy_spec(isolated) != strategy_spec(worker) or result.settings != settings):
                raise ValueError("Portfolio strategy returned an inconsistent symbol, specification, or settings.")
            result.metadata["strategy_owned_execution"] = True
            apply_custom_report(result, report_mode)
        else:
            with measure("signal_preparation"):
                signals = (prepare_signals(worker, feeds, progress=progress, alpha_cache=alpha_cache)
                           if isinstance(worker, UnifiedStrategy) else None)
            if trade_valid_stretches:
                common.update(entry_readiness=snapshot.entry_readiness, availability=snapshot.availability,
                              observed=snapshot.observed)
            result = run_portfolio_backtest(frames, worker, bar_times=times, signals=signals,
                                            execution_engine=execution_engine, engine_diagnostics=manifest,
                                            allocation_mode=allocation_mode, entry_percentage=entry_percentage,
                                            initial_available_holdings=initial_available_holdings,
                                            progress=progress, report_mode=report_mode, **common)
            if allocation_mode == "holding_slots":
                manifest["initial_available_holdings"] = initial_available_holdings
            if allocation_mode == "fixed_tenth":
                manifest["entry_percentage"] = format(entry_percentage.normalize(), "f")
        assumptions = dict(_price_assumptions(snapshot.manifest),
                           universe="User-selected symbols without historical membership reconstruction.",
                           selection=("Full-period exclusions may introduce selection bias."
                                      if skip_problematic_tickers else "Complete grid required after warm-up."))
        if snapshot.manifest.get("fill_isolated_intraday_bars"):
            assumptions["intraday_gaps"] = (
                "Isolated missing intraday bars use the prior close for OHLC and zero volume. "
                "These bars count toward indicator history and cannot fill orders."
            )
        if trade_valid_stretches:
            assumptions["selection"] = (
                "Each feed must rebuild consecutive history after gaps. Only observed closes can trigger signals. "
                "Existing holdings remain marked at the last observed price until data resumes."
            )
            if skip_problematic_tickers:
                assumptions["selection"] += " Full-period validation exclusions may introduce selection bias."
            if inputs.mode == "signals" and isinstance(worker, UnifiedStrategy):
                assumptions["pending_exits"] = (
                    "Signal and screen exits rejected for zero volume wait for the next positive-volume open. "
                    "Protective and mandatory exits retain priority."
                )
            _record_stale_positions(snapshot, result, manifest)
        result.strategy_spec = original
        result.metadata.update(flow="unified", mode=inputs.mode)
        _set_result_price_metadata(result, snapshot.manifest, assumptions)
        short = result.metadata.get("account_model", "").startswith("shared_cash_long_short")
        manifest.update(account_mode="shared_long_short_usd_portfolios" if short else "shared_long_only_usd_portfolios",
                        assumptions=assumptions)
        return result, manifest

    def list_runs(self):
        return list_runs(self.runs_dir)

    def load_run(self, run_id):
        return load_run(self.runs_dir, run_id)

    def export_run(self, run_id: str, destination) -> Path:
        """Save every strategy and its ledgers together as a portable ZIP."""
        from .run_archive import export_run
        return export_run(self.runs_dir, run_id, Path(destination).expanduser())

    def import_run(self, archive) -> ResearchRun:
        """Restore a ZIP from disk or a seekable upload, without running strategies."""
        from .run_archive import import_run
        if isinstance(archive, (str, Path)):
            archive = Path(archive).expanduser()
        return import_run(self.runs_dir, archive)

    def compare_runs(self, run_ids) -> pl.DataFrame:
        if isinstance(run_ids, (str, bytes)):
            raise ResearchError("Supply a list of run IDs.")
        comparisons = []
        for run_id in run_ids:
            run = self.load_run(run_id)
            if not comparisons:
                identity = comparison_identity(run.manifest)
            elif comparison_identity(run.manifest) != identity:
                raise ResearchError("Runs use different data revisions, periods, warm-up, calendars, execution rules or engine environments.")
            comparisons.append(run.comparison.with_columns(pl.lit(run.run_id).alias("run_id")))
            del run
        if not comparisons:
            raise ResearchError("Select at least one run.")
        return pl.concat(comparisons, how="diagonal_relaxed")
