"""Durable workspace-local simulations with atomic replacement and stale-tab protection."""

from contextlib import contextmanager, closing
from dataclasses import fields, is_dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from uuid import uuid4

from data_pipeline import DataQuery
from data_pipeline.exceptions import DataPipelineError
from data_pipeline.security_master import adjustment_master_id, is_security_id, load_master, raw_master_id
from data_pipeline.storage.models import DatasetRef
from research.api import Research

from .account import Order, Position, Run, SimulationError, Trade, Valuation, positive_amount
from .feeds import SimulationPipeline, recipe_name


_UNITS = {"day": 86400, "hour": 3600, "minute": 60, "second": 1}


def _encode(value):
    if isinstance(value, Decimal):
        return {"$amount": str(value)}
    if isinstance(value, datetime):
        return {"$time": value.isoformat()}
    if is_dataclass(value):
        return {f.name: getattr(value, f.name) for f in fields(value)}
    raise TypeError(f"Unsupported simulation value: {type(value)}")


def _decode(value):
    if value.keys() == {"$amount"}:
        return Decimal(value["$amount"])
    if value.keys() == {"$time"}:
        return datetime.fromisoformat(value["$time"])
    return value


def _restore(row):
    state = json.loads(row["state"], object_hook=_decode)
    state["sources"] = tuple(DatasetRef(*r) for r in json.loads(row["sources"], object_hook=_decode))
    if "trades" not in state:
        # Older accounts kept a single fill directly on each whole-share order.
        for position in state["positions"].values():
            position["quantity"] = Decimal(position["quantity"])
        trades = []
        for order in state["orders"]:
            order["quantity"] = Decimal(order["quantity"])
            if order["filled_at"]:
                trades.append({f.name: order[f.name] for f in fields(Trade)})
                order["filled_quantity"] = order["quantity"]
                order["filled_value"] = order["price"] * order["quantity"]
            for key in ("price", "cash_after", "realized", "fill_number"):
                order.pop(key)
        state["trades"] = sorted(trades, key=lambda trade: trade["fill_number"])
    state["positions"] = {s: Position(**p) for s, p in state["positions"].items()}
    state["orders"] = [Order(**order) for order in state["orders"]]
    state["trades"] = [Trade(**trade) for trade in state["trades"]]
    state["curve"] = [Valuation(**point) for point in state["curve"]]
    return Run(**state)


def _summary(run):
    return dict(run_id=run.run_id, start=run.start, end=run.now, provider=run.provider, layer=run.layer,
                tickers=len(run.by_symbol), fills=len(run.trades), initial_cash=run.initial_cash,
                equity=run.equity, pnl=run.equity - run.initial_cash, realized=run.realized)


def _utc(value):
    if not isinstance(value, datetime) or value.utcoffset() is None or value.microsecond:
        raise SimulationError("Choose a timezone-aware start time accurate to whole seconds.")
    if value > datetime.now(UTC):
        raise SimulationError("The simulation clock cannot go beyond the present.")
    return value.astimezone(UTC)


class SimulationResearch(Research):
    """Keep normal research capabilities, scoped to one pinned run and clock."""

    def __init__(self, base, run):
        super().__init__(base.pipeline.store.data_dir, base.runs_dir / "historic_simulation" / run.run_id,
                         strategies=base.strategies, instruments=base.instruments,
                         screen_cache_bytes=base.screen_cache_bytes)
        self.pipeline = SimulationPipeline(base.pipeline, run)
        self.simulation = run
        # A new scoped view is created on every advance. The screen engine
        # keeps a separate, run-keyed checkpoint in the originating workspace.
        self._screen_cache = base._screen_cache
        self._screen_history_cache = base._screen_history_cache

    def _snapshot(self, tickers, inputs, **kwargs):
        if isinstance(tickers, (str, bytes)):
            raise SimulationError("Supply the tickers as a collection.")
        provider = DataQuery(provider=kwargs["provider"]).provider
        symbols = tuple(DataQuery(provider=provider, symbol=s).symbol for s in tickers)
        self.pipeline.check_selection(kwargs["layer"], provider, symbols)
        cutoff = self.pipeline.cutoff
        end = DataQuery(start=kwargs["start"], end=kwargs["end"]).end
        as_of = DataQuery(end=kwargs["as_of"]).end
        if end is None or end > cutoff or (as_of is not None and as_of > cutoff):
            raise SimulationError("Backtests cannot extend beyond the simulation clock.")
        kwargs["as_of"] = as_of or cutoff
        snapshot = super()._snapshot(symbols, inputs, **kwargs)
        snapshot.manifest["historic_simulation"] = self.pipeline.simulation_context
        return snapshot

    def import_run(self, archive):
        raise SimulationError("End the simulation before importing outside results.")


class Simulator:
    """One active run for a pair of dashboard directories, including across restarts."""

    def __init__(self, research):
        self._research = research
        self._pipeline = research.pipeline
        self._workspace = str(Path(self._pipeline.store.data_dir).resolve())
        self.path = Path(research.runs_dir) / "historic_simulation" / "simulations.sqlite"

    @contextmanager
    def _database(self, *, write=False):
        if write:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=10)) as db, db:
            db.row_factory = sqlite3.Row
            if write:
                db.execute("BEGIN IMMEDIATE")
                db.execute("""CREATE TABLE IF NOT EXISTS simulations(
                    run_id TEXT PRIMARY KEY, workspace TEXT NOT NULL, ended INTEGER NOT NULL,
                    sources TEXT NOT NULL, state TEXT NOT NULL, summary TEXT NOT NULL)""")
                db.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_active ON simulations(workspace) WHERE ended=0")
            yield db

    def _save(self, db, run, *, new=False):
        run.version += 1
        # Keep the potentially large immutable universe separate from the ledger.
        state = json.dumps({f.name: getattr(run, f.name) for f in fields(run) if f.name != "sources"},
                           default=_encode, allow_nan=False)
        summary = json.dumps(_summary(run), default=_encode)
        if new:
            db.execute("INSERT INTO simulations VALUES (?,?,?,?,?,?)",
                       (run.run_id, self._workspace, 0, json.dumps(run.sources, default=_encode), state, summary))
        else:
            db.execute("UPDATE simulations SET ended=?, state=?, summary=? WHERE run_id=? AND workspace=?",
                       (int(run.ended), state, summary, run.run_id, self._workspace))

    def _current(self, db):
        row = db.execute("SELECT state, sources FROM simulations WHERE workspace=? AND ended=0",
                         (self._workspace,)).fetchone()
        return _restore(row) if row else None

    def active(self):
        if self.path.is_file():
            with self._database() as db:
                return self._current(db)
        return None

    def active_id(self):
        """Check a deferred view without loading a potentially large universe."""
        if not self.path.is_file():
            return None
        with self._database() as db:
            row = db.execute("SELECT run_id FROM simulations WHERE workspace=? AND ended=0",
                             (self._workspace,)).fetchone()
            return row[0] if row else None

    def active_clock(self):
        """Check a completed screen against the run and clock without reloading every pin."""
        if not self.path.is_file():
            return None
        with self._database() as db:
            row = db.execute("SELECT run_id, summary FROM simulations WHERE workspace=? AND ended=0",
                             (self._workspace,)).fetchone()
            if row:
                # _save writes the current clock as the summary's end time.
                return row["run_id"], json.loads(row["summary"], object_hook=_decode)["end"]
        return None

    def history(self):
        if not self.path.is_file():
            return []
        with self._database() as db:
            rows = db.execute("SELECT summary FROM simulations WHERE workspace=? AND ended=1 ORDER BY rowid DESC",
                              (self._workspace,))
            return [json.loads(row[0], object_hook=_decode) for row in rows]

    def result(self, run_id):
        if not self.path.is_file():
            raise SimulationError("Unknown completed simulation.")
        with self._database() as db:
            row = db.execute("SELECT state, sources FROM simulations WHERE workspace=? AND run_id=? AND ended=1",
                             (self._workspace, run_id)).fetchone()
            if row:
                return _restore(row)
        raise SimulationError("Unknown completed simulation.")

    def research(self, run):
        return SimulationResearch(self._research, run)

    def catalog(self, layer):
        return self._pipeline.store.active_series(layer)

    def recipe_labels(self, refs):
        labels = {}
        with self._pipeline.read_session():
            for ref in refs:
                if ref.pipeline_id in labels:
                    continue
                try:
                    item = self._pipeline.get_metadata(ref.dataset_id)
                    label = recipe_name(item.processors_json)
                    if adjustment_master_id(item.adjustment_json):
                        checksum = json.loads(item.adjustment_json)["snapshot_checksum"]
                        label = f"Permanent IDs · {label} · snapshot {checksum[:12]}"
                except (SimulationError, DataPipelineError):
                    label = "Unavailable for simulation"
                labels[ref.pipeline_id] = f"{label} · {ref.pipeline_id[:12]}"
        return labels

    def setup_labels(self, refs):
        """Only for account setup. In-progress research uses a clock-limited view."""
        examples = {ref.pipeline_id: ref for ref in refs if is_security_id(ref.symbol)}
        if not examples:
            return {}
        keys = set()
        with self._pipeline.read_session():
            for ref in examples.values():
                item = self._pipeline.get_metadata(ref.dataset_id)
                keys.add(adjustment_master_id(item.adjustment_json) if ref.pipeline_id else raw_master_id(item))
        if len(keys) != 1 or None in keys:
            raise SimulationError("Choose pipelines from one permanent security snapshot.")
        master = load_master(self._pipeline.store.data_dir, keys.pop())
        if any(ref.symbol not in master.by_id for ref in refs):
            raise SimulationError("Choose one set of permanent-ID histories.")
        return {s: master.describe(s) for s in {ref.symbol for ref in refs}}

    def _select(self, layer, provider, tickers, pipelines):
        if isinstance(tickers, (str, bytes)):
            raise SimulationError("Choose tickers from the local catalog.")
        selected = (None if tickers is None else
                    {DataQuery(provider=provider, symbol=s).symbol for s in tickers})
        refs = tuple(r for r in self.catalog(layer) if r.provider == provider
                     and (selected is None or r.symbol in selected)
                     and (r.timeframe not in pipelines or pipelines[r.timeframe] == r.pipeline_id))
        if not refs or selected is not None and selected != {r.symbol for r in refs}:
            raise SimulationError("Select one or more available tickers for this provider and layer.")
        if provider == "massive" and len({is_security_id(r.symbol) for r in refs}) > 1:
            raise SimulationError("Select permanent IDs or original ticker histories separately.")
        recipes = {}
        for ref in refs:
            key = ref.symbol, ref.timeframe
            if recipes.setdefault(key, ref.pipeline_id) != ref.pipeline_id:
                raise SimulationError(f"Choose one processing pipeline for {ref.timeframe} bars.")
        return refs

    @staticmethod
    def _check(current, expected):
        def revision(run):
            return (run.run_id, run.version) if run is not None else None
        if revision(current) != revision(expected):
            raise SimulationError("This simulation changed in another tab. Refresh before trying again.")

    def start(self, *, start, layer, provider, tickers=None, cash=10000, pipelines=None, previous=...):
        """None selects all current symbols. Validate before retiring the old account."""
        start = _utc(start)
        cash = positive_amount(cash, "Starting cash")
        query = DataQuery(layer=layer, provider=provider)
        if not query.provider:
            raise SimulationError("Choose one provider.")
        with self._pipeline.read_session():
            refs = self._select(layer, query.provider, tickers, pipelines or {})
            run = Run(uuid4().hex, layer, query.provider, refs, start, start, cash, cash)
            if layer == "processed":
                SimulationPipeline(self._pipeline, run).validate_recipes()
        run.record(start)
        with self._database(write=True) as db:
            current = self._current(db)
            if previous is not ...:
                self._check(current, previous)
            if current:
                current.finish()
                self._save(db, current)
            self._save(db, run, new=True)
        return run

    @contextmanager
    def _edit(self, expected):
        with self._database(write=True) as db:
            current = self._current(db)
            self._check(current, expected)
            if current is None:
                raise SimulationError("Start a simulation first.")
            yield current
            self._save(db, current)

    def place(self, run, **order):
        with self._edit(run) as current:
            current.place(**order)
        return current

    def cancel(self, run, number):
        with self._edit(run) as current:
            current.cancel(number)
        return current

    def advance(self, run, count, unit):
        if type(count) is not int or count < 1 or unit not in _UNITS:
            raise SimulationError("Advance by a positive whole number of days, hours, minutes or seconds.")
        with self._edit(run) as current:
            try:
                target = _utc(current.now + timedelta(seconds=count * _UNITS[unit]))
            except OverflowError:
                raise SimulationError("Choose a smaller time advance.") from None
            view = SimulationPipeline(self._pipeline, current)
            current.advance(target, view.execution_events(current, target))
        return current

    def finish(self, run):
        with self._edit(run) as current:
            current.finish()
        return current
