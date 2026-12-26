"""Choose trusted local Python sources and inspect strategies before execution."""

import polars as pl
import streamlit as st

from dashboard.components.entry_decisions import policy_caption, policy_fields
from research import discover_screens, load_screens
from research.files import discover_files, load_files, sources_changed
from research.files.library import entry_policy_for
from research.strategies import PortfolioStrategy, StrategyTemplate, UnifiedStrategy
from research.timeframes import BACKTEST_TIMEFRAMES


_MODES = {"signals": "Buy and sell signals", "portfolio": "Portfolio rebalancing",
          "custom": "Strategy-owned execution"}
_SOURCES = {"files": "Python files", "registered": "Registered code"}


def _preview(title, rows, key):
    """Keep long lists searchable without rendering hundreds of input widgets."""
    if not rows:
        return
    with st.expander(f"{title} · {len(rows):,}"):
        query = st.text_input(f"Search {title.lower()}", key=f"backtest-search-{key}").strip().casefold()
        if query:
            rows = [r for r in rows if any(query in str(value).casefold() for value in r.values())]
        if not rows:
            st.caption("No matches.")
            return
        if len(rows) > 250:
            pages = (len(rows) + 249) // 250
            page = st.number_input(f"{title} page", min_value=1, max_value=pages,
                                   step=1, key=f"backtest-preview-{key}-page")
            st.caption(f"{len(rows):,} matches · 250 per page")
            rows = rows[(page - 1) * 250:page * 250]
        st.dataframe(pl.DataFrame(rows, infer_schema_length=None), hide_index=True)


def _signal_summary(worker):
    settings = ["Overnight positions allowed" if worker.allow_overnight else "Exit at the session close",
                "Long and short" if worker.enable_shorts else "Long only"]
    if worker.max_holding_days:
        settings.append(f"Maximum {worker.max_holding_days} sessions")
    for label, amount in (("Stop loss", worker.stop_loss), ("Trailing stop", worker.trailing_stop),
                          ("Take profit", worker.take_profit)):
        settings.append(f"{label} {amount:.2%}" if amount else f"{label} off")
    if worker.exit_on_screen_failure:
        settings.append(f"Exit when {worker.exit_on_screen_failure} fails")
    st.caption(" · ".join(settings))
    if entry_policy_for(worker) is not None:
        st.caption(policy_caption(worker.config["entry_policy"]))
    if worker.trailing_stop is not None:
        extremes = "highs for longs and lows for shorts" if worker.enable_shorts else "highs"
        fixed = " The tighter of the fixed and trailing stops applies." if worker.stop_loss else ""
        st.caption(f"The initial trailing stop uses the entry bar’s opening price. After each "
                   f"{worker.execution_timeframe} bar closes, {extremes} can tighten the stop "
                   f"for the next bar.{fixed}")


def _requirements(rule):
    dependencies = rule.get("depends_on", [])
    if rule.get("match") != "any":
        return " AND ".join(dependencies)
    mandatory = rule["condition"].get("mandatory", [])
    alternatives = " OR ".join(name for name in dependencies if name not in mandatory)
    return " AND ".join([*mandatory, f"({alternatives})"]) if mandatory else alternatives


def _summary(strategy, catalog):
    config = strategy.config
    if "screen_id" in config:
        st.caption(f"Universe screen · {config['screen_file']} · {config['screen_id']} · "
                   f"{config['screen_timeframe']} · v{config['screen_version']}")
    active = {item["id"] for item in strategy.factors}
    worker = strategy.worker
    specialized = not isinstance(worker, UnifiedStrategy)
    rules = "Specialized Python execution" if specialized else f"{len(strategy.rules):,} rules"
    st.caption(f"{len(active):,} required of {len(catalog.alphas):,} available alphas · "
               f"{rules} · Only required timeframes are loaded.")
    if specialized:
        with st.expander("Strategy settings"):
            st.json(worker.config)
    elif strategy.mode == "portfolio":
        policy = worker.portfolio
        schedule = policy["schedule"]
        frequency = schedule["name"]
        if frequency == "every_n_bars":
            bars = schedule["config"].get("bars", 1)
            frequency = f"every {bars} bars" if bars > 1 else "every bar"
        st.caption(f"Allocation · {policy['portfolio']['name']} · Rebalance · {frequency} · "
                   f"Cash reserve · {policy['cash_reserve']:.1%} · Position cap · {policy['max_position_weight']:.1%}")
        _preview("Scoring weights", [
            {"Alpha ID": weight["factor"], "Weight": weight["weight"],
             "Prefer": "Higher" if weight["direction"] == 1 else "Lower"}
            for weight in worker.weights
        ], "weights")
    else:
        _signal_summary(worker)
    _preview("Alphas", [
        {"Alpha ID": name, "Used": name in active, "Calculation": item["name"],
         "Timeframe": item["timeframe"], "Lookback": item["lookback"],
         "Depends on": ", ".join(item.get("depends_on", ())),
         "Description": item.get("description", "")}
        for name, item in catalog.alphas.items()
    ], "alphas")
    _preview("Strategy rules", [
        {"Rule": rule["name"], "Role": rule["role"], "Timeframe": rule["timeframe"],
         "Alphas": ", ".join(rule.get("alphas", [])),
         "Requires": _requirements(rule)}
        for rule in strategy.rules
    ], "rules")


def _pick(memory, ui, label, options, key, *, preferred=None, names=None):
    """Never silently substitute a different file or strategy after a deletion."""
    choices = list(options)
    previous = memory.values["widgets"].get(key)
    if isinstance(previous, str) and previous not in choices:
        choices.append(previous)
    if not choices:
        raise ValueError(f"No {label.lower()} options found in this project.")

    def display(value):
        if value not in options:
            return f"{value} (missing)"
        return f"{names[value]} · {value}" if names else value

    return memory.widget(ui.selectbox, label, options=choices, key=key, format_func=display,
                         index=choices.index(preferred) if preferred in choices else 0)


def _catalog(alpha, strategy, reload_files):
    """Cache only in this browser session. Never persist executable objects."""
    key = "backtest-file-catalog"
    cached = st.session_state.get(key)
    if (not reload_files and cached and cached[:2] == (alpha, strategy)
            and not sources_changed(cached[2].fingerprints)):
        return cached[2]
    st.session_state.pop(key, None)
    catalog = load_files(alpha, strategy)
    st.session_state[key] = (alpha, strategy, catalog)
    return catalog


def _reviewed_screens(memory, alpha, source, reload_files):
    """Pin explicit choices and strategies' own use_screen() files across reruns."""
    reviews = memory.values.setdefault("backtest_screen_reviews", {}).setdefault(alpha, {})
    expected = None if reload_files else reviews.get(source)
    if expected is not None and sources_changed(expected):
        raise ValueError(f"{source} or its dependencies changed. Review them and click Reload files to continue.")
    cached = st.session_state.get("backtest-screen-catalog")
    if (reload_files or not cached or (cached.alpha_file, cached.screen_file) != (alpha, source)
            or sources_changed(cached.fingerprints) or expected is not None and cached.fingerprints != expected):
        cached = load_screens(alpha, source, expected_fingerprints=expected)
        st.session_state["backtest-screen-catalog"] = cached
    reviews[source] = cached.fingerprints
    return cached


def _resolve_file(memory, catalog, identifier, options, reload_files):
    if not options and identifier in catalog.screen_bindings:
        screen_id, source = catalog.screen_bindings[identifier]
        if source:
            screens = _reviewed_screens(memory, catalog.alpha_file, source, reload_files)
            options = dict(screen=screens.resolve(screen_id))
    return catalog.resolve(identifier, **options)


def _screen_options(memory, alphas, reload_files):
    if not memory.widget(st.checkbox, "Use a universe screen", key="backtest-use-screen",
                         help="Apply a saved screen definition to the selected file strategies."):
        return {}
    if len(alphas) != 1:
        raise ValueError("Choose one shared alpha file to apply a common universe screen.")
    alpha, = alphas
    _, files = discover_screens()
    source = _pick(memory, st, "Screen file", files, "backtest-screen-file", preferred="examples/screens.py")
    if source not in files:
        raise ValueError("Choose an available screen file or restore its definition.")
    previous = memory.values.get("backtest_screen_source")
    if previous != source:
        memory.values["widgets"].pop("backtest-screen-id", None)
    cached = _reviewed_screens(memory, alpha, source, reload_files)
    memory.values["backtest_screen_source"] = source
    identifier = _pick(memory, st, "Universe screen", cached.screens, "backtest-screen-id", names=cached.screens)
    plan = cached.resolve(identifier)
    st.caption("Membership is calculated at historical decision times across the selected tickers. "
               "Only passing tickers can enter or join a portfolio selection. Existing exit rules still apply.")
    exit_on_failure = plan.timeframe == "1d" and memory.widget(
        st.checkbox, "Exit on daily screen failure", key="backtest-screen-exit",
        help="Signal strategies only. A known failure at the preceding daily close can exit a holding.")
    return dict(screen=plan, exit_on_screen_failure=exit_on_failure)


def _many(memory, label, options, key, *, default, display=str):
    """Keep missing choices visible so a saved comparison cannot silently shrink."""
    previous = memory.values["widgets"].get(key, [])
    missing = [k for k in previous if k not in options]
    chosen = memory.widget(st.multiselect, label, key=key, options=[*options, *missing],
                           default=default, format_func=lambda k: f"{k} (missing)" if k in missing else display(k))
    if any(k in missing for k in chosen):
        raise ValueError(f"Restore or remove the missing selection in {label}.")
    return chosen


def _batch_summary(selections, timeframe):
    """Show the union of data requirements without combining individual accounts."""
    lookbacks, rows, modes = {}, [], set()
    show_trailing = any(isinstance(worker, UnifiedStrategy) and worker.trailing_stop is not None
                        for _, _, _, worker in selections)
    for strategy, history, mode, worker in selections:
        for tf, count in history.items():
            lookbacks[tf] = max(lookbacks.get(tf, 0), count)
        modes.add(mode)
        config = strategy.config
        rows.append({"Strategy": config.get("strategy_id", strategy.name),
                     **({"Name": config["label"], "Strategy file": config["strategy_file"],
                         "Alpha file": config["alpha_file"]} if strategy.name == "file_strategy" else {}),
                     "Version": strategy.version, "Interval": getattr(strategy, "execution_timeframe", timeframe),
                     "Execution": _MODES[mode],
                     "History": " · ".join(f"{tf} × {count}" for tf, count in history.items())})
        if "screen_id" in config:
            rows[-1]["Universe screen"] = f"{config['screen_file']} · {config['screen_id']}"
        if entry_policy_for(worker) is not None:
            rows[-1].update(policy_fields(worker.config["entry_policy"]))
        if show_trailing:
            amount = worker.trailing_stop if isinstance(worker, UnifiedStrategy) else None
            rows[-1]["Trailing stop"] = f"{amount:.2%}" if amount is not None else "Off"
    st.caption(f"{len(rows):,} strategies · Each account starts with the same capital. "
               "Market data is validated once. Results are ranked by total P&L.")
    _preview("Selected strategies", rows, "batch")
    mode = next(m for m in ("signals", "custom", "portfolio") if m in modes)
    if len(modes) > 1:
        st.caption("Capital allocation settings apply to signal strategies. Portfolio strategies use their own sizing.")
    return [strategy for strategy, _, _, _ in selections], timeframe, lookbacks, mode


def _batch_files(memory, alpha_files, strategy_files, reload_files):
    saved = memory.values["widgets"]
    previous = saved.get("backtest-strategy-file")
    paths = _many(memory, "Strategy files", strategy_files, "backtest-strategy-files",
                  default=[previous] if previous in strategy_files else strategy_files[:1])
    if not paths:
        st.info("Choose one or more strategy files to see their strategies.")
        return None
    # Keep the pairing when a file is deselected and only one path remains.
    separate = (len(paths) > 1 or saved.get("backtest-separate-alpha-files")) and memory.widget(
        st.checkbox, "Choose alpha files separately", value=False, key="backtest-separate-alpha-files",
    )
    preferred = saved.get("backtest-batch-alpha-file", saved.get("backtest-alpha-file", "examples/alphas.py"))
    if separate:
        pairs = {path: _pick(memory, st, f"Alpha file for {path}", alpha_files,
                             f"backtest-batch-alpha-{path}", preferred=preferred) for path in paths}
    else:
        alpha = _pick(memory, st, "Alpha file", alpha_files, "backtest-batch-alpha-file", preferred=preferred)
        pairs = dict.fromkeys(paths, alpha)
    if any(alpha not in alpha_files for alpha in pairs.values()):
        raise ValueError("A selected alpha file is missing. Restore the file or choose another one.")

    options = _screen_options(memory, set(pairs.values()), reload_files)
    cache = st.session_state.pop("backtest-batch-catalogs", {})
    catalogs = {}
    for path, alpha in pairs.items():
        catalog = cache.get(path)
        if reload_files or not catalog or catalog.alpha_file != alpha or sources_changed(catalog.fingerprints):
            catalog = load_files(alpha, path)
        catalogs[path] = catalog
    st.session_state["backtest-batch-catalogs"] = catalogs
    clocks = {(path, key): interval for path, catalog in catalogs.items()
              for key, interval in catalog.execution_timeframes.items()}
    intervals = list(dict.fromkeys(clocks.values()))
    timeframe = "all"
    if len(intervals) > 1:
        timeframe = memory.widget(st.selectbox, "Execution interval", key="backtest-batch-timeframe",
                                  options=["all", *intervals], format_func=lambda tf: "All intervals" if tf == "all" else tf)
    matches = [key for key, tf in clocks.items() if timeframe == "all" or tf == timeframe]
    if timeframe != "all":
        st.caption(f"{len(matches):,} of {len(clocks):,} strategies use {timeframe} execution.")
        unmatched = [path for path in paths if timeframe not in catalogs[path].execution_timeframes.values()]
        if unmatched:
            st.warning(f"No {timeframe} strategies in {', '.join(unmatched)}.")

    def label(pair):
        path, identifier = pair
        return f"{catalogs[path].strategies[identifier]} · {identifier} · {path}"

    chosen = matches
    if not memory.widget(st.checkbox, "Run all matching strategies", value=True, key="backtest-all-strategies"):
        key = f"backtest-strategies-{timeframe}"
        # Removing a whole file intentionally removes its selected strategies.
        if key in saved:
            saved[key] = [pair for pair in saved[key] if pair[0] in paths]
        chosen = _many(memory, "Strategies", matches, key, default=matches[:2], display=label)
    if len(chosen) < 2:
        st.info("Choose at least two strategies to compare performance.")
        return None
    validate = st.button("Validate strategies", key="backtest-validate-strategies")
    strategies = [_resolve_file(memory, catalogs[path], identifier, options, reload_files)
                  for path, identifier in chosen]
    if validate:
        st.success("All selected strategies and alpha references are valid. Market data is checked when you run.")
    execution = {strategy.execution_timeframe for strategy in strategies}
    return _batch_summary([(s, s.lookbacks, s.mode, s.worker) for s in strategies],
                          strategies[0].execution_timeframe if len(execution) == 1 else None)


def _files(memory, available, batch):
    st.caption("Selecting a file executes local Python code. Use trusted sources in "
               "`private_strategies/alphas/` and `private_strategies/strategies/`.")
    reload_files = st.button("Reload files", key="backtest-reload-files",
                             help="Rescan the local folders and reimport the selected Python files.")
    alpha_files, strategy_files = discover_files()
    if batch:
        return _batch_files(memory, alpha_files, strategy_files, reload_files)
    left, right = st.columns(2)
    alpha = _pick(memory, left, "Alpha file", alpha_files, "backtest-alpha-file", preferred="examples/alphas.py")
    path = _pick(memory, right, "Strategy file", strategy_files, "backtest-strategy-file",
                 preferred="examples/strategies.py")
    if alpha not in alpha_files or path not in strategy_files:
        raise ValueError("A selected file is missing. Restore the file or choose another one.")
    options = _screen_options(memory, {alpha}, reload_files)
    catalog = _catalog(alpha, path, reload_files)
    if not catalog.strategies:
        raise ValueError(f"No strategies were defined in {path}.")
    saved = memory.values["widgets"]
    previous = saved.get("backtest-strategy")
    auto = memory.values.get("suggested_strategy")
    # Reconsider a suggested example on data-source changes only if the
    # user has not selected a different strategy in the meantime.
    if path != memory.values.get("selected_strategy_file") or (previous == auto and previous in catalog.strategies):
        saved.pop("backtest-strategy", None)
        memory.values["selected_strategy_file"] = path
    preferred = None
    if path == "examples/strategies.py":
        # Preserve the former execution interval only as an initial hint.
        # A file strategy's own clocks always govern subsequent runs.
        tf = saved.get("backtest-timeframe")
        if tf not in available:
            tf = next(t for t in ("15m", *BACKTEST_TIMEFRAMES) if t in available)
        if saved.get("backtest-execution") == "portfolio" and "1d" in available:
            preferred = "portfolio" if tf == "15m" else "portfolio_daily"
        elif tf == "15m" and "1d" in available:
            preferred = "signals"
        else:
            preferred = {"1d": "daily", "15m": "intraday", "1h": "hourly"}.get(tf, f"single_{tf}")
    memory.values["suggested_strategy"] = preferred if "backtest-strategy" not in saved else None
    identifier = _pick(memory, st, "Strategy", catalog.strategies, "backtest-strategy",
                       preferred=preferred, names=catalog.strategies)
    if identifier not in catalog.strategies:
        raise ValueError(f"{identifier} is missing from {path}. Choose a strategy or restore its definition.")
    validate = st.button("Validate strategy", key="backtest-validate-strategy",
                         help="Check the selected logic and its dependencies without running a simulation.")
    strategy = _resolve_file(memory, catalog, identifier, options, reload_files)
    if validate:
        st.success("Strategy and alpha references are valid. Market data is checked when you run.")
    _summary(strategy, catalog)
    return strategy, strategy.execution_timeframe, strategy.lookbacks, strategy.mode


def _registered(memory, entries, registry, available, batch):
    """Specialized Python extensions supply the complete parameter set."""
    def label(k):
        name = f"{entries[k].label} (v{k[1]})"
        return f"{name} · {k[0]}" if batch else name

    if batch:
        keys = _many(memory, "Strategies", entries, "backtest-registered-strategies",
                     default=list(entries)[:2], display=label)
        if len(keys) < 2:
            st.info("Choose at least two registered strategies to compare performance.")
            return None
    else:
        keys = [memory.widget(st.selectbox, "Strategy", options=list(entries), key="backtest-registered",
                              format_func=label)]
    strategies = []
    allowed = None
    for key in keys:
        entry = entries[key]
        if not batch and entry.description:
            st.caption(entry.description)
        strategy = registry.load(dict(name=entry.name, version=entry.version, config=entry.default_config))
        strategies.append(strategy)
        supported = getattr(strategy, "supported_timeframes", None) or BACKTEST_TIMEFRAMES
        allowed = supported if allowed is None else [tf for tf in allowed if tf in supported]
    if not allowed:
        raise ValueError("The selected strategies have no common execution interval.")
    timeframes = [tf for tf in allowed if tf in available]
    if not timeframes:
        raise ValueError(f"This extension requires {' or '.join(allowed)} data.")
    timeframe = memory.widget(st.selectbox, "Execution interval", options=timeframes,
                              key="backtest-registered-timeframe")
    selections = []
    for strategy in strategies:
        worker = strategy.build(timeframe) if isinstance(strategy, StrategyTemplate) else strategy
        if isinstance(worker, UnifiedStrategy):
            lookbacks, mode = worker.lookbacks, worker.mode
        else:
            lookbacks = {timeframe: worker.lookback}
            mode = "custom" if isinstance(worker, PortfolioStrategy) else "signals"
        selections.append((strategy, lookbacks, mode, worker))
    if batch:
        return _batch_summary(selections, timeframe)
    strategy, lookbacks, mode, worker = selections[0]
    if isinstance(worker, UnifiedStrategy) and mode == "signals":
        _signal_summary(worker)
    if strategy.config:
        with st.expander("Registered settings"):
            st.json(strategy.config)
    return strategy, timeframe, lookbacks, mode


def strategy_controls(research, memory, available):
    st.subheader("Strategy")
    if request := st.session_state.pop("screen-backtest-request", None):
        # A handoff carries the reviewed definition only. Selecting today's
        # passing symbols would exclude tickers that qualified in the past.
        memory.values["widgets"].update({
            "backtest-strategy-source": "files", "backtest-compare-strategies": False,
            "backtest-alpha-file": request["alpha_file"], "backtest-use-screen": True,
            "backtest-screen-file": request["screen_file"], "backtest-screen-id": request["screen_id"],
            "backtest-screen-exit": False,
        })
        memory.values["backtest_screen_source"] = request["screen_file"]
        reviews = memory.values.setdefault("backtest_screen_reviews", {}).setdefault(request["alpha_file"], {})
        reviews[request["screen_file"]] = dict(request["fingerprints"])
    try:
        # Keep extension errors independent from the file workflow.
        entries = {entry.key: entry for entry in research.strategy_registry.definitions()
                   if entry.name != UnifiedStrategy.name}
    except Exception as exc:
        st.warning(f"Registered code unavailable. {exc}")
        entries = {}
    source = memory.widget(st.radio, "Strategy source", options=list(_SOURCES),
                           key="backtest-strategy-source", format_func=_SOURCES.get,
                           horizontal=True) if entries else "files"
    batch = memory.widget(st.checkbox, "Compare strategies", value=False, key="backtest-compare-strategies",
                          help="Run separate accounts on the same market data and rank them by total P&L.")
    try:
        if source == "registered":
            selection = _registered(memory, entries, research.strategy_registry, available, batch)
        else:
            selection = _files(memory, available, batch)
    except Exception as exc:
        # A syntax or dependency error in a local script must not leave the
        # previous strategy runnable or prevent selecting another file.
        st.error(f"Cannot use these strategies. {exc}" if batch else f"Cannot use this strategy. {exc}")
        return None
    if selection is None:
        return None
    strategy, timeframe, lookbacks, mode = selection
    if not batch:
        st.caption(f"{_MODES[mode]} · Execution interval · {timeframe}")
    st.caption("Required history · " + " · ".join(f"{tf} × {count} bars" for tf, count in lookbacks.items()))
    if missing := set(lookbacks) - available:
        st.warning(f"No local coverage for {', '.join(sorted(missing))} in the selected source.")
        if batch and source == "files":
            affected = [f"{s.config['strategy_file']} · {s.strategy_id}" for s in strategy if set(s.lookbacks) & missing]
            remaining = f" and {len(affected) - 5:,} more" if len(affected) > 5 else ""
            st.warning("Choose another data source or deselect strategies requiring missing feeds. "
                       f"Affected strategies · {', '.join(affected[:5])}{remaining}.")
    return strategy, timeframe, set(lookbacks), mode
