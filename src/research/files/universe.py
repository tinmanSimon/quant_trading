"""Compose a named market-only screen into a file strategy's decision graph."""

from copy import deepcopy

from ..strategies.unified import _check_clock


def resolve_screen(catalog, definition, plan, exit_on_failure):
    """Require one unambiguous binding and one consistent alpha library."""
    from ..screening.library import ScreenPlan, load_screens
    from .discovery import sources_changed
    from .library import _Bound

    if type(exit_on_failure) is not bool:
        raise ValueError("exit_on_screen_failure must be True or False.")
    if plan is None and definition.screen_id is None:
        if exit_on_failure:
            raise ValueError("Select a daily screen before enabling screen exits.")
        return None, False
    if isinstance(definition, _Bound):
        raise ValueError("Specialized execution hooks cannot use a screen. Choose a signal or portfolio strategy.")
    if definition.screen_file and catalog.screen_file and definition.screen_file != catalog.screen_file:
        raise ValueError("The strategy and catalog specify different screen files.")
    source = definition.screen_file or catalog.screen_file
    if plan is None:
        if not source:
            raise ValueError("Provide screen_file in use_screen() or load_files(), or a resolved screen in resolve().")
        plan = load_screens(catalog.alpha_file, source, project_dir=catalog.project_dir).resolve(definition.screen_id)
    if not isinstance(plan, ScreenPlan):
        raise TypeError("Pass a resolved ScreenPlan from load_screens(...).resolve(...).")
    if ((definition.screen_id and definition.screen_id != plan.id) or (source and source != plan.screen_file)):
        raise ValueError("The supplied screen conflicts with the strategy's declared screen.")
    if plan.alpha_file != catalog.alpha_file:
        raise ValueError("The screen and strategy must use the same alpha file.")
    fingerprints = catalog.fingerprints
    if (any(fingerprints.get(k, v) != v for k, v in plan.fingerprints.items())
            or sources_changed(fingerprints | plan.fingerprints, project_dir=catalog.project_dir)):
        raise ValueError("The selected sources changed. Review and reload the strategy and screen files.")
    _check_clock(plan.timeframe, definition.execution_timeframe)
    exit_on_failure = exit_on_failure or definition.screen_exit_on_failure
    if exit_on_failure and (plan.timeframe != "1d" or definition.mode != "signals"):
        raise ValueError("Exiting on screen failure requires a daily screen and a signal strategy.")
    return plan, exit_on_failure


def _gate(name, clock, parents):
    return dict(name=name, role="filter", timeframe=clock, condition={"op": "always"},
                depends_on=list(parents), match="all")


def compose(screen, rules, functions, options, exit_on_failure):
    """Use the existing graph on each historical close. Never copy today's matching symbols."""
    gate = f"screen:{screen.id}"
    names = {r["name"]: f"{gate}/{r['name']}" for r in screen.rules}
    # A single terminal on the primary clock already represents the whole screen.
    direct = len(screen.terminals) == 1 and any(
        r["name"] == screen.terminals[0] and r["timeframe"] == screen.timeframe for r in screen.rules)
    if direct:
        names[screen.terminals[0]] = gate
    filters = deepcopy(screen.rules)
    for rule in filters:
        rule["name"] = names[rule["name"]]
        rule["depends_on"] = [names[key] for key in rule["depends_on"]]
    if not direct:
        filters.append(_gate(gate, screen.timeframe, [names[key] for key in screen.terminals]))
    functions.update({names[key]: fn for key, fn in screen.functions.items()})

    if options["mode"] == "portfolio":
        selection = options["selection"]
        if selection and selection != gate:
            # Intersect two independently evaluated pools at the rebalance decision.
            local = next((r["timeframe"] for r in rules if r["name"] == selection), None)
            clock = local if local == screen.timeframe else options["execution_timeframe"]
            combined = f"{gate}:selection"
            filters.append(_gate(combined, clock, [selection, gate]))
            gate = combined
        options["selection"] = gate
    else:
        for rule in rules:
            if rule["role"] not in ("entry", "short_entry"):
                continue
            deps = rule["depends_on"]
            if gate not in deps:
                deps.insert(0, gate)
            if rule["match"] == "any":
                # Preserve local alternatives and any pre-existing mandatory filters.
                required = rule["condition"].setdefault("mandatory", [])
                if gate not in required:
                    required.insert(0, gate)
                if len(deps) == len(required):
                    rule["match"] = "all"
        if exit_on_failure:
            if options.get("exit_on_screen_failure") not in (None, gate):
                raise ValueError("The strategy already has a different screen exit.")
            options["exit_on_screen_failure"] = gate
    if {r["name"] for r in rules} & {r["name"] for r in filters}:
        raise ValueError("A local rule conflicts with an imported screen rule. Rename that local rule.")
    return filters + rules
