"""Screen authoring, source isolation and graph compilation without market data."""

from pathlib import Path
from textwrap import dedent

import pytest

from research import Alpha, ScreenLibrary, discover_files, discover_screens, load_files, load_screens
from research.files.discovery import sources_changed


ALPHAS = "private_strategies/alphas/prices.py"
SCREENS = "private_strategies/screens/list.py"


def _write(root, relative, text):
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(dedent(text))
    return path


def _catalog(root, rules, extra_alphas=""):
    _write(root, ALPHAS, dedent("""
        from research import AlphaLibrary
        alphas = AlphaLibrary()
        alphas.add("daily", "close", "1d")
        alphas.add("price", "close", "15m")
        alphas.add("unused", "sma", "1m", 100)
    """) + dedent(extra_alphas))
    _write(root, SCREENS, dedent("""
        from research import Alpha, ScreenLibrary
        screens = ScreenLibrary()
        s = screens.create("screen", "First", timeframe="15m")
    """) + dedent(rules))
    return load_screens(ALPHAS, SCREENS, project_dir=root)


def test_examples_use_only_market_filters_and_infer_history_on_native_clocks():
    catalog = load_screens("examples/alphas.py", "examples/screens.py", project_dir=Path(__file__).parents[1])
    assert list(catalog.screens) == ["daily_uptrend", "intraday_cross"]
    daily = catalog.resolve("daily_uptrend")
    assert daily.mode == "screen" and daily.lookbacks == {"1d": 21}
    assert daily.terminals == ("uptrend",)
    assert daily.show == ("close_1d", "sma_1d_20", "momentum")
    plan = catalog.resolve("intraday_cross")
    assert plan.lookbacks == {"15m": 11, "1d": 21}
    assert plan.terminals == ("cross",)
    assert [(r["role"], r["timeframe"]) for r in plan.ordered_rules] == [("filter", "1d"), ("filter", "15m")]
    assert plan.ordered_rules[1]["depends_on"] == ["uptrend"]
    assert plan.rule_inputs["cross"] == ["close_15m", "sma_15m_10"]
    assert not plan.functions


def test_screen_files_discovered_separately_and_track_relative_helpers(tmp_path):
    helper = _write(tmp_path, "private_strategies/_helper.py", "limit = 20")
    _catalog(tmp_path, """
        from .._helper import limit
        s.filter(Alpha("price") > limit)
    """)
    bomb = "raise AssertionError('must not import unrelated sources')"
    _write(tmp_path, "private_strategies/screens/_private.py", bomb)
    _write(tmp_path, "private_strategies/strategies/other.py", bomb)
    (tmp_path / "private_strategies/screens/link.py").symlink_to(tmp_path / SCREENS)
    assert discover_screens(tmp_path) == ([ALPHAS], [SCREENS])
    assert SCREENS not in discover_files(tmp_path)[1]
    with pytest.raises(ValueError, match="unavailable strategy"):
        load_files(ALPHAS, SCREENS, project_dir=tmp_path)
    with pytest.raises(ValueError, match="unavailable screen"):
        load_screens(ALPHAS, "private_strategies/strategies/other.py", project_dir=tmp_path)
    plan = load_screens(ALPHAS, SCREENS, project_dir=tmp_path).resolve("screen")
    assert set(plan.fingerprints) == {ALPHAS, SCREENS, "private_strategies/_helper.py"}
    assert not sources_changed(plan.fingerprints, project_dir=tmp_path)
    helper.write_text("limit = 40")
    assert sources_changed(plan.fingerprints, project_dir=tmp_path)
    updated = load_screens(ALPHAS, SCREENS, project_dir=tmp_path).resolve("screen")
    assert [s.rules[0]["condition"]["tree"]["value"] for s in (plan, updated)] == [20, 40]


@pytest.mark.parametrize("changed", [ALPHAS, SCREENS, "private_strategies/_helper.py",
                                    "private_strategies/screens/__init__.py"])
def test_automatic_reload_checks_source_bytes_before_executing_them(tmp_path, changed):
    _write(tmp_path, "private_strategies/_helper.py", "limit = 20")
    catalog = _catalog(tmp_path, """
        from .._helper import limit
        s.filter(Alpha("price") > limit)
    """)
    options = dict(project_dir=tmp_path, expected_fingerprints=catalog.fingerprints)
    assert load_screens(ALPHAS, SCREENS, **options).resolve("screen").id == "screen"
    marker = tmp_path / "executed"
    _write(tmp_path, changed, f"from pathlib import Path\nPath({str(marker)!r}).touch()")
    with pytest.raises(ValueError, match="changed"):
        load_screens(ALPHAS, SCREENS, **options)
    assert not marker.exists()


def test_mixed_filters_ranking_and_output_only_alphas_resolve_in_dependency_order(tmp_path):
    catalog = _catalog(tmp_path, """
        gate = s.filter(Alpha("daily") > 0, id="gate")

        @s.filter(id="positive", alphas=["delta"], history=3, requires=[gate])
        def custom(ctx):
            raise AssertionError("Filter executed before market data was available")

        s.filter(Alpha("price").top_n(5), id="rank", requires=[custom])
        s.filter(Alpha("price") > Alpha("price").lag(), id="rising")
        s.show("volume").show("delta")
    """, """
        @alphas.custom("delta", "15m", 2, depends_on=["avg"])
        def delta(bars, inputs):
            return inputs["avg"][-1] - inputs["avg"][0]

        alphas.add("avg", "sma", "15m", 10)
        alphas.add("volume", "volume", "15m")
    """)
    assert catalog.screens == {"screen": "First"}
    plan = catalog.resolve("screen")
    assert plan.lookbacks == {"1d": 1, "15m": 13}
    assert plan.observations["delta"] == 11
    assert set(plan.factor_specs) == {"daily", "avg", "delta", "price", "volume"}
    ids = [f["id"] for f in plan.factors]
    assert ids.index("avg") < ids.index("delta")
    assert plan.show == ("volume", "delta") and plan.terminals == ("rank", "rising")
    assert list(plan.functions) == ["positive"]
    assert plan.rules[2]["depends_on"] == ["positive"]
    assert plan.rules[2]["condition"]["weights"] == [{"factor": "price", "direction": 1, "weight": 1.0}]
    assert plan.rules[0]["timeframe"] == "1d"
    assert plan.rules[1]["condition"]["history"] == {"delta": 3}
    assert plan.rules[3]["condition"]["history"] == {"price": 2}


@pytest.mark.parametrize(("code", "reason"), [
    ("", "at least one screen filter"),
    ('s.filter(Alpha("price") > 0, timeframe="1d")', "faster"),
    ('s.filter(Alpha("daily") > 0, requires=["bad"])', "Unknown rule dependencies"),
    ('s.filter(Alpha("price") > 0, id="bad", requires=["bad"])', "cycle"),
    ('s.filter(Alpha("daily").percentile(0))', "positive fraction"),
    ('s.filter(Alpha("typo") > 0)', "Missing alpha IDs"),
    ('s.filter(Alpha("price") > 0)\ns.show("typo")', "Missing alpha IDs"),
])
def test_invalid_screen_fails_independently_on_resolution(tmp_path, code, reason):
    catalog = _catalog(tmp_path, code + '\nscreens.create("valid").filter(Alpha("daily") > 0)')
    with pytest.raises(ValueError, match=reason):
        catalog.resolve("screen")
    assert catalog.resolve("valid").lookbacks == {"1d": 1}
    with pytest.raises(ValueError, match="Unknown screen ID"):
        catalog.resolve("absent")


def test_screen_definitions_reject_ambiguous_names_and_columns():
    screens = ScreenLibrary()
    screen = screens.create("trend")
    with pytest.raises(ValueError, match="Duplicate screen ID"):
        screens.create("trend")
    screen.filter(Alpha("daily") > 0, id="first")
    with pytest.raises(ValueError, match="Duplicate rule"):
        screen.filter(id="first")(lambda ctx: [])
    for column in ("ticker", "matched", "reason"):
        with pytest.raises(ValueError, match="Reserved"):
            screen.show(column)
    with pytest.raises(ValueError, match="Duplicate display"):
        screen.show("price", "price")
