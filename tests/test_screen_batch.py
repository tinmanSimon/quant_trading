"""Batch work counts and parity with independent, full-history decisions."""

import pytest

from data_pipeline.processing import ScalePrices
from research import ResearchError, load_screens
from test_screen_incremental import _check
from test_screen_library import ALPHAS, SCREENS, _catalog
from test_screen_market_delta import _views
from test_screening import _at, _save, research


def _compare(view, plans, *, tickers=("ABC",), **kwargs):
    results = view.screen_many(iter(plans), tickers=tickers, **kwargs)
    assert list(results) == [p.id for p in plans]
    for plan in plans:
        actual = results[plan.id]
        assert actual.stats is results[plans[0].id].stats
        options = dict(kwargs, incremental=False)
        if "pipeline_ids" in options:
            options["pipeline_ids"] = {tf: options["pipeline_ids"][tf] for tf in plan.lookbacks}
        reference = view.screen(plan, tickers=tickers, **options)
        _check(actual, reference)
        for ticker in tickers:
            assert actual.explain(ticker) == reference.explain(ticker)
    return results


@pytest.mark.parametrize("simulation", [False, True])
def test_native_graph_shared_across_clocks_aliases_and_independent_imports(research, tmp_path, simulation):
    _save(research, "ABC", [10, 11, 12])
    _save(research, "ABC", [1, 2, 3, 4], timeframe="15m",
          stamps=[_at(4, 20, minute) for minute in (0, 15, 30, 45)])
    catalog = _catalog(tmp_path, """
        s.filter(Alpha("mean") > 0, id="trend", timeframe="1d")
        s.show("price", "daily", "mean")
        d = screens.create("day")
        d.filter(Alpha("mean") > Alpha("mean").lag(), id="trend")
        d.show("same_close", "mean")
    """, """
        alphas.add("same_close", "close", "1d")
        @alphas.custom("mean", "1d", 2, depends_on=["daily", "same_close"])
        def mean(bars, inputs):
            return (inputs["daily"][0] + inputs["same_close"][-1]) / 2
    """)
    plans = [catalog.resolve("screen"), load_screens(ALPHAS, SCREENS, project_dir=tmp_path).resolve("day")]
    steps = {_at(4, 20, 30): (4, 5), _at(4, 20, 31): (0, 0), _at(4, 20, 45): (1, 1), _at(4, 21): (2, 3)}
    for when, view, as_of in _views(research, simulation, steps):
        results = _compare(view, plans, as_of=as_of)
        stats = results["day"].stats
        bars, outputs = steps[when]
        assert stats["new_bars"] == stats["loaded_bars"] == stats["prepared_bars"] == bars
        assert stats["new_alpha_outputs"] == outputs
        assert stats["verified_files"] == 2
        assert results["screen"].feed_closes["1d"] == results["day"].closed_at
        plans.reverse()
    full = _compare(view, plans, as_of=as_of, incremental=False)
    assert full["day"].stats["new_bars"] == 7
    assert full["day"].stats["new_alpha_outputs"] == 9


def test_rankings_and_rule_caches_are_private_even_with_equal_names_inputs_and_stamps(research, tmp_path):
    _save(research, "A", [15, 16])
    _save(research, "B", [22, 23])
    _save(research, "A", [5], timeframe="15m", stamps=[_at(4, 14, 30)])
    catalog = _catalog(tmp_path, """
        s.filter(Alpha("daily").top_n(1), timeframe="1d", id="rank")
        for name, direction in [("best", "higher"), ("worst", "lower")]:
            d = screens.create(name)
            d.filter(Alpha("daily").top_n(1, prefer=direction), id="rank")
    """)
    plans = [catalog.resolve(name) for name in catalog.screens]
    for repeat in range(2):
        results = _compare(research, plans, tickers=["A", "B"], as_of=_at(4, 14, 45))
        assert results["best"].frame["matched"].to_list() == [False, True]
        assert results["worst"].frame["matched"].to_list() == [True, False]
        assert results["screen"].frame["matched"].to_list() == [True, None]
        assert results["best"].stats["reused_rules"] == 3 * repeat
    _compare(research, plans, tickers=["A"], as_of=_at(4, 14, 45))


def test_latest_local_clocks_with_distinct_daily_cutoffs_do_not_look_ahead(research, tmp_path):
    _save(research, "ABC", [10, 11, 12])
    _save(research, "ABC", [20], timeframe="15m", stamps=[_at(4, 14, 30)])
    catalog = _catalog(tmp_path, """
        for d in (s, screens.create("day")):
            d.filter(Alpha("daily") > 11)
            d.show("daily")
    """)
    plans = [catalog.resolve(name) for name in catalog.screens]
    results = _compare(research, plans)
    assert results["screen"].frame["daily"].item() == 11.
    assert results["day"].frame["daily"].item() == 12.
    assert _compare(research, plans)["day"].stats["new_bars"] == 0


def test_same_alias_with_different_helper_code_and_dependencies_never_merges(research, tmp_path):
    _save(research, "ABC", [10, 12, 14])
    helper = tmp_path / "private_strategies" / "helper.py"
    helper.parent.mkdir()
    plans = []
    for scale in (2, 3):
        helper.write_text(f"scale = {scale}")
        catalog = _catalog(tmp_path, f"""
            d = screens.create("day{scale}")
            d.filter(Alpha("total") > 30)
            d.show("total")
        """, """
            from ..helper import scale
            @alphas.custom("scaled", "1d", 1, depends_on=["daily"])
            def scaled(bars, inputs):
                return scale * inputs["daily"][-1]
            @alphas.custom("total", "1d", 2, depends_on=["scaled"])
            def total(bars, inputs):
                return inputs["scaled"].mean()
        """)
        plans.append(catalog.resolve(f"day{scale}"))
    _compare(research, plans, as_of=_at(3, 21))
    result = _compare(research, plans, as_of=_at(4, 21))
    assert result["day2"].frame["total"].item() == 26.
    assert result["day3"].frame["total"].item() == 39.
    assert result["day3"].stats["new_alpha_outputs"] == 5


def test_validate_price_basis_per_screen_and_map_pipelines_over_the_union(research, tmp_path):
    daily = _save(research, "ABC", [10, 11])
    price = _save(research, "ABC", [20], timeframe="15m", stamps=[_at(4, 14, 30)])
    ids = {tf: research.pipeline.process(item.dataset_id, processors=[ScalePrices(scale)]).pipeline_id
           for tf, item, scale in (("1d", daily, 2), ("15m", price, 3))}
    catalog = _catalog(tmp_path, """
        s.filter(Alpha("price") > 0)
        screens.create("day").filter(Alpha("daily") > 0)
        screens.create("both", timeframe="15m").filter(Alpha("price") > Alpha("daily"))
    """)
    plans = [catalog.resolve("screen"), catalog.resolve("day")]
    options = dict(layer="processed", pipeline_ids=ids, as_of=_at(4, 15))
    _compare(research, plans, **options)
    with pytest.raises(ResearchError, match="incompatible"):
        research.screen_many([*plans, catalog.resolve("both")], tickers=["ABC"], **options)
    assert _compare(research, plans, **options)["day"].stats["new_bars"] == 0


def test_validate_batch_and_publish_only_after_all_rules_succeed(research, tmp_path):
    _save(research, "ABC", [10, 11, 12])
    catalog = _catalog(tmp_path, """
        screens.create("first").filter(Alpha("daily") > 0)
        @screens.create("second").filter(alphas=["daily"])
        def fails(ctx):
            if ctx.universe["ABC"]["daily"] == 11:
                raise ValueError("Bad filter")
            return list(ctx.universe)
    """)
    plans = [catalog.resolve("first"), catalog.resolve("second")]
    with pytest.raises(ValueError, match="unique"):
        research.screen_many(plans * 2, tickers=["ABC"])
    with pytest.raises(ValueError, match="at least one"):
        research.screen_many([], tickers=["ABC"])
    with pytest.raises(TypeError, match="Resolve"):
        research.screen_many(["first"], tickers=["ABC"])
    _compare(research, plans, as_of=_at(2, 21))
    with pytest.raises(ValueError, match="Bad filter"):
        research.screen_many(plans, tickers=["ABC"], as_of=_at(3, 21))
    assert _compare(research, plans, as_of=_at(4, 21))["first"].stats["new_bars"] == 2
    rewind = _compare(research, plans, as_of=_at(2, 21))["first"]
    assert rewind.closed_at == _at(2, 21)
    assert rewind.explain("ABC")[0]["inputs"]["daily"] == [10.]
    # Only the first successful checkpoint is eligible for this cutoff.
    assert rewind.stats["new_bars"] + rewind.stats["restored_feeds"] == 1
