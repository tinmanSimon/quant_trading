"""Cross-check cash distributions sharing one Massive ex-date."""

from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from functools import cache
from importlib.resources import files
import json
import math

from ...exceptions import ProviderError


@cache
def _issuer_totals():
    # A small set of reviewed cash totals, never substituted for provider data.
    with files(__package__).joinpath("issuer_cash_totals.json").open(encoding="utf-8") as handle:
        return {(row["symbol"], date.fromisoformat(row["day"])): (float(row["amount"]), row["source"])
                for row in json.load(handle)}


def check_issuer_total(symbol, day, amount):
    review = _issuer_totals().get((symbol, day))
    if review is None:
        return None
    expected, source = review
    if not math.isclose(amount, expected, abs_tol=0.0000005, rel_tol=0):
        raise ProviderError(f"Issuer conflict on {day}: Massive cash totals ${amount:.8g} "
                            f"vs published ${expected:.8g} per share. Review {source}")
    return source


def _matches(terms, price):
    # Massive reports cumulative factors to six decimals. Each side of
    # F[i] = F[i+1] * (1 - cash[i]/price) can have half a unit of rounding.
    return all(abs(current - following * (1 - cash / price)) <= 1e-6
               for current, following, cash in terms)


def verified_distribution(symbol, day, parts, amount, following, split, reference_closes, issuer):
    """Confirm distinct payments using the same previous close for every leg."""
    if split:
        raise ProviderError(f"Multiple dividends and a split on {day} require verified share units.")
    for field in ("pay_date", "record_date"):
        values = [part[field] for part in parts]
        if any(value != values[0] for value in values):
            raise ProviderError(f"Conflicting Massive dividend {field} on {day}.")
        if values[0] is not None:
            try:
                date.fromisoformat(values[0])
            except (TypeError, ValueError):
                raise ProviderError(f"Invalid Massive dividend {field} on {day}.") from None
    types = {part["distribution_type"] for part in parts}
    if not issuer and ("unknown" in types or len(types) != len(parts)
                       or len({p["cash_amount"] for p in parts}) != len(parts)):
        raise ProviderError(f"Possible duplicate or alternative dividends on {day}. "
                            "Verify the issuer's total cash per share.")
    price = reference_closes(symbol, day) if reference_closes else None
    if type(price) not in (int, float) or not math.isfinite(price) or price <= 0:
        raise ProviderError(f"Multiple dividends on {day} require the preceding session's "
                            "unadjusted Massive 1d close.")
    if not 0 < amount < price or (price - amount) / price >= 1:
        raise ProviderError(f"Invalid total cash dividend relative to the prior close on {day}.")

    factors = [p["cumulative"] for p in parts]
    if len(set(factors)) == 1:
        # A shared day-level factor must cover the entire cash amount once.
        terms = [(factors[0], following, amount)]
    elif len(set(factors)) == len(parts):
        terms = list(zip(factors, factors[1:] + [following], [p["cash_amount"] for p in parts]))
    else:
        raise ProviderError(f"Partially repeated Massive dividend factors on {day}.")
    checked = price
    if not _matches(terms, price):
        # Some sub-cent closes are rounded to the nearest cent in the feed's
        # factor calculations. Require the whole chain to match on one basis.
        try:
            checked = float(Decimal(str(price)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
        except InvalidOperation:
            raise ProviderError(f"Invalid Massive prior close on {day}.") from None
        if checked <= amount or not _matches(terms, checked):
            raise ProviderError(f"Massive dividend factors disagree with the prior close on {day}.")
    return price, dict(components=parts, following=following, factor_check_close=checked,
                       close_source="massive:1d", method="combined_cash", issuer_source=issuer)
