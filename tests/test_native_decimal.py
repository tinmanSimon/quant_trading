"""Check the numerical kernel against Python without the engine's fallback."""

from decimal import Decimal, ROUND_FLOOR, ROUND_UP, localcontext
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


_COMPILER = shutil.which("g++", path=os.defpath)
pytestmark = pytest.mark.skipif(
    sys.platform != "linux" or not _COMPILER,
    reason="Optional native build requires system g++ on Linux",
)


def _python_reference_checks():
    # Hex literals pass the exact binary64, including a large integer where
    # printing the exact integer would disagree with Python's shortest repr.
    for v in (0.0, -0.0, 0.1, 0.1 + 0.2, 1e-8, 1e-38, 42.375, 1234567890123456800.0,
              math.nextafter(29.95, 0), math.nextafter(29.95, math.inf)):
        yield f'Decimal::price({v.hex()}) == D("{Decimal(str(v))}")'

    with localcontext() as ctx:
        ctx.prec = 800
        for cash, price, slots in (
            ("0.3", "0.1", 3),
            ("29.99999999999999999999999999", "10", 3),
            ("10000", "12.345678901234567", 7),
            ("0.0000000299999999999", "1", 3),
            ("100.00000001", "0.99", 1),
        ):
            for precision in (0, 8):
                units = Decimal(cash) * 10**precision / (Decimal(price) * slots)
                expected = int(units.to_integral_value(rounding=ROUND_FLOOR))
                yield f'D("{cash}").floor_units(D("{price}"), {precision}, {slots}) == {expected}'
        for value in ("0", "1.230000000", "1.230000001", "0.999999999999", "1E-38"):
            expected = Decimal(value).quantize(Decimal("1e-8"), rounding=ROUND_UP)
            yield f'D("{value}").ceil_fee() == D("{expected}")'


def test_native_decimal(tmp_path):
    checks = [
        *_python_reference_checks(),
        'D("-.2E+2") + D("+20.00") == 0',
        'D("9.80") == D("10") * (1 - D(".02"))',
        'D("0.001") > -D("1.2") && -D("1.2") < -D("1.19")',
        'Decimal::units(123456789, 8) * D("20") == D("24.6913578")',
        'D("9223372036854775807").floor_units(1, 0) == INT64_MAX',
        'Decimal::units(INT64_MIN, 8) == D("-92233720368.54775808")',
        'D("2e-38") * D("0.5") == D("1e-38")',
    ]
    unsupported = [
        *(f'D("{s}")' for s in ("", "-", ".", "1.2.3", "1e", "1e+-1", "1e-2147483648",
                                "1e-39", "1e38", "1e999999999999", "NaN", "inf")),
        "Decimal::price(INFINITY)", "Decimal::price(NAN)", "Decimal::price(1e-300)",
        'D("9223372036854775808").floor_units(1, 0)',
        'D("1e37").floor_units(1, 8)', 'D("1").floor_units(0, 0)',
        'D("1").floor_units(1, 0, 0)', 'D("1").floor_units(1, -1)',
        'D("1e37") * D("100")', 'D("9e37") + D("9e37")',
        'D("-9e37") - D("9e37")', 'D("10") + D("1e-38")',
        'D("1e-38") * D(".5")',
    ]
    statements = [f"assert({check});" for check in checks]
    statements += [f"try {{ (void)({expr}); assert(false); }} catch (qt::Unsupported) {{}}"
                   for expr in unsupported]
    source = """
        #include "decimal.hpp"
        #include <cassert>
        using qt::Decimal;
        int main() {
            const auto D = Decimal::parse;
    """ + "\n".join(statements) + "\n}"
    include = Path(__file__).resolve().parents[1] / "src/research/backtesting/native"
    subprocess.run([_COMPILER, "-std=c++17", "-O2", "-I", include, "-x", "c++", "-", "-o", "check"],
                   input=source, text=True, cwd=tmp_path, check=True)
    subprocess.run([tmp_path / "check"], cwd=tmp_path, check=True)
