#pragma once

#include <array>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <limits>
#include <string_view>

namespace qt {

// Abort the native simulation and replay the account with Python Decimal.
struct Unsupported {};

// Numeric values only. Python retains the original exponents for reporting.
// Each value is coefficient * 10^-scale, with no trailing fractional zeros.
struct Decimal {
private:
    using Wide = __int128;
    static constexpr int max_scale = 38;
    static constexpr auto powers = [] {
        std::array<Wide, max_scale + 1> result{1};
        for (int i = 1; i <= max_scale; ++i) result[i] = result[i - 1] * 10;
        return result;
    }();

    Wide coefficient;
    int scale;

    static Wide multiply(Wide a, Wide b) {
        Wide product;
        if (__builtin_mul_overflow(a, b, &product)) throw Unsupported{};
        return product;
    }

    static Wide expand(Wide value, int places) {
        if (places < 0 || places > max_scale) throw Unsupported{};
        return places ? multiply(value, powers[places]) : value;
    }

    Decimal(Wide value, int places) : coefficient(value), scale(places) {
        if (!value) {
            scale = 0;
            return;
        }
        if (scale < 0) {
            coefficient = expand(coefficient, -scale);
            scale = 0;
        }
        while (scale && coefficient % 10 == 0) {
            coefficient /= 10;
            --scale;
        }
        // A symmetric bound makes negation safe even after subtraction.
        if (scale > max_scale || coefficient <= -powers[max_scale] ||
            coefficient >= powers[max_scale]) throw Unsupported{};
    }

public:
    Decimal(std::int64_t value = 0) : coefficient(value), scale(0) {}

    static Decimal parse(std::string_view s) {
        if (s.empty() || s.size() > 1024) throw Unsupported{};
        const bool negative = s.front() == '-';
        if (negative || s.front() == '+') s.remove_prefix(1);
        Wide value = 0;
        int places = 0;
        bool point = false, digit = false;
        while (!s.empty()) {
            const char c = s.front();
            s.remove_prefix(1);
            if (c >= '0' && c <= '9') {
                if (value >= powers[max_scale - 1]) throw Unsupported{};
                value = value * 10 + (c - '0');
                places += point;
                digit = true;
            } else if (c == '.' && !point) {
                point = true;
            } else if ((c == 'e' || c == 'E') && !s.empty()) {
                if (s.front() == '+') {
                    s.remove_prefix(1);
                    if (s.empty() || s.front() == '-') throw Unsupported{};
                }
                int exponent;
                const auto end = s.data() + s.size();
                const auto parsed = std::from_chars(s.data(), end, exponent);
                if (parsed.ec != std::errc{} || parsed.ptr != end ||
                    exponent < -1024 || exponent > 1024) throw Unsupported{};
                places -= exponent;
                break;
            } else {
                throw Unsupported{};
            }
        }
        if (!digit) throw Unsupported{};
        return Decimal(negative ? -value : value, places);
    }

    static Decimal price(double v) {
        if (!std::isfinite(v)) throw Unsupported{};
        // Use the shortest round-tripping significand, as in Decimal(str(v)).
        // Fixed notation can print the exact binary integer instead for large v.
        char buffer[32];
        const auto result = std::to_chars(buffer, buffer + sizeof(buffer), v,
                                          std::chars_format::scientific);
        if (result.ec != std::errc{}) throw Unsupported{};
        return parse({buffer, static_cast<std::size_t>(result.ptr - buffer)});
    }

    static Decimal units(std::int64_t count, int precision) {
        if (precision != 0 && precision != 8) throw Unsupported{};
        return Decimal(count, precision);
    }

    // Divide the budget exactly, rounding only once to whole share increments.
    std::int64_t floor_units(Decimal price, int precision, std::int64_t divisor = 1) const {
        if (coefficient < 0 || price.coefficient <= 0 || divisor <= 0 ||
            (precision != 0 && precision != 8)) throw Unsupported{};
        const int offset = price.scale + precision - scale;
        Wide numerator = coefficient;
        Wide denominator = multiply(price.coefficient, divisor);
        if (offset > 0) numerator = expand(numerator, offset);
        if (offset < 0) denominator = expand(denominator, -offset);
        const Wide count = numerator / denominator;
        if (count > std::numeric_limits<std::int64_t>::max()) throw Unsupported{};
        return static_cast<std::int64_t>(count);
    }

    Decimal ceil_fee() const {
        if (scale <= 8) return *this;
        const Wide divisor = powers[scale - 8];
        // A canonical coefficient with scale > 8 always has a remainder.
        return Decimal(coefficient / divisor + (coefficient > 0 ? 1 : -1), 8);
    }

    Decimal operator-() const {
        Decimal result = *this;
        result.coefficient = -coefficient;
        return result;
    }
    friend Decimal operator+(Decimal a, Decimal b) {
        if (!a.coefficient) return b;
        if (!b.coefficient) return a;
        const int scale = a.scale > b.scale ? a.scale : b.scale;
        Wide sum;
        if (__builtin_add_overflow(expand(a.coefficient, scale - a.scale),
                                   expand(b.coefficient, scale - b.scale), &sum))
            throw Unsupported{};
        return Decimal(sum, scale);
    }
    friend Decimal operator-(Decimal a, Decimal b) { return a + (-b); }
    friend Decimal operator*(Decimal a, Decimal b) {
        return Decimal(multiply(a.coefficient, b.coefficient), a.scale + b.scale);
    }
    friend bool operator==(Decimal a, Decimal b) {
        return a.scale == b.scale && a.coefficient == b.coefficient;
    }
    friend bool operator!=(Decimal a, Decimal b) { return !(a == b); }
    friend bool operator<(Decimal a, Decimal b) {
        if (a.scale == b.scale || !a.coefficient || !b.coefficient)
            return a.coefficient < b.coefficient;
        if (a.scale < b.scale) return expand(a.coefficient, b.scale - a.scale) < b.coefficient;
        return a.coefficient < expand(b.coefficient, a.scale - b.scale);
    }
    friend bool operator>(Decimal a, Decimal b) { return b < a; }
    friend bool operator<=(Decimal a, Decimal b) { return !(b < a); }
    friend bool operator>=(Decimal a, Decimal b) { return !(a < b); }
};

}  // namespace qt
