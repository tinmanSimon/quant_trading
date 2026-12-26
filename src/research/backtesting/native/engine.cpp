// One private account per invocation. The C boundary only reads array views
// held by Python for the duration of qt_run. No callback or shared state.
#include "decimal.hpp"
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <memory>
#include <vector>

namespace qt {
struct Series {
    int64_t offset, length;
    const double *open, *high, *low, *close, *volume;
    const uint8_t *buy, *sell_short, *exit_long, *exit_short, *screen, *ready, *observed;

    int32_t at(int32_t step) const {
        int64_t i = offset + step;
        if (i < 1 || i >= length) throw Unsupported{};
        return static_cast<int32_t>(i);
    }
};
struct Clock {
    int32_t session, last, contiguous;
};
struct Config {
    int32_t symbols, steps, slots, precision, max_days, trailing_initial, retry;
    const char *cash, *fixed, *commission, *slippage, *minimum, *stop, *target, *trail;
};

// Only qt_run_ranked uses this account-private input and output storage.
// Each raw entry bit consumes one score, even for held or blocked names.
struct Scores {
    const double *values;
    int32_t count, cursor;

    double next() {
        if (cursor >= count) throw Unsupported{};
        return values[cursor++];
    }
};
struct Candidate {
    int32_t symbol, index;  // A negative source index denotes a short.
    double score;
};
static_assert(sizeof(Candidate) == 16);
struct Ranking {
    Scores *scores;
    Candidate *candidates;
    int32_t capacity, higher, top_n, max_fills;
};

// See native_backend.py for the corresponding wire format. Negative entries
// are short, negative exits denote a simultaneous stop and target crossing.
enum Action { Entry = 1, Stop, Trail, Target, Due, Screen, Signal };
enum Rejection { None, NoVolume, SaleCost, Minimum, NoCash };
struct Order {
    int32_t symbol, index, action, rejection;
    int64_t requested, filled;
};
struct Ends {
    // The final offset tracks capacity rejections or ranked candidates.
    int32_t open_exits, entries, close_exits, auxiliary;
};
static_assert(sizeof(Order) == 32 && sizeof(Ends) == 16 && sizeof(Clock) == 12);
struct ConflictingSignals {};
struct Output {
    std::vector<Order> orders;
    std::vector<Ends> ends;
    std::vector<int32_t> capacity;  // signed one-based symbol IDs
    int32_t count() const { return static_cast<int32_t>(orders.size()); }
    void push(Order order) {
        if (orders.size() >= (1u << 20)) throw Unsupported{};
        orders.push_back(order);
    }
};
struct Result {
    const Order *orders;
    const Ends *ends;
    const int32_t *capacity;
    void *owner;
};

struct Position {
    bool shorted;
    int32_t session;
    Decimal qty, collateral, stop, target;
    Action stop_type;
    int pending = 0;
};
struct Exit {
    Order order;
    Decimal proceeds;
    bool consumes_cash;
};

class Account {
    const Config &cfg;
    const Series *series;
    const Clock *clock;
    const uint8_t *entries;
    Output &out;
    Decimal cash, fixed, commission, slip, minimum, stop, target, trail;
    std::map<int32_t, Position> held;
    std::vector<int32_t> blocked;
    std::vector<Exit> exits;

    Decimal fee(Decimal amount) const {
        if (commission == 0) return fixed.ceil_fee();
        return (fixed + amount * commission).ceil_fee();
    }

    // Multiply by the positive slot count instead of rounding a repeating
    // budget. The maximum affordable size uses the rounded fee on each trial.
    void enter(int32_t step, int32_t id, int32_t i, bool shorted) {
        auto slots = cfg.slots - static_cast<int32_t>(held.size());
        if (!slots) {
            if (out.capacity.size() >= (1u << 23)) throw Unsupported{};
            out.capacity.push_back(shorted ? -(id + 1) : id + 1);
            return;
        }
        Order order{id, i, shorted ? -Entry : Entry, None, 0, 0};
        if (cash <= 0) {
            order.rejection = NoCash;
            return out.push(order);
        }
        const Series &s = series[id];
        Decimal opened = Decimal::price(s.open[i]);
        Decimal side = shorted ? -1 : 1;
        Decimal price = opened * (1 + side * slip);
        Decimal cost = shorted ? opened : price;
        order.requested = cash.floor_units(opened, cfg.precision, slots);
        if (!s.volume[i]) {
            order.rejection = NoVolume;
        } else if (cfg.precision && (shorted || order.requested) && cash < minimum * slots) {
            order.rejection = Minimum;
        } else {
            int64_t lo = 0, hi = order.requested, mid = hi;
            Decimal debit;
            while (lo < hi) {
                Decimal q = Decimal::units(mid, cfg.precision);
                Decimal charge = q * cost + fee(q * price);
                if (charge * slots <= cash) {
                    lo = mid;
                    debit = charge;
                } else {
                    hi = mid - 1;
                }
                mid = hi - (hi - lo) / 2;
            }
            if (lo) {
                order.filled = lo;
                Decimal q = Decimal::units(lo, cfg.precision);
                cash = cash - debit;
                held.emplace(id, Position{shorted, clock[step].session, q,
                    shorted ? q * opened + q * price : Decimal{},
                    cfg.stop ? opened * (1 - side * stop) : Decimal{},
                    cfg.target ? opened * (1 + side * target) : Decimal{},
                    cfg.trailing_initial ? Trail : Stop});
            }
        }
        out.push(order);
    }

    void evaluate(int32_t step, bool opening, int32_t id, Position &p) {
        const auto &s = series[id];
        int32_t i = s.at(step);
        bool observed = !s.observed || s.observed[i];
        bool shorted = p.shorted;
        int reason = 0;
        Decimal threshold;
        if (observed && (cfg.stop || cfg.target)) {
            Decimal high = Decimal::price(opening ? s.open[i] : s.high[i]);
            Decimal low = opening ? high : Decimal::price(s.low[i]);
            bool stopped = cfg.stop && (shorted ? high > p.stop : low < p.stop);
            bool won = cfg.target && (shorted ? low < p.target : high > p.target);
            if (stopped || won) {
                threshold = opening ? high : stopped ? p.stop : p.target;
                reason = stopped ? p.stop_type : Target;
                if (stopped && won) reason = -reason;
            }
        }
        if (!reason) {
            int elapsed = clock[step].session - p.session;
            if (cfg.max_days && (elapsed >= cfg.max_days ||
                (!opening && elapsed == cfg.max_days - 1 && clock[step].last))) {
                reason = Due;
            } else if (opening) {
                if (p.pending) {
                    if (!s.volume[i]) return;
                    reason = p.pending;
                } else if (elapsed && s.screen && s.screen[i]) {
                    reason = Screen;
                } else if ((shorted ? s.exit_short : s.exit_long)[i - 1]) {
                    reason = Signal;
                }
            }
            if (!reason) {
                // A tighter stop cannot trigger on the bar that established it.
                if (cfg.trail && !opening && observed && s.volume[i]) {
                    Decimal extreme = Decimal::price(shorted ? s.low[i] : s.high[i]);
                    Decimal next = extreme * (shorted ? 1 + trail : 1 - trail);
                    if (shorted ? next < p.stop : next > p.stop) {
                        p.stop = next;
                        p.stop_type = Trail;
                    }
                }
                return;
            }
            threshold = Decimal::price(opening ? s.open[i] : s.close[i]);
        }
        Decimal amount = p.qty * threshold * (shorted ? 1 + slip : 1 - slip);
        Decimal proceeds = (shorted ? p.collateral - amount : amount) - fee(amount);
        int rejection = s.volume[i] ? None : NoVolume;
        if (cfg.retry && rejection && (reason == Signal || reason == Screen)) p.pending = reason;
        exits.push_back({{id, i, reason, rejection, 0, 0}, proceeds, proceeds < 0});
    }

    void settle(int32_t step, bool opening) {
        exits.clear();
        for (auto &[id, position] : held) evaluate(step, opening, id, position);
        // All simultaneous executable exits fund one pool. Mandatory short
        // covers can overdraw it. Costly long exits are then all rejected.
        Decimal pool = cash;
        for (auto &e : exits) if (!e.order.rejection) pool = pool + e.proceeds;
        for (bool negative : {false, true}) {
            for (auto &e : exits) {
                if (e.consumes_cash != negative) continue;
                auto id = e.order.symbol;
                if (!e.order.rejection) {
                    if (negative && pool < 0 && !held.at(id).shorted) {
                        e.order.rejection = SaleCost;
                    } else {
                        cash = cash + e.proceeds;
                        held.erase(id);
                        if (opening || (step + 1 < cfg.steps && clock[step + 1].contiguous))
                            blocked[id] = opening ? step : step + 1;
                    }
                }
                out.push(e.order);
            }
        }
    }

    void ranked_entries(int32_t step, const Ranking &rank, int32_t start, int32_t end) {
        auto *first = rank.candidates + start;
        std::sort(first, rank.candidates + end, [&](const Candidate &a, const Candidate &b) {
            bool known = std::isfinite(a.score);
            if (known != std::isfinite(b.score)) return known;
            if (known && a.score != b.score) return rank.higher ? a.score > b.score : a.score < b.score;
            return a.symbol < b.symbol;
        });
        // The shortlist limits attempts, while rejected orders leave room
        // for the next candidate within the successful fill limit.
        int32_t initial = static_cast<int32_t>(held.size());
        int32_t limit = std::min(rank.top_n, end - start);
        for (int32_t k = 0; k < limit; ++k) {
            const auto &c = first[k];
            int32_t count = static_cast<int32_t>(held.size());
            if (!std::isfinite(c.score) || count - initial >= rank.max_fills ||
                count >= cfg.slots || cash <= 0) break;
            enter(step, c.symbol, std::abs(c.index), c.index < 0);
        }
    }

public:
    Account(const Config &c, const Series *s, const Clock *t, const uint8_t *bits, Output &o)
        : cfg(c), series(s), clock(t), entries(bits), out(o),
          cash(Decimal::parse(c.cash)), fixed(Decimal::parse(c.fixed)),
          commission(Decimal::parse(c.commission)), slip(Decimal::parse(c.slippage)),
          minimum(Decimal::parse(c.minimum)), stop(c.stop ? Decimal::parse(c.stop) : Decimal{}),
          target(c.target ? Decimal::parse(c.target) : Decimal{}),
          trail(c.trail ? Decimal::parse(c.trail) : Decimal{}), blocked(c.symbols, -1) {}

    template<bool Ranked>
    void run(const Ranking *rank) {
        int32_t end = 0;
        for (int32_t step = 0; step < cfg.steps; ++step) {
            settle(step, true);
            int32_t open_end = out.count();
            const uint8_t *row = entries + static_cast<size_t>(step / 8) * cfg.symbols;
            int bit = 1 << (step % 8);
            int32_t start = end;
            for (int32_t id = 0; id < cfg.symbols; ++id) {
                if (!(row[id] & bit)) continue;
                double score = Ranked ? rank->scores[id].next() : 0;
                if (blocked[id] == step || held.count(id)) continue;
                auto &s = series[id];
                int32_t i = s.at(step);
                if (s.ready && !s.ready[i - 1]) continue;
                bool buy = s.buy[i - 1], shorted = s.sell_short[i - 1];
                if (buy && shorted) throw ConflictingSignals{};
                if (!buy && !shorted) throw Unsupported{};
                if constexpr (Ranked) {
                    if (end >= rank->capacity) throw Unsupported{};
                    rank->candidates[end++] = {id, shorted ? -i : i, score};
                } else {
                    enter(step, id, i, shorted);
                }
            }
            if constexpr (Ranked) {
                if (end > start) ranked_entries(step, *rank, start, end);
            }
            int32_t entry_end = out.count();
            settle(step, false);
            out.ends.push_back({open_end, entry_end, out.count(),
                                Ranked ? end : static_cast<int32_t>(out.capacity.size())});
        }
    }
};

template<bool Ranked>
int execute(const Config *config, const Series *series, const Clock *clock,
            const uint8_t *entries, Result *result, const Ranking *rank) noexcept {
    try {
        auto output = std::make_unique<Output>();
        Account(*config, series, clock, entries, *output).run<Ranked>(rank);
        *result = {output->orders.data(), output->ends.data(), output->capacity.data(), output.get()};
        output.release();
        return 0;
    } catch (const qt::ConflictingSignals &) {
        return 4;
    } catch (const qt::Unsupported &) {
        return 1;
    } catch (const std::bad_alloc &) {
        return 2;
    } catch (...) {
        return 3;
    }
}
}  // namespace qt

extern "C" int qt_engine_version() noexcept { return 1; }

extern "C" int qt_run(const qt::Config *config, const qt::Series *series, const qt::Clock *clock,
                      const uint8_t *entries, qt::Result *result) noexcept {
    return qt::execute<false>(config, series, clock, entries, result, nullptr);
}

extern "C" int qt_run_ranked(const qt::Config *config, const qt::Series *series, const qt::Clock *clock,
                             const uint8_t *entries, qt::Result *result, const qt::Ranking *rank) noexcept {
    return qt::execute<true>(config, series, clock, entries, result, rank);
}

extern "C" void qt_free(void *owner) noexcept {
    delete static_cast<qt::Output *>(owner);
}
