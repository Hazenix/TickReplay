#include "market/book.hpp"

namespace tick {

static void update(auto& side, const std::vector<Level>& levels) {
    for (const auto& [price, quantity] : levels) {
        if (quantity == 0) side.erase(price);
        else side[price] = quantity;
    }
}

// 零散增量无法证明上次快照之外的价位连续可知。
static std::vector<Level> top(const auto& side, Number boundary) {
    std::vector<Level> out;
    if (!boundary) return out;
    for (const auto& [price, quantity] : side) {
        if (out.size() == 10 || side.key_comp()(boundary, price)) break;
        out.emplace_back(price, quantity);
    }
    return out;
}

std::vector<Level> Book::top_bids() const { return top(bids, valid ? bid_floor : 0); }
std::vector<Level> Book::top_asks() const { return top(asks, valid ? ask_ceiling : 0); }

void Book::invalidate(std::string error) {
    valid = loaded = false;
    pending.clear();
    reason = std::move(error);
}

void Book::apply(Batch batch) {
    if (batch.snapshot) {
        if (loaded || pending.empty()) return;
        if (batch.last < pending.front().first) {
            reason = "old_snapshot";
            return;
        }
        bids.clear();
        asks.clear();
        update(bids, batch.bids);
        update(asks, batch.asks);
        bid_floor = bids.empty() ? 0 : bids.rbegin()->first;
        ask_ceiling = asks.empty() ? 0 : asks.rbegin()->first;
        last = batch.last;
        loaded = true;
        reason = "waiting_bridge";
        for (auto& queued : std::exchange(pending, {})) {
            apply(std::move(queued));
            if (!loaded) return;
        }
        return;
    }
    if (!loaded) {
        pending.push_back(std::move(batch));
        return;
    }
    if (batch.last <= last) return;
    if (batch.first > last + 1) {
        invalidate("gap");
        return;
    }
    update(bids, batch.bids);
    update(asks, batch.asks);
    last = batch.last;
    ++version;
    valid = true;
    reason.clear();
}

} // namespace tick
