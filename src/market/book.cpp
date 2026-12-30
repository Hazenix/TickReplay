#include "market/book.hpp"
#include <limits>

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

bool Book::accept(Number incoming_connection, Number incoming_round) {
    conflict_record = 0;
    auto current = std::pair{connection, sync_round};
    auto incoming = std::pair{incoming_connection, incoming_round};
    if (incoming < current) return false;
    if (incoming > current) {
        invalidate("waiting_snapshot");
        if (incoming_connection != connection) {
            recent.clear();
            recent_levels = 0;
        }
        connection = incoming_connection;
        sync_round = incoming_round;
    }
    return true;
}

void Book::invalidate(std::string error) {
    valid = loaded = false;
    pending.clear();
    pending_levels = 0;
    reason = std::move(error);
    if (sync_round < std::numeric_limits<Number>::max()) ++sync_round;
}

bool Book::conflicting(const Batch& batch, Number record) {
    for (const auto& [original, previous] : recent) {
        if (previous.first != batch.first || previous.last != batch.last) continue;
        if (previous == batch) return false;
        conflict_record = original;
        return true;
    }
    recent.emplace_back(record, batch);
    recent_levels += batch.level_count();
    while (recent.size() > 128 || recent_levels > 32768) {
        recent_levels -= recent.front().second.level_count();
        recent.pop_front();
    }
    return false;
}

std::string Book::apply(Batch batch, Number record, Number receive_ms) {
    if (!batch.snapshot && conflicting(batch, record)) {
        invalidate("conflict");
        return reason;
    }
    if (!loaded && !batch.snapshot) {
        pending_levels += batch.level_count();
        if (pending.size() >= 1024 || pending_levels > 262144) {
            invalidate("cache_overflow");
            return reason;
        }
        pending.push_back(std::move(batch));
        return reason = "waiting_snapshot";
    }
    if (batch.snapshot) {
        if (loaded || pending.empty()) return "covered";
        if (batch.last < pending.front().first) return reason = "old_snapshot";
        bids.clear();
        asks.clear();
        update(bids, batch.bids);
        update(asks, batch.asks);
        bid_floor = bids.empty() ? 0 : bids.rbegin()->first;
        ask_ceiling = asks.empty() ? 0 : asks.rbegin()->first;
        cursor = batch.last;
        loaded = true;
        reason = "waiting_bridge";
    } else {
        pending.push_back(std::move(batch));
    }

    // 在缓存全部衔接前，不能推进对外可见的 L 或发布计数。
    bool advanced = false;
    for (const auto& queued : pending) {
        if (queued.last <= cursor) continue;
        if (queued.first > cursor + 1) {
            ++gap_count;
            if (gaps.size() == 128) gaps.pop_front();
            gaps.push_back({cursor + 1, queued.first - 1, record, receive_ms, last_trusted_record, last});
            invalidate("gap");
            return reason;
        }
        update(bids, queued.bids);
        update(asks, queued.asks);
        cursor = queued.last;
        advanced = true;
    }
    pending.clear();
    pending_levels = 0;
    if (!advanced) return valid ? "covered" : "waiting_bridge";
    last = cursor;
    last_trusted_record = record;
    ++version;
    valid = true;
    reason.clear();
    for (auto gap = gaps.rbegin(); gap != gaps.rend() && !gap->recovered_record; ++gap)
        gap->recovered_record = record;
    return "applied";
}

} // namespace tick
