#pragma once

#include "feed/decoder.hpp"
#include <algorithm>
#include <deque>
#include <memory>
#include <mutex>

namespace tick {

using SharedMessage = std::shared_ptr<const Message>;

class MessageQueue {
    std::mutex mutex;
    std::deque<SharedMessage> messages;
    const size_t capacity, byte_limit;
    size_t bytes = 0;

    static size_t size_of(const Message& msg) {
        return sizeof(Message) + msg.type.size() + msg.raw.size();
    }

public:
    explicit MessageQueue(size_t capacity = 4096, size_t byte_limit = 16 * 1024 * 1024)
        : capacity(capacity), byte_limit(byte_limit) {}

    bool push(const SharedMessage& msg) {
        auto size = size_of(*msg);
        std::lock_guard lock(mutex);
        if (messages.size() >= capacity || size > byte_limit - bytes) return false;
        messages.push_back(msg);
        bytes += size;
        return true;
    }

    SharedMessage pop() {
        std::lock_guard lock(mutex);
        if (messages.empty()) return {};
        auto msg = std::move(messages.front());
        messages.pop_front();
        bytes -= size_of(*msg);
        return msg;
    }

    size_t pressure_percent() {
        std::lock_guard lock(mutex);
        return std::max(messages.size() * 100 / capacity, bytes * 100 / byte_limit);
    }

    size_t size() {
        std::lock_guard lock(mutex);
        return messages.size();
    }
};

} // namespace tick
