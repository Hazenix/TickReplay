#pragma once

#include "recording/checkpoint.hpp"
#include "recording/queue.hpp"
#include "recording/recording.hpp"
#include <atomic>
#include <chrono>
#include <optional>

namespace tick {

struct LaneLimits {
    size_t market_capacity = 4096, disk_capacity = 4096;
    Number market_delay_ms = 0, disk_delay_ms = 0;
    Number stop_at = 0, resume_at = 0;
    std::string failure;
    std::string_view measure;
};

enum class DepthRequest { none, initial, refresh };

struct Lane {
    using Clock = std::chrono::steady_clock;
    Header header;
    std::filesystem::path dir;
    LaneLimits limits;
    Clock::time_point started = Clock::now();
    std::atomic<bool> ready{false}, connected{false};
    MessageQueue market, disk, results{}, terminal{256, 2 * 1024 * 1024};
    std::atomic<Number> received{0}, market_drops{0}, disk_drops{0}, verified{0};
    std::atomic<size_t> market_peak{0}, disk_peak{0};
    std::atomic<Number> attempted{0};
    std::function<void(Number, Number, bool, DepthRequest)> sync;

    Lane(std::filesystem::path root, Header metadata, LaneLimits limits);
    Number elapsed_us() const;
    bool enqueue(const SharedMessage& message);
    bool process_batch(bool draining);
    bool write_batch(bool draining);
    void finish();
    boost::json::object view(bool dashboard = false);

    // 仅回环压测启用。各线程只写自己的时间，全部退出后再汇总。
    struct Sample { Number ingress = 0, commit = 0, dashboard = 0, durable = 0; };
    std::vector<Sample> samples;
    void confirm_durable();
    void report_samples() const;

    // 仅由行情线程持有。
    Book book;
    CheckpointTimer checkpoints;
    Number last_valid_ms = 0, invalid = -1, subscribed = 0, snapshot = 0, attempt = 0;
    Number next_market = 0, resumed_event_ms = -1, next_depth_check = 0;
    std::pair<Number, Number> requested_snapshot{};
    std::deque<Number> processing_times;
    boost::json::value last_recovery, last_sync_ms;

    // 仅由写盘线程持有。
    std::optional<Recorder> recorder;
    Number next_disk = 0;
    bool failed = false;
    Number next_probe = 0;
    SharedMessage pending_raw, pending_result;
    std::atomic<Number> interrupted_at{0}, disk_free_bytes{0};
    std::atomic<bool> need_anchor{false};
    Number first_lost = 0, last_lost = 0, lost_since_ms = 0;
    bool space_available(Number record);
    void resume(const Message&, const Message&);

    std::mutex publication;
    std::deque<Number> receive_times;
    std::shared_ptr<const boost::json::object> latest;
    Number revoked = 0;
    std::optional<std::pair<Number, Number>> first_drop;
    std::pair<Number, Number> revoked_round{};
    std::string reason, disk_error;
    void event(std::string_view name, Number record, boost::json::object extra = {}) const;
    void revoke(const Message&, std::string cause);
    void interrupt(std::string cause, Number record, Number receive_ms);
};

void run_workers(const std::vector<Lane*>& lanes, const std::function<void()>& receive);

} // namespace tick
