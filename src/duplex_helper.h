#pragma once

// Internal helpers shared by the Socket and Transport duplex sendRecv paths.

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>

namespace detail {

inline void cpuRelax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#elif defined(__aarch64__) || defined(__arm__)
    asm volatile("yield");
#endif
}

// Spin briefly on `ready` before a caller falls back to blocking.
template <class Ready>
bool spinUntil(Ready&& ready, std::chrono::microseconds budget) {
    const auto deadline = std::chrono::steady_clock::now() + budget;
    for (unsigned i = 1;; ++i) {
        if (ready())
            return true;
        cpuRelax();
        if (i % 64 == 0 && std::chrono::steady_clock::now() >= deadline)
            return false;
    }
}

// One persistent helper thread per calling thread runs the send half of a
// blocking duplex transfer, so collectives no longer spawn a thread per step.
// Jobs must not throw; callers capture their own errors.
class DuplexHelper {
public:
    static DuplexHelper& local() {
        thread_local DuplexHelper helper;
        return helper;
    }

    void start(std::function<void()> job) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            job_ = std::move(job);
            done_.store(false, std::memory_order_relaxed);
            pending_.store(true, std::memory_order_release);
        }
        changed_.notify_all();
    }

    void wait() {
        if (spinUntil([&] { return done_.load(std::memory_order_acquire); }, SPIN))
            return;
        std::unique_lock<std::mutex> lock(mutex_);
        changed_.wait(lock, [&] { return done_.load(std::memory_order_acquire); });
    }

    ~DuplexHelper() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stop_ = true;
        }
        changed_.notify_all();
        thread_.join();
    }

    DuplexHelper(const DuplexHelper&) = delete;
    DuplexHelper& operator=(const DuplexHelper&) = delete;

private:
    // Long enough to stay awake across ring steps: an idle core can drop into
    // a deep C-state, and waking it costs on the order of 100 us.
    static constexpr std::chrono::microseconds SPIN{2000};

    DuplexHelper() : thread_([this] { run(); }) {}

    void run() {
        for (;;) {
            spinUntil([&] { return pending_.load(std::memory_order_acquire); }, SPIN);
            std::function<void()> job;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                changed_.wait(lock, [&] { return stop_ || pending_.load(std::memory_order_relaxed); });
                if (!pending_.load(std::memory_order_relaxed))
                    return;
                job = std::move(job_);
                pending_.store(false, std::memory_order_relaxed);
            }
            job();
            {
                std::lock_guard<std::mutex> lock(mutex_);
                done_.store(true, std::memory_order_release);
            }
            changed_.notify_all();
        }
    }

    std::mutex mutex_;
    std::condition_variable changed_;
    std::function<void()> job_;
    std::atomic<bool> pending_{false};
    std::atomic<bool> done_{true};
    bool stop_ = false;
    std::thread thread_; // Declared last: starts after the state above exists.
};

} // namespace detail
