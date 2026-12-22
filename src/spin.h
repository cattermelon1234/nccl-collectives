#pragma once

// Internal busy-wait helpers for the RDMA progress engine and duplex transfers.

#include <chrono>

namespace detail {

inline void cpuRelax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#elif defined(__aarch64__) || defined(__arm__)
    asm volatile("yield");
#endif
}

// Spin on `ready` for up to `budget` before a caller falls back to blocking.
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

} // namespace detail
