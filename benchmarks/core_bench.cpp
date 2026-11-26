// 同一源码可用两个版本的头文件分别编译. 计时覆盖调用到取得结果, 输出中位数.
#include <nexus/nexus.hpp>
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ranges>
#include <utility>
#include <vector>

using namespace huxint::nexus;

namespace {
    using clock_type = std::chrono::steady_clock;

    template <typename T>
    void require(const T& ok) {
        if (!ok) { std::abort(); }
    }

    template <typename F>
    double elapsed_us(F&& f) {
        const auto start = clock_type::now();
        f();
        return std::chrono::duration<double, std::micro>(clock_type::now() - start).count();
    }

    template <typename F>
    void measure(const char* name, int rounds, F&& run) {
        std::vector<double> times;
        times.reserve(rounds);
        for (int i = -3; i < rounds; ++i) {
            const auto us = run();
            if (i >= 0) { times.push_back(us); }
        }
        std::ranges::sort(times);
        std::printf("%s,%.3f\n", name, times[times.size() / 2]);
    }

    std::uint64_t mix(std::uint64_t x, int rounds) noexcept {
        for (int i = 0; i < rounds; ++i) {
            x ^= x >> 13;
            x *= 0x9e3779b97f4a7c15ULL;
            x ^= x >> 29;
        }
        return x;
    }
}

int main() {
    std::puts("operation,median_us");
    measure("create_first_result_destroy_1", 61, [] {
        return elapsed_us([] {
            pool p({.threads = 1});
            require(p.submit([] { return 7; }).get().value_or(0) == 7);
        });
    });

    pool p({.threads = 8});
    constexpr std::size_t n = 1uz << 20;
    const auto indices = std::views::iota(0uz, n);
    std::vector<std::uint64_t> out(n), expected(n);
    for (const int rounds : {1, 32}) {
        for (auto i : indices) { expected[i] = mix(i, rounds); }
        measure(rounds == 1 ? "iota_light_1M" : "iota_compute_1M", 31, [&] {
            std::ranges::fill(out, 0);
            const auto us = elapsed_us([&] {
                require(parallel_for(p, indices, [&](std::size_t i) { out[i] = mix(i, rounds); }));
            });
            require(out == expected);
            p.wait();
            return us;
        });
    }

    const auto input = std::views::iota(0, 20000);
    const auto submit = [&] {
        auto batch = p.submit_each(input, [](int i) { return i; });
        require(batch);
        return std::move(*batch);
    };
    const auto time_results = [&](auto&& run) {
        std::vector<int> values;
        const auto us = elapsed_us([&] { values = run(); });
        require(std::ranges::equal(values, input));
        p.wait();
        return us;
    };
    measure("when_all_ready_20k", 31, [&] {
        auto tasks = submit();
        p.wait();
        return time_results([&] { return when_all(std::move(tasks)).get().value(); });
    });
    measure("submit_when_all_20k", 31, [&] {
        return time_results([&] { return when_all(submit()).get().value(); });
    });
    measure("submit_get_all_20k", 31, [&] {
        return time_results([&] {
            std::vector<int> values;
            values.reserve(input.size());
            for (auto& t : submit()) { values.push_back(t.get().value()); }
            return values;
        });
    });
}
