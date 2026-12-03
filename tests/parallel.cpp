#include "utils.hpp"
#include <nexus/nexus.hpp>
#include <doctest/doctest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <deque>
#include <exception>
#include <expected>
#include <forward_list>
#include <iterator>
#include <latch>
#include <limits>
#include <memory>
#include <numeric>
#include <ranges>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace huxint::nexus;
using namespace std::chrono_literals;

TEST_SUITE("huxint::nexus.parallel") {

    // 惰性与单趟契约

    // 构造视图不提交任何任务, 未被迭代的视图什么也不做
    TEST_CASE("no_iteration_no_submission") {
        pool p({.threads = 4});
        std::atomic<int> calls{0};
        std::vector<int> data(100, 1);

        {
            auto v = parallel_map(p, data, [&calls](int x) {
                calls.fetch_add(1, std::memory_order_relaxed);
                return x;
            });
            CHECK(v.submitted() == std::size_t{0});
        }
        p.wait();
        CHECK(calls.load() == 0);
    }

    TEST_CASE("first_begin_submits_whole_batch") {
        pool p({.threads = 4});
        std::vector<int> data(64, 2);
        auto v = parallel_map(p, data, [](int x) { return x; });
        CHECK(v.submitted() == std::size_t{0});

        auto it = v.begin();
        CHECK(v.submitted() == std::size_t{64});
        CHECK(it != v.end());
    }

    TEST_CASE("repeated_begin_is_idempotent") {
        pool p({.threads = 4});
        std::vector<int> data{1, 2, 3, 4};
        std::atomic<int> calls{0};
        auto v = parallel_map(p, data, [&calls](int x) {
            calls.fetch_add(1, std::memory_order_relaxed);
            return x * 10;
        });

        auto it1 = v.begin();
        REQUIRE(it1 != v.end());
        auto it2 = v.begin();
        CHECK(it2 == v.end());
        CHECK(v.submitted() == std::size_t{4});

        std::vector<int> got;
        for (; it1 != v.end(); ++it1) {
            REQUIRE(it1->has_value());
            got.push_back(it1->value());
        }
        CHECK(got == std::vector<int>{10, 20, 30, 40});
        CHECK(calls.load() == 4);
    }

    TEST_CASE("run_drains_remaining_and_exhausts_single_pass_state") {
        pool p({.threads = 4});
        std::vector<int> data{1, 2, 3, 4};

        {
            std::atomic<int> calls{0};
            auto v = parallel_map(p, data, [&calls](int x) {
                calls.fetch_add(1, std::memory_order_relaxed);
                return x + 10;
            });
            auto it = v.begin();
            REQUIRE(it != v.end());
            REQUIRE(it->has_value());
            CHECK(it->value() == 11);

            auto rest = v.run();
            CHECK(rest.has_value());
            CHECK(calls.load() == 4);
        }

        {
            std::atomic<int> calls{0};
            auto v = parallel_map(p, data, [&calls](int x) {
                calls.fetch_add(1, std::memory_order_relaxed);
                return x;
            });
            CHECK(v.run().has_value());
            CHECK(v.begin() == v.end());

            std::size_t count = 0;
            for (auto&& r : v.results()) {
                static_cast<void>(r);
                ++count;
            }
            CHECK(count == std::size_t{0});
            CHECK(v.run().has_value());
            CHECK(calls.load() == 4);
        }
    }

    // results() 与 begin() 共享单趟状态: 任一入口开启消费后另一入口返回空流
    TEST_CASE("results_and_begin_share_single_pass_state") {
        pool p({.threads = 4});
        std::vector<int> data{1, 2, 3, 4, 5};

        {
            auto v = parallel_map(p, data, [](int x) { return x + 10; });
            std::vector<int> got;
            for (auto&& r : v.results()) {
                REQUIRE(r.has_value());
                got.push_back(r.value());
            }
            CHECK(got == std::vector<int>{11, 12, 13, 14, 15});

            std::size_t replay = 0;
            for (auto&& r : v.results()) {
                static_cast<void>(r);
                ++replay;
            }
            CHECK(replay == std::size_t{0});
            CHECK(v.begin() == v.end());
        }

        {
            auto v = parallel_map(p, data, [](int x) { return x + 10; });
            auto it = v.begin();
            REQUIRE(it != v.end());

            std::size_t replay = 0;
            for (auto&& r : v.results()) {
                static_cast<void>(r);
                ++replay;
            }
            CHECK(replay == std::size_t{0});

            std::vector<int> got;
            for (; it != v.end(); ++it) {
                REQUIRE(it->has_value());
                got.push_back(it->value());
            }
            CHECK(got == std::vector<int>{11, 12, 13, 14, 15});
        }
    }

    TEST_CASE("parallel_view_satisfies_input_range_and_zero_alloc_begin") {
        pool p({.threads = 2});
        std::vector<int> data{2, 4, 6};
        auto v = parallel_map(p, data, [](int x) { return x / 2; });

        static_assert(std::ranges::input_range<decltype(v)>);
        static_assert(std::input_iterator<decltype(v.begin())>);

        auto it1 = std::ranges::begin(v);
        REQUIRE(it1 != std::ranges::end(v));
        auto it2 = std::move(it1);
        CHECK(it1 == std::ranges::end(v));

        std::vector<int> got;
        for (; it2 != std::ranges::end(v); ++it2) {
            REQUIRE(it2->has_value());
            got.push_back(it2->value());
        }
        CHECK(got == std::vector<int>{1, 2, 3});
    }

    // 结果与顺序

    TEST_CASE("results_arrive_in_input_order") {
        tu::deadlock_watchdog wd(10s, "results_arrive_in_input_order");
        pool p({.threads = 4});
        std::vector<int> data{0, 1, 2, 3};
        std::latch tail_done{3};

        // 元素 0 等待其余三个元素全部到达后再完成, 强制乱序完成但按输入序产出
        auto v = parallel_map(p, data, [&](int x) {
            if (x == 0) {
                tail_done.wait();
            } else {
                tail_done.count_down();
            }
            return x * x;
        });

        std::vector<int> got;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got.push_back(r.value());
        }
        CHECK(got == std::vector<int>{0, 1, 4, 9});
    }

    TEST_CASE("elements_run_concurrently") {
        tu::deadlock_watchdog wd(10s, "elements_run_concurrently");
        pool p({.threads = 2});
        std::vector<int> data{1, 2};
        std::latch both_active{2};

        auto v = parallel_map(p, data, [&](int x) {
            both_active.arrive_and_wait();
            return x * 10;
        });

        std::vector<int> got;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got.push_back(r.value());
        }
        CHECK(got == std::vector<int>{10, 20});
    }

    TEST_CASE("element_type_transformation") {
        pool p({.threads = 4});
        std::vector<int> data{1, 2, 3};
        auto v = parallel_map(p, data, [](int x) { return std::to_string(x) + "!"; });

        std::vector<std::string> got;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got.push_back(r.value());
        }
        CHECK(got == std::vector<std::string>{"1!", "2!", "3!"});
    }

    TEST_CASE("move_only_result_type") {
        pool p({.threads = 4});
        std::vector<int> data{5, 6, 7};
        auto v = parallel_map(p, data, [](int x) { return std::make_unique<int>(x); });

        int sum = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            sum += *r.value();
        }
        CHECK(sum == 18);
    }

    TEST_CASE("parallel_map_void_return") {
        pool p({.threads = 3});
        std::vector<int> data{0, 1, 2};
        std::atomic<int> hits{0};

        auto v = parallel_map(p, data, [&](int x) {
            if (x == 1) {
                throw std::runtime_error("void fail");
            }
            hits.fetch_add(1, std::memory_order_relaxed);
        });
        static_assert(
            std::same_as<std::ranges::range_value_t<decltype(v)>, std::expected<void, std::exception_ptr>>);

        std::size_t idx = 0;
        for (auto&& r : v) {
            if (idx == 1) {
                REQUIRE_FALSE(r.has_value());
                CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "void fail", std::runtime_error);
            } else {
                CHECK(r.has_value());
            }
            ++idx;
        }
        CHECK(idx == std::size_t{3});
        CHECK(hits.load() == 2);
    }

    TEST_CASE("empty_range_yields_nothing") {
        pool p({.threads = 2});
        std::vector<int> empty;
        auto v = parallel_map(p, empty, [](int x) { return x; });

        std::size_t n = 0;
        for (auto&& r : v) {
            static_cast<void>(r);
            ++n;
        }
        CHECK(n == std::size_t{0});
        CHECK(v.submitted() == std::size_t{0});
        CHECK(v.batch_error() == nullptr);
    }

    // 区间种类与元素传递

    // 左值多趟区间按指针借用元素, f 可原地改写底层容器
    TEST_CASE("lvalue_range_carries_by_pointer") {
        pool p({.threads = 4});
        std::vector<int> data(50);
        std::iota(data.begin(), data.end(), 0);

        auto v = parallel_map(p, data, [](int& x) {
            x *= 3;
            return x;
        });
        CHECK(v.run().has_value());
        CHECK(std::ranges::equal(
            data, std::views::iota(0, 50) | std::views::transform([](int i) { return i * 3; })));
    }

    TEST_CASE("parallel_map_rvalue_owning_vector") {
        pool p({.threads = 3});
        auto v = parallel_map(p, std::vector<int>{1, 2, 3}, [](int& x) {
            x *= 10;
            return x + 1;
        });

        std::vector<int> got;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got.push_back(r.value());
        }
        CHECK(got == std::vector<int>{11, 21, 31});
    }

    // 生成式区间产出 prvalue, 闭包按值持有独立副本
    TEST_CASE("generated_range_carries_by_value") {
        pool p({.threads = 4});
        auto v = parallel_map(p, std::views::iota(0, 100), [](int x) { return x + 1; });

        long sum = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            sum += r.value();
        }
        CHECK(sum == 5050L);
    }

    TEST_CASE("accepts_piped_views") {
        pool p({.threads = 4});
        auto rng = std::views::iota(1, 21) | std::views::filter([](int x) { return x % 2 == 0; });
        auto v = parallel_map(p, rng, [](int x) { return x * 10; });

        std::vector<int> got;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got.push_back(r.value());
        }
        CHECK(got == std::vector<int>{20, 40, 60, 80, 100, 120, 140, 160, 180, 200});
    }

    TEST_CASE("parallel_map_snapshots_single_pass_lvalues") {
        pool p({.threads = 2});
        std::istringstream input("1 2 3 4");
        auto v = parallel_map(p, std::views::istream<int>(input), [](int& x) {
            const int doubled = x * 2;
            x = 0; // 修改仅作用于当前元素的独立快照
            return doubled;
        });

        std::vector<int> got;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got.push_back(r.value());
        }
        CHECK(got == std::vector<int>{2, 4, 6, 8});
    }

    TEST_CASE("parallel_for_snapshots_single_pass_lvalues") {
        pool p({.threads = 2});
        std::istringstream input("1 2 3 4");
        std::atomic<int> sum{0};
        REQUIRE(parallel_for(p, std::views::istream<int>(input), [&](int& x) {
                    sum.fetch_add(x, std::memory_order_relaxed);
                    x = 0; // 修改仅作用于当前元素的独立快照
                }).has_value());
        CHECK(sum.load() == 10);
    }

    TEST_CASE("proxy_values_use_the_actual_callback_argument_type") {
        using proxy_ref = std::ranges::range_reference_t<std::vector<bool>&>;
        static_assert([]<typename P, typename Vec>() consteval {
            return !requires(P& q, Vec& b) {
                parallel_map(q, b, [](proxy_ref) { return 0; });
            };
        }.template operator()<pool, std::vector<bool>>());

        pool p({.threads = 2});
        std::vector<bool> bits{true, false, true};
        auto v = parallel_map(p, bits, [](auto&& b) {
            static_assert(std::same_as<decltype(b), bool&&>);
            return b ? 1 : 0;
        });

        std::vector<int> got;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got.push_back(r.value());
        }
        CHECK(got == std::vector<int>{1, 0, 1});
    }

    TEST_CASE("parallel_for_proxy_values_use_the_actual_callback_argument_type") {
        using proxy_ref = std::ranges::range_reference_t<std::vector<bool>&>;
        static_assert([]<typename P, typename Vec>() consteval {
            return !requires(P& q, Vec& b) {
                parallel_for(q, b, [](proxy_ref) {});
            };
        }.template operator()<pool, std::vector<bool>>());

        pool p({.threads = 2});
        std::vector<bool> bits{true, false, true};
        std::atomic<int> seen{0};
        REQUIRE(parallel_for(p, bits, [&](auto&& b) {
                    static_assert(std::same_as<decltype(b), bool&&>);
                    seen.fetch_add(b ? 1 : 0, std::memory_order_relaxed);
                }).has_value());
        CHECK(seen.load() == 2);
    }

    // parallel_for

    TEST_CASE("parallel_for_side_effects") {
        pool p({.threads = 4});
        std::atomic<long> sum{0};
        auto r = parallel_for(p, std::views::iota(1, 1001),
                              [&sum](int x) { sum.fetch_add(x, std::memory_order_relaxed); });
        CHECK(r.has_value());
        CHECK(sum.load() == 500500L);
    }

    TEST_CASE("parallel_for_writes_output_by_index") {
        pool p({.threads = 4});
        constexpr std::size_t n = 500;
        std::vector<int> out(n, 0);
        auto r = parallel_for(p, std::views::iota(std::size_t{0}, n),
                              [&out](std::size_t i) { out[i] = static_cast<int>(i) * 2; });
        CHECK(r.has_value());
        CHECK(std::ranges::equal(out, std::views::iota(std::size_t{0}, n)
                                          | std::views::transform([](std::size_t i) {
                                                return static_cast<int>(i) * 2;
                                            })));
    }

    TEST_CASE("parallel_for_mutates_lvalue_range_in_place") {
        pool p({.threads = 4});
        std::vector<int> data(64, 1);
        CHECK(parallel_for(p, data, [](int& x) { x += 1; }).has_value());
        CHECK(std::ranges::all_of(data, [](int x) { return x == 2; }));
    }

    TEST_CASE("parallel_for_visits_every_element_once_across_input_sizes") {
        pool p({.threads = 4});
        for (auto n : {0uz, 1uz, 3uz, 65uz, 8193uz}) {
            CAPTURE(n);
            std::vector<std::atomic<int>> visits(n);
            REQUIRE(parallel_for(p, visits, [](auto& count) {
                        count.fetch_add(1, std::memory_order_relaxed);
                    }).has_value());
            CHECK(std::ranges::all_of(visits, [](const auto& count) { return count.load() == 1; }));
        }
    }

    TEST_CASE("parallel_for_covers_tails_and_keeps_per_element_errors_isolated") {
        pool p({.threads = 4});
        std::vector<int> data(1003, 0);
        auto r = parallel_for(p, data, [](int& x) {
            ++x;
            throw std::runtime_error("element");
        });
        REQUIRE_FALSE(r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "element", std::runtime_error);
        CHECK(std::ranges::all_of(data, [](int x) { return x == 1; }));
    }

    TEST_CASE("parallel_for_bounds_enqueued_tasks") {
        std::atomic<std::size_t> enqueued{0};
        trace_hooks hooks;
        hooks.on_enqueue = [&](trace_event) noexcept {
            enqueued.fetch_add(1, std::memory_order_relaxed);
        };
        basic_pool<trace> p({.threads = 4, .hooks = std::move(hooks)});
        std::vector<int> data(1003, 0);

        REQUIRE(parallel_for(p, data, [](int& x) { ++x; }).has_value());
        CHECK(enqueued.load() <= p.thread_count());
        CHECK(enqueued.load() > 1);
        CHECK(std::ranges::all_of(data, [](int x) { return x == 1; }));
    }

    TEST_CASE("parallel_for_single_pass_preparation_failure_runs_no_callbacks") {
        pool p({.threads = 2});
        std::istringstream input("1 2 bad");
        input.exceptions(std::ios::failbit);
        std::atomic<int> ran{0};
        auto r = parallel_for(p, std::views::istream<int>(input), [&](int) {
            ran.fetch_add(1, std::memory_order_relaxed);
        });
        REQUIRE_FALSE(r.has_value());
        CHECK_THROWS_AS(std::rethrow_exception(r.error()), std::ios_base::failure);
        CHECK(ran.load() == 0);
    }

    TEST_CASE("integer_iota_signed_keeps_start_type_and_value_category") {
        pool p({.threads = 3});
        std::array<std::atomic<int>, 9> visits{};
        REQUIRE(parallel_for(p, std::views::iota(-4, 5L), [&](auto&& x) {
                    static_assert(std::same_as<decltype(x), int&&>);
                    visits.at(static_cast<std::size_t>(x + 4)).fetch_add(1, std::memory_order_relaxed);
                }).has_value());
        CHECK(std::ranges::all_of(visits, [](const auto& count) { return count.load() == 1; }));
    }

    TEST_CASE("integer_iota_unsigned_max_keeps_type_and_value_category") {
        pool p({.threads = 3});
        std::array<std::atomic<int>, 9> visits{};
        constexpr auto end = std::numeric_limits<unsigned long long>::max();
        REQUIRE(parallel_for(p, std::views::iota(end - 9, end), [&](auto&& x) {
                    static_assert(std::same_as<decltype(x), unsigned long long&&>);
                    visits.at(static_cast<std::size_t>(x - (end - 9)))
                        .fetch_add(1, std::memory_order_relaxed);
                }).has_value());
        CHECK(std::ranges::all_of(visits, [](const auto& count) { return count.load() == 1; }));
    }

    TEST_CASE("non_contiguous_forward_elements_are_borrowed") {
        pool p({.threads = 2});
        std::forward_list<int> data{1, 2, 3, 4};
        REQUIRE(parallel_for(p, data, [](int& x) { x *= 2; }).has_value());
        CHECK(std::ranges::equal(data, std::vector<int>{2, 4, 6, 8}));
    }

    TEST_CASE("random_access_non_contiguous_ranges_index_directly") {
        pool p({.threads = 4});

        SUBCASE("deque_in_place") {
            std::deque<int> dq(512);
            std::iota(dq.begin(), dq.end(), 1);
            REQUIRE(parallel_for(p, dq, [](int& x) { x *= 3; }).has_value());
            for (std::size_t i = 0; i < dq.size(); ++i) {
                CHECK(dq[i] == static_cast<int>(i + 1) * 3);
            }
        }

        SUBCASE("reverse_and_stride_views") {
            std::vector<int> v(128, 1);
            REQUIRE(parallel_for(p, v | std::views::reverse | std::views::stride(2),
                                 [](int& x) { x = 7; }).has_value());
            int sevens = 0;
            for (int x : v) {
                sevens += (x == 7);
            }
            CHECK(sevens == 64);
        }

        SUBCASE("zip_view") {
            std::vector<int> a(256, 2);
            std::vector<int> b(256, 3);
            std::atomic<int> sum{0};
            REQUIRE(parallel_for(p, std::views::zip(a, b), [&](auto pair) {
                        sum.fetch_add(std::get<0>(pair) + std::get<1>(pair),
                                      std::memory_order_relaxed);
                    }).has_value());
            CHECK(sum.load() == 256 * 5);
        }
    }

    TEST_CASE("generated_move_only_values_survive_preparation") {
        pool p({.threads = 2});
        auto data = std::views::iota(0, 100)
                    | std::views::transform([](int i) { return std::make_unique<int>(i); });
        std::atomic<int> sum{0};
        REQUIRE(parallel_for(p, data, [&](std::unique_ptr<int> x) {
                    sum.fetch_add(*x, std::memory_order_relaxed);
                }).has_value());
        CHECK(sum.load() == 4950);
    }

    TEST_CASE("parallel_for_returns_first_error") {
        pool p({.threads = 4});
        std::atomic<int> ran{0};
        auto r = parallel_for(p, std::views::iota(0, 50), [&ran](int x) {
            ran.fetch_add(1, std::memory_order_relaxed);
            if (x == 13) {
                throw std::runtime_error("thirteen");
            }
        });
        REQUIRE_FALSE(r.has_value());
        CHECK(ran.load() == 50);
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "thirteen", std::runtime_error);
    }

    TEST_CASE("parallel_for_empty_range") {
        pool p({.threads = 2});
        std::vector<int> empty;
        CHECK(parallel_for(p, empty, [](int) {}).has_value());
    }

    TEST_CASE("parallel_for_on_stopped_pool") {
        pool p({.threads = 2});
        p.shutdown();
        std::atomic<int> ran{0};
        auto r = parallel_for(p, std::views::iota(0, 5),
                              [&ran](int) { ran.fetch_add(1, std::memory_order_relaxed); });
        REQUIRE_FALSE(r.has_value());
        CHECK(submit_error_of(r.error()) == submit_error::stopped);
        CHECK(ran.load() == 0);
    }

    // 外层任务占满全部 worker 时, 等待方在汇合点协助消费内层任务
    TEST_CASE("nested_parallel_for_saturating_workers") {
        tu::deadlock_watchdog wd(10s, "nested_parallel_for_saturating_workers");
        pool p({.threads = 2});
        std::atomic<int> leaves{0};
        auto r = parallel_for(p, std::views::iota(0, 8), [&](int) {
            auto inner = parallel_for(p, std::views::iota(0, 64), [&](int) {
                leaves.fetch_add(1, std::memory_order_relaxed);
            });
            if (!inner) {
                std::rethrow_exception(inner.error());
            }
        });
        REQUIRE(r.has_value());
        CHECK(leaves.load() == 8 * 64);
    }

    TEST_CASE("nested_parallel_map_saturating_workers") {
        tu::deadlock_watchdog wd(10s, "nested_parallel_map_saturating_workers");
        pool p({.threads = 2});
        std::atomic<long> total{0};
        auto r = parallel_for(p, std::views::iota(0, 8), [&](int) {
            auto inner = parallel_map(p, std::views::iota(0, 16), [](int x) { return x; });
            long sum = 0;
            for (auto&& e : inner) {
                if (!e) {
                    std::rethrow_exception(e.error());
                }
                sum += e.value();
            }
            if (sum != 120L) {
                throw std::runtime_error("bad sum");
            }
            total.fetch_add(sum, std::memory_order_relaxed);
        });
        REQUIRE(r.has_value());
        CHECK(total.load() == 8L * 120L);
    }

    // 错误通道

    TEST_CASE("per_element_error_isolation") {
        pool p({.threads = 4});
        std::vector<int> data(20);
        std::iota(data.begin(), data.end(), 0);

        auto v = parallel_map(p, data, [](int x) -> int {
            if (x % 5 == 0) {
                throw std::runtime_error("bad");
            }
            return x;
        });

        std::size_t failed = 0;
        std::size_t ok = 0;
        std::size_t i = 0;
        for (auto&& r : v) {
            if (r) {
                ++ok;
                CHECK(r.value() == static_cast<int>(i));
            } else {
                ++failed;
                CHECK(r.error() != nullptr);
            }
            ++i;
        }
        CHECK(failed == std::size_t{4});
        CHECK(ok == std::size_t{16});
    }

    TEST_CASE("run_returns_first_error") {
        pool p({.threads = 4});
        std::vector<int> data(30);
        std::iota(data.begin(), data.end(), 0);
        auto v = parallel_map(p, data, [](int x) -> int {
            if (x == 7) {
                throw std::runtime_error("seven");
            }
            return x;
        });

        auto r = v.run();
        REQUIRE_FALSE(r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "seven", std::runtime_error);
    }

    TEST_CASE("parallel_view_run_returns_lowest_index_error") {
        tu::deadlock_watchdog wd(10s, "parallel_view_run_returns_lowest_index_error");
        pool p({.threads = 3});
        std::vector<int> data{0, 1, 2};
        std::latch later_threw{1};

        // 下标 2 先抛出, 下标 1 等待后再抛; run() 按输入下标顺序拉取, 固定报告下标更小的错误
        auto v = parallel_map(p, data, [&](int x) -> int {
            if (x == 2) {
                struct unwind_signal {
                    std::latch& latch;
                    ~unwind_signal() { latch.count_down(); }
                } signal{later_threw};
                throw std::runtime_error("error at 2");
            }
            if (x == 1) {
                later_threw.wait();
                throw std::runtime_error("error at 1");
            }
            return x;
        });

        auto r = v.run();
        REQUIRE_FALSE(r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "error at 1", std::runtime_error);
    }

    TEST_CASE("run_all_success_has_no_error") {
        pool p({.threads = 4});
        std::vector<int> data(100, 1);
        auto v = parallel_map(p, data, [](int x) { return x; });
        CHECK(v.run().has_value());
    }

    // 池已关闭时整批提交被拒: submitted 保持 0, 迭代产出单个 stopped 错误元素
    TEST_CASE("submit_failure_on_stopped_pool") {
        pool p({.threads = 2});
        p.shutdown();
        std::vector<int> data(5, 1);
        auto v = parallel_map(p, data, [](int x) { return x; });

        std::size_t n = 0;
        for (auto&& r : v) {
            ++n;
            REQUIRE_FALSE(r.has_value());
            CHECK(submit_error_of(r.error()) == submit_error::stopped);
        }
        CHECK(n == std::size_t{1});
        CHECK(v.submitted() == std::size_t{0});
        CHECK(submit_error_of(v.batch_error()) == submit_error::stopped);
    }

    // 提交期的用户异常原样进入整批错误通道, 不归类为 submit_error
    TEST_CASE("non_oom_submission_failure_preserves_exception") {
        pool p({.threads = 2});
        struct throwy {
            throwy() = default;
            throwy(const throwy&) { throw std::runtime_error("copy boom"); }
        };
        auto rng =
            std::views::iota(0, 3) | std::views::transform([](int) { return throwy{}; });
        auto v = parallel_map(p, rng, [](const throwy&) { return 1; });

        std::size_t n = 0;
        for (auto&& r : v) {
            ++n;
            REQUIRE_FALSE(r.has_value());
            CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "copy boom", std::runtime_error);
        }
        CHECK(n == std::size_t{1});
        REQUIRE(v.batch_error() != nullptr);
        CHECK_THROWS_WITH_AS(std::rethrow_exception(v.batch_error()), "copy boom", std::runtime_error);
        CHECK_FALSE(submit_error_of(v.batch_error()).has_value());
        CHECK(v.submitted() == std::size_t{0});
    }

    // results() 是普通 input_range, 可直接组合 ranges 适配器
    TEST_CASE("results_composes_with_range_pipelines") {
        pool p({.threads = 4});
        std::vector<int> data(100);
        std::iota(data.begin(), data.end(), 0);
        auto v = parallel_map(p, data, [](int x) { return x * x; });

        // 平方中的前 3 个奇数值求和: 1 + 9 + 25 = 35
        long sum = 0;
        for (int y : v.results()
                     | std::views::transform([](const auto& r) { return r.value(); })
                     | std::views::filter([](int y) { return y % 2 == 1; })
                     | std::views::take(3)) {
            sum += y;
        }
        CHECK(sum == 35L);
    }

    // 生命周期与池配置

    // 析构在销毁视图持有的可调用体与区间之前阻塞等待全部已提交任务完成
    TEST_CASE("view_destructor_waits_pending_tasks") {
        tu::deadlock_watchdog wd(10s, "view_destructor_waits_pending_tasks");
        pool p({.threads = 2});
        std::vector<int> data{0, 1};
        std::latch elem1_started{1};
        std::latch entering_dtor{1};
        std::latch release_elem1{1};
        std::atomic<int> done{0};
        std::atomic<bool> saw_dead_callable{false};
        std::atomic<bool> dtor_finished{false};

        struct tracked_fn {
            std::latch* started;
            std::latch* release;
            std::atomic<int>* completed;
            std::atomic<bool>* dead_seen;
            std::atomic<bool> alive{true};

            tracked_fn(std::latch& s, std::latch& r, std::atomic<int>& c,
                       std::atomic<bool>& d) noexcept
                : started(&s), release(&r), completed(&c), dead_seen(&d) {}
            tracked_fn(const tracked_fn&) = delete;
            tracked_fn& operator=(const tracked_fn&) = delete;
            tracked_fn(tracked_fn&& other) noexcept
                : started(other.started), release(other.release), completed(other.completed),
                  dead_seen(other.dead_seen), alive(other.alive.load(std::memory_order_relaxed)) {}
            tracked_fn& operator=(tracked_fn&&) = delete;
            ~tracked_fn() { alive.store(false, std::memory_order_release); }

            int operator()(int x) const {
                if (x == 1) {
                    started->count_down();
                    release->wait();
                }
                if (!alive.load(std::memory_order_acquire)) {
                    dead_seen->store(true, std::memory_order_relaxed);
                }
                completed->fetch_add(1, std::memory_order_release);
                return x;
            }
        };

        std::jthread owner([&] {
            {
                auto v = parallel_map(
                    p, data, tracked_fn{elem1_started, release_elem1, done, saw_dead_callable});
                auto it = v.begin();
                if (it == v.end() || !it->has_value()) {
                    std::abort();
                }
                entering_dtor.count_down();
            }
            dtor_finished.store(true, std::memory_order_release);
        });

        elem1_started.wait();
        entering_dtor.wait();
        CHECK(done.load(std::memory_order_acquire) == 1);
        CHECK_FALSE(dtor_finished.load(std::memory_order_acquire));

        release_elem1.count_down();
        owner.join();

        CHECK(dtor_finished.load(std::memory_order_acquire));
        CHECK(done.load(std::memory_order_acquire) == 2);
        CHECK_FALSE(saw_dead_callable.load(std::memory_order_acquire));
    }

    TEST_CASE("works_with_flagged_pool") {
        basic_pool<priority, trace> p({.threads = 4});
        std::vector<int> data(40, 3);
        auto v = parallel_map(p, data, [](int x) { return x + 1; });

        long sum = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            sum += r.value();
        }
        CHECK(sum == 160L);
    }

    TEST_CASE("partially_iterated_view_destroys_remaining_results") {
        const int base = tu::tracked::live.load();
        {
            pool p({.threads = 4});
            std::vector<int> data(64);
            std::iota(data.begin(), data.end(), 0);

            auto v = parallel_map(p, data, [](int x) { return tu::tracked{x}; });
            int seen = 0;
            for (auto&& r : v) {
                REQUIRE(r.has_value());
                ++seen;
                if (seen == 4) {
                    break;
                }
            }
            CHECK(seen == 4);
        }
        CHECK(tu::tracked::live.load() == base);
    }

    // 分块入口

    TEST_CASE("chunked_map_sums_blocks") {
        pool p({.threads = 4});
        std::vector<int> data(100);
        std::iota(data.begin(), data.end(), 1);

        auto v = parallel_map_chunked(
            p, data, [](auto&& c) { return std::accumulate(c.begin(), c.end(), 0L); }, 7);

        long total = 0;
        std::size_t blocks = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            total += r.value();
            ++blocks;
        }
        CHECK(total == 5050L);
        CHECK(blocks == std::size_t{15});
    }

    TEST_CASE("chunked_grain_zero_auto_sizes") {
        pool p({.threads = 4});
        std::vector<int> data(100, 1);
        auto v = parallel_map_chunked(
            p, data, [](auto&& c) { return static_cast<long>(std::ranges::size(c)); });

        std::size_t blocks = 0;
        long grain_seen = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            grain_seen += r.value();
            ++blocks;
        }
        CHECK(blocks == std::size_t{25});
        CHECK(grain_seen == 100L);
        CHECK(v.submitted() == std::size_t{25});
    }

    TEST_CASE("chunked_preserves_intra_block_order") {
        pool p({.threads = 4});
        std::vector<int> data(60);
        std::iota(data.begin(), data.end(), 0);

        std::atomic<int> blocks{0};
        std::atomic<int> visited{0};
        std::atomic<int> bad_blocks{0};
        auto r = parallel_for_chunked(
            p, data,
            [&](auto&& c) {
                blocks.fetch_add(1, std::memory_order_relaxed);
                int prev = *c.begin() - 1;
                int count = 0;
                bool contiguous = true;
                for (auto&& e : c) {
                    if (e != prev + 1) {
                        contiguous = false;
                    }
                    prev = e;
                    ++count;
                }
                visited.fetch_add(count, std::memory_order_relaxed);
                if (!contiguous) {
                    bad_blocks.fetch_add(1, std::memory_order_relaxed);
                }
            },
            10);

        REQUIRE(r.has_value());
        CHECK(blocks.load() == 6);
        CHECK(visited.load() == 60);
        CHECK(bad_blocks.load() == 0);
    }

    TEST_CASE("chunked_error_isolation") {
        pool p({.threads = 4});
        std::vector<int> data(20);
        std::iota(data.begin(), data.end(), 0);

        auto v = parallel_map_chunked(
            p, data,
            [](auto&& c) -> long {
                if (*c.begin() == 0) {
                    throw std::runtime_error("boom");
                }
                return std::accumulate(c.begin(), c.end(), 0L);
            },
            5);

        std::size_t failed = 0;
        std::size_t ok = 0;
        long ok_sum = 0;
        for (auto&& r : v) {
            if (r) {
                ++ok;
                ok_sum += r.value();
            } else {
                ++failed;
                CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "boom", std::runtime_error);
            }
        }
        CHECK(failed == std::size_t{1});
        CHECK(ok == std::size_t{3});
        CHECK(ok_sum == 180L);
    }

    TEST_CASE("chunked_grain_exceeds_range_is_single_block") {
        pool p({.threads = 4});
        std::vector<int> data(10, 2);
        auto v = parallel_map_chunked(
            p, data, [](auto&& c) { return static_cast<long>(std::ranges::size(c)); }, 100);

        long got = 0;
        std::size_t blocks = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got = r.value();
            ++blocks;
        }
        CHECK(blocks == std::size_t{1});
        CHECK(got == 10L);
        CHECK(v.submitted() == std::size_t{1});
    }

    TEST_CASE("chunked_accepts_generated_range") {
        pool p({.threads = 4});
        auto v = parallel_map_chunked(
            p, std::views::iota(0, 50),
            [](auto&& c) { return std::accumulate(c.begin(), c.end(), 0L); }, 10);

        long total = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            total += r.value();
        }
        CHECK(total == 1225L);
    }

    TEST_CASE("chunked_is_lazy_until_iteration") {
        pool p({.threads = 4});
        std::atomic<int> calls{0};
        std::vector<int> data(50, 1);

        {
            auto v = parallel_map_chunked(
                p, data, [&calls](auto&&) { calls.fetch_add(1, std::memory_order_relaxed); }, 5);
            CHECK(v.submitted() == std::size_t{0});
        }
        p.wait();
        CHECK(calls.load() == 0);
    }

    TEST_CASE("parallel_for_chunked_schedules_explicit_chunks_independently") {
        std::atomic<std::size_t> enqueued{0};
        trace_hooks hooks;
        hooks.on_enqueue = [&](trace_event) noexcept {
            enqueued.fetch_add(1, std::memory_order_relaxed);
        };
        basic_pool<trace> p({.threads = 4, .hooks = std::move(hooks)});
        std::vector<int> data(257, 0);
        std::atomic<std::size_t> calls{0};

        auto r = parallel_for_chunked(
            p, data,
            [&](auto block) {
                calls.fetch_add(1, std::memory_order_relaxed);
                for (auto& x : block) {
                    ++x;
                }
            },
            1);
        REQUIRE(r.has_value());
        CHECK(calls.load() == data.size());
        CHECK(enqueued.load() == data.size());
        CHECK(std::ranges::all_of(data, [](int x) { return x == 1; }));
    }

    TEST_CASE("parallel_map_chunked_large_range_default_boundaries") {
        pool p({.threads = 4});
        std::vector<int> data(10003, 1);
        auto v = parallel_map_chunked(
            p, data, [](auto block) { return std::ranges::distance(block); });

        std::ptrdiff_t total = 0;
        int full_blocks = 0;
        int tail_blocks = 0;
        int other_blocks = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            const auto len = r.value();
            total += len;
            if (len == 4) {
                ++full_blocks;
            } else if (len == 3) {
                ++tail_blocks;
            } else {
                ++other_blocks;
            }
        }
        CHECK(total == 10003);
        CHECK(full_blocks == 2500);
        CHECK(tail_blocks == 1);
        CHECK(other_blocks == 0);
        CHECK(v.submitted() == std::size_t{2501}); // 2500 块 4 元素 + 1 个尾块 3 元素
    }

    TEST_CASE("parallel_for_chunked_large_range_explicit_boundaries") {
        pool p({.threads = 4});
        std::vector<int> data(10003, 1);
        std::atomic<std::ptrdiff_t> total{0};
        std::atomic<int> full_blocks{0};
        std::atomic<int> tail_blocks{0};
        std::atomic<int> other_blocks{0};

        auto r = parallel_for_chunked(
            p, data,
            [&](auto block) {
                const auto len = std::ranges::distance(block);
                total.fetch_add(len, std::memory_order_relaxed);
                if (len == 37) {
                    full_blocks.fetch_add(1, std::memory_order_relaxed);
                } else if (len == 13) {
                    tail_blocks.fetch_add(1, std::memory_order_relaxed);
                } else {
                    other_blocks.fetch_add(1, std::memory_order_relaxed);
                }
            },
            37);
        REQUIRE(r.has_value());
        CHECK(total.load() == 10003);
        CHECK(full_blocks.load() == 270);
        CHECK(tail_blocks.load() == 1);
        CHECK(other_blocks.load() == 0);
    }

    TEST_CASE("parallel_for_chunked_clamps_huge_grain_and_catches_range_throw") {
        pool p({.threads = 2});

        std::vector<int> data{1, 2, 3, 4, 5};
        std::atomic<int> blocks{0};
        std::atomic<int> sum{0};
        auto clamped = parallel_for_chunked(
            p, data,
            [&](auto&& block) {
                blocks.fetch_add(1, std::memory_order_relaxed);
                int local = 0;
                for (int x : block) {
                    local += x;
                }
                sum.fetch_add(local, std::memory_order_relaxed);
            },
            std::numeric_limits<std::size_t>::max());
        REQUIRE(clamped.has_value());
        CHECK(blocks.load() == 1);
        CHECK(sum.load() == 15);

        struct throwing_forward_range {
            std::array<int, 3> items{1, 2, 3};

            throwing_forward_range() = default;
            throwing_forward_range(const throwing_forward_range&) = delete;
            throwing_forward_range& operator=(const throwing_forward_range&) = delete;
            throwing_forward_range(throwing_forward_range&&) {
                throw std::runtime_error("range move boom");
            }
            throwing_forward_range& operator=(throwing_forward_range&&) {
                throw std::runtime_error("range move boom");
            }

            const int* begin() const noexcept { return items.begin(); }
            const int* end() const noexcept { return items.end(); }
        };

        std::expected<void, std::exception_ptr> caught;
        REQUIRE_NOTHROW(caught = parallel_for_chunked(p, throwing_forward_range{}, [](auto&&) {}, 2));
        REQUIRE_FALSE(caught.has_value());
        CHECK_THROWS_WITH_AS(
            std::rethrow_exception(caught.error()), "range move boom", std::runtime_error);
    }

    // 关闭丢弃

    TEST_CASE("parallel_for_discard_settles_waiter_and_drains_running_work") {
        tu::deadlock_watchdog wd(10s, "parallel_for_discard_settles_waiter_and_drains_running_work");
        std::atomic<bool> first{false};
        std::atomic<bool> release{false};
        std::atomic<std::size_t> enqueued{0};
        std::atomic<std::size_t> cancelled{0};
        trace_hooks hooks;
        hooks.on_enqueue = [&](trace_event) noexcept {
            enqueued.fetch_add(1, std::memory_order_release);
        };
        hooks.on_end = [&](trace_event ev) noexcept {
            if (ev.outcome == task_outcome::cancelled) {
                cancelled.fetch_add(1, std::memory_order_release);
            }
        };
        basic_pool<trace> p({.threads = 2, .hooks = std::move(hooks)});
        tu::gate occupied;
        occupied.block_all(p, 1); // 占用一个 worker, 使第二个批量任务稳定留在队列中
        enqueued.store(0, std::memory_order_relaxed);

        std::vector<int> data(1000, 0);
        std::expected<void, std::exception_ptr> result;
        std::jthread caller([&] {
            result = parallel_for(p, data, [&](int& x) {
                if (!first.exchange(true, std::memory_order_acq_rel)) {
                    while (!release.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                }
                ++x;
            });
        });
        while (!first.load(std::memory_order_acquire) ||
               enqueued.load(std::memory_order_acquire) != 2) {
            std::this_thread::yield();
        }

        std::jthread closer([&] { p.shutdown(shutdown_policy::discard); });
        // 等待闸门关闭且排队中的第二个任务已被丢弃, 再放行运行中的任务
        while (p.running() || cancelled.load(std::memory_order_acquire) != 1) {
            std::this_thread::yield();
        }
        release.store(true, std::memory_order_release);
        occupied.release();
        caller.join();
        closer.join();

        REQUIRE_FALSE(result.has_value());
        CHECK(is_cancelled(result.error()));
        CHECK(std::ranges::count(data, 1) > 0);
        CHECK(std::ranges::all_of(data, [](int x) { return x == 0 || x == 1; }));
    }

    TEST_CASE("parallel_map_and_for_chunked_under_discard") {
        tu::deadlock_watchdog wd(10s, "parallel_map_and_for_chunked_under_discard");

        {
            std::atomic<std::size_t> enqueued{0};
            std::atomic<std::size_t> cancelled{0};
            trace_hooks hooks;
            hooks.on_enqueue = [&](trace_event) noexcept {
                enqueued.fetch_add(1, std::memory_order_release);
            };
            hooks.on_end = [&](trace_event ev) noexcept {
                if (ev.outcome == task_outcome::cancelled) {
                    cancelled.fetch_add(1, std::memory_order_release);
                }
            };
            basic_pool<trace> p({.threads = 1, .hooks = std::move(hooks)});
            tu::gate occupied;
            occupied.block_all(p, 1);
            enqueued.store(0, std::memory_order_relaxed);

            std::vector<int> data{1, 2, 3};
            auto v = parallel_map(p, data, [](int x) { return x * 2; });
            std::vector<bool> settled_cancelled;
            std::jthread reader([&] {
                for (auto&& r : v) {
                    settled_cancelled.push_back(!r.has_value() && is_cancelled(r.error()));
                }
            });
            while (enqueued.load(std::memory_order_acquire) != 3) {
                std::this_thread::yield();
            }

            std::jthread closer([&] { p.shutdown(shutdown_policy::discard); });
            while (p.running() || cancelled.load(std::memory_order_acquire) != 3) {
                std::this_thread::yield();
            }
            occupied.release();
            reader.join();
            closer.join();

            CHECK(settled_cancelled == std::vector<bool>{true, true, true});
        }

        {
            std::atomic<std::size_t> enqueued{0};
            std::atomic<std::size_t> cancelled{0};
            trace_hooks hooks;
            hooks.on_enqueue = [&](trace_event) noexcept {
                enqueued.fetch_add(1, std::memory_order_release);
            };
            hooks.on_end = [&](trace_event ev) noexcept {
                if (ev.outcome == task_outcome::cancelled) {
                    cancelled.fetch_add(1, std::memory_order_release);
                }
            };
            basic_pool<trace> p({.threads = 1, .hooks = std::move(hooks)});
            tu::gate occupied;
            occupied.block_all(p, 1);
            enqueued.store(0, std::memory_order_relaxed);

            std::vector<int> data(6, 0);
            std::expected<void, std::exception_ptr> result;
            std::jthread caller([&] {
                result = parallel_for_chunked(
                    p, data,
                    [](auto&& block) {
                        for (int& x : block) {
                            ++x;
                        }
                    },
                    2);
            });
            while (enqueued.load(std::memory_order_acquire) != 3) {
                std::this_thread::yield();
            }

            std::jthread closer([&] { p.shutdown(shutdown_policy::discard); });
            while (p.running() || cancelled.load(std::memory_order_acquire) != 3) {
                std::this_thread::yield();
            }
            occupied.release();
            caller.join();
            closer.join();

            REQUIRE_FALSE(result.has_value());
            CHECK(is_cancelled(result.error()));
            CHECK(std::ranges::all_of(data, [](int x) { return x == 0; }));
        }
    }
}
