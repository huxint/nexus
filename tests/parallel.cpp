#include "utils.hpp"
#include <nexus/nexus.hpp>
#include <doctest/doctest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <forward_list>
#include <limits>
#include <memory>
#include <numeric>
#include <ranges>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using namespace huxint::nexus;
using namespace std::chrono_literals;

TEST_SUITE("huxint::nexus.parallel") {

    // 惰性语义

    // 核心契约: 构造视图不提交任何任务, 未被迭代的视图什么也不做
    TEST_CASE("no_iteration_no_submission") {
        pool p({.threads = 4});
        std::atomic<int> calls{0};
        std::vector<int> data(100, 1);

        {
            auto v = parallel_map(p, data, [&calls](int x) {
                calls.fetch_add(1, std::memory_order_relaxed);
                return x;
            });
            CHECK(v.submitted() == std::size_t{0}); // launch 之前无槽位
        }
        p.wait();
        CHECK(calls.load() == 0);
    }

    TEST_CASE("first_begin_submits_whole_batch") {
        pool p({.threads = 4});
        std::vector<int> data(64, 2);
        auto v = parallel_map(p, data, [](int x) { return x; });
        CHECK(v.submitted() == std::size_t{0});

        auto it = v.begin(); // begin() 即整批入队
        CHECK(v.submitted() == std::size_t{64});
        CHECK(it != v.end());
    }

    TEST_CASE("repeated_begin_is_idempotent") {
        pool p({.threads = 4});
        std::vector<int> data(32, 1);
        std::atomic<int> calls{0};
        auto v = parallel_map(p, data, [&calls](int x) {
            calls.fetch_add(1, std::memory_order_relaxed);
            return x;
        });
        static_cast<void>(v.begin());
        static_cast<void>(v.begin()); // launch 幂等
        CHECK(v.submitted() == std::size_t{32});
        static_cast<void>(v.run());
        CHECK(calls.load() == 32);
    }

    // 结果与顺序

    TEST_CASE("results_arrive_in_input_order") {
        pool p({.threads = 8});
        std::vector<int> data(200);
        std::iota(data.begin(), data.end(), 0);

        auto v = parallel_map(p, data, [](int x) {
            // 反向睡眠: 靠前的元素故意跑得更慢, 逼出乱序完成
            if (x < 4) {
                std::this_thread::sleep_for(std::chrono::milliseconds(4 - x));
            }
            return x * x;
        });

        std::vector<int> got;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got.push_back(*r);
        }
        REQUIRE(got.size() == data.size());
        bool ordered = true;
        for (std::size_t i = 0; i < got.size(); ++i) {
            ordered &= (got[i] == static_cast<int>(i * i)); // 严格按原序
        }
        CHECK(ordered);
    }

    TEST_CASE("elements_run_concurrently") {
        pool p({.threads = 4});
        std::atomic<int> concurrent_now{0};
        std::atomic<int> peak{0};
        std::vector<int> data(32, 0);

        auto v = parallel_map(p, data, [&](int) {
            const int cur = concurrent_now.fetch_add(1, std::memory_order_acq_rel) + 1;
            int prev = peak.load(std::memory_order_relaxed);
            while (cur > prev &&
                   !peak.compare_exchange_weak(prev, cur, std::memory_order_relaxed)) {
            }
            std::this_thread::sleep_for(5ms);
            concurrent_now.fetch_sub(1, std::memory_order_acq_rel);
            return 0;
        });
        CHECK(v.run().has_value());
        CHECK(peak.load() >= 2); // 至少两个元素同时在跑
    }

    TEST_CASE("element_type_transformation") {
        pool p({.threads = 4});
        std::vector<int> data{1, 2, 3};
        auto v = parallel_map(p, data, [](int x) { return std::to_string(x) + "!"; });

        std::vector<std::string> got;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got.push_back(*r);
        }
        CHECK(got == std::vector<std::string>({"1!", "2!", "3!"}));
    }

    TEST_CASE("move_only_result_type") {
        pool p({.threads = 4});
        std::vector<int> data{5, 6, 7};
        auto v = parallel_map(p, data, [](int x) { return std::make_unique<int>(x); });

        int sum = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            sum += **r;
        }
        CHECK(sum == 18);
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

    // 区间种类

    // 左值区间 => 闭包按指针携带元素, f 可原地改写底层容器
    TEST_CASE("lvalue_range_carries_by_pointer") {
        pool p({.threads = 4});
        std::vector<int> data(50);
        std::iota(data.begin(), data.end(), 0);

        auto v = parallel_map(p, data, [](int& x) {
            x *= 3; // 直接落到底层容器
            return x;
        });
        CHECK(v.run().has_value());

        bool tripled = true;
        for (std::size_t i = 0; i < data.size(); ++i) {
            tripled &= (data[i] == static_cast<int>(i) * 3);
        }
        CHECK(tripled);
    }

    // 生成式区间产出 prvalue => 必须按值携带, 否则闭包运行时已悬垂
    TEST_CASE("generated_range_carries_by_value") {
        pool p({.threads = 4});
        auto v = parallel_map(p, std::views::iota(0, 100), [](int x) { return x + 1; });

        long sum = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            sum += *r;
        }
        CHECK(sum == 5050L); // 1..100
    }

    TEST_CASE("accepts_piped_views") {
        pool p({.threads = 4});
        auto rng = std::views::iota(1, 21) | std::views::filter([](int x) { return x % 2 == 0; });
        auto v = parallel_map(p, rng, [](int x) { return x * 10; });

        std::vector<int> got;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got.push_back(*r);
        }
        CHECK(got == std::vector<int>({20, 40, 60, 80, 100, 120, 140, 160, 180, 200}));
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

        bool ok = true;
        for (std::size_t i = 0; i < n; ++i) {
            ok &= (out[i] == static_cast<int>(i) * 2);
        }
        CHECK(ok);
    }

    // 左值区间按指针携带: f 原地改写底层容器
    TEST_CASE("parallel_for_mutates_lvalue_range_in_place") {
        pool p({.threads = 4});
        std::vector<int> data(64, 1);
        CHECK(parallel_for(p, data, [](int& x) { x += 1; }).has_value());
        CHECK(std::ranges::all_of(data, [](int x) { return x == 2; }));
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
        REQUIRE(!r.has_value());
        CHECK(ran.load() == 50); // 单个元素失败不影响其余元素

        std::string what;
        try {
            std::rethrow_exception(r.error());
        } catch (const std::runtime_error& e) {
            what = e.what();
        } catch (...) {
        }
        CHECK(what == std::string("thirteen"));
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
        REQUIRE(!r.has_value());
        CHECK(submit_error_of(r.error()) == submit_error::stopped);
        CHECK(ran.load() == 0);
    }

    // 嵌套汇合: 外层元素占满全部 worker 后, 内层批量只能靠等待方帮忙执行.
    // 阻塞式等待在此死锁
    TEST_CASE("nested_parallel_for_saturating_workers") {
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
        CHECK(r.has_value());
        CHECK(leaves.load() == 8 * 64);
    }

    TEST_CASE("nested_parallel_map_saturating_workers") {
        pool p({.threads = 2});
        auto r = parallel_for(p, std::views::iota(0, 8), [&](int) {
            auto inner = parallel_map(p, std::views::iota(0, 16), [](int x) { return x; });
            long sum = 0;
            for (auto&& e : inner) {
                sum += e.value_or(0);
            }
            if (sum != 120) {
                throw std::runtime_error("bad sum");
            }
        });
        CHECK(r.has_value());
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

        std::size_t failed = 0, ok = 0;
        std::size_t i = 0;
        for (auto&& r : v) {
            if (r) {
                ++ok;
                CHECK(*r == static_cast<int>(i)); // 成功元素的值仍与位置对应
            } else {
                ++failed;
                CHECK(r.error() != nullptr);
            }
            ++i;
        }
        CHECK(failed == std::size_t{4}); // 0,5,10,15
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
        REQUIRE(!r.has_value());

        std::string what;
        try {
            std::rethrow_exception(r.error());
        } catch (const std::runtime_error& e) {
            what = e.what();
        } catch (...) {
        }
        CHECK(what == std::string("seven"));
    }

    TEST_CASE("run_all_success_has_no_error") {
        pool p({.threads = 4});
        std::vector<int> data(100, 1);
        auto v = parallel_map(p, data, [](int x) { return x; });
        CHECK(v.run().has_value());
    }

    // 池已关闭 => 整批提交被拒, 以一个整批错误元素体现, 错误经 submit_error_of 可还原
    TEST_CASE("submit_failure_on_stopped_pool") {
        pool p({.threads = 2});
        p.shutdown();
        std::vector<int> data(5, 1);
        auto v = parallel_map(p, data, [](int x) { return x; });

        std::size_t n = 0;
        for (auto&& r : v) {
            ++n;
            REQUIRE(!r.has_value());
            CHECK(submit_error_of(r.error()) == submit_error::stopped);
        }
        CHECK(n == std::size_t{1});
        CHECK(submit_error_of(v.batch_error()) == submit_error::stopped);
    }

    // 提交失败(池已关)不计入 submitted: 它统计的是真正入队的任务数
    TEST_CASE("submitted_counts_only_successful_submissions") {
        pool p({.threads = 2});
        p.shutdown();
        std::vector<int> data(5, 1);
        auto v = parallel_map(p, data, [](int x) { return x; });
        static_cast<void>(v.run());
        CHECK(v.submitted() == std::size_t{0});
    }

    // 提交期非 OOM 异常(此处: 按值搬运元素的拷贝构造抛出)必须原样透传,
    // 不得被误标为 out_of_memory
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
        bool saw_boom = false;
        for (auto&& r : v) {
            ++n;
            if (!r.has_value()) {
                try {
                    std::rethrow_exception(r.error());
                } catch (const std::runtime_error& e) {
                    saw_boom = (e.what() == std::string("copy boom"));
                } catch (...) {
                }
            }
        }
        CHECK(n == std::size_t{1}); // 整批失败 -> 仅末尾一个哨兵错误元素
        CHECK(saw_boom);
        REQUIRE(v.batch_error() != nullptr); // 迭代触发 launch 后整批错误可见
        CHECK(!submit_error_of(v.batch_error()).has_value()); // 不是 submit_error 类别
        CHECK(v.submitted() == std::size_t{0});               // 无一成功提交
    }

    // 生成器管道: results() 是普通 input_range, 可直接组合 ranges 适配器
    TEST_CASE("results_composes_with_range_pipelines") {
        pool p({.threads = 4});
        std::vector<int> data(100);
        std::iota(data.begin(), data.end(), 0);
        auto v = parallel_map(p, data, [](int x) { return x * x; });

        // 平方中的前 3 个奇数值求和: 1+9+25 = 35
        long sum = 0;
        for (int y : v.results()
                      | std::views::transform([](const auto& r) { return *r; })
                      | std::views::filter([](int y) { return y % 2 == 1; })
                      | std::views::take(3)) {
            sum += y;
        }
        CHECK(sum == 35L);
    }

    // results() 与 begin() 共享单趟状态: 先经 begin 预取首元素后,
    // results() 不得重放(空流), 反之亦然
    TEST_CASE("results_and_begin_share_single_pass_state") {
        pool p({.threads = 4});
        std::vector<int> data{1, 2, 3, 4, 5};
        auto v = parallel_map(p, data, [](int x) { return x + 10; });

        std::vector<int> got;
        for (auto&& r : v.results()) {
            REQUIRE(r.has_value());
            got.push_back(*r);
        }
        CHECK(got == std::vector<int>({11, 12, 13, 14, 15}));

        std::size_t n = 0;
        for (auto&& r : v.results()) { // 二次进入: 空流
            static_cast<void>(r);
            ++n;
        }
        CHECK(n == std::size_t{0});

        auto it = v.begin(); // begin 与 results 共享单趟状态
        CHECK(it == v.end());
    }

    // 生命周期

    // 析构必须阻塞至全部已提交任务完成, 闭包持有 f 与元素指针
    TEST_CASE("view_destructor_waits_pending_tasks") {
        pool p({.threads = 4});
        std::atomic<int> done{0};
        std::vector<int> data(64, 1);

        {
            auto v = parallel_map(p, data, [&done](int x) {
                std::this_thread::sleep_for(2ms);
                done.fetch_add(1, std::memory_order_relaxed);
                return x;
            });
            static_cast<void>(v.begin()); // 只提交, 不取回结果
        } // 析构在此阻塞
        CHECK(done.load() == 64);
    }

    TEST_CASE("works_with_flagged_pool") {
        basic_pool<priority, trace> p({.threads = 4});
        std::vector<int> data(40, 3);
        auto v = parallel_map(p, data, [](int x) { return x + 1; });

        long sum = 0;
        for (auto&& r : v) {
            sum += r.value_or(0);
        }
        CHECK(sum == 160L);
    }

    TEST_CASE("nested_inside_task") {
        pool p({.threads = 4});
        auto outer = p.submit([&p] {
            std::vector<int> data(50, 2);
            auto v = parallel_map(p, data, [](int x) { return x * 5; });

            long s = 0;
            for (auto&& r : v) {
                s += r.value_or(0);
            }
            return s;
        });
        CHECK(outer.get().value_or(-1) == 500L);
    }

    TEST_CASE("partially_iterated_view_destroys_remaining_results") {
        // 只消费前几个结果就析构视图: 余下已完成任务的结果值仍须被析构
        const int base = tu::tracked::live.load();
        {
            pool p({.threads = 4});
            std::vector<int> data(64);
            std::iota(data.begin(), data.end(), 0);

            auto v = parallel_map(p, data, [](int x) { return tu::tracked{x}; });
            int seen = 0;
            for (auto&& r : v) {
                if (r) {
                    ++seen;
                }
                if (seen == 4) {
                    break; // 提前跳出, 其余 60 个结果无人认领
                }
            }
            CHECK(seen == 4);
        }
        CHECK(tu::tracked::live.load() == base);
    }

    // 分块入口

    // 基本正确性: 每块求和, 块结果按序拼接
    TEST_CASE("chunked_map_sums_blocks") {
        pool p({.threads = 4});
        std::vector<int> data(100);
        std::iota(data.begin(), data.end(), 1); // 1..100

        auto v = parallel_map_chunked(
            p, data, [](auto&& c) { return std::accumulate(c.begin(), c.end(), 0L); }, 7);

        long total = 0;
        std::size_t blocks = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            total += *r;
            ++blocks;
        }
        CHECK(total == 5050L); // 1..100 之和
        CHECK(blocks == std::size_t{15}); // ceil(100/7)
    }

    // grain == 0: 块大小取池线程数.
    TEST_CASE("chunked_grain_zero_auto_sizes") {
        pool p({.threads = 4});
        std::vector<int> data(100, 1);
        auto v = parallel_map_chunked(
            p, data, [](auto&& c) { return static_cast<long>(std::ranges::size(c)); });

        std::size_t blocks = 0;
        long grain_seen = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            grain_seen += *r; // 每块元素数
            ++blocks;
        }
        CHECK(blocks == std::size_t{25}); // 100 / 4
        CHECK(grain_seen == 100L);
        CHECK(v.submitted() == std::size_t{25});
    }

    // 块内顺序与输入一致(块间并发完成, 顺序无保证; 块内元素连续)
    TEST_CASE("chunked_preserves_intra_block_order") {
        pool p({.threads = 4});
        std::vector<int> data(60);
        std::iota(data.begin(), data.end(), 0);

        std::atomic<int> bad_blocks{0};
        auto r = parallel_for_chunked(
            p, data,
            [&](auto&& c) {
                int prev = *c.begin() - 1;
                for (auto&& e : c) {
                    if (e != prev + 1) { // 块内必须连续递增
                        bad_blocks.fetch_add(1, std::memory_order_relaxed);
                        return;
                    }
                    prev = e;
                }
            },
            10);

        CHECK(r.has_value());
        CHECK(bad_blocks.load() == 0);
    }

    // 错误隔离: 单块抛出只污染该块的结果
    TEST_CASE("chunked_error_isolation") {
        pool p({.threads = 4});
        std::vector<int> data(20);
        std::iota(data.begin(), data.end(), 0);

        auto v = parallel_map_chunked(
            p, data,
            [](auto&& c) -> long {
                auto first = *c.begin();
                if (first == 0) { // 含 0 的块(第一块)抛出
                    throw std::runtime_error("boom");
                }
                return std::accumulate(c.begin(), c.end(), 0L);
            },
            5);

        std::size_t failed = 0, ok = 0;
        long ok_sum = 0;
        for (auto&& r : v) {
            if (r) {
                ++ok;
                ok_sum += *r;
            } else {
                ++failed;
            }
        }
        CHECK(failed == std::size_t{1}); // 仅第一块
        CHECK(ok == std::size_t{3});
        CHECK(ok_sum == 180L); // 5..19 之和
    }

    // 与逐元素入口结果一致: 分块求和 == 逐元素映射后求和
    TEST_CASE("chunked_matches_elementwise") {
        pool p({.threads = 4});
        std::vector<int> data(97);
        std::iota(data.begin(), data.end(), 0);

        auto chunked = parallel_map_chunked(
            p, data, [](auto&& c) { return std::accumulate(c.begin(), c.end(), 0L); }, 11);
        long sum_chunked = 0;
        for (auto&& r : chunked) {
            sum_chunked += r.value_or(0);
        }

        auto elementwise = parallel_map(p, data, [](int x) { return static_cast<long>(x); });
        long sum_elem = 0;
        for (auto&& r : elementwise) {
            sum_elem += r.value_or(0);
        }

        CHECK(sum_chunked == sum_elem);
        CHECK(sum_chunked == 97L * 96L / 2L);
    }

    // grain 覆盖整个区间 => 单块
    TEST_CASE("chunked_grain_exceeds_range_is_single_block") {
        pool p({.threads = 4});
        std::vector<int> data(10, 2);
        auto v = parallel_map_chunked(
            p, data, [](auto&& c) { return static_cast<long>(std::ranges::size(c)); }, 100);

        long got = 0;
        std::size_t blocks = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            got = *r;
            ++blocks;
        }
        CHECK(blocks == std::size_t{1});
        CHECK(got == 10L);
        CHECK(v.submitted() == std::size_t{1});
    }

    // 生成式区间(右值 view): iota 按块取回
    TEST_CASE("chunked_accepts_generated_range") {
        pool p({.threads = 4});
        auto v = parallel_map_chunked(
            p, std::views::iota(0, 50),
            [](auto&& c) { return std::accumulate(c.begin(), c.end(), 0L); }, 10);

        long total = 0;
        for (auto&& r : v) {
            REQUIRE(r.has_value());
            total += *r;
        }
        CHECK(total == 1225L); // 0..49 之和
    }

    // 惰性语义与分块入口同样成立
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
}

TEST_SUITE("huxint::nexus.parallel.bulk") {
    TEST_CASE("single_pass_lvalues_are_snapshotted") {
        pool p({.threads = 2});
        std::istringstream input("1 2 3 4");
        auto v = parallel_map(p, std::views::istream<int>(input), [](int& x) { return x * 2; });
        std::vector<int> got;
        for (auto r : v) {
            REQUIRE(r);
            got.push_back(*r);
        }
        CHECK(got == std::vector<int>{2, 4, 6, 8});

        std::istringstream other("1 2 3 4");
        std::atomic<int> sum{0};
        REQUIRE(parallel_for(p, std::views::istream<int>(other), [&](int& x) {
            sum.fetch_add(x, std::memory_order_relaxed);
            x = 0; // 只能改自己的快照
        }));
        CHECK(sum == 10);
    }

    TEST_CASE("proxy_values_use_the_actual_callback_argument_type") {
        pool p({.threads = 2});
        std::vector<bool> bits{true, false, true};
        auto v = parallel_map(p, bits, [](bool b) { return b ? 1 : 0; });
        int sum = 0;
        for (auto r : v) {
            REQUIRE(r);
            sum += *r;
        }
        CHECK(sum == 2);
        std::atomic<int> seen{0};
        REQUIRE(parallel_for(p, bits, [&](bool b) { seen.fetch_add(b); }));
        CHECK(seen == 2);
    }

    TEST_CASE("bulk_covers_tails_and_keeps_per_element_errors_isolated") {
        pool p({.threads = 4});
        std::vector<int> data(1003, 0);
        auto r = parallel_for(p, data, [](int& x) {
            ++x;
            throw std::runtime_error("element");
        });
        REQUIRE(!r);
        CHECK_THROWS_AS(std::rethrow_exception(r.error()), std::runtime_error);
        CHECK(std::ranges::all_of(data, [](int x) { return x == 1; }));
    }

    TEST_CASE("bulk_visits_every_element_once_across_input_sizes") {
        pool p({.threads = 4});
        for (auto n : {0uz, 1uz, 3uz, 65uz, 8193uz}) {
            CAPTURE(n);
            std::vector<std::atomic<int>> visits(n);
            REQUIRE(parallel_for(p, visits, [](auto& count) { ++count; }));
            CHECK(std::ranges::all_of(visits, [](auto& count) { return count.load() == 1; }));
        }
    }

    TEST_CASE("bulk_bounds_tasks_and_explicit_chunks_are_scheduled_independently") {
        std::atomic<std::size_t> enqueued{0};
        trace_hooks hooks;
        hooks.on_enqueue = [&](trace_event) noexcept { enqueued.fetch_add(1); };
        basic_pool<trace> p({.threads = 4, .hooks = std::move(hooks)});
        std::vector<int> data(1003, 0);
        REQUIRE(parallel_for(p, data, [](int& x) { ++x; }));
        CHECK(enqueued.load() <= p.thread_count());
        CHECK(enqueued.load() > 1);
        enqueued = 0;
        std::atomic<std::size_t> calls{0};
        auto r = parallel_for_chunked(p, data, [&](auto block) {
            ++calls;
            for (auto& x : block) {
                ++x;
            }
        }, 1);
        REQUIRE(r);
        CHECK(calls == data.size());
        CHECK(enqueued == data.size());
        CHECK(std::ranges::all_of(data, [](int x) { return x == 2; }));
    }

    TEST_CASE("single_pass_preparation_failure_runs_no_callbacks") {
        pool p({.threads = 2});
        std::istringstream input("1 2 bad");
        input.exceptions(std::ios::failbit);
        std::atomic<int> ran{0};
        auto r = parallel_for(p, std::views::istream<int>(input), [&](int) { ++ran; });
        REQUIRE(!r);
        CHECK_THROWS_AS(std::rethrow_exception(r.error()), std::ios_base::failure);
        CHECK(ran == 0);
    }

    TEST_CASE("integer_iota_keeps_start_type_and_value_category") {
        pool p({.threads = 3});
        std::array<std::atomic<int>, 9> visits{};
        REQUIRE(parallel_for(p, std::views::iota(-4, 5L), [&](int&& x) {
            ++visits.at(static_cast<std::size_t>(x + 4));
        }));
        constexpr auto end = std::numeric_limits<unsigned long long>::max();
        REQUIRE(parallel_for(p, std::views::iota(end - 9, end), [&](unsigned long long&& x) {
            ++visits.at(static_cast<std::size_t>(x - (end - 9)));
        }));
        CHECK(std::ranges::all_of(visits, [](auto& count) { return count.load() == 2; }));
    }

    TEST_CASE("non_contiguous_forward_elements_are_borrowed") {
        pool p({.threads = 2});
        std::forward_list<int> data{1, 2, 3, 4};
        REQUIRE(parallel_for(p, data, [](int& x) { x *= 2; }));
        CHECK(std::ranges::equal(data, std::vector<int>{2, 4, 6, 8}));
    }

    TEST_CASE("generated_move_only_values_survive_preparation") {
        pool p({.threads = 2});
        auto data = std::views::iota(0, 100) | std::views::transform([](int i) {
            return std::make_unique<int>(i);
        });
        std::atomic<int> sum{0};
        REQUIRE(parallel_for(p, data, [&](std::unique_ptr<int> x) { sum.fetch_add(*x); }));
        CHECK(sum == 4950);
    }

    TEST_CASE("large_ranges_preserve_default_and_explicit_chunk_boundaries") {
        pool p({.threads = 4});
        std::vector<int> data(10003, 1);
        auto v = parallel_map_chunked(p, data, [](auto block) {
            return std::ranges::distance(block);
        });
        std::ptrdiff_t total = 0;
        for (auto r : v) {
            REQUIRE(r);
            total += *r;
        }
        CHECK(total == 10003);
        CHECK(v.submitted() == 2501); // ceil(10003 / 4), 与调度策略无关.
        std::atomic<int> blocks{0};
        auto r = parallel_for_chunked(p, data, [&](auto block) {
            CHECK(std::ranges::distance(block) <= 37);
            blocks.fetch_add(1);
        }, 37);
        REQUIRE(r);
        CHECK(blocks == 271);
    }

    TEST_CASE("bulk_discard_settles_waiter_and_drains_running_work") {
        tu::deadlock_watchdog wd(10s, "bulk discard");
        std::atomic<bool> first{false}, release{false};
        std::atomic<std::size_t> enqueued{0};
        trace_hooks hooks;
        hooks.on_enqueue = [&](trace_event) noexcept { ++enqueued; };
        basic_pool<trace> p({.threads = 2, .hooks = std::move(hooks)});
        tu::gate occupied;
        occupied.block_all(p, 1); // 留一个 worker 执行, 另一个批量任务保持排队.
        enqueued = 0;
        std::vector<int> data(1000, 0);
        std::expected<void, std::exception_ptr> result;
        std::jthread caller([&] {
            result = parallel_for(p, data, [&](int& x) {
                first = true;
                while (!release.load()) {
                    std::this_thread::yield();
                }
                ++x;
            });
        });
        while (!first.load() || enqueued.load() != 2) {
            std::this_thread::yield();
        }
        std::jthread closer([&] { p.shutdown(shutdown_policy::discard); });
        // 等待关闭闸门生效, 再放行运行中的块.
        while (p.execute([]() noexcept {})) {
            std::this_thread::yield();
        }
        release = true;
        occupied.release();
        caller.join();
        closer.join();
        // discard 为 best-effort; 返回后不再访问数据, 元素不能重复执行.
        CHECK(std::ranges::count(data, 1) > 0);
        CHECK(std::ranges::all_of(data, [](int x) { return x == 0 || x == 1; }));
        if (!result) {
            CHECK(is_cancelled(result.error()));
        }
    }
}
