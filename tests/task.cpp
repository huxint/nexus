#include "utils.hpp"
#include <nexus/nexus.hpp>
#include <doctest/doctest.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstddef>
#include <exception>
#include <memory>
#include <new>
#include <numeric>
#include <ranges>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

using namespace huxint::nexus;
using namespace std::chrono_literals;

TEST_SUITE("huxint::nexus.task") {

    // map

    TEST_CASE("map_transforms_success_value") {
        pool p({.threads = 4});
        auto t = p.submit([] { return 21; });
        auto m = t.map([](int v) { return v * 2; });
        auto r = m.get();
        REQUIRE(r.has_value());
        CHECK(*r == 42);
    }

    TEST_CASE("map_changes_type") {
        pool p({.threads = 2});
        auto t = p.submit([] { return 7; });
        auto m = t.map([](int v) { return std::to_string(v) + "!"; });
        auto r = m.get();
        REQUIRE(r.has_value());
        CHECK(*r == "7!");
    }

    TEST_CASE("map_chains") {
        pool p({.threads = 2});
        auto t = p.submit([] { return 2; });
        auto m = t.map([](int v) { return v + 3; }).map([](int v) { return v * 10; });
        auto r = m.get();
        REQUIRE(r.has_value());
        CHECK(*r == 50);
    }

    TEST_CASE("map_skips_failed_upstream") {
        std::atomic<int> called{0};
        pool p({.threads = 2});
        auto t = p.submit([]() -> int { throw std::runtime_error("upstream"); });

        auto m = t.map([&called](int v) {
            called.fetch_add(1, std::memory_order_relaxed);
            return v;
        });
        auto r = m.get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "upstream", std::runtime_error);
        CHECK(called.load(std::memory_order_relaxed) == 0);
    }

    TEST_CASE("map_own_throw_into_error_channel") {
        pool p({.threads = 2});
        auto t = p.submit([] { return 1; });
        auto m = t.map([](int) -> int { throw std::runtime_error("in map"); });
        auto r = m.get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "in map", std::runtime_error);
    }

    TEST_CASE("map_on_completed_task_runs_inline") {
        const auto caller_tid = std::this_thread::get_id();
        std::thread::id exec_tid{};
        pool p({.threads = 2});
        auto t = p.submit([] { return 5; });
        t.wait();

        auto m = t.map([&exec_tid](int v) {
            exec_tid = std::this_thread::get_id();
            return v * v;
        });
        CHECK(exec_tid == caller_tid);
        CHECK(m.ready());
        auto r = m.get();
        REQUIRE(r.has_value());
        CHECK(*r == 25);
    }

    TEST_CASE("completed_continuations_preserve_move_only_value") {
        pool p({.threads = 2});
        auto root = p.submit([] { return std::make_unique<int>(7); });
        root.wait();
        auto inspected = root.inspect([](auto& val) { ++*val; });
        REQUIRE(inspected.ready());
        auto bound = inspected.and_then([&p](auto val) {
            return p.submit([ptr = std::move(val)] { return *ptr; });
        });
        auto r = bound.get();
        REQUIRE(r.has_value());
        CHECK(*r == 8);
    }

    TEST_CASE("completed_failed_task_skips_continuation_inline") {
        pool p({.threads = 2});
        auto failed = p.submit([]() -> int { throw std::runtime_error("upstream"); });
        failed.wait();

        bool called = false;
        auto skipped = failed.map([&called](int) {
            called = true;
            return 0;
        });
        REQUIRE(skipped.ready());
        auto r = skipped.get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "upstream", std::runtime_error);
        CHECK_FALSE(called);
    }

    TEST_CASE("completed_value_is_claimed_once_by_competing_continuations") {
        pool p({.threads = 2});
        for (int round = 0; round < 16; ++round) {
            auto root = p.submit([] { return std::make_unique<int>(42); });
            root.wait();
            std::barrier start{2};
            task<int> left;
            task<int> right;
            auto claim = [&](task<int>& out) {
                start.arrive_and_wait();
                out = root.map([](auto val) { return *val; });
            };
            {
                std::jthread a([&] { claim(left); });
                std::jthread b([&] { claim(right); });
            }
            auto l = left.get();
            auto r = right.get();
            REQUIRE(l.has_value() != r.has_value());
            CHECK((l ? *l : *r) == 42);
            CHECK(is_invalid_task(l ? r.error() : l.error()));
        }
    }

    TEST_CASE("continuation_construction_can_release_the_source_handle") {
        pool p({.threads = 1});
        auto parent = p.submit([] { return 21; });
        p.wait();
        struct reset_on_copy {
            task<int>& source;
            explicit reset_on_copy(task<int>& src) : source(src) {}
            reset_on_copy(const reset_on_copy& other) : source(other.source) { source = {}; }
            int operator()(int x) const noexcept { return x * 2; }
        } fn(parent);
        auto child = parent.map(fn);
        CHECK_FALSE(parent.valid());
        auto r = child.get();
        REQUIRE(r.has_value());
        CHECK(*r == 42);
    }

    TEST_CASE("map_to_void_on_valued_task") {
        std::atomic<int> seen{0};
        pool p({.threads = 2});
        auto t = p.submit([] { return 5; });
        auto m = t.map([&seen](int v) { seen.store(v, std::memory_order_relaxed); });
        CHECK(m.get().has_value());
        CHECK(seen.load(std::memory_order_relaxed) == 5);
    }

    // 成功结果在 get 与各续延间仅可领取一次, 后续领取者得到 invalid_task
    TEST_CASE("value_claimed_once_across_get_and_continuations") {
        pool p({.threads = 2});

        SUBCASE("get_then_map") {
            auto t = p.submit([] { return std::string(64, 'x'); });
            REQUIRE(t.get().has_value());
            auto late = t.map([](std::string s) { return s.size(); });
            auto r = late.get();
            REQUIRE(!r.has_value());
            CHECK(is_invalid_task(r.error()));
        }

        SUBCASE("two_inline_maps") {
            auto u = p.submit([] { return 7; });
            u.wait();
            auto first = u.map([](int v) { return v; });
            auto second = u.map([](int v) { return v; });
            auto r1 = first.get();
            REQUIRE(r1.has_value());
            CHECK(*r1 == 7);
            auto r2 = second.get();
            REQUIRE(!r2.has_value());
            CHECK(is_invalid_task(r2.error()));
        }

        SUBCASE("get_then_when_all") {
            auto w = p.submit([] { return 1; });
            REQUIRE(w.get().has_value());
            auto r = when_all(std::move(w)).get();
            REQUIRE(!r.has_value());
            CHECK(is_invalid_task(r.error()));
        }
    }

    TEST_CASE("map_on_void_task_invokes_without_args") {
        pool p({.threads = 2});
        auto t = p.submit([] {});
        auto m = t.map([] { return 8; });
        auto r = m.get();
        REQUIRE(r.has_value());
        CHECK(*r == 8);
    }

    TEST_CASE("map_skips_cancelled_upstream") {
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        auto t = p.submit([](std::stop_token) { return 1; });
        t.request_stop();
        auto m = t.map([](int v) { return v + 1; });
        g.release();

        auto r = m.get();
        REQUIRE(!r.has_value());
        CHECK(is_cancelled(r.error()));
    }

    // 闸门阻塞根任务直至整条长链挂接完毕, 单次完成事件经蹦床展开全链而不溢出调用栈
    TEST_CASE("deep_map_chain_does_not_overflow_stack") {
        pool p({.threads = 2});
        tu::gate g;
        g.block_all(p, 2);

        auto t = p.submit([] { return 0; });
        constexpr int n = 100000;
        for (int i = 0; i < n; ++i) {
            t = t.map([](int v) { return v + 1; });
        }
        g.release();
        auto r = t.get();
        REQUIRE(r.has_value());
        CHECK(*r == n);
    }

    // 深层续延回调内对就绪任务调用内联组合子与 when_all 后立即 get(), 完成位即时发布故不自死锁
    TEST_CASE("deep_continuation_inline_combinator_get_does_not_deadlock") {
        tu::deadlock_watchdog wd(10s, "deep_continuation_inline_combinator_get_does_not_deadlock");
        task<int> already_done;
        task<int> done_a;
        task<int> done_b;
        std::vector<task<int>> ready_vec;
        pool p({.threads = 1});

        already_done = p.submit([] { return 10; });
        done_a = p.submit([] { return 20; });
        done_b = p.submit([] { return 30; });
        ready_vec.push_back(p.submit([] { return 40; }));
        ready_vec.push_back(p.submit([] { return 50; }));
        p.wait();

        tu::gate g;
        g.block_all(p, 1);

        auto t = p.submit([] { return 0; });
        for (int i = 0; i < 127; ++i) {
            t = t.map([](int v) { return v + 1; });
        }
        auto leaf = t.map([&](int v) {
                         auto mapped = already_done.map([](int x) { return x + 1; }).get();
                         auto tup = when_all(done_a, done_b).get();
                         auto vec = when_all(std::move(ready_vec)).get();
                         return std::tuple{v, std::move(mapped), std::move(tup), std::move(vec)};
                     }).map([](auto res) { return res; });
        g.release();

        auto out = leaf.get();
        REQUIRE(out.has_value());
        auto& [depth_val, mapped, tup, vec] = *out;
        CHECK(depth_val == 127);
        REQUIRE(mapped.has_value());
        CHECK(*mapped == 11);
        REQUIRE(tup.has_value());
        CHECK(*tup == std::tuple{20, 30});
        REQUIRE(vec.has_value());
        CHECK(*vec == std::vector<int>{40, 50});
    }

    // and_then

    TEST_CASE("and_then_binds_next_task") {
        pool p({.threads = 4});
        auto t = p.submit([] { return 5; });
        auto chained = t.and_then([&p](int v) {
            return p.submit([v] { return v * 10; });
        });
        auto r = chained.get();
        REQUIRE(r.has_value());
        CHECK(*r == 50);
    }

    TEST_CASE("and_then_inner_failure_propagates") {
        pool p({.threads = 4});
        auto t = p.submit([] { return 5; });
        auto chained = t.and_then([&p](int) {
            return p.submit([]() -> int { throw std::runtime_error("inner"); });
        });
        auto r = chained.get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "inner", std::runtime_error);
    }

    TEST_CASE("and_then_skips_failed_upstream") {
        std::atomic<int> called{0};
        pool p({.threads = 2});
        auto t = p.submit([]() -> int { throw std::runtime_error("up"); });

        auto chained = t.and_then([&p, &called](int v) {
            called.fetch_add(1, std::memory_order_relaxed);
            return p.submit([v] { return v; });
        });
        auto r = chained.get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "up", std::runtime_error);
        CHECK(called.load(std::memory_order_relaxed) == 0);
    }

    TEST_CASE("and_then_fails_on_invalid_inner_task") {
        pool p({.threads = 2});
        auto t = p.submit([] { return 1; });
        auto chained = t.and_then([](int) { return task<int>{}; });
        auto r = chained.get();
        REQUIRE(!r.has_value());
        CHECK(is_invalid_task(r.error()));
    }

    // inspect

    TEST_CASE("inspect_observes_without_changing_result") {
        std::atomic<int> seen{-1};
        pool p({.threads = 2});
        auto t = p.submit([] { return 3; });

        auto ins = t.inspect([&seen](int& v) { seen.store(v, std::memory_order_release); });
        auto r = ins.get();
        REQUIRE(r.has_value());
        CHECK(*r == 3);
        CHECK(seen.load(std::memory_order_acquire) == 3);
    }

    TEST_CASE("inspect_preserves_upstream_error") {
        std::atomic<int> called{0};
        pool p({.threads = 2});
        auto t = p.submit([]() -> int { throw std::runtime_error("e"); });

        auto ins = t.inspect([&called](int&) { called.fetch_add(1, std::memory_order_relaxed); });
        auto r = ins.get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "e", std::runtime_error);
        CHECK(called.load(std::memory_order_relaxed) == 0);
    }

    TEST_CASE("void_task_inspect_and_and_then") {
        std::atomic<int> steps{0};
        pool p({.threads = 2});

        auto chain = p.submit([&steps] { steps.fetch_add(1, std::memory_order_relaxed); })
                         .inspect([&steps] { steps.fetch_add(10, std::memory_order_relaxed); })
                         .and_then([&p, &steps] {
                             steps.fetch_add(100, std::memory_order_relaxed);
                             return p.submit([&steps] {
                                 steps.fetch_add(1000, std::memory_order_relaxed);
                             });
                         })
                         .and_then([&p] { return p.submit([] { return 42; }); });

        auto r = chain.get();
        REQUIRE(r.has_value());
        CHECK(*r == 42);
        CHECK(steps.load(std::memory_order_relaxed) == 1111);
    }

    TEST_CASE("request_stop_on_combinator_skips_unstarted_callback") {
        std::atomic<bool> parent_ran{false};
        std::atomic<bool> callback_ran{false};
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        auto parent = p.submit([&parent_ran] {
            parent_ran.store(true, std::memory_order_relaxed);
            return 7;
        });

        SUBCASE("map") {
            auto child = parent.map([&callback_ran](int x) {
                callback_ran.store(true, std::memory_order_relaxed);
                return x + 1;
            });
            child.request_stop();
            g.release();

            auto r = child.get();
            REQUIRE(!r.has_value());
            CHECK(is_cancelled(r.error()));
            CHECK(parent_ran.load(std::memory_order_relaxed));
            CHECK_FALSE(callback_ran.load(std::memory_order_relaxed));
        }

        SUBCASE("inspect") {
            auto child = parent.inspect([&callback_ran](int&) {
                callback_ran.store(true, std::memory_order_relaxed);
            });
            child.request_stop();
            g.release();

            auto r = child.get();
            REQUIRE(!r.has_value());
            CHECK(is_cancelled(r.error()));
            CHECK(parent_ran.load(std::memory_order_relaxed));
            CHECK_FALSE(callback_ran.load(std::memory_order_relaxed));
        }

        SUBCASE("and_then") {
            auto child = parent.and_then([&p, &callback_ran](int x) {
                callback_ran.store(true, std::memory_order_relaxed);
                return p.submit([x] { return x; });
            });
            child.request_stop();
            g.release();

            auto r = child.get();
            REQUIRE(!r.has_value());
            CHECK(is_cancelled(r.error()));
            CHECK(parent_ran.load(std::memory_order_relaxed));
            CHECK_FALSE(callback_ran.load(std::memory_order_relaxed));
        }
    }

    TEST_CASE("combinator_constraints_are_sfinae_friendly") {
        static_assert([]<typename T>() consteval {
            return requires(T t) { t.map([](int x) { return x; }); } &&
                   requires(T t) { t.and_then([](int) { return task<void>{}; }); } &&
                   requires(T t) { t.inspect([](int&) {}); } &&
                   !requires(T t) { t.map(42); } &&
                   !requires(T t) { t.and_then([](int) { return std::vector<int>{}; }); } &&
                   !requires(T t) { t.and_then([](int) { return 7; }); } &&
                   !requires(T t) { t.and_then(42); } &&
                   !requires(T t) { t.inspect(42); };
        }.template operator()<task<int>>());

        static_assert([]<typename T>() consteval {
            return !requires(T t) { t.map([](int) {}); } &&
                   !requires(T t) { t.and_then([] { return 1; }); } &&
                   !requires(T t) { t.inspect([](int&) {}); } &&
                   !requires(T t) { when_all(std::move(t)); };
        }.template operator()<task<void>>());

        static_assert([]<typename V>() consteval {
            return !requires(V& v) { when_all(v); };
        }.template operator()<std::vector<task<int>>>());
    }

    // when_all

    TEST_CASE("when_all_success_joins_tuple") {
        pool p({.threads = 4});
        auto a = p.submit([] { return 1; });
        auto b = p.submit([] { return std::string("two"); });
        auto c = p.submit([] { return 3.5; });

        auto all = when_all(std::move(a), std::move(b), std::move(c));
        auto r = all.get();
        REQUIRE(r.has_value());
        CHECK(std::get<0>(*r) == 1);
        CHECK(std::get<1>(*r) == "two");
        CHECK(std::get<2>(*r) == 3.5);
    }

    TEST_CASE("when_all_any_failure_fails_all") {
        pool p({.threads = 4});
        auto a = p.submit([] { return 1; });
        auto b = p.submit([]() -> int { throw std::runtime_error("bad"); });
        auto r = when_all(std::move(a), std::move(b)).get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "bad", std::runtime_error);
    }

    TEST_CASE("when_all_empty_succeeds_immediately") {
        auto e = when_all();
        CHECK(e.ready());
        auto r = e.get();
        REQUIRE(r.has_value());
        CHECK(std::tuple_size_v<std::decay_t<decltype(*r)>> == std::size_t{0});
    }

    TEST_CASE("when_all_single_task") {
        pool p({.threads = 2});
        auto a = p.submit([] { return 9; });
        auto all = when_all(std::move(a));
        auto r = all.get();
        REQUIRE(r.has_value());
        CHECK(std::get<0>(*r) == 9);
    }

    TEST_CASE("when_all_composes_with_map") {
        pool p({.threads = 4});
        auto a = p.submit([] { return 100; });
        auto b = p.submit([] { return 200; });

        auto sum = when_all(std::move(a), std::move(b)).map([](auto&& tup) {
            return std::get<0>(tup) + std::get<1>(tup);
        });
        auto r = sum.get();
        REQUIRE(r.has_value());
        CHECK(*r == 300);
    }

    // 元组值按元素展开: 续延不可整值调用时逐元素传参
    TEST_CASE("map_unpacks_tuple_into_arguments") {
        std::atomic<int> seen{0};
        pool p({.threads = 4});

        SUBCASE("map") {
            auto sum = when_all(p.submit([] { return 100; }), p.submit([] { return 2.5; }))
                           .map([](int a, double b) { return a + b; });
            auto r = sum.get();
            REQUIRE(r.has_value());
            CHECK(*r == 102.5);
        }

        SUBCASE("inspect") {
            auto peek = when_all(p.submit([] { return 1; }), p.submit([] { return 2; }))
                            .inspect([&seen](int& a, int& b) {
                                seen.store(a * 10 + b, std::memory_order_relaxed);
                            });
            CHECK(peek.get().has_value());
            CHECK(seen.load(std::memory_order_relaxed) == 12);
        }

        SUBCASE("and_then") {
            auto bound = when_all(p.submit([] { return 3; }), p.submit([] { return 4; }))
                             .and_then([&p](int a, int b) {
                                 return p.submit([=] { return a * b; });
                             });
            auto r = bound.get();
            REQUIRE(r.has_value());
            CHECK(*r == 12);
        }
    }

    TEST_CASE("when_all_range_collects_in_order") {
        pool p({.threads = 4});
        std::vector<task<int>> ts;
        ts.reserve(50);
        for (int i = 0; i < 50; ++i) {
            ts.push_back(p.submit([i] { return i * i; }));
        }
        auto r = when_all(std::move(ts)).get();
        REQUIRE(r.has_value());
        auto expected = std::views::iota(0, 50) | std::views::transform([](int i) { return i * i; });
        CHECK(std::ranges::equal(*r, expected));
    }

    TEST_CASE("when_all_range_composes_with_submit_each") {
        pool p({.threads = 4});
        std::vector<int> xs{1, 2, 3, 4};
        auto batch = p.submit_each(xs, [](int x) { return x * 10; });
        REQUIRE(batch.has_value());
        auto total = when_all(std::move(*batch)).map([](std::vector<int> v) {
            return std::accumulate(v.begin(), v.end(), 0);
        });
        auto r = total.get();
        REQUIRE(r.has_value());
        CHECK(*r == 100);
    }

    TEST_CASE("when_all_waits_for_pending_suffix_after_a_ready_prefix") {
        pool p({.threads = 1});
        for (bool fail : {false, true}) {
            auto first = p.submit([fail] {
                if (fail) {
                    throw std::runtime_error("prefix");
                }
                return std::make_unique<int>(1);
            });
            auto last = p.submit([] { return std::make_unique<int>(3); });
            p.wait();
            tu::gate occupied;
            occupied.block_all(p, 1);
            std::vector<task<std::unique_ptr<int>>> inputs;
            inputs.push_back(std::move(first));
            inputs.push_back(p.submit([] { return std::make_unique<int>(2); }));
            inputs.push_back(std::move(last));
            auto joined = when_all(std::move(inputs));
            CHECK_FALSE(joined.ready());
            occupied.release();
            auto r = joined.get();
            if (fail) {
                REQUIRE(!r.has_value());
                CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "prefix",
                                     std::runtime_error);
            } else {
                REQUIRE(r.has_value());
                REQUIRE(r->size() == 3);
                CHECK(*(*r)[0] == 1);
                CHECK(*(*r)[1] == 2);
                CHECK(*(*r)[2] == 3);
            }
        }
    }

    TEST_CASE("task_completion_races_waiters_and_continuation_registration") {
        tu::deadlock_watchdog wd(10s, "task completion with waiters and continuation");
        pool p({.threads = 1});
        for (int round = 0; round < 24; ++round) {
            task<int> parent;
            task<int> child;
            std::barrier start{5};
            std::vector<std::jthread> waiters;
            std::jthread attach;
            tu::gate occupied;
            occupied.block_all(p, 1);

            parent = p.submit([] { return 21; });
            waiters.reserve(3);
            for (int i = 0; i < 3; ++i) {
                waiters.emplace_back([&] {
                    start.arrive_and_wait();
                    parent.wait();
                    CHECK(parent.ready());
                });
            }
            attach = std::jthread([&] {
                start.arrive_and_wait();
                child = parent.map([](int x) { return 2 * x; });
            });
            start.arrive_and_wait();
            occupied.release();
            attach.join();
            waiters.clear();

            auto r = child.get();
            REQUIRE(r.has_value());
            CHECK(*r == 42);
        }
    }

    TEST_CASE("when_all_range_of_void_empty_and_nonempty") {
        SUBCASE("empty") {
            auto empty = when_all(std::vector<task<void>>{});
            CHECK(empty.ready());
            CHECK(empty.get().has_value());
        }

        SUBCASE("nonempty") {
            std::atomic<int> ran{0};
            pool p({.threads = 4});
            std::vector<task<void>> ts;
            ts.reserve(20);
            for (int i = 0; i < 20; ++i) {
                ts.push_back(p.submit([&ran] { ran.fetch_add(1, std::memory_order_relaxed); }));
            }
            CHECK(when_all(std::move(ts)).get().has_value());
            CHECK(ran.load(std::memory_order_relaxed) == 20);
        }
    }

    TEST_CASE("when_all_range_empty_succeeds_immediately") {
        auto empty = when_all(std::vector<task<int>>{});
        CHECK(empty.ready());
        auto r = empty.get();
        REQUIRE(r.has_value());
        CHECK(r->empty());
    }

    TEST_CASE("when_all_range_propagates_task_exception") {
        pool p({.threads = 2});
        std::vector<task<int>> ts;
        ts.push_back(p.submit([] { return 1; }));
        ts.push_back(p.submit([]() -> int { throw std::runtime_error("mid"); }));
        ts.push_back(p.submit([] { return 3; }));
        auto r = when_all(std::move(ts)).get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "mid", std::runtime_error);
    }

    TEST_CASE("when_all_range_fails_on_invalid_task") {
        pool p({.threads = 2});
        std::vector<task<int>> ts;
        ts.push_back(p.submit([] { return 1; }));
        ts.emplace_back();
        auto r = when_all(std::move(ts)).get();
        REQUIRE(!r.has_value());
        CHECK(is_invalid_task(r.error()));
    }

    TEST_CASE("when_all_range_move_only_results") {
        pool p({.threads = 2});
        std::vector<task<std::unique_ptr<int>>> ts;
        ts.reserve(4);
        for (int i = 0; i < 4; ++i) {
            ts.push_back(p.submit([i] { return std::make_unique<int>(i); }));
        }
        auto r = when_all(std::move(ts)).get();
        REQUIRE(r.has_value());
        int sum = 0;
        for (auto& e : *r) {
            sum += *e;
        }
        CHECK(sum == 6);
    }

    TEST_CASE("ready_reports_completion_without_blocking") {
        CHECK(!task<int>{}.ready());
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);
        auto t = p.submit([] { return 1; });
        CHECK(!t.ready());
        g.release();
        t.wait();
        CHECK(t.ready());
        auto r = t.get();
        REQUIRE(r.has_value());
        CHECK(*r == 1);
    }

    // 含无效任务句柄时 when_all 直接以 invalid_task 失败
    TEST_CASE("when_all_invalid_task_fails_safely") {
        pool p({.threads = 2});
        auto a = p.submit([] { return 1; });

        task<int> invalid;
        auto r = when_all(std::move(a), std::move(invalid)).get();
        REQUIRE(!r.has_value());
        CHECK(is_invalid_task(r.error()));
    }

    TEST_CASE("when_all_move_only_results") {
        pool p({.threads = 4});
        auto a = p.submit([] { return std::make_unique<int>(11); });
        auto b = p.submit([] { return std::make_unique<int>(22); });

        auto r = when_all(std::move(a), std::move(b)).get();
        REQUIRE(r.has_value());
        CHECK(*std::get<0>(*r) == 11);
        CHECK(*std::get<1>(*r) == 22);
    }

    TEST_CASE("when_all_partial_failure_destroys_tracked_values") {
        const int base = tu::tracked::live.load();

        SUBCASE("tuple_overload") {
            {
                pool p({.threads = 2});
                auto a = p.submit([] { return tu::tracked{1}; });
                auto b =
                    p.submit([]() -> tu::tracked { throw std::runtime_error("tuple fail"); });
                auto c = p.submit([] { return tu::tracked{3}; });
                auto r = when_all(std::move(a), std::move(b), std::move(c)).get();
                REQUIRE(!r.has_value());
                CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "tuple fail",
                                     std::runtime_error);
                p.wait();
            }
            CHECK(tu::tracked::live.load() == base);
        }

        SUBCASE("range_overload") {
            {
                pool p({.threads = 2});
                auto ready_ok = p.submit([] { return tu::tracked{10}; });
                ready_ok.wait();
                tu::gate g;
                g.block_all(p, 2);

                std::vector<task<tu::tracked>> vec;
                vec.push_back(std::move(ready_ok));
                vec.push_back(p.submit([] { return tu::tracked{20}; }));
                vec.push_back(
                    p.submit([]() -> tu::tracked { throw std::runtime_error("range fail"); }));
                auto joined = when_all(std::move(vec));
                g.release();

                auto r = joined.get();
                REQUIRE(!r.has_value());
                CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "range fail",
                                     std::runtime_error);
                p.wait();
            }
            CHECK(tu::tracked::live.load() == base);
        }
    }

    // 无效任务与错误重观测契约

    // 默认构造的无效句柄在 get() 上返回可重抛的 invalid_task, wait() 与 request_stop() 为空操作
    TEST_CASE("invalid_task_get_wait_and_request_stop_are_safe") {
        static_assert(
            !std::constructible_from<task<int>, std::shared_ptr<detail::shared_state<int>>>);
        task<int> t;
        CHECK(!t.valid());
        auto r = t.get();
        REQUIRE(!r.has_value());
        CHECK(is_invalid_task(r.error()));
        CHECK_THROWS_AS(std::rethrow_exception(r.error()), invalid_task);
        CHECK(!is_cancelled(r.error()));
        CHECK(!submit_error_of(r.error()).has_value());
        t.wait();
        t.request_stop();
    }

    // 组合子构造期拷贝可调用体抛出的用户异常原样进入结果通道
    TEST_CASE("map_reports_callable_copy_exception_verbatim") {
        struct throwing_copy {
            throwing_copy() = default;
            throwing_copy(const throwing_copy&) { throw std::runtime_error("copy failed"); }
            throwing_copy& operator=(const throwing_copy&) = default;
            int operator()(int x) const { return x; }
        };
        pool p({.threads = 1});
        auto t = p.submit([] { return 1; });
        t.wait();
        const throwing_copy fn;
        auto r = t.map(fn).get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "copy failed", std::runtime_error);
    }

    // 组合子构造期遭遇 bad_alloc 时返回已就绪的失败任务
    TEST_CASE("failed_task_completes_with_bad_alloc") {
        struct bad_alloc_copy {
            bad_alloc_copy() = default;
            bad_alloc_copy(const bad_alloc_copy&) { throw std::bad_alloc{}; }
            bad_alloc_copy& operator=(const bad_alloc_copy&) = default;
            int operator()(int x) const noexcept { return x; }
        };
        tu::deadlock_watchdog wd(10s, "failed_task_completes_with_bad_alloc");
        const bad_alloc_copy fn;
        pool p({.threads = 1});

        SUBCASE("completed_parent") {
            auto done = p.submit([] { return 1; });
            done.wait();
            auto child = done.map(fn);
            CHECK(child.ready());
            auto r = child.get();
            REQUIRE(!r.has_value());
            CHECK_THROWS_AS(std::rethrow_exception(r.error()), std::bad_alloc);
        }

        SUBCASE("pending_parent") {
            tu::gate g;
            g.block_all(p, 1);
            auto pending = p.submit([] { return 2; });
            auto child = pending.map(fn);
            CHECK(child.ready());
            auto r = child.get();
            REQUIRE(!r.has_value());
            CHECK_THROWS_AS(std::rethrow_exception(r.error()), std::bad_alloc);
            g.release();
            auto pr = pending.get();
            REQUIRE(pr.has_value());
            CHECK(*pr == 2);
        }
    }

    // task<void> 与值任务一致遵循单次消费契约, 第二次 get() 返回 invalid_task
    TEST_CASE("second_get_reports_invalid_task_for_void_and_value_tasks") {
        pool p({.threads = 2});

        SUBCASE("void_task") {
            auto v = p.submit([] {});
            CHECK(v.get().has_value());
            auto v2 = v.get();
            REQUIRE(!v2.has_value());
            CHECK(is_invalid_task(v2.error()));
        }

        SUBCASE("value_task") {
            auto i = p.submit([] { return 42; });
            auto i1 = i.get();
            REQUIRE(i1.has_value());
            CHECK(*i1 == 42);
            auto i2 = i.get();
            REQUIRE(!i2.has_value());
            CHECK(is_invalid_task(i2.error()));
        }
    }

    TEST_CASE("failed_and_cancelled_errors_are_reobservable") {
        pool p({.threads = 1});

        SUBCASE("failed_task") {
            auto failed = p.submit([]() -> int { throw std::runtime_error("boom"); });
            auto r1 = failed.get();
            auto r2 = failed.get();
            REQUIRE(!r1.has_value());
            REQUIRE(!r2.has_value());
            CHECK(!is_invalid_task(r1.error()));
            CHECK(!is_invalid_task(r2.error()));
            CHECK_THROWS_WITH_AS(std::rethrow_exception(r1.error()), "boom", std::runtime_error);
            CHECK_THROWS_WITH_AS(std::rethrow_exception(r2.error()), "boom", std::runtime_error);
        }

        SUBCASE("cancelled_task") {
            tu::gate g;
            g.block_all(p, 1);
            auto cancelled = p.submit([] { return 1; });
            cancelled.request_stop();
            g.release();

            auto r1 = cancelled.get();
            auto r2 = cancelled.get();
            REQUIRE(!r1.has_value());
            REQUIRE(!r2.has_value());
            CHECK(!is_invalid_task(r1.error()));
            CHECK(!is_invalid_task(r2.error()));
            CHECK(is_cancelled(r1.error()));
            CHECK(is_cancelled(r2.error()));
        }
    }

    // 空句柄上的组合子短路返回无效句柄, 不执行回调
    TEST_CASE("combinators_shortcircuit_on_invalid_task") {
        SUBCASE("map") {
            bool called = false;
            task<int> t;
            auto m = t.map([&called](int v) {
                called = true;
                return v;
            });
            CHECK(!m.valid());
            auto r = m.get();
            REQUIRE(!r.has_value());
            CHECK(is_invalid_task(r.error()));
            CHECK_FALSE(called);
        }

        SUBCASE("inspect") {
            bool called = false;
            task<int> t;
            auto ins = t.inspect([&called](int&) { called = true; });
            CHECK(!ins.valid());
            auto r = ins.get();
            REQUIRE(!r.has_value());
            CHECK(is_invalid_task(r.error()));
            CHECK_FALSE(called);
        }

        SUBCASE("and_then") {
            bool called = false;
            task<int> t;
            auto bound = t.and_then([&called](int) {
                called = true;
                return task<int>{};
            });
            CHECK(!bound.valid());
            auto r = bound.get();
            REQUIRE(!r.has_value());
            CHECK(is_invalid_task(r.error()));
            CHECK_FALSE(called);
        }
    }

    // 错误辨识器

    TEST_CASE("submit_error_of_recovers_submit_phase_failure") {
        pool p({.threads = 2});
        p.shutdown();
        auto r = p.submit([] { return 1; }).get();
        REQUIRE(!r.has_value());

        auto back = submit_error_of(r.error());
        REQUIRE(back.has_value());
        CHECK(*back == submit_error::stopped);
    }

    TEST_CASE("error_classifiers_reject_other_errors") {
        auto other = std::make_exception_ptr(std::runtime_error("x"));
        CHECK(!submit_error_of(other).has_value());
        CHECK(!is_cancelled(other));
        CHECK(!is_invalid_task(other));
        CHECK(!submit_error_of(nullptr).has_value());
        CHECK(!is_cancelled(nullptr));
        CHECK(!is_invalid_task(nullptr));
    }

    // 结果所有权与规模

    TEST_CASE("move_only_result_through_result_channel") {
        pool p({.threads = 2});
        auto t = p.submit([] { return std::make_unique<std::string>("moved"); });
        auto r = t.get();
        REQUIRE(r.has_value());
        CHECK(**r == "moved");
    }

    TEST_CASE("many_tasks_attach_combinators") {
        pool p({.threads = 4});
        constexpr int n = 500;
        std::vector<task<int>> chained;
        chained.reserve(n);

        for (int i = 0; i < n; ++i) {
            auto t = p.submit([i] { return i; });
            chained.push_back(t.map([](int v) { return v * 2; }));
        }
        long sum = 0;
        for (auto& c : chained) {
            auto r = c.get();
            REQUIRE(r.has_value());
            sum += *r;
        }
        CHECK(sum == static_cast<long>(n) * (n - 1));
    }

    // 结果值生命周期: 未被消费或搬移中途抛异常的值在状态析构时销毁

    TEST_CASE("task_get_catches_throwing_move_constructor_without_leak") {
        struct throwing_move {
            std::atomic<int>* live;
            std::atomic<bool>* fail_move;

            throwing_move(std::atomic<int>& l, std::atomic<bool>& f) noexcept
                : live(&l), fail_move(&f) {
                live->fetch_add(1, std::memory_order_relaxed);
            }
            throwing_move(const throwing_move& o) noexcept
                : live(o.live), fail_move(o.fail_move) {
                live->fetch_add(1, std::memory_order_relaxed);
            }
            throwing_move(throwing_move&& o) : live(o.live), fail_move(o.fail_move) {
                if (fail_move->load(std::memory_order_acquire)) {
                    throw std::runtime_error("move");
                }
                live->fetch_add(1, std::memory_order_relaxed);
            }
            throwing_move& operator=(const throwing_move&) = delete;
            throwing_move& operator=(throwing_move&&) = delete;
            ~throwing_move() { live->fetch_sub(1, std::memory_order_relaxed); }
        };

        std::atomic<int> live{0};
        std::atomic<bool> fail_move{false};
        {
            pool p({.threads = 1});
            auto t = p.submit([&live, &fail_move] { return throwing_move{live, fail_move}; });
            t.wait();
            CHECK(live.load(std::memory_order_relaxed) == 1);

            fail_move.store(true, std::memory_order_release);
            auto r = t.get();
            REQUIRE(!r.has_value());
            CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "move", std::runtime_error);
        }
        CHECK(live.load(std::memory_order_relaxed) == 0);
    }

    TEST_CASE("unconsumed_result_value_is_destroyed") {
        const int base = tu::tracked::live.load();
        {
            pool p({.threads = 2});
            auto t = p.submit([] { return tu::tracked{7}; });
            t.wait();
            p.wait();
        }
        CHECK(tu::tracked::live.load() == base);
    }

    TEST_CASE("dropped_task_handle_destroys_result") {
        const int base = tu::tracked::live.load();
        {
            pool p({.threads = 2});
            tu::gate g;
            g.block_all(p, 2);

            std::vector<task<tu::tracked>> handles;
            handles.reserve(64);
            for (int i = 0; i < 64; ++i) {
                handles.push_back(p.submit([i] { return tu::tracked{i}; }));
            }
            handles.clear(); // 句柄在任务执行前丢弃, 由 worker 完成并析构状态
            g.release();
            p.wait();
        }
        CHECK(tu::tracked::live.load() == base);
    }

    TEST_CASE("unconsumed_when_all_tuple_is_destroyed") {
        const int base = tu::tracked::live.load();
        {
            pool p({.threads = 2});
            auto a = p.submit([] { return tu::tracked{1}; });
            auto b = p.submit([] { return tu::tracked{2}; });
            auto joined = when_all(std::move(a), std::move(b));
            joined.wait();
            p.wait();
        }
        CHECK(tu::tracked::live.load() == base);
    }

    TEST_CASE("unconsumed_map_intermediate_is_destroyed") {
        const int base = tu::tracked::live.load();
        {
            pool p({.threads = 2});
            auto t = p.submit([] { return tu::tracked{3}; });
            auto mapped = t.map([](tu::tracked&& x) { return tu::tracked{x.v * 2}; });
            mapped.wait();
            p.wait();
        }
        CHECK(tu::tracked::live.load() == base);
    }

    TEST_CASE("copy_only_result_leaves_no_residue") {
        const int base = tu::copy_only::live.load();
        {
            pool p({.threads = 2});
            auto t = p.submit([] { return tu::copy_only{5}; });
            auto r = t.get();
            REQUIRE(r.has_value());
            CHECK(r->v == 5);
        }
        CHECK(tu::copy_only::live.load() == base);
    }
}
