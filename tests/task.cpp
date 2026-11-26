#include "utils.hpp"
#include <nexus/nexus.hpp>
#include <doctest/doctest.h>

#include <atomic>
#include <barrier>
#include <chrono>
#include <memory>
#include <new>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

using namespace huxint::nexus;
using namespace std::chrono_literals;

TEST_SUITE("huxint::nexus.task") {

    // map

    TEST_CASE("map_transforms_success_value") {
        pool p({.threads = 4});
        auto t = p.submit([] { return 21; });
        auto m = t.map([](int v) { return v * 2; });
        CHECK(m.get().value_or(-1) == 42);
    }

    TEST_CASE("map_changes_type") {
        pool p({.threads = 2});
        auto t = p.submit([] { return 7; });
        auto m = t.map([](int v) { return std::to_string(v) + "!"; });
        CHECK(m.get().value_or(std::string{}) == std::string("7!"));
    }

    TEST_CASE("map_chains") {
        pool p({.threads = 2});
        auto t = p.submit([] { return 2; });
        auto m = t.map([](int v) { return v + 3; }).map([](int v) { return v * 10; });
        CHECK(m.get().value_or(-1) == 50);
    }

    TEST_CASE("map_skips_failed_upstream") {
        pool p({.threads = 2});
        auto t = p.submit([]() -> int { throw std::runtime_error("upstream"); });

        std::atomic<int> called{0};
        auto m = t.map([&called](int v) {
            called.fetch_add(1, std::memory_order_relaxed);
            return v;
        });
        CHECK(!m.get().has_value());
        CHECK(called.load() == 0); // 上游失败 => 变换体不执行
    }

    TEST_CASE("map_own_throw_into_error_channel") {
        pool p({.threads = 2});
        auto t = p.submit([] { return 1; });
        auto m = t.map([](int) -> int { throw std::runtime_error("in map"); });
        CHECK(!m.get().has_value());
    }

    TEST_CASE("map_on_completed_task_runs_inline") {
        pool p({.threads = 2});
        auto t = p.submit([] { return 5; });
        t.wait();                                    // 先等它跑完
        auto m = t.map([](int v) { return v * v; }); // 再附着 => 走内联路径
        CHECK(m.get().value_or(-1) == 25);
    }

    TEST_CASE("completed_continuations_preserve_lifetimes_and_errors") {
        pool p({.threads = 2});
        auto root = p.submit([] { return std::make_unique<int>(7); });
        root.wait();
        auto inspected = root.inspect([](auto& value) { ++*value; });
        REQUIRE(inspected.ready());
        auto bound = inspected.and_then([&](auto value) {
            return p.submit([value = std::move(value)] { return *value; });
        });
        CHECK(bound.get().value_or(-1) == 8);

        auto failed = p.submit([]() -> int { throw std::runtime_error("upstream"); });
        failed.wait();
        bool called = false;
        auto skipped = failed.map([&](int) { called = true; });
        REQUIRE(skipped.ready());
        auto result = skipped.get();
        REQUIRE(!result);
        CHECK_THROWS_AS(std::rethrow_exception(result.error()), std::runtime_error);
        CHECK_FALSE(called);
    }

    TEST_CASE("completed_value_is_claimed_once_by_competing_continuations") {
        pool p({.threads = 2});
        auto root = p.submit([] { return std::make_unique<int>(42); });
        root.wait();
        task<int> left, right;
        std::atomic<bool> start{false};
        auto claim = [&](task<int>& out) {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            out = root.map([](auto value) { return *value; });
        };
        std::jthread a([&] { claim(left); });
        std::jthread b([&] { claim(right); });
        start.store(true, std::memory_order_release);
        a.join();
        b.join();
        auto l = left.get();
        auto r = right.get();
        REQUIRE(l.has_value() != r.has_value());
        CHECK((l ? *l : *r) == 42);
        CHECK(is_invalid_task(l ? r.error() : l.error()));
    }

    TEST_CASE("continuation_construction_can_release_the_source_handle") {
        pool p({.threads = 1});
        auto parent = p.submit([] { return 21; });
        p.wait();
        struct reset_on_copy {
            task<int>& source;
            explicit reset_on_copy(task<int>& t) : source(t) {}
            reset_on_copy(const reset_on_copy& f) : source(f.source) { source = {}; }
            int operator()(int x) const noexcept { return x * 2; }
        } fn(parent);
        auto child = parent.map(fn);
        CHECK_FALSE(parent.valid());
        CHECK(child.get().value_or(-1) == 42);
    }

    TEST_CASE("map_to_void_on_valued_task") {
        pool p({.threads = 2});
        auto t = p.submit([] { return 5; });
        std::atomic<int> seen{0};
        auto m = t.map([&seen](int v) { seen.store(v, std::memory_order_relaxed); });
        CHECK(m.get().has_value());
        CHECK(seen.load() == 5);
    }

    // 结果只能领取一次, 不论领取者是 get 还是续延: 迟到者得到 invalid_task,
    // 而非从已搬空的槽里再搬一次
    TEST_CASE("value_claimed_once_across_get_and_continuations") {
        pool p({.threads = 2});
        auto t = p.submit([] { return std::string(64, 'x'); });
        REQUIRE(t.get().has_value());
        auto late = t.map([](std::string s) { return s.size(); });
        auto r = late.get();
        REQUIRE(!r.has_value());
        CHECK(is_invalid_task(r.error()));

        auto u = p.submit([] { return 7; });
        u.wait(); // 两个续延都走内联路径, 领取顺序确定
        auto first = u.map([](int v) { return v; });
        auto second = u.map([](int v) { return v; });
        CHECK(first.get().value_or(-1) == 7);
        auto r2 = second.get();
        REQUIRE(!r2.has_value());
        CHECK(is_invalid_task(r2.error()));

        auto w = p.submit([] { return 1; });
        REQUIRE(w.get().has_value());
        auto r3 = when_all(std::move(w)).get();
        REQUIRE(!r3.has_value());
        CHECK(is_invalid_task(r3.error()));
    }

    TEST_CASE("map_on_void_task_invokes_without_args") {
        pool p({.threads = 2});
        auto t = p.submit([] {});
        auto m = t.map([] { return 8; }); // void 上游 => 变换体无参
        CHECK(m.get().value_or(-1) == 8);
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
        CHECK(is_cancelled(r.error())); // 取消语义沿链路传播
    }

    // 深链守卫: finish -> run -> finish 的嵌套深度曾与链长线性, 长链爆栈.
    // 闸门保证根任务在全部 map 附着完成后才触发, 整条链从一个 finish
    // 事件连锁展开(而非逐步独立内联), 深度守卫的登记/重放路径必经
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
        CHECK(t.get().value_or(-1) == n);
    }

    // and_then

    TEST_CASE("and_then_binds_next_task") {
        pool p({.threads = 4});
        auto t = p.submit([] { return 5; });
        auto chained = t.and_then([&p](int v) {
            return p.submit([v] { return v * 10; });
        });
        CHECK(chained.get().value_or(-1) == 50);
    }

    TEST_CASE("and_then_inner_failure_propagates") {
        pool p({.threads = 4});
        auto t = p.submit([] { return 5; });
        auto chained = t.and_then([&p](int) {
            return p.submit([]() -> int { throw std::runtime_error("inner"); });
        });
        CHECK(!chained.get().has_value());
    }

    TEST_CASE("and_then_skips_failed_upstream") {
        pool p({.threads = 2});
        auto t = p.submit([]() -> int { throw std::runtime_error("up"); });

        std::atomic<int> called{0};
        auto chained = t.and_then([&p, &called](int v) {
            called.fetch_add(1, std::memory_order_relaxed);
            return p.submit([v] { return v; });
        });
        CHECK(!chained.get().has_value());
        CHECK(called.load() == 0);
    }

    TEST_CASE("and_then_fails_on_invalid_inner_task") {
        pool p({.threads = 2});
        auto t = p.submit([] { return 1; });
        auto chained = t.and_then([](int) { return task<int>{}; }); // 故意给无效任务
        CHECK(!chained.get().has_value());
    }

    // inspect

    TEST_CASE("inspect_observes_without_changing_result") {
        pool p({.threads = 2});
        auto t = p.submit([] { return 3; });

        std::atomic<int> seen{-1};
        auto ins = t.inspect([&seen](int& v) { seen.store(v, std::memory_order_release); });
        CHECK(ins.get().value_or(-1) == 3);
        CHECK(seen.load() == 3);
    }

    TEST_CASE("inspect_preserves_upstream_error") {
        pool p({.threads = 2});
        auto t = p.submit([]() -> int { throw std::runtime_error("e"); });

        std::atomic<int> called{0};
        auto ins = t.inspect([&called](int&) { called.fetch_add(1, std::memory_order_relaxed); });
        CHECK(!ins.get().has_value());
        CHECK(called.load() == 0);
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
        CHECK(std::get<1>(*r) == std::string("two"));
        CHECK(std::get<2>(*r) == 3.5);
    }

    TEST_CASE("when_all_any_failure_fails_all") {
        pool p({.threads = 4});
        auto a = p.submit([] { return 1; });
        auto b = p.submit([]() -> int { throw std::runtime_error("bad"); });
        auto all = when_all(std::move(a), std::move(b));
        CHECK(!all.get().has_value());
    }

    TEST_CASE("when_all_empty_succeeds_immediately") {
        auto e = when_all();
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
        CHECK(sum.get().value_or(-1) == 300);
    }

    // 元组值按元素展开: 续延不可整值调用时逐元素传参
    TEST_CASE("map_unpacks_tuple_into_arguments") {
        pool p({.threads = 4});
        auto sum = when_all(p.submit([] { return 100; }), p.submit([] { return 2.5; }))
                       .map([](int a, double b) { return a + b; });
        CHECK(sum.get().value_or(-1.0) == 102.5);

        std::atomic<int> seen{0};
        auto peek = when_all(p.submit([] { return 1; }), p.submit([] { return 2; }))
                        .inspect([&seen](int& a, int& b) { seen.store(a * 10 + b); });
        CHECK(peek.get().has_value());
        CHECK(seen.load() == 12);

        auto bound = when_all(p.submit([] { return 3; }), p.submit([] { return 4; }))
                         .and_then([&p](int a, int b) { return p.submit([=] { return a * b; }); });
        CHECK(bound.get().value_or(-1) == 12);
    }

    TEST_CASE("when_all_range_collects_in_order") {
        pool p({.threads = 4});
        std::vector<task<int>> ts;
        for (int i = 0; i < 50; ++i) {
            ts.push_back(p.submit([i] { return i * i; }));
        }
        auto r = when_all(std::move(ts)).get();
        REQUIRE(r.has_value());
        REQUIRE(r->size() == std::size_t{50});
        bool ordered = true;
        for (int i = 0; i < 50; ++i) {
            ordered &= ((*r)[static_cast<std::size_t>(i)] == i * i);
        }
        CHECK(ordered);
    }

    TEST_CASE("when_all_range_composes_with_submit_each") {
        pool p({.threads = 4});
        std::vector<int> xs{1, 2, 3, 4};
        auto batch = p.submit_each(xs, [](int x) { return x * 10; });
        REQUIRE(batch.has_value());
        auto total = when_all(std::move(*batch)).map([](std::vector<int> v) {
            return std::accumulate(v.begin(), v.end(), 0);
        });
        CHECK(total.get().value_or(-1) == 100);
    }

    TEST_CASE("when_all_waits_for_pending_suffix_after_a_ready_prefix") {
        pool p({.threads = 1});
        for (bool fail : {false, true}) {
            auto first = p.submit([=] {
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
                REQUIRE(!r);
                CHECK_THROWS_AS(std::rethrow_exception(r.error()), std::runtime_error);
            } else {
                REQUIRE(r);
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
            tu::gate occupied;
            occupied.block_all(p, 1);
            auto parent = p.submit([] { return 21; });
            std::barrier start{5};
            std::vector<std::jthread> waiters;
            for (int i = 0; i < 3; ++i) {
                waiters.emplace_back([&] {
                    start.arrive_and_wait();
                    parent.wait();
                    CHECK(parent.ready());
                });
            }
            task<int> child;
            std::jthread attach([&] {
                start.arrive_and_wait();
                child = parent.map([](int x) { return 2 * x; });
            });
            start.arrive_and_wait();
            occupied.release();
            attach.join();
            CHECK(child.get().value_or(-1) == 42);
        }
    }

    TEST_CASE("when_all_range_void_tasks") {
        pool p({.threads = 4});
        std::atomic<int> ran{0};
        std::vector<task<void>> ts;
        for (int i = 0; i < 20; ++i) {
            ts.push_back(p.submit([&ran] { ran.fetch_add(1, std::memory_order_relaxed); }));
        }
        CHECK(when_all(std::move(ts)).get().has_value());
        CHECK(ran.load() == 20);
    }

    TEST_CASE("when_all_range_empty_and_failures") {
        pool p({.threads = 2});
        auto empty = when_all(std::vector<task<int>>{});
        CHECK(empty.ready());
        CHECK(empty.get().value_or(std::vector<int>{1}).empty());

        std::vector<task<int>> ts;
        ts.push_back(p.submit([] { return 1; }));
        ts.push_back(p.submit([]() -> int { throw std::runtime_error("mid"); }));
        ts.emplace_back(); // 无效句柄
        auto r = when_all(std::move(ts)).get();
        CHECK(!r.has_value());
    }

    TEST_CASE("when_all_range_move_only_results") {
        pool p({.threads = 2});
        std::vector<task<std::unique_ptr<int>>> ts;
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
        pool p({.threads = 1});
        CHECK(!task<int>{}.ready());
        tu::gate g;
        g.block_all(p, 1);
        auto t = p.submit([] { return 1; });
        CHECK(!t.ready());
        g.release();
        t.wait();
        CHECK(t.ready());
        CHECK(t.get().value_or(-1) == 1);
    }

    // 回归: 含无效任务时绝不可组装未填充的槽位
    TEST_CASE("when_all_invalid_task_fails_safely") {
        pool p({.threads = 2});
        auto a = p.submit([] { return 1; });

        task<int> invalid;
        auto all = when_all(std::move(a), std::move(invalid));
        CHECK(!all.get().has_value()); // 必须失败, 且不得读未初始化内存
    }

    TEST_CASE("when_all_move_only_results") {
        pool p({.threads = 4});
        auto a = p.submit([] { return std::make_unique<int>(11); });
        auto b = p.submit([] { return std::make_unique<int>(22); });

        auto all = when_all(std::move(a), std::move(b));
        auto r = all.get();
        REQUIRE(r.has_value());
        CHECK(*std::get<0>(*r) == 11);
        CHECK(*std::get<1>(*r) == 22);
    }

    // 无效任务守卫

    TEST_CASE("invalid_task_get_wait_and_request_stop_are_safe") {
        task<int> t;
        CHECK(!t.valid());
        auto r = t.get();
        REQUIRE(!r.has_value());
        // 具名标记: 可判别, rethrow 不再是空指针 UB
        CHECK(is_invalid_task(r.error()));
        bool caught = false;
        try {
            std::rethrow_exception(r.error());
        } catch (const invalid_task&) {
            caught = true;
        }
        CHECK(caught);
        CHECK(!is_cancelled(r.error()));
        CHECK(!submit_error_of(r.error()).has_value());
        t.wait();         // 不得崩溃
        t.request_stop(); // 不得崩溃
    }

    // 回归: 组合子构造期 f 拷贝抛出的用户异常须原样进入结果通道,
    // 不得被误标为 bad_alloc 而丢失真实成因
    TEST_CASE("map_reports_callable_copy_exception_verbatim") {
        struct throwing_copy {
            throwing_copy() = default;
            throwing_copy(const throwing_copy&) { throw std::runtime_error("copy failed"); }
            int operator()(int x) const { return x; }
        };
        pool p({.threads = 1});
        auto t = p.submit([] { return 1; });
        t.wait(); // 确定经过已完成任务的快路径.
        const throwing_copy f;
        auto r = t.map(f).get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_AS(std::rethrow_exception(r.error()), std::runtime_error);
    }

    // 回归: OOM 出口返回的任务须已发布完成, 否则 get() 在 done 等待上永久阻塞
    TEST_CASE("failed_task_completes_with_bad_alloc") {
        tu::deadlock_watchdog wd(10s, "failed_task_completes_with_bad_alloc");
        auto r = detail::failed_task<int>(std::make_exception_ptr(std::bad_alloc{})).get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_AS(std::rethrow_exception(r.error()), std::bad_alloc);
    }

    // 回归: "结果恰好可取一次"对 task<void> 同样成立. void 没有值可搬走,
    // 若只以"值已被取走"判定消费, 再次 get() 会一路返回成功, 与 task<T> 分叉
    TEST_CASE("second_get_reports_invalid_task_for_void_and_value_tasks") {
        pool p({.threads = 2});

        auto v = p.submit([] {});
        CHECK(v.get().has_value());
        auto v2 = v.get();
        REQUIRE(!v2.has_value());
        CHECK(is_invalid_task(v2.error()));

        auto i = p.submit([] { return 42; });
        CHECK(i.get().value_or(0) == 42);
        auto i2 = i.get();
        REQUIRE(!i2.has_value());
        CHECK(is_invalid_task(i2.error()));
    }

    // 回归: 组合子必须在空共享状态上短路, 而非解引用空指针
    TEST_CASE("combinators_shortcircuit_on_invalid_task") {
        task<int> t;
        auto m = t.map([](int v) { return v; });
        CHECK(!m.valid());
        CHECK(!m.get().has_value());

        task<int> t2;
        auto i = t2.inspect([](int&) {});
        CHECK(!i.valid());
        CHECK(!i.get().has_value());

        task<int> t3;
        auto a = t3.and_then([](int) { return task<int>{}; });
        CHECK(!a.valid());
        CHECK(!a.get().has_value());
    }

    // 错误辨识器

    TEST_CASE("submit_error_of_recovers_submit_phase_failure") {
        pool p({.threads = 2});
        p.shutdown();
        auto r = p.submit([] { return 1; }).get(); // 提交失败折入结果通道
        REQUIRE(!r.has_value());

        auto back = submit_error_of(r.error());
        REQUIRE(back.has_value());
        CHECK(*back == submit_error::stopped);
    }

    TEST_CASE("error_classifiers_reject_other_errors") {
        auto other = std::make_exception_ptr(std::runtime_error("x"));
        CHECK(!submit_error_of(other).has_value());
        CHECK(!is_cancelled(other));
        CHECK(!submit_error_of(nullptr).has_value());
        CHECK(!is_cancelled(nullptr));
    }

    // 结果所有权与规模

    TEST_CASE("move_only_result_through_result_channel") {
        pool p({.threads = 2});
        auto t = p.submit([] { return std::make_unique<std::string>("moved"); });
        auto r = t.get();
        REQUIRE(r.has_value());
        CHECK(**r == std::string("moved"));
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
            sum += c.get().value_or(0);
        }
        CHECK(sum == static_cast<long>(n) * (n - 1)); // 2 * n(n-1)/2
    }

    // 结果值生命周期: 共享状态的 value_ 是裸字节缓冲, 未被消费时必须由状态析构收尾

    TEST_CASE("unconsumed_result_value_is_destroyed") {
        const int base = tu::tracked::live.load();
        {
            pool p({.threads = 2});
            auto t = p.submit([] { return tu::tracked{7}; });
            t.wait(); // 只等完成, 从不 get(): 值就此留在共享状态里
            p.wait();
        }
        CHECK(tu::tracked::live.load() == base);
    }

    TEST_CASE("dropped_task_handle_destroys_result") {
        const int base = tu::tracked::live.load();
        {
            pool p({.threads = 2});
            std::vector<task<tu::tracked>> handles;
            for (int i = 0; i < 64; ++i) {
                auto t = p.submit([i] { return tu::tracked{i}; });
                handles.push_back(std::move(t));
            }
            p.wait();
            handles.clear(); // 一个都不 get, 直接丢弃全部句柄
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
            joined.wait(); // tuple 已装配进共享状态, 但从不取走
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
            mapped.wait(); // 父任务的值已被续延取走, 子任务的值无人认领
            p.wait();
        }
        CHECK(tu::tracked::live.load() == base);
    }

    TEST_CASE("copy_only_result_leaves_no_residue") {
        // 只可拷贝的类型: 取值路径拿到的是拷贝, 缓冲区里的源对象必须被析构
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

    TEST_CASE("copy_only_unconsumed_result_is_destroyed") {
        const int base = tu::copy_only::live.load();
        {
            pool p({.threads = 2});
            auto t = p.submit([] { return tu::copy_only{9}; });
            t.wait();
            p.wait();
        }
        CHECK(tu::copy_only::live.load() == base);
    }
}
