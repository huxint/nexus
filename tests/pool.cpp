#include "utils.hpp"
#include <nexus/nexus.hpp>
#include <doctest/doctest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <latch>
#include <memory>
#include <mutex>
#include <new>
#include <numeric>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#if defined(__linux__)
#include <unistd.h>
#endif

using namespace huxint::nexus;
using namespace std::chrono_literals;

TEST_SUITE("huxint::nexus.pool") {

    // 提交语义

    TEST_CASE("submit_forwards_args_and_returns_value") {
        pool p({.threads = 4});
        auto a = p.submit([] { return 42; });
        auto b = p.submit([](int x, int y) { return x * y; }, 6, 7);
        auto c = p.submit([](std::string s) { return s + "!"; }, std::string("hi"));

        CHECK(a.get().value_or(-1) == 42);
        CHECK(b.get().value_or(-1) == 42);
        CHECK(c.get().value_or(std::string{}) == std::string("hi!"));
    }

    TEST_CASE("submit_void_task") {
        std::atomic<int> hits{0};
        pool p({.threads = 2});
        auto t = p.submit([&hits] { hits.fetch_add(1, std::memory_order_relaxed); });
        CHECK(t.get().has_value());
        CHECK(hits.load() == 1);
    }

    TEST_CASE("submit_result_consumed_once") {
        pool p({.threads = 2});
        auto t = p.submit([] { return std::string("once"); });
        CHECK(t.get().value_or(std::string{}) == std::string("once"));
        auto second = t.get();
        REQUIRE(!second);
        CHECK(is_invalid_task(second.error()));
    }

    TEST_CASE("submit_accepts_move_only_callable") {
        pool p({.threads = 2});
        auto payload = std::make_unique<int>(41);
        auto t = p.submit([v = std::move(payload)] { return *v + 1; });
        CHECK(t.get().value_or(-1) == 42);
    }

    // 变参泛型 callable 无须 stop_token 即可直接调用, 不被误注入首参 token
    TEST_CASE("submit_and_submit_each_do_not_hijack_generic_variadic_callable") {
        pool p({.threads = 2});

        auto zero = p.submit([](auto&&... xs) { return sizeof...(xs); }).get();
        REQUIRE(zero.has_value());
        CHECK(*zero == 0uz);

        auto two = p.submit([](auto&&... xs) { return sizeof...(xs); }, 1, 2).get();
        REQUIRE(two.has_value());
        CHECK(*two == 2uz);

        const std::vector<int> vec{10, 20, 30};
        auto batch = p.submit_each(vec, [](auto&&... xs) { return sizeof...(xs); });
        REQUIRE(batch.has_value());
        REQUIRE(batch->size() == vec.size());
        for (auto& t : *batch) {
            auto r = t.get();
            REQUIRE(r.has_value());
            CHECK(*r == 1uz);
        }
    }

    // 提交入口按衰减后的右值移动调用闭包, 约束与实际调用值类别一致
    TEST_CASE("callable_constraints_match_decayed_rvalue_invocation") {
        struct lvalue_only_fn {
            int operator()() & noexcept { return 1; }
            int operator()() && = delete;
        };
        struct rvalue_throwing_fn {
            void operator()() & noexcept {}
            void operator()() && { throw std::runtime_error("rvalue"); }
        };
        struct token_rvalue_throwing_fn {
            void operator()(std::stop_token) & noexcept {}
            void operator()(std::stop_token) && { throw std::runtime_error("rvalue"); }
        };

        static_assert([]<typename P, typename Fn>() consteval {
            return !requires(P& q, Fn& f) { q.submit(f); } &&
                   !requires(P& q, Fn f) { q.submit(std::move(f)); } &&
                   !requires(P& q, Fn& f) { q.execute(f); };
        }.template operator()<pool, lvalue_only_fn>());

        static_assert([]<typename P, typename Fn>() consteval {
            return !requires(P& q, Fn& f) { q.execute(f); } &&
                   requires(P& q, Fn& f) { q.submit(f); };
        }.template operator()<pool, rvalue_throwing_fn>());

        static_assert([]<typename P, typename Fn>() consteval {
            return !requires(P& q, Fn& f) { q.execute(task_priority::high, f); };
        }.template operator()<basic_pool<priority>, rvalue_throwing_fn>());

        static_assert([]<typename P, typename Fn>() consteval {
            return !requires(P& q, Fn& f) { q.execute(f); };
        }.template operator()<pool, token_rvalue_throwing_fn>());

        pool p({.threads = 1});
        rvalue_throwing_fn fn;
        auto r = p.submit(fn).get();
        REQUIRE(!r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "rvalue", std::runtime_error);
    }

    TEST_CASE("submit_each_maps_elements_and_batches_wake") {
        pool p({.threads = 4});
        std::vector<int> data(1000);
        std::iota(data.begin(), data.end(), 0);

        auto r = p.submit_each(data, [](int x) { return x * 2; });
        REQUIRE(r.has_value());
        REQUIRE(r->size() == data.size());

        long long sum = 0;
        for (auto& t : *r) {
            sum += t.get().value_or(-1);
        }
        CHECK(sum == 999 * 1000); // 2 * Σ(0..999)
    }

    TEST_CASE("submit_each_supports_stop_token") {
        pool p({.threads = 2});
        const std::vector<int> data{1, 2, 3};
        auto r = p.submit_each(data, [](std::stop_token, int x) { return x + 10; });
        REQUIRE(r.has_value());
        CHECK((*r)[0].get().value_or(-1) == 11);
        CHECK((*r)[2].get().value_or(-1) == 13);
    }

    // 阶段一失败整体回滚: 用户拷贝异常原样透传, 已建节点的状态被终结, 池不悬挂
    TEST_CASE("submit_each_rolls_back_on_element_copy_throw") {
        struct explosive {
            int v;
            explicit explosive(int x) : v(x) {}
            explosive(const explosive& o) : v(o.v) {
                if (v == 3) {
                    throw std::runtime_error("copy");
                }
            }
        };
        tu::deadlock_watchdog wd(10s, "submit_each_rolls_back_on_element_copy_throw");
        pool p({.threads = 2});
        std::vector<int> in{1, 2, 3, 4};
        auto elems = in | std::views::transform([](int x) { return explosive{x}; });
        CHECK_THROWS_AS(static_cast<void>(p.submit_each(elems, [](explosive e) { return e.v; })),
                        std::runtime_error);
        p.wait();
    }

    TEST_CASE("submit_each_empty_range_no_wake") {
        pool p({.threads = 1});
        auto r = p.submit_each(std::vector<int>{}, [](int) { return 0; });
        REQUIRE(r.has_value());
        CHECK(r->empty());
    }

    TEST_CASE("submit_each_after_shutdown_returns_stopped") {
        pool p({.threads = 1});
        p.shutdown();
        auto r = p.submit_each(std::vector<int>{1, 2, 3}, [](int x) { return x; });
        REQUIRE(!r.has_value());
        CHECK(r.error() == submit_error::stopped);
    }

    TEST_CASE("execute_fire_and_forget") {
        std::atomic<int> total{0};
        pool p({.threads = 4});
        constexpr int n = 500;
        int accepted = 0;
        for (int i = 0; i < n; ++i) {
            if (p.execute([&total]() noexcept { total.fetch_add(1, std::memory_order_relaxed); })) {
                ++accepted;
            }
        }
        p.wait();
        CHECK(accepted == n);
        CHECK(total.load() == n);
    }

    TEST_CASE("default_ctor_uses_hardware_concurrency") {
        pool p;
        CHECK(p.thread_count() == std::max<std::size_t>(std::jthread::hardware_concurrency(), 1));
        CHECK(p.running());
    }

    // 异常与错误通道

    TEST_CASE("task_exception_flows_to_error_channel") {
        pool p({.threads = 2});
        auto t = p.submit([]() -> int { throw std::runtime_error("boom"); });

        auto r = t.get();
        REQUIRE(!r.has_value());
        CHECK(r.error() != nullptr);
        CHECK(!is_cancelled(r.error())); // 是失败, 不是取消
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "boom", std::runtime_error);
    }

    TEST_CASE("failing_task_does_not_break_pool") {
        pool p({.threads = 2});
        for (int i = 0; i < 20; ++i) {
            auto bad = p.submit([]() -> int { throw std::runtime_error("x"); }).get();
            REQUIRE(!bad.has_value());
            CHECK_THROWS_WITH_AS(std::rethrow_exception(bad.error()), "x", std::runtime_error);
        }
        auto good = p.submit([] { return 9; });
        CHECK(good.get().value_or(-1) == 9);
    }

    TEST_CASE("submit_to_stopped_pool_returns_stopped") {
        pool p({.threads = 2});
        p.shutdown();
        CHECK(!p.running());

        auto r = p.submit([] { return 1; }).get(); // 提交失败折入结果通道
        REQUIRE(!r.has_value());
        CHECK(submit_error_of(r.error()) == submit_error::stopped);

        auto e = p.execute([]() noexcept {});
        REQUIRE(!e.has_value());
        CHECK(e.error() == submit_error::stopped);
    }

    TEST_CASE("try_create_nothrow_entry") {
        static_assert(noexcept(pool::try_create()));
        auto p = pool::try_create({.threads = 2});
        static_assert(std::same_as<decltype(p), std::expected<std::unique_ptr<pool>, std::error_code>>);
        REQUIRE(p.has_value());
        CHECK((*p)->submit([] { return 5; }).get().value_or(-1) == 5);
    }

    // 生命周期

    TEST_CASE("destructor_defaults_drain_completes_all") {
        std::atomic<int> ran{0};
        {
            pool p({.threads = 4});
            for (int i = 0; i < 2000; ++i) {
                p.execute([&ran]() noexcept { ran.fetch_add(1, std::memory_order_relaxed); });
            }
        } // 析构 -> shutdown(drain)
        CHECK(ran.load() == 2000);
    }

    TEST_CASE("shutdown_drain_explicit") {
        std::atomic<int> ran{0};
        pool p({.threads = 3});
        for (int i = 0; i < 1000; ++i) {
            p.execute([&ran]() noexcept { ran.fetch_add(1, std::memory_order_relaxed); });
        }
        p.shutdown(shutdown_policy::drain);
        CHECK(ran.load() == 1000);
    }

    TEST_CASE("shutdown_discard_drops_queued") {
        std::atomic<int> ran{0};
        basic_pool<queue_cap<64, 256>> p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        for (int i = 0; i < 500; ++i) {
            p.execute([&ran]() noexcept { ran.fetch_add(1, std::memory_order_relaxed); });
        }
        auto batch = p.submit_each(std::views::iota(0, 37), [&](int) { ++ran; });
        // 观察者排在单项提交与整批接链之后, 其被取消时前面的队列已排空.
        auto observer = p.submit([] { return 0; });

        // discard 不等待排空, 但 join worker 前须先放行闸门
        std::jthread dropper([&p] { p.shutdown(shutdown_policy::discard); });
        auto r = observer.get();
        g.release();
        dropper.join();

        REQUIRE(!r.has_value());
        CHECK(is_cancelled(r.error()));
        REQUIRE(batch);
        REQUIRE(batch->size() == 37);
        for (auto& t : *batch) {
            const auto result = t.get();
            REQUIRE(!result);
            CHECK(is_cancelled(result.error()));
        }
        CHECK(ran.load() == 0);
    }

    TEST_CASE("shutdown_discard_finalizes_queued_task_state") {
        // 被丢弃的 submit 任务: 结果通道以 operation_cancelled 终结并发布完成,
        // 持有句柄的一方 get() 不会永久阻塞
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        auto submitted = p.submit([] { return 7; });

        std::jthread dropper([&] { p.shutdown(shutdown_policy::discard); });
        auto r = submitted.get(); // 阻塞至丢弃终结发布完成
        g.release();               // 放行占位任务, 使运行中任务收工并完成关闭
        dropper.join();

        REQUIRE(!r.has_value());
        CHECK(is_cancelled(r.error()));
    }

    // shutdown(discard) 期间运行中任务的 worker 内嵌套提交同样以 stopped 拒绝
    TEST_CASE("shutdown_discard_rejects_worker_nested_submit") {
        tu::deadlock_watchdog wd(10s, "shutdown_discard_rejects_worker_nested_submit");
        std::atomic<bool> started{false};
        std::optional<submit_status> exec_res;
        std::optional<std::expected<int, std::exception_ptr>> sub_res;
        pool p({.threads = 1});

        REQUIRE(p.execute([&]() noexcept {
            started.store(true, std::memory_order_release);
            while (p.running()) {
                std::this_thread::yield();
            }
            exec_res = p.execute([]() noexcept {});
            sub_res = p.submit([] { return 1; }).get();
        }));

        while (!started.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        p.shutdown(shutdown_policy::discard);

        REQUIRE(exec_res.has_value());
        REQUIRE(!exec_res->has_value());
        CHECK(exec_res->error() == submit_error::stopped);

        REQUIRE(sub_res.has_value());
        REQUIRE(!sub_res->has_value());
        CHECK(submit_error_of(sub_res->error()) == submit_error::stopped);
    }

    TEST_CASE("discard_cancels_late_publication_on_a_new_lane") {
        tu::deadlock_watchdog wd(10s, "discard waiting for publication");
        std::latch admitted{1}, publish{1};
        trace_hooks hooks;
        hooks.on_enqueue = [&](trace_event e) noexcept {
            if (e.priority == task_priority::high) {
                admitted.count_down();
                publish.wait();
            }
        };
        basic_pool<priority, trace> p({.threads = 1, .hooks = std::move(hooks)});
        tu::gate occupied;
        occupied.block_all(p, 1);
        auto observer = p.submit([] {});
        task<void> late;
        std::jthread submitter([&] { late = p.submit(task_priority::high, [] {}); });
        admitted.wait();
        std::jthread closer([&] { p.shutdown(shutdown_policy::discard); });
        observer.wait(); // 排空者已扫描过普通优先级队列.
        publish.count_down();
        submitter.join();
        auto result = late.get();
        occupied.release();
        REQUIRE(!result);
        CHECK(is_cancelled(result.error()));
    }

    // 已完成的 submit 节点在执行后销毁闭包并回到空闲链; 被 execute 复用后再经
    // shutdown(discard) 丢弃时, 仅执行当前节点的丢弃收尾, 不触碰已释放的前序共享状态
    TEST_CASE("recycled_submit_node_reused_by_execute_discards_cleanly") {
        tu::deadlock_watchdog wd(10s, "recycled_submit_node_reused_by_execute_discards_cleanly");
        std::atomic<bool> queued{false};
        std::atomic<bool> release{false};
        std::optional<task<int>> probe;
        pool p({.threads = 1});

        {
            auto t = p.submit([] { return std::string("payload"); });
            CHECK(t.get().value_or(std::string{}) == std::string("payload"));
        } // 句柄销毁 -> 共享状态释放; 空壳节点回到 worker0 的空闲缓存

        p.execute([&]() noexcept {
            // 在 worker 线程上嵌套提交 -> 复用空闲缓存中的节点
            for (int i = 0; i < 8; ++i) {
                p.execute([]() noexcept {});
            }
            // 探针排在最后: 丢弃按队列顺序进行, 其取消终结时前序复用节点已全部丢弃
            probe.emplace(p.submit([] { return 0; }));
            queued.store(true, std::memory_order_release);
            while (!release.load(std::memory_order_acquire)) {
                std::this_thread::yield(); // 卡住唯一 worker, 嵌套任务滞留队列
            }
        });

        while (!queued.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        REQUIRE(probe.has_value());
        std::jthread killer([&p] { p.shutdown(shutdown_policy::discard); });
        auto r = probe->get();
        release.store(true, std::memory_order_release);
        killer.join();
        REQUIRE(!r.has_value());
        CHECK(is_cancelled(r.error()));
    }

    // 提交期闭包构建抛 bad_alloc 时归还已取出的空壳节点并以 out_of_memory 报告, 池保持可用
    TEST_CASE("failed_closure_construction_returns_oom_and_keeps_pool_usable") {
        struct throwing_copy {
            int v = 0;
            explicit throwing_copy(int x) : v(x) {}
            throwing_copy(const throwing_copy&) { throw std::bad_alloc{}; }
            throwing_copy(throwing_copy&&) noexcept = default;
        };

        pool p({.threads = 2});
        throwing_copy t{7};
        for (int i = 0; i < 1000; ++i) {
            auto r = p.submit([](throwing_copy x) { return x.v; }, t).get(); // 拷贝构造必抛
            REQUIRE(!r.has_value());
            CHECK(submit_error_of(r.error()) == submit_error::out_of_memory);
        }
        // 失败不得损坏后续提交路径: 池继续正常执行并完成
        {
            auto ok = p.submit([] { return 41; });
            CHECK(ok.get().value_or(0) == 41);
        }
        p.execute([]() noexcept {});
        p.wait();
        CHECK(p.running());
    }

    // 提交期用户拷贝抛出的非 bad_alloc 异常原样透传, 不误折为 out_of_memory 且池保持可用
    TEST_CASE("non_bad_alloc_copy_exception_propagates_from_submit_and_execute") {
        struct throwing_arg {
            int v = 0;
            explicit throwing_arg(int x) noexcept : v(x) {}
            throwing_arg(const throwing_arg&) { throw std::logic_error("arg copy"); }
            throwing_arg(throwing_arg&&) noexcept = default;
        };
        struct throwing_fn {
            throwing_fn() = default;
            throwing_fn(const throwing_fn&) { throw std::domain_error("fn copy"); }
            throwing_fn(throwing_fn&&) noexcept = default;
            int operator()() noexcept { return 7; }
        };

        std::atomic<int> ran{0};
        pool p({.threads = 2});
        throwing_arg arg{5};
        throwing_fn fn;

        for (int i = 0; i < 64; ++i) {
            CHECK_THROWS_WITH_AS(
                static_cast<void>(p.submit([](const throwing_arg& x) { return x.v; }, arg)),
                "arg copy", std::logic_error);
            CHECK_THROWS_WITH_AS(static_cast<void>(p.submit(fn)), "fn copy", std::domain_error);
            CHECK_THROWS_WITH_AS(
                static_cast<void>(p.execute([](const throwing_arg&) noexcept {}, arg)),
                "arg copy", std::logic_error);
            CHECK_THROWS_WITH_AS(static_cast<void>(p.execute(fn)), "fn copy", std::domain_error);
        }

        auto ok = p.submit([] { return 99; }).get();
        REQUIRE(ok.has_value());
        CHECK(*ok == 99);

        REQUIRE(p.execute([&ran]() noexcept { ran.fetch_add(1, std::memory_order_relaxed); })
                    .has_value());
        p.wait();
        CHECK(ran.load() == 1);
        CHECK(p.running());
    }

    TEST_CASE("shutdown_idempotent") {
        pool p({.threads = 2});
        p.execute([]() noexcept {});
        p.shutdown();
        p.shutdown(shutdown_policy::discard);
        p.shutdown(shutdown_policy::drain);
        CHECK(!p.running());
    }

    // 关闭丢弃与并发外部提交竞争时, 所有越过闸门的在途提交均被收敛且不滞留
    TEST_CASE("shutdown_discard_race_with_submit_no_hang") {
        tu::deadlock_watchdog wd(30s, "shutdown_discard_race_with_submit_no_hang");
        constexpr int rounds = 8;
        for (int r = 0; r < rounds; ++r) {
            std::atomic<bool> stop_submitter{false};
            std::atomic<int> submitted{0};
            pool p({.threads = 4});

            std::jthread submitter([&] {
                while (!stop_submitter.load(std::memory_order_acquire)) {
                    p.execute([]() noexcept {});
                    submitted.fetch_add(1, std::memory_order_release);
                }
            });

            while (submitted.load(std::memory_order_acquire) < 64) {
                std::this_thread::yield();
            }
            p.shutdown(shutdown_policy::discard);
            stop_submitter.store(true, std::memory_order_release);
            submitter.join();

            CHECK(p.wait_for(5s));
        }
    }

    // shutdown(drain) 与多生产者并发提交竞争时, 获准提交全部完成, 被拒提交不阻塞空闲收敛
    TEST_CASE("shutdown_drain_race_with_submit_no_hang") {
        tu::deadlock_watchdog wd(60s, "shutdown_drain_race_with_submit_no_hang");
#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__)
        constexpr int rounds = 200; // 消毒器下单轮成本高一个量级, 相应缩减
#else
        constexpr int rounds = 1500;
#endif
        constexpr int producers = 8;

        int completed = 0;
        for (int r = 0; r < rounds; ++r) {
            std::atomic<bool> go{false};
            std::atomic<int> started{0};
            pool p({.threads = 2});
            std::vector<std::jthread> prods;
            prods.reserve(producers);
            for (int i = 0; i < producers; ++i) {
                prods.emplace_back([&p, &go, &started] {
                    while (!go.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }
                    started.fetch_add(1, std::memory_order_release);
                    for (int k = 0; k < 256; ++k) {
                        p.execute([]() noexcept {});
                    }
                });
            }
            go.store(true, std::memory_order_release);
            while (started.load(std::memory_order_acquire) == 0) {
                std::this_thread::yield();
            }

            p.shutdown(shutdown_policy::drain);
            prods.clear();
            if (!p.running()) {
                ++completed;
            }
        }
        CHECK(completed == rounds);
    }

    // 外部生产者持续重试提交(含关闭后全部被拒阶段)时, shutdown(drain) 仍能稳定取得空闲快照并返回
    TEST_CASE("shutdown_returns_while_producers_keep_retrying") {
        tu::deadlock_watchdog wd(30s, "shutdown_returns_while_producers_keep_retrying");
        std::atomic<bool> stop{false};
        std::atomic<int> attempts{0};
        pool p({.threads = 2});
        std::jthread prod([&] {
            while (!stop.load(std::memory_order_acquire)) {
                p.execute([]() noexcept {}); // 被拒也继续重试
                attempts.fetch_add(1, std::memory_order_release);
            }
        });
        while (attempts.load(std::memory_order_acquire) < 64) {
            std::this_thread::yield();
        }

        p.shutdown(shutdown_policy::drain);

        stop.store(true, std::memory_order_release);
        prod.join();
        CHECK(!p.running());
    }

    TEST_CASE("wait_for_timeout_and_completion") {
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        CHECK(!p.wait_for(20ms)); // 闸门未开 -> 超时
        g.release();
        CHECK(p.wait_for(5s));
    }

    TEST_CASE("wait_until_timeout_and_completion") {
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        CHECK(!p.wait_until(std::chrono::steady_clock::now() + 20ms));
        g.release();
        CHECK(p.wait_until(std::chrono::steady_clock::now() + 5s));
    }

    TEST_CASE("wait_returns_immediately_on_idle_pool") {
        pool p({.threads = 2});
        p.wait();
        CHECK(p.wait_for(0ms));
    }

    TEST_CASE("wait_for_keeps_running_parent_pending") {
        tu::deadlock_watchdog watchdog(30s, "wait_for_keeps_running_parent_pending");
        tu::gate started;
        std::atomic<bool> picked{false};
        std::atomic<bool> finish{false};
        std::atomic<int> children{0};
        pool p({.threads = 8});
        const std::array<int, 8> roots{};
        auto parents = p.submit_each(roots, [&](int) {
            started.arrived.fetch_add(1, std::memory_order_release);
            while (!started.open.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            // 选出一个 worker 持续派生并等待子任务, 其余 worker 执行子任务
            if (picked.exchange(true, std::memory_order_relaxed)) {
                return;
            }
            while (!finish.load(std::memory_order_acquire)) {
                p.submit([&] { children.fetch_add(1, std::memory_order_release); }).wait();
            }
        });
        REQUIRE(parents.has_value());
        while (started.arrived.load(std::memory_order_acquire) != 8) {
            std::this_thread::yield();
        }
        started.release();
        while (children.load(std::memory_order_acquire) < 32) {
            std::this_thread::yield();
        }

        bool returned_early = false;
        for (int i = 0; i < 100'000 && !returned_early; ++i) {
            returned_early = p.wait_for(0ns);
        }
        finish.store(true, std::memory_order_release);
        for (auto& parent : *parents) {
            parent.wait();
        }
        p.wait();

        CHECK_FALSE(returned_early);
    }

    TEST_CASE("wait_for_includes_callable_cleanup") {
        tu::deadlock_watchdog watchdog(30s, "wait_for_includes_callable_cleanup");
        pool p({.threads = 1});
        tu::gate cleanup;
        struct capture {
            tu::gate& gate;
            ~capture() {
                gate.arrived.fetch_add(1, std::memory_order_release);
                while (!gate.open.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
            }
        };
        auto held = std::make_unique<capture>(cleanup);
        REQUIRE(p.execute([held = std::move(held)]() noexcept {}).has_value());
        while (cleanup.arrived.load(std::memory_order_acquire) == 0) {
            std::this_thread::yield();
        }

        const bool idle = p.wait_for(0ns);
        cleanup.release();
        p.wait();

        CHECK_FALSE(idle);
    }

    TEST_CASE("wait_publishes_task_writes") {
        pool p({.threads = 4});
        for (int repeat = 0; repeat < 64; ++repeat) {
            std::array<int, 4> answers{};
            for (std::size_t i = 0; i < answers.size(); ++i) {
                REQUIRE(p.execute([&, i]() noexcept { answers[i] = 42; }).has_value());
            }

            p.wait();

            CHECK(answers == std::array{42, 42, 42, 42});
        }
    }

    TEST_CASE("concurrent_drain_preserves_queued_work") {
        tu::deadlock_watchdog watchdog(30s, "concurrent_drain_preserves_queued_work");
        std::atomic<int> completed{0};
        pool p({.threads = 1});
        tu::gate gate;
        gate.block_all(p, 1);
        for (int i = 0; i < 512; ++i) {
            REQUIRE(p.execute([&]() noexcept { completed.fetch_add(1); }).has_value());
        }
        std::jthread first([&] { p.shutdown(shutdown_policy::drain); });
        while (p.running()) {
            std::this_thread::yield();
        }
        std::atomic<int> entering{0};
        std::vector<std::jthread> callers;
        for (int i = 0; i < 4; ++i) {
            callers.emplace_back([&] {
                entering.fetch_add(1, std::memory_order_release);
                p.shutdown(shutdown_policy::drain);
            });
        }
        while (entering.load(std::memory_order_acquire) != 4) {
            std::this_thread::yield();
        }

        gate.release();
        callers.clear();
        first.join();

        CHECK(completed.load() == 512);
    }

    // 优先级

    TEST_CASE("priority_single_worker_high_first") {
        std::mutex m;
        std::vector<int> order;
        basic_pool<priority> p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        auto record = [&m, &order](int tag) {
            std::scoped_lock lk(m);
            order.push_back(tag);
        };

        p.execute(task_priority::low, [&record]() noexcept { record(0); });
        p.execute(task_priority::normal, [&record]() noexcept { record(1); });
        p.execute(task_priority::high, [&record]() noexcept { record(2); });

        g.release();
        p.wait();

        REQUIRE(order.size() == 3);
        CHECK(order == std::vector<int>({2, 1, 0})); // high -> normal -> low
    }

    TEST_CASE("priority_submit_accepts_level") {
        basic_pool<priority> p({.threads = 2});
        auto t = p.submit(task_priority::high, [](int v) { return v + 1; }, 10);
        CHECK(t.get().value_or(-1) == 11);
    }

    // 取消

    TEST_CASE("cancel_while_queued_skips_body") {
        std::atomic<int> body_ran{0};
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        auto t = p.submit([&body_ran](std::stop_token) {
            body_ran.fetch_add(1, std::memory_order_relaxed);
            return 7;
        });
        t.request_stop(); // 尚在排队
        g.release();

        auto r = t.get();
        REQUIRE(!r.has_value());
        CHECK(is_cancelled(r.error()));
        CHECK(body_ran.load() == 0); // 任务体从未执行
    }

    TEST_CASE("cooperative_cancel_while_running") {
        tu::deadlock_watchdog wd(10s, "cooperative_cancel_while_running");
        std::atomic<bool> started{false};
        pool p({.threads = 2});
        auto t = p.submit([&started](std::stop_token tok) {
            started.store(true, std::memory_order_release);
            std::uint64_t spins = 0;
            while (!tok.stop_requested()) {
                ++spins;
                std::this_thread::yield();
            }
            return spins;
        });
        while (!started.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        t.request_stop();
        CHECK(t.get().has_value()); // 协作退出属正常完成
    }

    TEST_CASE("cancellable_execute_returns_stop_source") {
        tu::deadlock_watchdog wd(10s, "cancellable_execute_returns_stop_source");
        std::atomic<bool> started{false};
        std::atomic<bool> observed_stop{false};
        pool p({.threads = 2});
        auto src = p.execute([&started, &observed_stop](std::stop_token tok) noexcept {
            started.store(true, std::memory_order_release);
            while (!tok.stop_requested()) {
                std::this_thread::yield();
            }
            observed_stop.store(true, std::memory_order_release);
        });
        REQUIRE(src.has_value());
        while (!started.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        src->request_stop();
        p.wait();
        CHECK(observed_stop.load(std::memory_order_acquire));
    }

    TEST_CASE("cancellable_priority_execute_overload") {
        tu::deadlock_watchdog wd(10s, "cancellable_priority_execute_overload");
        std::atomic<bool> high_started{false};
        std::atomic<bool> high_stopped{false};
        std::atomic<bool> low_ran{false};
        basic_pool<priority> p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        auto low_src = p.execute(
            task_priority::low, [&](std::stop_token) noexcept { low_ran.store(true); });
        auto high_src = p.execute(
            task_priority::high,
            [&](std::stop_token tok, int tag) noexcept {
                if (tag == 7) {
                    high_started.store(true, std::memory_order_release);
                }
                while (!tok.stop_requested()) {
                    std::this_thread::yield();
                }
                high_stopped.store(true, std::memory_order_release);
            },
            7);
        REQUIRE(low_src.has_value());
        REQUIRE(high_src.has_value());

        low_src->request_stop(); // 排队中取消: 跳过任务体
        g.release();

        while (!high_started.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        high_src->request_stop();
        p.wait();

        CHECK(high_stopped.load(std::memory_order_acquire));
        CHECK_FALSE(low_ran.load(std::memory_order_acquire));
    }

    // 泛型 callable 对普通与可取消两条 execute 重载的消歧: 无 token 可调用者归普通重载
    TEST_CASE("execute_overload_disambiguation_on_generic_callable") {
        std::atomic<bool> ran{false};
        pool p({.threads = 1});

        // [](auto&&...) 无 token 也可调用 -> 普通重载, 返回 void 通道
        auto plain = p.execute([](auto&&...) noexcept {});
        REQUIRE(plain.has_value());

        // 首参固定 std::stop_token, 无 token 不可调用 -> 可取消重载
        auto src = p.execute([&ran](std::stop_token) noexcept { ran.store(true); });
        REQUIRE(src.has_value());
        p.wait();
        CHECK(ran.load());

        // 不可调用对象在重载约束处即被拒绝
        static_assert([]<typename P>() consteval {
            return !requires(P& q) { q.submit(42); } && !requires(P& q) { q.execute(42); };
        }.template operator()<pool>());
    }

    TEST_CASE("uncancelled_token_task_completes_normally") {
        pool p({.threads = 2});
        auto t = p.submit([](std::stop_token tok) { return tok.stop_requested() ? -1 : 123; });
        CHECK(t.get().value_or(-1) == 123);
    }

    // trace 钩子

    TEST_CASE("trace_three_phases_and_worker_attribution") {
        std::mutex m;
        std::vector<trace_event> events;
        auto sink = [&m, &events](trace_event e) noexcept {
            std::scoped_lock lk(m);
            events.push_back(e);
        };

        trace_hooks hooks;
        hooks.on_enqueue = sink;
        hooks.on_begin = sink;
        hooks.on_end = sink;

        {
            basic_pool<trace> p({.threads = 2, .hooks = std::move(hooks)});
            auto t = p.submit([] { return 1; });
            CHECK(t.get().value_or(-1) == 1);
            p.wait();
        }

        std::scoped_lock lk(m);
        REQUIRE(events.size() == 3uz);
        const std::uint64_t expected_id = events[0].id;
        CHECK(expected_id != 0);
        int enq = 0, beg = 0, end = 0;
        for (const auto& e : events) {
            CHECK(e.id == expected_id);
            CHECK(e.priority == task_priority::normal);
            enq += e.phase == task_phase::enqueue;
            beg += e.phase == task_phase::begin;
            end += e.phase == task_phase::end;
            if (e.phase == task_phase::end) {
                CHECK(e.outcome == task_outcome::completed);
            }
            // 归因: 外部提交的 enqueue 发生在提交线程上(哨兵 no_worker), begin/end 来自池内 worker
            if (e.phase == task_phase::enqueue) {
                CHECK(e.worker == no_worker);
            } else {
                CHECK(e.worker < 2uz);
            }
        }
        CHECK(enq == 1);
        CHECK(beg == 1);
        CHECK(end == 1);
    }

    // 同一任务的 on_enqueue 先于 on_begin 触发; worker 内嵌套提交的 enqueue 归因到所属 worker
    TEST_CASE("trace_enqueue_precedes_begin_and_attributes_nested_submit") {
        constexpr std::uint64_t n = 20000;
        std::mutex m;
        std::vector<std::uint8_t> enqueued(n + 2, 0);
        std::size_t inverted = 0;
        std::size_t nested_on_worker = 0;
        trace_hooks hooks;
        hooks.on_enqueue = [&](trace_event e) noexcept {
            std::scoped_lock lk(m);
            enqueued[e.id] = 1;
            nested_on_worker += e.worker != no_worker;
        };
        hooks.on_begin = [&](trace_event e) noexcept {
            std::scoped_lock lk(m);
            inverted += enqueued[e.id] == 0;
        };
        {
            basic_pool<trace> p({.threads = 4, .hooks = std::move(hooks)});
            constexpr std::uint64_t batch_size = 37;
            REQUIRE(p.submit_each(std::views::iota(std::uint64_t{0}, batch_size),
                                  [](std::uint64_t) {}).has_value());
            for (std::uint64_t i = batch_size; i + 1 < n; ++i) {
                REQUIRE(p.execute([]() noexcept {}).has_value());
            }
            REQUIRE(p.execute([&p]() noexcept {
                         p.execute([]() noexcept {});
                     }).has_value());
            p.wait();
        }
        CHECK(inverted == 0);
        CHECK(nested_on_worker == 1);
    }

    TEST_CASE("trace_reports_cancelled_outcome") {
        std::mutex m;
        std::vector<task_outcome> ends;
        trace_hooks hooks;
        hooks.on_end = [&m, &ends](trace_event e) noexcept {
            std::scoped_lock lk(m);
            ends.push_back(e.outcome);
        };

        basic_pool<trace> p({.threads = 1, .hooks = std::move(hooks)});
        tu::gate g;
        g.block_all(p, 1);

        auto t = p.submit([](std::stop_token) { return 1; });
        t.request_stop();
        g.release();
        auto r = t.get();
        p.wait();
        REQUIRE(!r.has_value());
        CHECK(is_cancelled(r.error()));

        std::scoped_lock lk(m);
        bool saw_cancelled = false;
        for (auto o : ends) {
            saw_cancelled |= (o == task_outcome::cancelled);
        }
        CHECK(saw_cancelled);
    }

    TEST_CASE("trace_reports_failed_outcome") {
        std::mutex m;
        std::vector<task_outcome> ends;
        trace_hooks hooks;
        hooks.on_end = [&m, &ends](trace_event e) noexcept {
            std::scoped_lock lk(m);
            ends.push_back(e.outcome);
        };

        basic_pool<trace> p({.threads = 2, .hooks = std::move(hooks)});
        auto t = p.submit([]() -> int { throw std::runtime_error("x"); });
        auto r = t.get();
        p.wait();
        REQUIRE(!r.has_value());
        CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "x", std::runtime_error);

        std::scoped_lock lk(m);
        bool saw_failed = false;
        for (auto o : ends) {
            saw_failed |= (o == task_outcome::failed);
        }
        CHECK(saw_failed);
    }

    // 排队任务被 shutdown(discard) 丢弃时发出与 on_enqueue 同 id 的 cancelled 终结事件
    TEST_CASE("trace_emits_cancelled_end_on_queued_discard") {
        tu::deadlock_watchdog wd(10s, "trace_emits_cancelled_end_on_queued_discard");
        std::mutex m;
        std::atomic<bool> capturing{false};
        std::vector<std::uint64_t> queued_ids;
        std::vector<trace_event> begins;
        std::vector<trace_event> ends;

        trace_hooks hooks;
        hooks.on_enqueue = [&](trace_event e) noexcept {
            if (capturing.load(std::memory_order_acquire)) {
                std::scoped_lock lk(m);
                queued_ids.push_back(e.id);
            }
        };
        hooks.on_begin = [&](trace_event e) noexcept {
            std::scoped_lock lk(m);
            begins.push_back(e);
        };
        hooks.on_end = [&](trace_event e) noexcept {
            std::scoped_lock lk(m);
            ends.push_back(e);
        };

        basic_pool<trace> p({.threads = 1, .hooks = std::move(hooks)});
        tu::gate g;
        g.block_all(p, 1);

        capturing.store(true, std::memory_order_release);
        REQUIRE(p.execute([]() noexcept {}).has_value());
        auto t1 = p.submit([] { return 42; });
        auto obs = p.submit([] { return 0; });

        std::jthread dropper([&] { p.shutdown(shutdown_policy::discard); });
        auto r_obs = obs.get();
        g.release();
        dropper.join();

        auto r1 = t1.get();
        REQUIRE(!r1.has_value());
        CHECK(is_cancelled(r1.error()));
        REQUIRE(!r_obs.has_value());
        CHECK(is_cancelled(r_obs.error()));

        std::scoped_lock lk(m);
        REQUIRE(queued_ids.size() == 3uz);
        for (const std::uint64_t id : queued_ids) {
            CHECK(id != 0);
            CHECK(std::ranges::none_of(
                begins, [id](const trace_event& e) { return e.id == id; }));
            std::size_t matched = 0;
            for (const auto& e : ends) {
                if (e.id == id) {
                    ++matched;
                    CHECK(e.outcome == task_outcome::cancelled);
                    CHECK(e.worker == no_worker);
                }
            }
            CHECK(matched == 1uz);
        }
    }

    // 特性标签组合

    TEST_CASE("all_flags_combined") {
        tu::deadlock_watchdog wd(10s, "all_flags_combined");
        std::mutex m;
        std::vector<trace_event> ends;
        trace_hooks hooks;
        hooks.on_end = [&m, &ends](trace_event e) noexcept {
            std::scoped_lock lk(m);
            ends.push_back(e);
        };

        std::atomic<bool> started{false};
        std::atomic<bool> observed_stop{false};
        basic_pool<priority, trace, queue_cap<1024, 64>> p(
            {.threads = 2, .hooks = std::move(hooks)});
        CHECK(p.thread_count() == 2uz);

        auto t = p.submit(task_priority::high, [] { return 77; });
        auto src = p.execute(task_priority::low, [&](std::stop_token tok) noexcept {
            started.store(true, std::memory_order_release);
            while (!tok.stop_requested()) {
                std::this_thread::yield();
            }
            observed_stop.store(true, std::memory_order_release);
        });
        REQUIRE(src.has_value());
        while (!started.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        src->request_stop();
        CHECK(t.get().value_or(-1) == 77);
        p.wait();
        CHECK(observed_stop.load(std::memory_order_acquire));

        std::scoped_lock lk(m);
        REQUIRE(ends.size() == 2uz);
        bool saw_high = false;
        bool saw_low = false;
        for (const auto& e : ends) {
            CHECK(e.outcome == task_outcome::completed);
            CHECK(e.worker < 2uz);
            saw_high |= (e.priority == task_priority::high);
            saw_low |= (e.priority == task_priority::low);
        }
        CHECK(saw_high);
        CHECK(saw_low);
    }

    // 工作窃取与压力

    TEST_CASE("nested_submit_from_worker") {
        std::atomic<int> total{0};
        pool p({.threads = 4});
        constexpr int outer = 64;
        constexpr int inner = 64;

        for (int i = 0; i < outer; ++i) {
            p.execute([&p, &total]() noexcept {
                for (int j = 0; j < inner; ++j) {
                    static_cast<void>(p.execute(
                        [&total]() noexcept { total.fetch_add(1, std::memory_order_relaxed); }));
                }
            });
        }
        p.wait();
        CHECK(total.load() == outer * inner);
    }

    TEST_CASE("deep_recursive_nested_submit") {
        std::atomic<int> leaves{0};
        pool p({.threads = 4});

        struct fork {
            static void go(pool& p, int depth, std::atomic<int>& leaves) noexcept {
                if (depth == 0) {
                    leaves.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
                for (int i = 0; i < 2; ++i) {
                    p.execute([&p, depth, &leaves]() noexcept { go(p, depth - 1, leaves); });
                }
            }
        };
        fork::go(p, 10, leaves); // 2^10 个叶子
        p.wait();
        CHECK(leaves.load() == 1024);
    }

    TEST_CASE("multi_producer_concurrent_submit") {
        std::atomic<int> total{0};
        pool p({.threads = 4});
        constexpr int producers = 4;
        constexpr int each = 5000;

        std::vector<std::jthread> ts;
        for (int t = 0; t < producers; ++t) {
            ts.emplace_back([&p, &total] {
                for (int i = 0; i < each; ++i) {
                    p.execute(
                        [&total]() noexcept { total.fetch_add(1, std::memory_order_relaxed); });
                }
            });
        }
        ts.clear();
        p.wait();
        CHECK(total.load() == producers * each);
    }

    TEST_CASE("external_submitters_sharing_a_cache_complete_exactly_once") {
        constexpr std::size_t producer_count = 8;
        constexpr std::size_t each = 2048;
        std::vector<std::atomic<int>> visits(producer_count * each);
        std::atomic<bool> submit_failed{false};
        basic_pool<queue_cap<64, 16>> p({.threads = 4});
        std::latch start(static_cast<std::ptrdiff_t>(producer_count));
        {
            // 多外部线程并发在小容量环与溢出链上提交, 每个任务恰好执行一次
            std::vector<std::jthread> producers;
            producers.reserve(producer_count);
            for (std::size_t producer = 0; producer < producer_count; ++producer) {
                producers.emplace_back([&, producer] {
                    start.arrive_and_wait();
                    for (std::size_t i = 0; i < each; ++i) {
                        const std::size_t index = producer * each + i;
                        if (!p.execute([&, index]() noexcept {
                                visits[index].fetch_add(1, std::memory_order_relaxed);
                            })) {
                            submit_failed.store(true, std::memory_order_relaxed);
                        }
                    }
                });
            }
        }
        p.wait();

        CHECK_FALSE(submit_failed.load());
        CHECK(std::ranges::all_of(visits, [](const auto& count) {
            return count.load(std::memory_order_relaxed) == 1;
        }));
    }

    // 全局环满后自动转入同序溢出链, 提交不阻塞且不丢任务
    TEST_CASE("global_queue_overflow_no_loss") {
        constexpr std::size_t n = 2 * detail::queue_cap_default_global;
        std::atomic<std::size_t> done{0};
        pool p({.threads = 2});
        tu::gate g;
        g.block_all(p, 2);

        std::size_t accepted = 0;
        for (std::size_t i = 0; i < n; ++i) {
            if (p.execute([&done]() noexcept { done.fetch_add(1, std::memory_order_relaxed); })) {
                ++accepted;
            }
        }
        g.release();
        p.wait();
        CHECK(accepted == n);
        CHECK(done.load() == n);
    }

    // queue_cap 标签: 把两级容量都压到最小, 大批量提交几乎全程走溢出链,
    // 仍须一个不丢(正确性不依赖容量, 容量只影响快路径占比与内存)
    // 容量合法性由标签类型约束: 0 不得被当作"未提供"而静默替换为缺省值
    template <std::size_t G, std::size_t L>
    concept valid_queue_cap = requires { typename detail::queue_cap_flag<G, L>; };
    static_assert(valid_queue_cap<2, 2> && valid_queue_cap<65536, 256>);
    static_assert(!valid_queue_cap<0, 0> && !valid_queue_cap<0, 256> && !valid_queue_cap<24, 256>);

    TEST_CASE("queue_cap_tiny_capacities_no_loss") {
        constexpr int n = 5000;
        std::atomic<int> done{0};
        basic_pool<queue_cap<8, 2>> p({.threads = 2});
        tu::gate g;
        g.block_all(p, 2);

        int accepted = 0;
        for (int i = 0; i < n; ++i) {
            if (p.execute([&done]() noexcept { done.fetch_add(1, std::memory_order_relaxed); })) {
                ++accepted;
            }
        }
        g.release();
        p.wait();
        CHECK(accepted == n);
        CHECK(done.load() == n);
    }

    // 最小合法容量 queue_cap<2, 2> 退化为单全局分片(GLOBAL_LANES == 1), 外部、批量与嵌套提交均不丢
    TEST_CASE("queue_cap_minimum_2_2_no_loss") {
        tu::deadlock_watchdog wd(30s, "queue_cap_minimum_2_2_no_loss");
        std::atomic<int> done{0};
        basic_pool<queue_cap<2, 2>> p({.threads = 3});
        tu::gate g;
        g.block_all(p, 3);

        constexpr int ext_n = 512;
        for (int i = 0; i < ext_n; ++i) {
            REQUIRE(p.execute([&done]() noexcept {
                done.fetch_add(1, std::memory_order_relaxed);
            }).has_value());
        }
        auto batch = p.submit_each(std::views::iota(0, 16), [&](int x) {
            for (int j = 0; j < 4; ++j) {
                static_cast<void>(p.execute([&done]() noexcept {
                    done.fetch_add(1, std::memory_order_relaxed);
                }));
            }
            return x;
        });
        REQUIRE(batch.has_value());

        g.release();
        int sum = 0;
        for (auto& t : *batch) {
            sum += t.get().value_or(-100);
        }
        p.wait();

        CHECK(sum == 15 * 16 / 2);
        CHECK(done.load(std::memory_order_relaxed) == ext_n + 16 * 4);
    }

    // 本地 deque 容量 2: worker 内嵌套提交溢出本地后落入全局, 不丢不拒
    TEST_CASE("queue_cap_local_overflow_falls_to_global") {
        std::atomic<int> done{0};
        basic_pool<queue_cap<1024, 2>> p({.threads = 1});
        constexpr int children = 100;
        p.execute([&p, &done]() noexcept {
            // 父任务独占唯一 worker, 100 个子任务无人消费 -> 本地 2 槽必然溢出
            for (int i = 0; i < children; ++i) {
                static_cast<void>(p.execute([&done]() noexcept {
                    done.fetch_add(1, std::memory_order_relaxed);
                }));
            }
        });
        p.wait();
        CHECK(done.load() == children);
    }

    // 自旋预算 0: worker 不自旋直接睡眠, 唤醒协议须仍然无损
    TEST_CASE("spin_budget_zero_still_processes_all") {
        std::atomic<int> done{0};
        pool p({.threads = 2, .spin_budget = 0us});
        constexpr int n = 2000;
        for (int i = 0; i < n; ++i) {
            p.execute([&done]() noexcept {
                done.fetch_add(1, std::memory_order_relaxed);
            });
        }
        p.wait();
        CHECK(done.load() == n);
    }

    // 稀疏提交: 间隔大于自旋预算, 每轮 worker 都在熟睡, 唤醒全靠生产者的
    // 登记复查协议. 分别覆盖"全睡"(预算 0)与"有自旋者"(默认预算)两条路径
    TEST_CASE("sparse_submissions_never_lose_wakeup") {
        constexpr int n = 100;
        for (const auto budget : {0us, 64us}) {
            std::atomic<int> done{0};
            pool p({.threads = 2, .spin_budget = budget});
            for (int i = 0; i < n; ++i) {
                p.execute([&done]() noexcept {
                    done.fetch_add(1, std::memory_order_relaxed);
                });
                if (i + 1 != n) {
                    std::this_thread::sleep_for(200us); // 长于预算: 提交前必已入睡
                }
            }
            const auto ok = p.wait_for(10s);
            CHECK(ok);
            CHECK(done.load() == n);
        }
    }

    // 批量入队须唤醒足够多的 worker: 任务们只在汇合点互相等待, 若只被一个
    // worker 认领则全员永久自旋(看门狗兜底); 串行消费同样无法越过汇合点
    TEST_CASE("submit_each_wakes_multiple_workers") {
        tu::deadlock_watchdog wd(30s, "submit_each_wakes_multiple_workers");
        constexpr int n = 4;
        std::atomic<int> arrived{0};
        std::atomic<int> done{0};
        pool p({.threads = 4, .spin_budget = 0us});
        std::vector<int> v(n);
        auto tasks = p.submit_each(v, [&](int) {
            arrived.fetch_add(1, std::memory_order_acq_rel);
            while (arrived.load(std::memory_order_acquire) < n) {
                std::this_thread::yield();
            }
            done.fetch_add(1, std::memory_order_relaxed);
            return 0;
        });
        REQUIRE(tasks.has_value());
        CHECK(p.wait_for(30s));
        CHECK(done.load() == n);
        for (auto& t : *tasks) {
            CHECK(t.get().value_or(-1) == 0);
        }
    }

    // drain 放行 worker 内嵌套提交: 闸门挡住全部 worker, 树整体在进入
    // draining 状态之后展开 -> 每一次嵌套派生都走放行路径, 全部叶子须完成
    TEST_CASE("shutdown_drain_completes_nested_fork_join_tree") {
        tu::deadlock_watchdog wd(30s, "shutdown_drain_completes_nested_fork_join_tree");
        std::atomic<int> leaves{0};
        pool p({.threads = 2});
        tu::gate g;
        g.block_all(p, 2);

        struct fork {
            static void go(pool& p, int depth, std::atomic<int>& leaves) {
                if (depth == 0) {
                    leaves.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
                p.execute([&p, depth, &leaves]() noexcept { go(p, depth - 1, leaves); });
                p.execute([&p, depth, &leaves]() noexcept { go(p, depth - 1, leaves); });
            }
        };
        fork::go(p, 10, leaves); // 根任务排队(未运行), 共 2^10 = 1024 叶

        std::jthread shut([&p] { p.shutdown(shutdown_policy::drain); });
        while (p.running()) { // 等到关闭闸门切换至 draining, 此时树仍被闸门挡着
            std::this_thread::yield();
        }
        g.release(); // 整棵树在 draining 状态下派生并完成
        shut.join();
        CHECK(leaves.load() == 1024);
    }

    // draining 期间外部提交以 stopped 拒绝, worker 内嵌套提交仍放行
    TEST_CASE("drain_rejects_external_but_allows_worker_nested") {
        tu::deadlock_watchdog wd(30s, "drain_rejects_external_but_allows_worker_nested");
        std::atomic<bool> nested_ok{false};
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        // root 排在闸门之后: 运行时池已处于 draining 状态
        p.execute([&p, &nested_ok]() noexcept {
            nested_ok.store(p.execute([]() noexcept {}).has_value(),
                            std::memory_order_relaxed);
        });

        std::jthread shut([&p] { p.shutdown(shutdown_policy::drain); });
        while (p.running()) { // 等到关闭闸门切换至 draining, 此时 root 仍被闸门挡着
            std::this_thread::yield();
        }
        auto ext = p.execute([]() noexcept {});
        REQUIRE(!ext.has_value());
        CHECK(ext.error() == submit_error::stopped);
        g.release();
        shut.join();
        CHECK(nested_ok.load()); // worker 内嵌套提交被放行
    }

    TEST_CASE("single_worker_preserves_fifo_order") {
        std::vector<int> order;
        pool p({.threads = 1});
        for (int i = 0; i < 100; ++i) {
            p.execute([&order, i]() noexcept { order.push_back(i); }); // 单 worker 免锁
        }
        p.wait();

        CHECK(std::ranges::equal(order, std::views::iota(0, 100)));
    }

    // 空闲节点缓存与共享节点池均有固定容量上限, 持续外部提交下常驻内存保持有界.
    // ASan 构建跳过: quarantine 滞留已归还内存, RSS 不反映真实节点驻留量
#if defined(__linux__) && !defined(__SANITIZE_ADDRESS__)
    constexpr bool rss_measurable = true;
#else
    constexpr bool rss_measurable = false;
#endif
    TEST_CASE("node_cache_bounded_rss_under_external_execute" * doctest::skip(!rss_measurable)) {
#if defined(__linux__) && !defined(__SANITIZE_ADDRESS__)
        auto rss_pages = [] {
            std::FILE* f = std::fopen("/proc/self/statm", "re");
            if (!f) {
                return -1L;
            }
            long size = 0, resident = 0;
            const int got = std::fscanf(f, "%ld %ld", &size, &resident);
            std::fclose(f);
            return got == 2 ? resident : -1L;
        };
        const long page = sysconf(_SC_PAGESIZE);
        REQUIRE(page > 0);

        std::atomic<int> hits{0};
        {
            pool p({.threads = 4});
            const long before = rss_pages();
            REQUIRE(before > 0);

            constexpr int n = 1000000;
            int accepted = 0;
            for (int i = 0; i < n; ++i) {
                if (p.execute(
                        [&hits]() noexcept { hits.fetch_add(1, std::memory_order_relaxed); })) {
                    ++accepted;
                }
            }
            p.wait();
            REQUIRE(accepted == n);
            REQUIRE(hits.load() == n);

            const long after = rss_pages();
            REQUIRE(after > 0);
            const long delta_mb = (after - before) * page / (1024 * 1024);
            // 节点缓存容量有界, 百万次外部提交后 RSS 增量留足分配器裕量仍低于 64 MiB
            CHECK(delta_mb < 64);
        }
#endif
    }

    TEST_CASE("fork_join_structured_recursive_sum_with_return_values") {
        constexpr std::size_t n = 1uz << 14;
        pool p({.threads = 4});
        auto go = [&](auto&& self, std::size_t lo, std::size_t hi) -> long {
            if (hi - lo == 1) {
                return static_cast<long>(lo);
            }
            const std::size_t mid = lo + (hi - lo) / 2;
            auto r = p.fork_join([&] { return self(self, lo, mid); },
                                 [&] { return self(self, mid, hi); });
            REQUIRE(r.has_value());
            return r->first + r->second;
        };
        CHECK(go(go, 0, n) == static_cast<long>(n * (n - 1) / 2));
    }

    TEST_CASE("fork_join_joins_both_branches_before_return_and_handles_single_thread") {
        tu::deadlock_watchdog wd(10s, "fork_join_single_thread");
        for (const std::size_t threads : {1uz, 4uz}) {
            pool p({.threads = threads});
            std::thread::id inline_id{};
            int left_local = 0;
            auto r = p.fork_join(
                [&] {
                    left_local = 21;
                    return left_local * 2;
                },
                [&] { inline_id = std::this_thread::get_id(); });
            REQUIRE(r.has_value());
            CHECK(*r == 42);
            CHECK(left_local == 21); // 返回时两支必然已结束, 栈变量安全
            CHECK(inline_id == std::this_thread::get_id());

            // worker 内深层嵌套调用在单线程下也靠帮助式窃取推进, 不死锁
            auto nested = p.submit([&] {
                auto go = [&](auto&& self, int d) -> int {
                    if (d == 0) {
                        return 1;
                    }
                    auto res = p.fork_join([&] { return self(self, d - 1); },
                                           [&] { return self(self, d - 1); });
                    return res ? res->first + res->second : -1;
                };
                return go(go, 8);
            });
            CHECK(nested.get().value_or(-1) == 256);
        }
    }

    TEST_CASE("fork_join_captures_exceptions_from_either_branch") {
        pool p({.threads = 2});

        SUBCASE("forked_branch_throws") {
            auto r = p.fork_join([]() -> int { throw std::runtime_error("left"); },
                                 [] { return 1; });
            REQUIRE(!r.has_value());
            CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "left", std::runtime_error);
        }

        SUBCASE("inline_branch_throws") {
            std::atomic<bool> forked{false};
            auto r = p.fork_join(
                [&] { forked.store(true, std::memory_order_release); },
                [] { throw std::bad_alloc{}; });
            REQUIRE(!r.has_value());
            CHECK_THROWS_AS(std::rethrow_exception(r.error()), std::bad_alloc);
            CHECK(forked.load(std::memory_order_acquire)); // 返回前 f 同样已完成
        }

        SUBCASE("both_throw_reports_first_branch_error") {
            auto r = p.fork_join([] { throw std::runtime_error("first"); },
                                 [] { throw std::runtime_error("second"); });
            REQUIRE(!r.has_value());
            CHECK_THROWS_WITH_AS(std::rethrow_exception(r.error()), "first", std::runtime_error);
        }
    }

    TEST_CASE("fork_join_on_stopped_pool_returns_stopped_and_skips_inline") {
        pool p({.threads = 2});
        p.shutdown(shutdown_policy::discard);
        bool inline_ran = false;
        auto r = p.fork_join([] {}, [&] { inline_ran = true; });
        REQUIRE(!r);
        CHECK(submit_error_of(r.error()) == submit_error::stopped);
        CHECK(!inline_ran);
    }

    TEST_CASE("fork_join_unblocks_with_cancelled_on_shutdown_discard") {
        tu::deadlock_watchdog wd(10s, "fork_join_discard");
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        std::optional<std::expected<void, std::exception_ptr>> result;
        std::latch inline_started{1};
        std::jthread caller([&] {
            result = p.fork_join([] {}, [&] { inline_started.count_down(); });
        });
        inline_started.wait();

        std::jthread dropper([&] { p.shutdown(shutdown_policy::discard); });
        caller.join();
        g.release();
        dropper.join();

        REQUIRE(result.has_value());
        REQUIRE(!result->has_value());
        CHECK(is_cancelled(result->error()));
    }

    // 全池等待的两条性质(worker 记账为单写者存储, 唤醒由取活落空的 worker 通告)

    // wait() 返回即整棵派生树完成: 子任务的登记不带闸门复查, 靠"父任务未完成
    // 则池不空"的不变式传递. 任何一轮提前返回都会在计数上露出来
    TEST_CASE("wait_covers_every_nested_descendant") {
        for (const std::size_t threads : {1uz, 2uz, 4uz, 8uz}) {
            for (const auto budget : {0us, 64us}) {
                constexpr int depth = 9; // 每轮 2^9 个叶子
                std::atomic<int> leaves{0};
                pool p({.threads = threads, .spin_budget = budget});
                auto go = [&](auto&& self, int d) noexcept -> void {
                    if (d == 0) {
                        leaves.fetch_add(1, std::memory_order_relaxed);
                        return;
                    }
                    if (p.execute([&, d]() noexcept { self(self, d - 1); })) {
                        self(self, d - 1);
                    }
                };
                int expect = 0;
                for (int round = 0; round < 200; ++round) {
                    REQUIRE(p.execute([&]() noexcept { go(go, depth); }));
                    p.wait();
                    expect += 1 << depth;
                    REQUIRE(leaves.load(std::memory_order_relaxed) == expect);
                }
            }
        }
    }

    // 多个 worker 同时收工时, wait() 也紧跟最后一次完成返回, 而不是等到
    // 某个 worker 耗尽自旋预算入睡前才被通告. 预算取 2s 把两种行为拉开量级
    TEST_CASE("wait_wakes_promptly_when_workers_finish_together") {
        tu::deadlock_watchdog dog(60s, "wait_wakes_promptly_when_workers_finish_together");
        constexpr std::size_t workers = 4;
        pool p({.threads = workers, .spin_budget = 2s});
        for (int round = 0; round < 10; ++round) {
            std::atomic<std::size_t> done{0};
            std::barrier sync(static_cast<std::ptrdiff_t>(workers));
            for (std::size_t i = 0; i < workers; ++i) {
                REQUIRE(p.execute([&done, &sync]() noexcept {
                    sync.arrive_and_wait();
                    done.fetch_add(1, std::memory_order_release);
                }));
            }
            const auto t0 = std::chrono::steady_clock::now();
            p.wait();
            const auto waited = std::chrono::steady_clock::now() - t0;
            CHECK(done.load(std::memory_order_acquire) == workers);
            CHECK(waited < 1s);
        }
    }

    // 多个线程同时等全池空闲: 一次通告唤醒全部等待者
    TEST_CASE("concurrent_waiters_all_return") {
        tu::deadlock_watchdog dog(60s, "concurrent_waiters_all_return");
        std::atomic<int> ran{0};
        pool p({.threads = 3});
        for (int round = 0; round < 50; ++round) {
            ran.store(0, std::memory_order_relaxed);
            tu::gate g;
            g.block_all(p, 3);
            for (int i = 0; i < 64; ++i) {
                REQUIRE(
                    p.execute([&ran]() noexcept { ran.fetch_add(1, std::memory_order_relaxed); }));
            }
            std::atomic<int> ready{0};
            std::atomic<int> returned{0};
            {
                std::vector<std::jthread> waiters;
                waiters.reserve(4);
                for (int i = 0; i < 4; ++i) {
                    waiters.emplace_back([&] {
                        ready.fetch_add(1, std::memory_order_release);
                        p.wait();
                        // 返回时排队任务必已全部执行
                        if (ran.load(std::memory_order_relaxed) == 64) {
                            returned.fetch_add(1, std::memory_order_relaxed);
                        }
                    });
                }
                while (ready.load(std::memory_order_acquire) < 4) {
                    std::this_thread::yield();
                }
                std::this_thread::yield();
                g.release();
            }
            REQUIRE(returned.load() == 4);
        }
    }

    // shutdown(discard) 丢弃排队任务, 但等待运行中任务收工后才返回
    TEST_CASE("shutdown_discard_waits_for_running_task_then_returns") {
        tu::deadlock_watchdog dog(60s, "shutdown_discard_waits_for_running_task_then_returns");
        for (int round = 0; round < 20; ++round) {
            std::atomic<bool> started{false};
            std::atomic<bool> finished{false};
            pool p({.threads = 2, .spin_budget = 0us});
            REQUIRE(p.execute([&]() noexcept {
                started.store(true, std::memory_order_release);
                while (p.running()) {
                    std::this_thread::yield();
                }
                finished.store(true, std::memory_order_release);
            }));
            while (!started.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            p.shutdown(shutdown_policy::discard);
            CHECK(finished.load(std::memory_order_acquire));
        }
    }

    // 闭包缓冲的对齐: max_align_t 以内就地存放, 更强对齐落堆, 两者都按要求对齐
    TEST_CASE("closure_capture_alignment_is_honoured") {
        pool p({.threads = 2});
        struct alignas(16) vec16 {
            double v[2];
        };
        struct alignas(64) line64 {
            double v[8];
        };
        const vec16 a{{1.0, 2.0}};
        const line64 b{{3.0}};
        auto ta = p.submit([a] { return reinterpret_cast<std::uintptr_t>(&a) % alignof(vec16); });
        auto tb = p.submit([b] { return reinterpret_cast<std::uintptr_t>(&b) % alignof(line64); });
        CHECK(ta.get().value_or(1) == 0);
        CHECK(tb.get().value_or(1) == 0);
    }

    // 一个外部分片持续灌入任务时, 轮转探测保证独立分片上的任务不被饿死
    TEST_CASE("continuous_input_does_not_starve_independent_results") {
        tu::deadlock_watchdog watchdog(30s, "continuous_input_does_not_starve_independent_results");
        std::atomic<std::size_t> completed{0};
        std::atomic<bool> filled{false};
        pool p({.threads = 1});
        tu::gate gate;
        gate.block_all(p, 1);

        // 两个独立外部线程依次领到相邻外部单元号, 自然落入不同全局分片(mod 8)
        std::jthread stream([&](std::stop_token stop) {
            constexpr std::size_t window = 1024;
            std::size_t issued = 0;
            while (!stop.stop_requested()) {
                if (issued - completed.load(std::memory_order_acquire) >= window) {
                    std::this_thread::yield();
                    continue;
                }
                if (!p.execute([&completed]() noexcept {
                        std::this_thread::yield();
                        completed.fetch_add(1, std::memory_order_release);
                    })) {
                    break;
                }
                if (++issued == window) {
                    filled.store(true, std::memory_order_release);
                }
            }
        });
        while (!filled.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        task<int> checkpoint;
        {
            std::jthread submitter([&] { checkpoint = p.submit([] { return 42; }); });
        }
        gate.release();
        const auto result = checkpoint.get();
        stream.request_stop();
        stream.join();
        p.shutdown(shutdown_policy::discard);
        REQUIRE(result.has_value());
        CHECK(*result == 42);
    }
}
