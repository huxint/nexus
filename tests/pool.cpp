#include "utils.hpp"
#include <nexus/nexus.hpp>
#include <doctest/doctest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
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
#include <string>
#include <thread>
#include <vector>

#if defined(__linux__)
#include <unistd.h>
#endif

using namespace huxint::nexus;
using namespace std::chrono_literals;

TEST_SUITE("huxint.nexus") {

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
        pool p({.threads = 2});
        std::atomic<int> hits{0};
        auto t = p.submit([&hits] { hits.fetch_add(1, std::memory_order_relaxed); });
        CHECK(t.get().has_value());
        CHECK(hits.load() == 1);
    }

    TEST_CASE("submit_result_consumed_once") {
        pool p({.threads = 2});
        auto t = p.submit([] { return std::string("once"); });
        CHECK(t.get().value_or(std::string{}) == std::string("once"));
        CHECK(!t.get().has_value()); // 二次取值落入错误通道
    }

    TEST_CASE("submit_accepts_move_only_callable") {
        pool p({.threads = 2});
        auto payload = std::make_unique<int>(41);
        auto t = p.submit([v = std::move(payload)] { return *v + 1; });
        CHECK(t.get().value_or(-1) == 42);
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
        pool p({.threads = 4});
        std::atomic<int> total{0};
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

        std::string what;
        try {
            std::rethrow_exception(r.error());
        } catch (const std::runtime_error& e) {
            what = e.what();
        } catch (...) {
        }
        CHECK(what == std::string("boom"));
    }

    TEST_CASE("failing_task_does_not_break_pool") {
        pool p({.threads = 2});
        for (int i = 0; i < 20; ++i) {
            auto bad = p.submit([]() -> int { throw std::runtime_error("x"); });
            CHECK(!bad.get().has_value());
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
        auto p = pool::try_create({.threads = 2});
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
        // 被丢弃的 submit 任务: 结果通道必须以 operation_cancelled 终结并
        // 发布完成, 否则持有句柄的一方 get() 将永久阻塞. 唯一 worker 被闸门
        // 卡住 -> 任务必然处于排队态; 丢弃先于放行发生, 结局确定
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        auto submitted = p.submit([] { return 7; });

        std::jthread dropper([&] { p.shutdown(shutdown_policy::discard); });
        auto r = submitted.get(); // 阻塞至丢弃终结发布完成
        g.release();               // 放行占位任务, 收敛循环方可在 pending 归零后结束
        dropper.join();

        REQUIRE(!r.has_value());
        CHECK(is_cancelled(r.error()));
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

    // 回归: 节点回收后 discard 钩子必须清除. 钩子只服务于"从未执行"的节点,
    // 而 execute 路径复用节点时不覆写该字段 -> 陈旧钩子会指向早已释放的共享
    // 状态, 关闭丢弃时 abandon 便在其上写入(ASan 实测 heap-use-after-free)
    TEST_CASE("recycled_node_drops_stale_discard_hook") {
        pool p({.threads = 1});

        // submit 型任务: 节点带 discard 钩子, 指向其共享状态
        {
            auto t = p.submit([] { return std::string("payload"); });
            CHECK(t.get().value_or(std::string{}) == std::string("payload"));
        } // 句柄销毁 -> 共享状态释放; 节点回到 worker0 的空闲链

        std::atomic<bool> queued{false};
        std::atomic<bool> release{false};
        std::optional<task<int>> probe;
        p.execute([&]() noexcept {
            // 在 worker 线程上嵌套提交 -> 取回上面那个节点
            for (int i = 0; i < 8; ++i) {
                p.execute([]() noexcept {});
            }
            // 探针排在最后: 丢弃按入队序进行, 它被取消终结之时复用节点已全部被丢弃
            probe.emplace(p.submit([] { return 0; }));
            queued.store(true, std::memory_order_release);
            while (!release.load(std::memory_order_acquire)) {
                std::this_thread::yield(); // 卡住唯一 worker, 嵌套任务滞留队列
            }
        });

        while (!queued.load(std::memory_order_acquire)) {
        }
        REQUIRE(probe.has_value());
        std::jthread killer([&p] { p.shutdown(shutdown_policy::discard); });
        auto r = probe->get();
        release.store(true, std::memory_order_release);
        killer.join();
        REQUIRE(!r.has_value());
        CHECK(is_cancelled(r.error()));
    }

    // 回归: 闭包构建失败(实参拷贝抛 bad_alloc)须报 out_of_memory 且池保持可用.
    // 节点在"闭包构建成功"之后才被取出; 若先取后再构建, 每次失败即永久
    // 漏掉一个 128B 节点(计数分配器实测每次失败净增 +1), 且反复失败会抽干
    // 全局空闲节点池. ASan 构建另行覆盖"半成品节点"的误接行为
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

    TEST_CASE("shutdown_idempotent") {
        pool p({.threads = 2});
        p.execute([]() noexcept {});
        p.shutdown();
        p.shutdown(shutdown_policy::discard);
        p.shutdown(shutdown_policy::drain);
        CHECK(!p.running());
    }

    // 回归: submit 在"读停止标志 -> 入队"之间存在窗口; 若 shutdown 的排空恰在
    // 两者之间完成, 节点会滞留队列且 pending 永不归零, 之后一切 wait 都将悬挂
    TEST_CASE("shutdown_discard_race_with_submit_no_hang") {
        constexpr int rounds = 8;
        for (int r = 0; r < rounds; ++r) {
            pool p({.threads = 4});
            std::atomic<bool> stop_submitter{false};

            std::jthread submitter([&] {
                while (!stop_submitter.load(std::memory_order_acquire)) {
                    p.execute([]() noexcept {});
                }
            });

            std::this_thread::sleep_for(20ms);
            p.shutdown(shutdown_policy::discard);
            stop_submitter.store(true, std::memory_order_release);
            submitter.join();

            CHECK(p.wait_for(5s)); // 滞留节点会让此处的超时必然失败
        }
    }

    // 回归: shutdown(drain) 与并发提交之间有三条须守住的挂死窗口 -
    //   1. 提交被拒时裸减 pending 而不推进空闲代际, 挂在 idle_gen_ 上的
    //      wait() 等不到唤醒
    //   2. worker 以 stopping_ 为退出判据, 会在 drain 的 wait() 期间集体离场,
    //      而"已越过拒绝检查"的在途提交随后才落队 -> pending 永不归零
    //   3. worker 先检查退出条件再读 wake_gen_, 若两者之间恰好发生置位+递增,
    //      wait(g) 将永久阻塞 -> workers_.clear() 的 join 挂死
    //
    // 本用例按 1 与 2 的窗口定规模, 二者稳定复现. 路径 3 的窗口只有相邻两条
    // load 指令, 实测需上万轮才偶发一次(1200 轮检出率约 1/9), 靠堆轮数不划算 -
    // 其正确性由 worker_main 中"代际先于判据读取"的协议注释与推导保证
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
            pool p({.threads = 2});
            std::atomic<bool> go{false};
            std::vector<std::jthread> prods;
            prods.reserve(producers);
            for (int i = 0; i < producers; ++i) {
                prods.emplace_back([&p, &go] {
                    while (!go.load(std::memory_order_acquire)) {
                    }
                    for (int k = 0; k < 256; ++k) {
                        p.execute([]() noexcept {});
                    }
                });
            }
            go.store(true, std::memory_order_release);
            std::this_thread::sleep_for(20us); // 让提交进入在途状态

            p.shutdown(shutdown_policy::drain); // 返回即证明未挂死
            prods.clear();
            if (!p.running()) {
                ++completed;
            }
        }
        CHECK(completed == rounds);
    }

    // 回归(活锁): 只要任何线程还在持续尝试提交(哪怕全部被拒),
    // shutdown(drain) 就必须仍能返回. 若被拒提交也瞬时抬高 pending_,
    // 收敛条件会被无限重置, 生产者与 shutdown 互等
    TEST_CASE("shutdown_returns_while_producers_keep_retrying") {
        tu::deadlock_watchdog wd(30s, "shutdown_returns_while_producers_keep_retrying");
        pool p({.threads = 2});
        std::atomic<bool> stop{false};
        std::jthread prod([&] {
            while (!stop.load(std::memory_order_acquire)) {
                p.execute([]() noexcept {}); // 被拒也继续重试
            }
        });
        std::this_thread::sleep_for(2ms); // 让重试流稳定运转

        p.shutdown(shutdown_policy::drain); // 返回即证明活锁已消除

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
        pool p({.threads = 8});
        tu::gate started;
        std::atomic<bool> finish{false};
        std::atomic<int> children{0};
        const std::array<int, 8> roots{};
        auto parents = p.submit_each(roots, [&](int) {
            started.arrived.fetch_add(1, std::memory_order_release);
            while (!started.open.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            // 父任务在扫描顺序的首个 worker, 子任务由后面的 worker 完成.
            if (detail::tls_worker != 0) {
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
        pool p({.threads = 1});
        tu::gate gate;
        gate.block_all(p, 1);
        std::atomic<int> completed{0};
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
        basic_pool<priority> p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        std::mutex m;
        std::vector<int> order;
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
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);

        std::atomic<int> body_ran{0};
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
        pool p({.threads = 2});
        std::atomic<bool> started{false};
        auto t = p.submit([&started](std::stop_token tok) {
            started.store(true, std::memory_order_release);
            int spins = 0;
            while (!tok.stop_requested()) {
                ++spins;
                std::this_thread::sleep_for(1ms);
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
        basic_pool<cancellable> p({.threads = 2});
        std::atomic<bool> started{false};
        std::atomic<bool> observed_stop{false};
        auto src = p.execute([&started, &observed_stop](std::stop_token tok) noexcept {
            started.store(true, std::memory_order_release);
            while (!tok.stop_requested()) {
                std::this_thread::sleep_for(1ms);
            }
            observed_stop.store(true, std::memory_order_release);
        });
        REQUIRE(src.has_value());
        while (!started.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        src->request_stop();
        p.wait();
        CHECK(observed_stop.load());
    }

    // 回归: 泛型 callable 对普通/可取消两条 execute 路径皆可行(须消歧).
    // 消歧规则: 无 token 也可调用的归普通重载; 必须 token 的归可取消重载
    TEST_CASE("execute_overload_disambiguation_on_generic_callable") {
        basic_pool<cancellable> p({.threads = 1});

        // [](auto&&...) 无 token 也可调用 -> 普通重载, 返回 void 通道
        auto plain = p.execute([](auto&&...) noexcept {});
        REQUIRE(plain.has_value());

        // 首参固定 std::stop_token, 无 token 不可调用 -> 可取消重载
        std::atomic<bool> ran{false};
        auto src = p.execute([&ran](std::stop_token) noexcept { ran.store(true); });
        REQUIRE(src.has_value());
        p.wait();
        CHECK(ran.load());

        // 编译期侧证(经泛型 lambda 制造依赖上下文): 不可调用对象在
        // 重载处即被拒, 错误发生在调用点而非 submit_result_t 深处
        CHECK([]<typename PoolT>(PoolT&) constexpr {
            return !requires { std::declval<PoolT&>().submit(42); };
        }(p));
        CHECK([]<typename PoolT>(PoolT&) constexpr {
            return !requires { std::declval<PoolT&>().execute(42); };
        }(p));
    }

    TEST_CASE("uncancelled_token_task_completes_normally") {
        pool p({.threads = 2});
        auto t = p.submit([](std::stop_token tok) { return tok.stop_requested() ? -1 : 123; });
        CHECK(t.get().value_or(-1) == 123);
    }

    // trace 钩子

    TEST_CASE("trace_three_phases_and_worker_attribution") {
        struct record {
            std::uint64_t id;
            task_phase phase;
            task_outcome outcome;
            std::size_t worker;
        };
        std::mutex m;
        std::vector<record> events;
        auto sink = [&m, &events](trace_event e) noexcept {
            std::scoped_lock lk(m);
            events.push_back({e.id, e.phase, e.outcome, e.worker});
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
        int enq = 0, beg = 0, end = 0;
        for (const auto& e : events) {
            enq += e.phase == task_phase::enqueue;
            beg += e.phase == task_phase::begin;
            end += e.phase == task_phase::end;
            if (e.phase == task_phase::end) {
                CHECK(e.outcome == task_outcome::completed);
            }
            // 归因: enqueue 发生在提交线程上(哨兵 no_worker), begin/end
            // 必来自池内 worker
            if (e.phase == task_phase::enqueue) {
                CHECK(e.worker == no_worker);
            } else {
                CHECK(e.worker < std::size_t{2});
            }
        }
        CHECK(enq == 1);
        CHECK(beg == 1);
        CHECK(end == 1);
    }

    // 回归: on_enqueue 须先于同一任务的 on_begin 触发(旧实现在入队并唤醒
    // 之后才触发, 约六分之一的任务先被观测到 begin); 嵌套提交的 enqueue
    // 发生在 worker 上, 须归因到该 worker 而非 no_worker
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
        static_cast<void>(t.get());
        p.wait();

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
        static_cast<void>(t.get());
        p.wait();

        std::scoped_lock lk(m);
        bool saw_failed = false;
        for (auto o : ends) {
            saw_failed |= (o == task_outcome::failed);
        }
        CHECK(saw_failed);
    }

    // 特性标签组合

    TEST_CASE("worker_cap_static_storage_clamps_threads") {
        basic_pool<worker_cap<1>> p; // threads = 0 -> hardware_concurrency, 收紧到 1
        CHECK(p.thread_count() == std::size_t{1});

        std::atomic<int> n{0};
        for (int i = 0; i < 100; ++i) {
            p.execute([&n]() noexcept { n.fetch_add(1, std::memory_order_relaxed); });
        }
        p.wait();
        CHECK(n.load() == 100);
    }

    TEST_CASE("all_flags_combined") {
        basic_pool<priority, cancellable, trace,
                   worker_cap<8>>
            p({.threads = 3});
        CHECK(p.thread_count() == std::size_t{3});

        auto t = p.submit(task_priority::high, [] { return 77; });
        CHECK(t.get().value_or(-1) == 77);
    }

    // 工作窃取与压力

    TEST_CASE("nested_submit_from_worker") {
        pool p({.threads = 4});
        std::atomic<int> total{0};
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
        pool p({.threads = 4});
        std::atomic<int> leaves{0};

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
        pool p({.threads = 4});
        std::atomic<int> total{0};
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
        pool p({.threads = 4});
        constexpr std::size_t each = 4096;
        std::vector<std::atomic<int>> visits(4 * each);
        std::vector<std::jthread> producers;
        for (std::size_t producer = 0; producer < 4; ++producer) {
            producers.emplace_back([&, producer] {
                // 固定分片数允许线程号碰撞; 强制四个存活线程使用同一合法槽位.
                detail::g_cell_seq.fetch_add(1, std::memory_order_seq_cst);
                detail::tls_external_cell = 0;
                for (std::size_t i = 0; i < each; ++i) {
                    const std::size_t index = producer * each + i;
                    if (!p.execute([&, index]() noexcept { visits[index].fetch_add(1); })) {
                        std::abort();
                    }
                }
            });
        }

        producers.clear();
        p.wait();

        CHECK(std::ranges::all_of(visits, [](const auto& count) { return count.load() == 1; }));
    }

    // 全局环缺省容量 65536/层, 提交超量后溢出链接管, 任何时刻都不丢任务
    TEST_CASE("global_queue_overflow_no_loss") {
        constexpr std::size_t n = 2 * detail::queue_cap_default_global;
        pool p({.threads = 2});
        tu::gate g;
        g.block_all(p, 2);

        std::atomic<std::size_t> done{0};
        std::jthread releaser([&g] { // 生产者可能背压, 由旁路线程放行闸门
            std::this_thread::sleep_for(80ms);
            g.release();
        });

        std::size_t accepted = 0;
        for (std::size_t i = 0; i < n; ++i) {
            if (p.execute([&done]() noexcept { done.fetch_add(1, std::memory_order_relaxed); })) {
                ++accepted;
            }
        }
        p.wait();
        CHECK(accepted == n);
        CHECK(done.load() == n);
    }

    // queue_cap 标签: 把两级容量都压到最小, 大批量提交几乎全程走溢出链,
    // 仍须一个不丢(正确性不依赖容量, 容量只影响快路径占比与内存)
    // 容量合法性由标签类型约束: 0 不得被当作"未提供"而静默替换为缺省值
    template <std::size_t G, std::size_t L>
    concept valid_queue_cap = requires { typename detail::queue_cap_flag<G, L>; };
    template <std::size_t N>
    concept valid_worker_cap = requires { typename detail::worker_cap_flag<N>; };
    static_assert(valid_queue_cap<2, 2> && valid_queue_cap<65536, 256>);
    static_assert(!valid_queue_cap<0, 0> && !valid_queue_cap<0, 256> && !valid_queue_cap<24, 256>);
    static_assert(valid_worker_cap<1> && !valid_worker_cap<0>);

    TEST_CASE("queue_cap_tiny_capacities_no_loss") {
        basic_pool<queue_cap<8, 2>> p({.threads = 2});
        constexpr int n = 5000;
        tu::gate g;
        g.block_all(p, 2);

        std::atomic<int> done{0};
        std::jthread releaser([&g] {
            std::this_thread::sleep_for(80ms);
            g.release();
        });

        int accepted = 0;
        for (int i = 0; i < n; ++i) {
            if (p.execute([&done]() noexcept { done.fetch_add(1, std::memory_order_relaxed); })) {
                ++accepted;
            }
        }
        p.wait();
        CHECK(accepted == n);
        CHECK(done.load() == n);
    }

    // 本地 deque 容量 2: worker 内嵌套提交溢出本地后落入全局, 不丢不拒
    TEST_CASE("queue_cap_local_overflow_falls_to_global") {
        basic_pool<queue_cap<1024, 2>> p({.threads = 1});
        std::atomic<int> done{0};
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
        pool p({.threads = 2, .spin_budget = 0us});
        constexpr int n = 2000;
        std::atomic<int> done{0};
        for (int i = 0; i < n; ++i) {
            p.execute([&done]() noexcept {
                done.fetch_add(1, std::memory_order_relaxed);
            });
        }
        p.wait();
        CHECK(done.load() == n);
    }

    // 自旋预算可放大: 稀疏流量下仍正确(睡得更晚不改变协议)
    TEST_CASE("spin_budget_explicit_large") {
        pool p({.threads = 2, .spin_budget = 5ms});
        std::atomic<int> done{0};
        for (int i = 0; i < 100; ++i) {
            p.execute([&done]() noexcept {
                done.fetch_add(1, std::memory_order_relaxed);
            });
        }
        p.wait();
        CHECK(done.load() == 100);
    }

    // 稀疏提交: 间隔大于自旋预算, 每轮 worker 都在熟睡, 唤醒全靠生产者的
    // 登记复查协议. 分别覆盖"全睡"(预算 0)与"有自旋者"(默认预算)两条路径
    TEST_CASE("sparse_submissions_never_lose_wakeup") {
        constexpr int n = 100;
        for (const auto budget : {0us, 64us}) {
            pool p({.threads = 2, .spin_budget = budget});
            std::atomic<int> done{0};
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
        pool p({.threads = 4, .spin_budget = 0us});
        constexpr int n = 4;
        std::atomic<int> arrived{0};
        std::atomic<int> done{0};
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

    // drain 放行 worker 内嵌套提交: 闸门挡住全部 worker, 树整体在
    // stopping_ 之后展开 -> 每一次嵌套派生都走放行路径, 全部叶子须完成
    TEST_CASE("shutdown_drain_completes_nested_fork_join_tree") {
        pool p({.threads = 2});
        tu::gate g;
        g.block_all(p, 2);
        tu::deadlock_watchdog wd(30s, "shutdown_drain_completes_nested_fork_join_tree");

        std::atomic<int> leaves{0};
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
        while (p.running()) { // 等到 stopping_ 置位, 此时树仍被闸门挡着
            std::this_thread::yield();
        }
        g.release(); // 整棵树在停止状态下派生并完成
        shut.join();
        CHECK(leaves.load() == 1024);
    }

    // 同一窗口内外部提交仍须被拒: 放行只属于 worker 内的嵌套派生
    TEST_CASE("drain_rejects_external_but_allows_worker_nested") {
        pool p({.threads = 1});
        tu::gate g;
        g.block_all(p, 1);
        tu::deadlock_watchdog wd(30s, "drain_rejects_external_but_allows_worker_nested");

        std::atomic<bool> nested_ok{false};
        // root 排在闸门之后: 运行时池已处于 stopping 状态
        p.execute([&p, &nested_ok]() noexcept {
            nested_ok.store(p.execute([]() noexcept {}).has_value(),
                            std::memory_order_relaxed);
        });

        std::jthread shut([&p] { p.shutdown(shutdown_policy::drain); });
        while (p.running()) { // 等到 stopping_ 置位, 此时 root 仍被闸门挡着
            std::this_thread::yield();
        }
        CHECK(!p.execute([]() noexcept {}).has_value()); // 外部提交被拒
        g.release();
        shut.join();
        CHECK(nested_ok.load()); // worker 内嵌套提交被放行
    }

    TEST_CASE("single_worker_preserves_fifo_order") {
        pool p({.threads = 1});
        std::vector<int> order;
        for (int i = 0; i < 100; ++i) {
            p.execute([&order, i]() noexcept { order.push_back(i); }); // 单 worker 免锁
        }
        p.wait();

        REQUIRE(order.size() == 100);
        bool sorted = true;
        for (int i = 0; i < 100; ++i) {
            sorted &= (order[static_cast<std::size_t>(i)] == i);
        }
        CHECK(sorted);
    }

    // 回归: 空闲节点缓存必须设上限. 无上限时外部线程持续提交会让每 worker 的
    // 缓存随累计任务数单调增长(节点归还进执行者的缓存, 外部生产者永远不取).
    // Linux-only 粗粒度冒烟: 百万次外部 execute 后 RSS 增量须低于宽松上界.
    // ASan 构建跳过: quarantine 把已归还内存滞留计费, RSS 不再反映真实滞留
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
            // 无上限缓存实测: 4 worker x 百万任务滞留约 120+ MiB(每节点 128B);
            // 上界 64 MiB 距满额缓存(4 x 128 KiB)与分配器噪声均有充分裕量
            CHECK(delta_mb < 64);
        }
#endif
    }

    TEST_CASE("fork_join_work_first_recursive_sum") {
        pool p({.threads = 4});
        constexpr std::size_t n = 1uz << 16;
        std::atomic<long> sum{0};
        auto go = [&](auto&& self, std::size_t lo, std::size_t hi) -> void {
            if (hi - lo == 1) {
                sum.fetch_add(static_cast<long>(lo), std::memory_order_relaxed);
                return;
            }
            const std::size_t mid = lo + (hi - lo) / 2;
            p.fork_join([&, lo, mid]() noexcept { self(self, lo, mid); },
                            [&, lo = mid, mid = hi]() noexcept { self(self, lo, mid); });
        };
        go(go, 0, n);
        p.wait();
        CHECK(sum.load() == n * (n - 1) / 2);
    }

    TEST_CASE("fork_join_inline_branch_runs_on_calling_thread") {
        pool p({.threads = 2});
        std::atomic<bool> submitted_ran{false};
        std::thread::id inline_id{};
        p.fork_join([&]() noexcept { submitted_ran.store(true); },
                                      [&] { inline_id = std::this_thread::get_id(); });
        CHECK(inline_id == std::this_thread::get_id());
        p.wait();
        CHECK(submitted_ran.load());
    }

    // 内联分支的异常按直接调用语义传播: 连 bad_alloc 也不折成提交失败
    TEST_CASE("fork_join_inline_branch_exception_propagates_unchanged") {
        pool p({.threads = 2});
        std::atomic<bool> forked{false};
        CHECK_THROWS_AS(p.fork_join(
                            [&]() noexcept { forked.store(true, std::memory_order_relaxed); },
                            [] { throw std::bad_alloc{}; }),
                        std::bad_alloc);
        p.wait();
        CHECK(forked.load());
    }

    TEST_CASE("fork_join_on_stopped_pool_returns_stopped_and_skips_inline") {
        pool p({.threads = 2});
        p.shutdown(shutdown_policy::discard);
        bool inline_ran = false;
        auto r = p.fork_join([]() noexcept {}, [&] { inline_ran = true; });
        REQUIRE(!r);
        CHECK(r.error() == submit_error::stopped);
        CHECK(!inline_ran);
    }

    // 全池等待的两条性质(worker 记账为单写者存储, 唤醒由取活落空的 worker 通告)

    // wait() 返回即整棵派生树完成: 子任务的登记不带闸门复查, 靠"父任务未完成
    // 则池不空"的不变式传递. 任何一轮提前返回都会在计数上露出来
    TEST_CASE("wait_covers_every_nested_descendant") {
        for (const std::size_t threads : {1uz, 2uz, 4uz, 8uz}) {
            for (const auto budget : {0us, 64us}) {
                pool p({.threads = threads, .spin_budget = budget});
                constexpr int depth = 9; // 每轮 2^9 个叶子
                std::atomic<int> leaves{0};
                auto go = [&](auto&& self, int d) noexcept -> void {
                    if (d == 0) {
                        leaves.fetch_add(1, std::memory_order_relaxed);
                        return;
                    }
                    p.fork_join([&, d]() noexcept { self(self, d - 1); },
                                [&, d]() noexcept { self(self, d - 1); });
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

    // 多个 worker 几乎同时收工时, wait() 也须紧跟最后一次完成返回, 而不是等到
    // 某个 worker 耗尽自旋预算入睡前才被通告. 预算取 2s 把两种行为拉开量级
    TEST_CASE("wait_wakes_promptly_when_workers_finish_together") {
        tu::deadlock_watchdog dog(60s, "wait_wakes_promptly_when_workers_finish_together");
        constexpr std::size_t workers = 4;
        pool p({.threads = workers, .spin_budget = 2s});
        for (int round = 0; round < 10; ++round) {
            std::atomic<std::size_t> done{0};
            for (std::size_t i = 0; i < workers; ++i) {
                REQUIRE(p.execute([&done]() noexcept {
                    std::this_thread::sleep_for(2ms);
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
        pool p({.threads = 3});
        for (int round = 0; round < 50; ++round) {
            std::atomic<int> ran{0};
            tu::gate g;
            g.block_all(p, 3);
            for (int i = 0; i < 64; ++i) {
                REQUIRE(
                    p.execute([&ran]() noexcept { ran.fetch_add(1, std::memory_order_relaxed); }));
            }
            std::atomic<int> returned{0};
            {
                std::vector<std::jthread> waiters;
                for (int i = 0; i < 4; ++i) {
                    waiters.emplace_back([&] {
                        p.wait();
                        // 返回时排队任务必已全部执行
                        if (ran.load(std::memory_order_relaxed) == 64) {
                            returned.fetch_add(1, std::memory_order_relaxed);
                        }
                    });
                }
                std::this_thread::sleep_for(200us); // 让等待者挂上去
                g.release();
            }
            REQUIRE(returned.load() == 4);
        }
    }

    // 关闭排空期间在途任务才收工: 排空方挂在空闲代际上, 由收工的 worker 通告
    TEST_CASE("shutdown_discard_waits_for_running_task_then_returns") {
        tu::deadlock_watchdog dog(60s, "shutdown_discard_waits_for_running_task_then_returns");
        for (int round = 0; round < 20; ++round) {
            pool p({.threads = 2, .spin_budget = 0us});
            std::atomic<bool> started{false};
            std::atomic<bool> finished{false};
            REQUIRE(p.execute([&]() noexcept {
                started.store(true, std::memory_order_release);
                std::this_thread::sleep_for(3ms);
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

    // 持续输入不能阻止另一个输入线程领取其任务结果.
    TEST_CASE("continuous_input_does_not_starve_independent_results") {
        tu::deadlock_watchdog watchdog(30s, "continuous_input_does_not_starve_independent_results");
        std::atomic<std::size_t> completed{0};
        std::atomic<bool> filled{false};
        pool p({.threads = 1});
        tu::gate gate;
        gate.block_all(p, 1);
        std::jthread stream([&](std::stop_token stop) {
            detail::g_cell_seq.fetch_add(2, std::memory_order_seq_cst);
            detail::tls_external_cell = 0;
            constexpr std::size_t window = 1024;
            std::size_t issued = 0;
            while (!stop.stop_requested()) {
                if (issued - completed.load(std::memory_order_acquire) >= window) {
                    std::this_thread::yield();
                    continue;
                }
                if (!p.execute([&completed]() noexcept {
                        std::this_thread::sleep_for(20us);
                        completed.fetch_add(1, std::memory_order_release);
                    })) {
                    std::abort();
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
            std::jthread submitter([&] {
                detail::g_cell_seq.fetch_add(2, std::memory_order_seq_cst);
                detail::tls_external_cell = 1;
                checkpoint = p.submit([] { return 42; });
            });
        }
        gate.release();
        REQUIRE(checkpoint.get().value_or(0) == 42);
        stream.request_stop();
        stream.join();
        p.shutdown(shutdown_policy::discard);
    }
}
