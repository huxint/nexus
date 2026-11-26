// stdexec (P2300) scheduler 集成测试: 独立目标, 经 -DWITH_STDEXEC=ON 启用
#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include "utils.hpp"
#include <doctest/doctest.h>

#include <nexus/nexus.hpp>
#include <nexus/execution.hpp>

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <exception>
#include <latch>
#include <optional>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <utility>

using namespace huxint::nexus;
using namespace std::chrono_literals;

TEST_SUITE("huxint::nexus.stdexec") {

    static_assert(stdexec::scheduler<ex::pool_scheduler<pool>>);

    TEST_CASE("schedule_then_sync_wait") {
        pool p({.threads = 2});
        auto sched = ex::as_scheduler(p);
        const auto main_tid = std::this_thread::get_id();
        std::thread::id exec_tid{};

        auto [val] = stdexec::sync_wait(stdexec::schedule(sched) | stdexec::then([&] {
                                            exec_tid = std::this_thread::get_id();
                                            return 42;
                                        }))
                         .value();
        CHECK(val == 42);
        CHECK(exec_tid != std::thread::id{});
        CHECK(exec_tid != main_tid);
    }

    TEST_CASE("when_all_branches_overlap") {
        tu::deadlock_watchdog wd(10s, "when_all_branches_overlap");
        pool p({.threads = 2});
        auto sched = ex::as_scheduler(p);

        std::barrier sync_point{2};
        std::atomic<int> hits{0};
        std::thread::id tid_a{};
        std::thread::id tid_b{};

        auto [a, b] = stdexec::sync_wait(stdexec::when_all(
                                             stdexec::schedule(sched) | stdexec::then([&] {
                                                 tid_a = std::this_thread::get_id();
                                                 hits.fetch_add(1, std::memory_order_relaxed);
                                                 sync_point.arrive_and_wait();
                                                 return 10;
                                             }),
                                             stdexec::schedule(sched) | stdexec::then([&] {
                                                 tid_b = std::this_thread::get_id();
                                                 hits.fetch_add(1, std::memory_order_relaxed);
                                                 sync_point.arrive_and_wait();
                                                 return 32;
                                             })))
                          .value();
        CHECK(a == 10);
        CHECK(b == 32);
        CHECK(hits.load() == 2);
        CHECK(tid_a != tid_b);
    }

    TEST_CASE("exception_propagates_as_error") {
        pool p({.threads = 2});
        auto sched = ex::as_scheduler(p);

        CHECK_THROWS_WITH_AS(
            static_cast<void>(stdexec::sync_wait(
                stdexec::schedule(sched) | stdexec::then([]() -> int {
                    throw std::runtime_error("boom");
                }))),
            "boom", std::runtime_error);
    }

    TEST_CASE("stopped_pool_completes_as_stopped") {
        pool p({.threads = 2});
        auto sched = ex::as_scheduler(p);
        p.shutdown();

        std::atomic<bool> then_ran{false};
        auto r = stdexec::sync_wait(stdexec::schedule(sched) | stdexec::then([&] {
                                        then_ran.store(true, std::memory_order_relaxed);
                                        return 1;
                                    }));
        CHECK_FALSE(r.has_value());
        CHECK_FALSE(then_ran.load());
    }

    TEST_CASE("queued_schedule_completes_as_stopped_on_discard") {
        tu::deadlock_watchdog wd(10s, "queued_schedule_completes_as_stopped_on_discard");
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

        auto sched = ex::as_scheduler(p);
        std::atomic<bool> then_ran{false};
        std::optional<std::tuple<int>> result = std::tuple{99};
        std::jthread waiter([&] {
            result = stdexec::sync_wait(stdexec::schedule(sched) | stdexec::then([&] {
                                            then_ran.store(true, std::memory_order_relaxed);
                                            return 1;
                                        }));
        });
        while (enqueued.load(std::memory_order_acquire) != 1) {
            std::this_thread::yield();
        }

        std::jthread closer([&] { p.shutdown(shutdown_policy::discard); });
        while (p.running() || cancelled.load(std::memory_order_acquire) != 1) {
            std::this_thread::yield();
        }
        occupied.release();
        waiter.join();
        closer.join();

        CHECK(result == std::nullopt);
        CHECK_FALSE(then_ran.load());
    }

    TEST_CASE("chained_continuations_execute_on_pool") {
        pool p({.threads = 2});
        auto sched = ex::as_scheduler(p);
        const auto main_tid = std::this_thread::get_id();
        std::array<std::thread::id, 3> tids{};

        auto [v] = stdexec::sync_wait(stdexec::schedule(sched)
                                      | stdexec::then([&] {
                                            tids[0] = std::this_thread::get_id();
                                            return 1;
                                        })
                                      | stdexec::then([&](int x) {
                                            tids[1] = std::this_thread::get_id();
                                            return x * 10;
                                        })
                                      | stdexec::then([&](int x) {
                                            tids[2] = std::this_thread::get_id();
                                            return x + 5;
                                        }))
                       .value();
        CHECK(v == 15);
        for (const auto& tid : tids) {
            CHECK(tid != std::thread::id{});
            CHECK(tid != main_tid);
        }
    }

    TEST_CASE("scheduler_equality_follows_pool_identity") {
        pool a({.threads = 1});
        pool b({.threads = 1});
        auto sa = ex::as_scheduler(a);
        auto sb = ex::as_scheduler(b);
        CHECK(sa == ex::as_scheduler(a));
        CHECK(sa != sb);
    }

    TEST_CASE("completion_scheduler_and_pool_constraint") {
        static_assert([]<typename T>() consteval {
            return !requires(T x) { ex::as_scheduler(x); } &&
                   !requires { typename ex::pool_scheduler<T>; };
        }.template operator()<int>());

        pool p({.threads = 1});
        auto sched = ex::as_scheduler(p);
        auto snd = stdexec::schedule(sched);
        CHECK(stdexec::get_completion_scheduler<stdexec::set_value_t>(stdexec::get_env(snd)) ==
              sched);
    }

    TEST_CASE("connect_accepts_lvalue_receiver_and_honours_stop_token") {
        tu::deadlock_watchdog wd(10s, "connect_accepts_lvalue_receiver_and_honours_stop_token");

        struct probe_receiver {
            using receiver_concept = stdexec::receiver_t;

            stdexec::inplace_stop_token token;
            std::atomic<int>* values;
            std::atomic<int>* stopped;
            std::atomic<int>* errors;
            std::latch* done;

            void set_value() && noexcept {
                values->fetch_add(1, std::memory_order_relaxed);
                done->count_down();
            }
            void set_error(std::exception_ptr) && noexcept {
                errors->fetch_add(1, std::memory_order_relaxed);
                done->count_down();
            }
            void set_stopped() && noexcept {
                stopped->fetch_add(1, std::memory_order_relaxed);
                done->count_down();
            }
            auto get_env() const noexcept {
                return stdexec::env{stdexec::prop{stdexec::get_stop_token, token}};
            }
        };

        std::atomic<std::size_t> enqueued{0};
        trace_hooks hooks;
        hooks.on_enqueue = [&](trace_event) noexcept {
            enqueued.fetch_add(1, std::memory_order_release);
        };
        basic_pool<trace> p({.threads = 1, .hooks = std::move(hooks)});
        auto sched = ex::as_scheduler(p);
        auto snd = stdexec::schedule(sched);

        std::atomic<int> values{0};
        std::atomic<int> stopped{0};
        std::atomic<int> errors{0};

        // 1. start() 前已请求停止: 不入队, 直接以 set_stopped 完成
        {
            stdexec::inplace_stop_source src;
            src.request_stop();
            std::latch done{1};
            probe_receiver rcvr{src.get_token(), &values, &stopped, &errors, &done};
            auto op = stdexec::connect(snd, rcvr);
            stdexec::start(op);
            done.wait();
            CHECK(enqueued.load(std::memory_order_acquire) == 0);
            CHECK(stopped.load() == 1);
            CHECK(values.load() == 0);
            CHECK(errors.load() == 0);
        }

        // 2. 入队排队期间请求停止: worker 开跑前复查 stop_token 并以 set_stopped 完成
        {
            tu::gate occupied;
            occupied.block_all(p, 1);
            enqueued.store(0, std::memory_order_relaxed);

            stdexec::inplace_stop_source src;
            std::latch done{1};
            probe_receiver rcvr{src.get_token(), &values, &stopped, &errors, &done};
            auto op = stdexec::connect(snd, rcvr);
            stdexec::start(op);
            while (enqueued.load(std::memory_order_acquire) != 1) {
                std::this_thread::yield();
            }
            src.request_stop();
            occupied.release();
            done.wait();

            CHECK(stopped.load() == 2);
            CHECK(values.load() == 0);
            CHECK(errors.load() == 0);
        }

        // 3. 左值 receiver 正常连接并在池上完成 set_value
        {
            stdexec::inplace_stop_source src;
            std::latch done{1};
            probe_receiver rcvr{src.get_token(), &values, &stopped, &errors, &done};
            auto op = stdexec::connect(snd, rcvr);
            stdexec::start(op);
            done.wait();

            CHECK(values.load() == 1);
            CHECK(stopped.load() == 2);
            CHECK(errors.load() == 0);
        }
    }
}
