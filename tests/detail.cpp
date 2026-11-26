#include <nexus/detail/chase_lev.hpp>
#include <nexus/detail/global_queue.hpp>
#include <nexus/detail/mpmc_ring.hpp>
#include <nexus/detail/node_cache.hpp>
#include <nexus/detail/sbo_function.hpp>
#include <doctest/doctest.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <vector>

using namespace huxint::nexus::detail;

// 概念探测: 约束不满足 => 替换失败 => false. 用于容量约束的否定测试
template <typename T, std::size_t C>
concept ring_ok = requires { typename mpmc_ring<T, C>; };
template <typename T, std::size_t C>
concept deque_ok = requires { typename chase_lev_deque<T, C>; };

TEST_SUITE("huxint::nexus.detail") {

    // 回归: 手写 (C & (C-1)) == 0 在 C == 0 时为真 -> 零容量会被放行,
    // mask = -1 + 零长数组即 UB. has_single_bit 天然拒绝 0 与非两的幂
    TEST_CASE("capacity_constraints_reject_zero_and_non_pow2") {
        static_assert(!ring_ok<int*, 0>);
        static_assert(!ring_ok<int*, 3>);
        static_assert(!ring_ok<int*, 1>);
        static_assert(ring_ok<int*, 2>);
        static_assert(ring_ok<int*, 8>);

        static_assert(!deque_ok<int*, 0>);
        static_assert(!deque_ok<int*, 1>); // deque 还要求 >= 2
        static_assert(!deque_ok<int*, 6>);
        static_assert(deque_ok<int*, 2>);
        static_assert(deque_ok<int*, 8>);
    }

    // 校验回收到的指针集合恰好覆盖 storage 的每个元素一次
    bool exactly_once(const std::vector<int*>& got, const std::vector<int>& storage,
                      std::size_t expected_total) {
        if (got.size() != expected_total) {
            return false;
        }
        std::vector<char> seen(storage.size(), 0);
        for (int* p : got) {
            const auto i = static_cast<std::size_t>(p - storage.data());
            if (i >= storage.size() || seen[i]) {
                return false;
            }
            seen[i] = 1;
        }
        return true;
    }

    TEST_CASE("chase_lev_owner_lifo_and_empty") {
        chase_lev_deque<int*, 8> dq;
        std::array<int, 3> a{1, 2, 3};

        CHECK(dq.pop() == nullptr);
        CHECK(dq.steal() == nullptr);

        CHECK(dq.push(&a[0]));
        CHECK(dq.push(&a[1]));
        CHECK(dq.push(&a[2]));
        CHECK(dq.size_approx() == std::size_t{3});

        CHECK(dq.pop() == &a[2]); // 所有者端 LIFO
        CHECK(dq.pop() == &a[1]);
        CHECK(dq.pop() == &a[0]);
        CHECK(dq.pop() == nullptr);
    }

    TEST_CASE("chase_lev_stealer_fifo_and_empty") {
        chase_lev_deque<int*, 8> dq;
        std::array<int, 3> a{1, 2, 3};
        CHECK(dq.push(&a[0]));
        CHECK(dq.push(&a[1]));
        CHECK(dq.push(&a[2]));

        CHECK(dq.steal() == &a[0]); // 窃取端 FIFO
        CHECK(dq.steal() == &a[1]);
        CHECK(dq.steal() == &a[2]);
        CHECK(dq.steal() == nullptr);
    }

    TEST_CASE("chase_lev_full_rejects_push") {
        chase_lev_deque<int*, 2> dq;
        std::array<int, 3> a{1, 2, 3};
        CHECK(dq.push(&a[0]));
        CHECK(dq.push(&a[1]));
        CHECK(!dq.push(&a[2])); // 满则拒绝, 不覆盖
    }

    // 回归: steal 必须"先读槽、后 CAS"; 若顺序反了, 环形缓冲绕回时所有者的
    // push 会与窃取者的槽访问相撞, 表现为任务丢失或重复取出
    TEST_CASE("chase_lev_concurrent_no_loss_no_dup") {
        constexpr std::size_t total = 200000;
        constexpr int stealers = 3;

        chase_lev_deque<int*, 64> dq; // 刻意取小容量, 逼出高频绕回
        std::vector<int> storage(total);
        std::atomic<bool> done{false};

        std::vector<std::vector<int*>> harvest(stealers + 1);
        std::vector<std::jthread> ts;
        for (int s = 0; s < stealers; ++s) {
            ts.emplace_back([&, s] {
                auto& out = harvest[static_cast<std::size_t>(s) + 1];
                while (true) {
                    if (int* p = dq.steal()) {
                        out.push_back(p);
                        continue;
                    }
                    if (done.load(std::memory_order_acquire)) {
                        if (int* p = dq.steal()) { // done 之后再补一轮, 避免漏拿
                            out.push_back(p);
                            continue;
                        }
                        break;
                    }
                }
            });
        }

        auto& mine = harvest[0];
        for (std::size_t pushed = 0; pushed < total;) {
            if (dq.push(&storage[pushed])) {
                ++pushed;
                if ((pushed & 7u) == 0) { // 穿插所有者端 pop, 制造 pop/steal 竞争
                    if (int* p = dq.pop()) {
                        mine.push_back(p);
                    }
                }
            } else if (int* p = dq.pop()) { // 满则自消化
                mine.push_back(p);
            }
        }
        done.store(true, std::memory_order_release);
        while (int* p = dq.pop()) {
            mine.push_back(p);
        }
        ts.clear(); // join

        std::vector<int*> all;
        for (auto& v : harvest) {
            all.insert(all.end(), v.begin(), v.end());
        }
        CHECK(exactly_once(all, storage, total));
    }

    TEST_CASE("mpmc_ring_fifo_full_and_empty") {
        mpmc_ring<int*, 4> ring;
        std::array<int, 5> a{1, 2, 3, 4, 5};

        CHECK(ring.try_pop() == nullptr);
        for (int i = 0; i < 4; ++i) {
            CHECK(ring.try_push(&a[static_cast<std::size_t>(i)]));
        }
        CHECK(!ring.try_push(&a[4])); // 满

        for (int i = 0; i < 4; ++i) {
            CHECK(ring.try_pop() == &a[static_cast<std::size_t>(i)]); // FIFO
        }
        CHECK(ring.try_pop() == nullptr);
    }

    TEST_CASE("mpmc_ring_concurrent_no_loss_no_dup") {
        constexpr std::size_t per_producer = 40000;
        constexpr int producers = 4;
        constexpr int consumers = 4;
        constexpr std::size_t total = per_producer * producers;

        mpmc_ring<int*, 512> ring;
        std::vector<int> storage(total);
        std::atomic<std::size_t> consumed{0};

        std::vector<std::vector<int*>> harvest(consumers);
        std::vector<std::jthread> ps;
        for (int t = 0; t < producers; ++t) {
            ps.emplace_back([&, t] {
                const std::size_t base = static_cast<std::size_t>(t) * per_producer;
                for (std::size_t i = 0; i < per_producer; ++i) {
                    while (!ring.try_push(&storage[base + i])) {
                        std::this_thread::yield();
                    }
                }
            });
        }
        std::vector<std::jthread> cs;
        for (int t = 0; t < consumers; ++t) {
            cs.emplace_back([&, t] {
                auto& out = harvest[static_cast<std::size_t>(t)];
                std::array<int*, 8> batch;
                while (consumed.load(std::memory_order_acquire) < total) {
                    std::size_t count = 0;
                    if (t % 2 == 0) {
                        count = ring.try_pop_batch(batch);
                    } else if (int* p = ring.try_pop()) {
                        batch[0] = p;
                        count = 1;
                    }
                    if (count == 0) {
                        std::this_thread::yield();
                    } else {
                        out.insert(out.end(), batch.begin(), batch.begin() + count);
                        consumed.fetch_add(count, std::memory_order_release);
                    }
                }
            });
        }
        ps.clear();
        cs.clear();

        std::vector<int*> all;
        for (auto& v : harvest) {
            all.insert(all.end(), v.begin(), v.end());
        }
        CHECK(exactly_once(all, storage, total));
    }

    TEST_CASE("mpmc_ring_batch_preserves_fifo_across_wraparound") {
        mpmc_ring<int*, 4> ring;
        std::array<int, 5> values{1, 2, 3, 4, 5};
        REQUIRE(ring.try_push(&values[0]));
        REQUIRE(ring.try_push(&values[1]));
        REQUIRE(ring.try_push(&values[2]));
        std::array<int*, 2> first{};

        REQUIRE(ring.try_pop_batch(first) == 2);
        CHECK(first == std::array{&values[0], &values[1]});
        REQUIRE(ring.try_push(&values[3]));
        REQUIRE(ring.try_push(&values[4]));
        std::array<int*, 4> rest{};

        REQUIRE(ring.try_pop_batch(rest) == 3);
        CHECK(rest == std::array<int*, 4>{&values[2], &values[3], &values[4], nullptr});
        CHECK(ring.try_pop_batch(rest) == 0);
    }

    TEST_CASE("global_queue_batch_drains_overflow_in_order") {
        struct node {
            node* next = nullptr;
        };
        std::array<node, 8> nodes;
        global_queue<node, 2> queue;
        queue.push(&nodes[0]);
        queue.push(&nodes[1]);
        queue.push(&nodes[2]); // 环满, 链上已有单项提交
        nodes[3].next = &nodes[4];
        queue.push_list(&nodes[3], &nodes[4], 2);
        nodes[5].next = &nodes[6];
        queue.push_list(&nodes[5], &nodes[6], 2);
        queue.push(&nodes[7]);
        CHECK(queue.size_approx() == nodes.size());
        std::array<node*, 4> batch;
        std::vector<node*> received;

        while (const auto count = queue.pop_batch(batch)) {
            received.insert(received.end(), batch.begin(), batch.begin() + count);
        }

        REQUIRE(received.size() == nodes.size());
        for (std::size_t i = 0; i < nodes.size(); ++i) {
            CHECK(received[i] == &nodes[i]);
        }
        CHECK(queue.size_approx() == 0);
    }

    TEST_CASE("sbo_function_inplace_and_heap") {
        int witness = 0;
        sbo_function<64> small{[&witness] { witness = 1; }}; // 捕获一个引用 => 就地存储
        CHECK(static_cast<bool>(small));
        small();
        CHECK(witness == 1);

        // 超过 SBO 容量 => 走堆分配路径
        std::array<char, 256> bulk{};
        bulk[0] = 7;
        sbo_function<64> big{[&witness, bulk] { witness = bulk[0]; }};
        big();
        CHECK(witness == 7);

        big.reset();
        CHECK(!static_cast<bool>(big));

        sbo_function<64> empty;
        CHECK(!static_cast<bool>(empty));
    }

    // 调用实参原样转交可调用体(任务节点以 bool 区分执行与丢弃)
    TEST_CASE("sbo_function_forwards_call_arguments") {
        int seen = 0;
        sbo_function<64, void(bool)> fn{[&seen](bool run) { seen = run ? 1 : 2; }};
        fn(false);
        CHECK(seen == 2);
        fn(true);
        CHECK(seen == 1);
    }

    // reset 与析构必须销毁可调用体, 否则生命周期计数泄漏
    TEST_CASE("sbo_function_destroys_callable") {
        struct tracker {
            std::atomic<int>* live;
            explicit tracker(std::atomic<int>* c) : live(c) { live->fetch_add(1); }
            tracker(const tracker& o) : live(o.live) { live->fetch_add(1); }
            tracker(tracker&& o) noexcept : live(o.live) { live->fetch_add(1); }
            ~tracker() { live->fetch_sub(1); }
            void operator()() const noexcept {}
        };

        std::atomic<int> live{0};
        {
            sbo_function<64> a{tracker{&live}};
            sbo_function<64> b{tracker{&live}};
            CHECK(live.load() == 2);
            a.reset();
            CHECK(live.load() == 1);
        }
        CHECK(live.load() == 0);
    }

    // consume = 调用 + 析构: 就地与堆存储两种模式都在调用后析构并置空
    TEST_CASE("sbo_function_consume_invokes_then_destroys") {
        struct tracker {
            std::atomic<int>* live;
            int* seen;
            tracker(std::atomic<int>* c, int* s) : live(c), seen(s) { live->fetch_add(1); }
            tracker(const tracker& o) : live(o.live), seen(o.seen) { live->fetch_add(1); }
            ~tracker() { live->fetch_sub(1); }
            void operator()(bool run) const noexcept { *seen = run ? 1 : 2; }
        };
        struct big_tracker : tracker {
            using tracker::tracker;
            std::array<char, 256> bulk{};
        };

        std::atomic<int> live{0};
        int seen = 0;
        sbo_function<64, void(bool)> small{tracker{&live, &seen}};
        sbo_function<64, void(bool)> big{big_tracker{&live, &seen}};
        CHECK(live.load() == 2);

        small.consume(true);
        CHECK(seen == 1);
        CHECK(!small);
        CHECK(live.load() == 1);

        big.consume(false);
        CHECK(seen == 2);
        CHECK(!big);
        CHECK(live.load() == 0);
    }

    // 就地存放的准入看对齐: 缺省只保证指针对齐, 更强对齐的可调用体落堆;
    // 宿主兑现更强对齐(InplaceAlign)时才放宽. 两种存储下对象地址都满足其对齐
    TEST_CASE("sbo_function_respects_callable_alignment") {
        struct alignas(16) wide {
            double v[2]{};
            std::uintptr_t* seen;
            void operator()() const noexcept { *seen = reinterpret_cast<std::uintptr_t>(this); }
        };
        std::uintptr_t addr = 1;

        // 缺省对齐下限(指针): 16 字节对齐的可调用体不得就地存放
        sbo_function<64> heap{wide{{}, &addr}};
        heap();
        CHECK(addr % alignof(wide) == 0);
        auto lo = reinterpret_cast<std::uintptr_t>(&heap);
        CHECK((addr < lo || addr >= lo + sizeof(heap)));

        // 宿主把缓冲摆在 16 字节对齐处(对象起始 = 16n + 8): 就地存放
        struct alignas(16) host {
            void* pad = nullptr;
            sbo_function<64, void(), 16> fn;
        };
        static_assert((offsetof(host, fn) + sbo_function<64, void(), 16>::storage_offset) % 16 ==
                      0);
        host h;
        h.fn.emplace_with([&] { return wide{{}, &addr}; });
        h.fn();
        CHECK(addr % alignof(wide) == 0);
        lo = reinterpret_cast<std::uintptr_t>(&h.fn);
        CHECK((addr >= lo && addr < lo + sizeof(h.fn)));
    }

    struct stub_node {
        stub_node* next = nullptr;
    };

    TEST_CASE("node_cache_caps_retention_and_reports_full") {
        node_cache<stub_node, 4> cache;
        stub_node a, b, c, d, e;

        CHECK(cache.pop() == nullptr); // 空
        CHECK(cache.size() == std::size_t{0});

        CHECK(cache.push(&a));
        CHECK(cache.push(&b));
        CHECK(cache.push(&c));
        CHECK(cache.push(&d));
        CHECK(cache.size() == std::size_t{4});

        CHECK(!cache.push(&e)); // 超限拒绝: 调用方负责销毁
        CHECK(cache.size() == std::size_t{4});
    }

    TEST_CASE("node_cache_pop_drains_and_decrements") {
        node_cache<stub_node, 4> cache;
        stub_node a, b;

        CHECK(cache.push(&a));
        CHECK(cache.push(&b));

        stub_node* first = cache.pop();
        stub_node* second = cache.pop();
        CHECK(cache.pop() == nullptr); // 排空
        CHECK(cache.size() == std::size_t{0});
        CHECK(((first == &a && second == &b) || (first == &b && second == &a)));
        CHECK(first != second);

        // 排空后可重新收容
        CHECK(cache.push(first));
        CHECK(cache.size() == std::size_t{1});
    }

    // 回归: 无上限的空闲链在"外部生产者持续提交"下内存单调增长.
    // 压栈超出上限后, 弹出总量 + 被拒量 == 总压栈量(计数不丢, 内存不滞留)
    TEST_CASE("node_cache_push_accounting_past_capacity") {
        constexpr std::size_t cap = 64;
        node_cache<stub_node, cap> cache;
        std::vector<stub_node> nodes(cap * 4);
        std::size_t rejected = 0;

        for (auto& n : nodes) {
            if (!cache.push(&n)) {
                ++rejected;
            }
        }
        CHECK(cache.size() == cap);

        std::size_t drained = 0;
        while (cache.pop()) {
            ++drained;
        }
        CHECK(drained + rejected == cap * 4);
    }
}
