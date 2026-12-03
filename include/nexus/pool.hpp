#pragma once
#include "nexus/detail/chase_lev.hpp"
#include "nexus/detail/contract_assert.hpp"
#include "nexus/detail/cpu_relax.hpp"
#include "nexus/detail/global_queue.hpp"
#include "nexus/detail/mpmc_ring.hpp"
#include "nexus/detail/node_cache.hpp"
#include "nexus/detail/spinlock.hpp"
#include "nexus/tags.hpp"
#include "nexus/task.hpp"
#include "nexus/trace.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <concepts>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <memory>
#include <mutex>
#include <new>
#include <ranges>
#include <stop_token>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace huxint::nexus {

    /// 关闭策略
    enum class shutdown_policy : std::uint8_t {
        drain, ///< 排空全部排队任务后退出(析构默认)
        /// 丢弃排队任务并以取消语义终结其结果通道; 运行中任务两种策略下
        /// 都会等待完成(jthread join 的固有语义). 时序上的精确保证: 被
        /// drop_all_queued 收敛的任务必不执行, 且结果通道必以
        /// operation_cancelled 终结; 但停止位与排空之间存在竞争窗口, worker
        /// 已从队列取出而尚未开跑的那部分可能照常执行(任务体不在该窗口内
        /// 被取消). 故"丢弃"应读作"尽力丢弃", 不可依赖"排队即绝不执行"
        discard,
    };

    namespace detail {

        /// 调度节点的动作码: 单函数指针覆盖执行、关闭丢弃与拒绝回收三条路径
        enum class task_action : std::uint8_t {
            run,     ///< 正常执行并释放/回收
            cancel,  ///< shutdown(discard) 丢弃已入队任务(取消收尾)
            destroy, ///< 入队前被拒或回滚(仅析构闭包并回收, 不触发取消事件)
        };

        /// 侵入式调度节点头(16B): 窃取队列与全局队列统一流转此指针.
        /// - execute: 复用 64B 池化 task_node(单缓存行, 48B SBO)
        /// - submit:  融合进 shared_state<R>(零 task_node, 零 shared_ptr 控制块)
        /// - fork_join / parallel_for / P2300 schedule_op: 栈或操作态内嵌, 零堆分配
        struct task_header {
            using exec_fn = void (*)(task_header* self, void* pool, std::size_t worker,
                                     task_action action) noexcept;

            task_header* next = nullptr;
            exec_fn exec = nullptr;
        };

        /// 池化任务节点(execute 系列): 恰好 1 条 64B 缓存行, 消除二级 vtable 跳转,
        /// 头部 16B 为侵入式链接与直调函数指针, 后 48B 为 max_align_t 对齐的内联闭包缓冲
        struct alignas(64) task_node : task_header {
            static constexpr std::size_t sbo_bytes = 64 - sizeof(task_header);
            alignas(std::max_align_t) std::byte storage[sbo_bytes];
        };
        static_assert(sizeof(task_node) == 64, "task_node must fit in a single 64-byte cache line");
        static_assert(alignof(task_node) >= alignof(std::max_align_t),
                      "task_node must be at least max_align_t aligned");

        /// worker 线程上下文: 空闲节点缓存 + 分层本地 deque
        template <std::size_t Levels, std::size_t LocalCap, std::size_t CacheCap>
        struct alignas(64) worker_ctx {
            node_cache<task_header, CacheCap> cache; ///< 仅所有者线程访问, 带上限(存放 task_node*)
            std::size_t global_round = 0;            ///< 仅所有者使用的全局分片轮询序号
            std::array<chase_lev_deque<task_header*, LocalCap>, Levels> local{};
        };

        /// 线程内当前池与 worker 身份(嵌套提交路由用). constinit: 常量
        /// 初始化, 免去 TLS 动态初始化守卫检查
        inline constinit thread_local const void* tls_pool = nullptr;
        inline constinit thread_local std::size_t tls_worker = 0;
        /// 非 worker 提交者(外部生产者 / 排空线程)的分片哈希槽号, SIZE_MAX 为未分配哨兵
        inline constinit thread_local std::size_t tls_external_cell = SIZE_MAX;
        inline constinit std::atomic<std::size_t> g_cell_seq{0};

        /// 提交闭包按衰减值捕获 F 与实参, 并以右值移动调用
        template <typename F, typename... Args>
        concept capturable = std::constructible_from<std::decay_t<F>, F&&> &&
                             (std::constructible_from<std::decay_t<Args>, Args&&> && ...);

        /// 仅在无 token 直接调用不可行时匹配 stop_token 首参:
        /// 变参泛型 callable(如 [](auto&&...))优先按普通调用处理, 与 execute 一致
        template <typename F, typename... Args>
        inline constexpr bool takes_token_v =
            std::invocable<std::decay_t<F>&&, std::stop_token, std::decay_t<Args>&&...> &&
            !std::invocable<std::decay_t<F>&&, std::decay_t<Args>&&...>;

        /// 可提交的 callable: 可按值捕获, 且直接可调用或以 std::stop_token 为首参可调用
        template <typename F, typename... Args>
        concept submittable =
            capturable<F, Args...> &&
            (std::invocable<std::decay_t<F>&&, std::decay_t<Args>&&...> ||
             std::invocable<std::decay_t<F>&&, std::stop_token, std::decay_t<Args>&&...>);

        /// submit 的结果类型: 普通调用优先, 否则匹配 stop_token 首参
        template <typename F, typename... Args>
        struct submit_result {
            using type = std::invoke_result_t<std::decay_t<F>&&, std::decay_t<Args>&&...>;
        };
        template <typename F, typename... Args>
            requires takes_token_v<F, Args...>
        struct submit_result<F, Args...> {
            using type =
                std::invoke_result_t<std::decay_t<F>&&, std::stop_token, std::decay_t<Args>&&...>;
        };
        template <typename F, typename... Args>
        using submit_result_t = typename submit_result<F, Args...>::type;

        /// 结构化 fork_join 的结果类型: 双非 void -> pair, 单非 void -> 该值, 双 void -> void
        template <typename R1, typename R2>
        struct fork_join_result {
            using type = std::pair<R1, R2>;
        };
        template <>
        struct fork_join_result<void, void> {
            using type = void;
        };
        template <typename R1>
        struct fork_join_result<R1, void> {
            using type = R1;
        };
        template <typename R2>
        struct fork_join_result<void, R2> {
            using type = R2;
        };
        template <typename R1, typename R2>
        using fork_join_result_t = typename fork_join_result<R1, R2>::type;

        /// 池私有设施的库内访问口: 批量汇合(parallel.hpp)与调度器(execution.hpp)经此接线
        struct pool_access;

    } // namespace detail

    /**
     * @brief 固定容量工作窃取线程池
     *
     * 架构: 每线程分层本地 deque(LIFO)+ Chase-Lev 窃取(FIFO, 随机 victim 起点)
     * + 分层全局可扩容队列兜底(缓存行转置 Vyukov 环 + 溢出链). 外部提交进全局,
     * worker 内嵌套提交进本地, 本地溢出落全局; 全局环满则转入同序溢出链,
     * 提交不等待队列腾空, 不因容量耗尽被拒绝
     *
     * 侵入式节点内核: 队列统一流转 16B task_header*, 不同入口按生命周期取最优形态:
     *  - execute: 64B 单缓存行池化节点(本地缓存 + 全局批量池复用);
     *  - submit:  与 shared_state<R> 融合为单次分配, 零额外节点与控制块;
     *  - fork_join / parallel_for / P2300 schedule_op: 栈或操作态内嵌, 零堆分配
     *
     * 计数: 提交与完成分别累加到调用线程的分片, worker 独占各自的缓存行
     * 并以单写者存储累加(热路径无 lock 指令); 外部线程分片按池内 64 位位图
     * 精确追踪, 互不污染. 空闲判定在两次稳定的提交快照之间核对完成总数
     *
     * @tparam Flags 特性标签(值, 无序): priority / trace / queue_cap<Global, Local>,
     *               如 basic_pool<priority, trace>
     */
    template <auto... Flags>
        requires(detail::pool_flag<decltype(Flags)> && ...)
    class basic_pool {
        static_assert(detail::queue_cap_count_v<decltype(Flags)...> <= 1,
                      "queue_cap<Global, Local> may appear at most once");

        static constexpr bool PRIORITY =
            detail::has_flag_v<detail::priority_flag, decltype(Flags)...>;
        static constexpr bool TRACE = detail::has_flag_v<detail::trace_flag, decltype(Flags)...>;
        static constexpr int LEVELS = PRIORITY ? 3 : 1;
        /// 本地 deque / 全局环每层容量, 由 queue_cap<Global, Local> 标签配置
        static constexpr std::size_t LOCAL_CAP = detail::queue_local_cap_v<decltype(Flags)...>;
        static constexpr std::size_t GLOBAL_CAP = detail::queue_global_cap_v<decltype(Flags)...>;
        /// 每 worker 空闲节点缓存上限
        static constexpr std::size_t NODE_CACHE_CAP = 1024;
        /// 全局空闲节点池上限与批量转运粒度(32 节点/批, 压低多生产者池争用)
        static constexpr std::size_t NODE_POOL_CAP = 4096;
        static constexpr std::size_t NODE_BATCH = 32;
        static_assert(NODE_CACHE_CAP >= NODE_BATCH);
        // 总环容量分摊到分片, 每片至少两个槽; 每个外部线程固定路由到一片.
        static constexpr std::size_t GLOBAL_LANES = std::min<std::size_t>(GLOBAL_CAP / 2, 8);
        static constexpr std::size_t GLOBAL_LANE_CAP = GLOBAL_CAP / GLOBAL_LANES;
        static constexpr std::size_t GLOBAL_ROTATE_PROBES = 16;
        static constexpr std::size_t GLOBAL_BATCH = std::min<std::size_t>(LOCAL_CAP, 8);
        /// draining 期 worker 嵌套提交的放行预算: 防无限派生导致 shutdown 永不返回
        static constexpr std::int64_t DRAIN_NESTED_BUDGET = 4'000'000;
        static constexpr int PAUSE_BATCH = 16; ///< 每轮探测间的让核步长
        static constexpr std::size_t MAX_THREADS = 65536;
        /// 并发自旋者上限: 避免稀疏流量下全部 N 个核同时空烧, 仅保留少量热巡检者吸收突发
        static constexpr std::uint64_t MAX_SPINNERS = 2;
        enum class gate_state : std::uint8_t { open, draining, discarding };
        /// 高 32 位计自旋者, 低 31 位计睡眠者, 第 31 位登记 discard 等待者.
        static constexpr std::uint64_t SPINNER_UNIT = std::uint64_t{1} << 32;
        static constexpr std::uint64_t SLEEPER_UNIT = 1;
        static constexpr std::uint64_t DISCARD_WAITER = std::uint64_t{1} << 31;
        /// 外部线程共享 64 个分片(由池内 64 位位图追踪活跃分片, 多池隔离)
        static constexpr std::size_t EXTERNAL_CELLS = 64;

        [[nodiscard]]
        static constexpr std::uint64_t spinner_count(std::uint64_t s) noexcept {
            return s >> 32;
        }
        [[nodiscard]]
        static constexpr std::uint64_t sleeper_count(std::uint64_t s) noexcept {
            return s & (DISCARD_WAITER - 1);
        }

        [[nodiscard]]
        std::uint64_t submitted_count() const noexcept {
            std::uint64_t sum = 0;
            for (std::size_t i = 0; i < n_threads_; ++i) {
                sum += cells_[i].submitted.load(std::memory_order_seq_cst);
            }
            std::uint64_t mask = external_cells_used_.load(std::memory_order_seq_cst);
            while (mask != 0) {
                const auto slot = static_cast<std::size_t>(std::countr_zero(mask));
                mask &= mask - 1;
                sum += cells_[n_threads_ + slot].submitted.load(std::memory_order_seq_cst);
            }
            return sum;
        }

        /**
         * @brief 全池判空: 两趟提交快照夹一趟完成快照, 三者相等才算空
         *
         * 所有计数单调递增. 两趟提交总数相等, 即每个单元在两次读取之间未变;
         * 完成总数也与之相等才判空. 外部线程在首次向本池登记前以 seq_cst 置位
         * external_cells_used_, 故任何已提交的外部单元都必被纳入第二趟扫描
         */
        [[nodiscard]]
        bool is_idle() const noexcept {
            const std::uint64_t submitted = submitted_count();
            std::uint64_t completed = 0;
            for (std::size_t i = 0; i < n_threads_; ++i) {
                completed += cells_[i].completed.load(std::memory_order_seq_cst);
            }
            std::uint64_t mask = external_cells_used_.load(std::memory_order_seq_cst);
            while (mask != 0) {
                const auto slot = static_cast<std::size_t>(std::countr_zero(mask));
                mask &= mask - 1;
                completed += cells_[n_threads_ + slot].completed.load(std::memory_order_seq_cst);
            }
            return submitted == completed && submitted == submitted_count();
        }

        using header_t = detail::task_header;
        using node_t = detail::task_node;
        using gq_t = detail::global_queue<header_t, GLOBAL_LANE_CAP>;
        using global_array_t = std::array<gq_t, LEVELS * GLOBAL_LANES>;
        using worker_ctx_t = detail::worker_ctx<LEVELS, LOCAL_CAP, NODE_CACHE_CAP>;
        using node_pool_t = detail::mpmc_ring<header_t*, NODE_POOL_CAP / NODE_BATCH>;
        struct alignas(64) accounting_cell {
            std::atomic<std::uint64_t> submitted{0};
            std::atomic<std::uint64_t> completed{0};
        };
        struct alignas(64) producer_cache {
            detail::node_cache<header_t, NODE_BATCH> nodes;
            detail::spinlock lock;
        };
        /// 空闲等待者登记(作用域守卫). 登记取 seq_cst: 与 worker 侧
        /// "发布完成数 -> 栅栏 -> 读登记"配对(见 announce_idle)
        struct idle_waiter {
            const basic_pool& pool;
            explicit idle_waiter(const basic_pool& p) noexcept : pool(p) {
                pool.idle_waiters_.fetch_add(1, std::memory_order_seq_cst);
            }
            idle_waiter(const idle_waiter&) = delete;
            idle_waiter& operator=(const idle_waiter&) = delete;
            ~idle_waiter() { pool.idle_waiters_.fetch_sub(1, std::memory_order_release); }
        };

        /// 睡眠前有界忙等默认预算: 配合 MAX_SPINNERS 上限, 在吸收突发延迟与
        /// 避免空闲多核空烧之间取得通用平衡; 0 = 不自旋直接睡
        static constexpr std::chrono::microseconds DEFAULT_SPIN_BUDGET{16};

    public:
        struct options {
            std::size_t threads = 0; ///< 0 -> hardware_concurrency()
            /// 睡眠前忙等时间预算(至多 MAX_SPINNERS 个闲置 worker 同时自旋, 其余直接入睡).
            /// 0 = 不自旋直接睡; 低延迟独占场景可适当调大
            std::chrono::microseconds spin_budget = DEFAULT_SPIN_BUDGET;
            trace_hooks hooks{}; ///< 仅 trace 标签下生效
        };

        /**
         * @brief 直接构造
         *
         * 这是全库唯一可能抛出的入口 - 构造期资源获取(队列分配, 线程创建)失败
         * 无法经返回值表达. 需要严格零 throw 时请改用 try_create()
         *
         * @pre opts.threads ≤ MAX_THREADS
         */
        explicit basic_pool(options opts = {})
            : hooks_(take_hooks(opts)), spin_budget_(opts.spin_budget) {
            NEXUS_CONTRACT_ASSERT(opts.threads <= MAX_THREADS);
            n_threads_ = opts.threads
                             ? opts.threads
                             : std::max<std::size_t>(std::jthread::hardware_concurrency(), 1uz);

            ctxs_ = std::make_unique<worker_ctx_t[]>(n_threads_);
            node_pool_ = std::make_unique<node_pool_t>();
            producer_caches_ = std::make_unique<producer_cache[]>(EXTERNAL_CELLS);
            globals_ = std::make_unique<global_array_t>();
            cells_ = std::make_unique<accounting_cell[]>(n_threads_ + EXTERNAL_CELLS);
            try {
                spawn_workers();
            } catch (...) {
                retire_workers();
                throw;
            }
        }

        /**
         * @brief 零 throw 构造入口: 构造期资源获取失败经 expected 报告
         *
         * @return 池不可移动, 故以 unique_ptr 交付; 分配失败返回
         *         std::errc::not_enough_memory, 线程创建失败保留原 std::system_error::code()
         */
        [[nodiscard]]
        static std::expected<std::unique_ptr<basic_pool>, std::error_code>
        try_create(options opts = {}) noexcept {
            try {
                return std::unique_ptr<basic_pool>(new basic_pool(std::move(opts)));
            } catch (const std::system_error& e) {
                return std::unexpected(e.code());
            } catch (const std::bad_alloc&) {
                return std::unexpected(std::make_error_code(std::errc::not_enough_memory));
            }
        }

        ~basic_pool() { shutdown(shutdown_policy::drain); }

        basic_pool(const basic_pool&) = delete ("pools are not copyable");
        basic_pool& operator=(const basic_pool&) = delete ("pools are not copy-assignable");
        basic_pool(basic_pool&&) = delete ("pools are not movable");
        basic_pool& operator=(basic_pool&&) = delete ("pools are not move-assignable");

        /**
         * @brief 提交有返回值的任务. 任务体异常经 exception_ptr 透传至结果通道
         *
         * callable 可接受 `const std::stop_token&` 首参以获得协作取消能力;
         * 返回的 task 携带 request_stop(). 结果值恰好可取一次
         *
         * 提交失败(池已关闭 / 内存不足)同样折入结果通道: 返回的 task 已完成,
         * get() 的错误经 submit_error_of 还原为 submit_error.
         *
         * @throws 提交期由**用户代码**(callable 与实参的拷贝/移动构造)抛出的
         *         非 bad_alloc 异常原样透传; bad_alloc 折成 out_of_memory
         */
        template <typename F, typename... Args>
            requires(!std::same_as<std::remove_cvref_t<F>, task_priority>) &&
                    detail::submittable<F, Args...>
        [[nodiscard]]
        auto submit(F&& f, Args&&... args) -> task<detail::submit_result_t<F, Args...>> {
            return submit_impl<detail::submit_result_t<F, Args...>>(
                task_priority::normal, std::forward<F>(f), std::forward<Args>(args)...);
        }

        /// 提交带优先级的任务 @requires priority 标签
        template <typename F, typename... Args>
            requires(PRIORITY) && detail::submittable<F, Args...>
        [[nodiscard]]
        auto submit(task_priority prio, F&& f, Args&&... args)
            -> task<detail::submit_result_t<F, Args...>> {
            return submit_impl<detail::submit_result_t<F, Args...>>(
                prio, std::forward<F>(f), std::forward<Args>(args)...);
        }

        /**
         * @brief 批量提交: 对区间每个元素提交 f(e), 全部落队后仅唤醒一次
         *
         * 两阶段提交:
         *  - 阶段一构建全部融合任务状态(不入队), 构建期失败整体回滚, 无半成品;
         *  - 阶段二整批一次登记, 仅池已关闭可败 - 此时整批回滚并以 stopped
         *    报错, 无一入队; 获准则依序发布
         */
        template <typename Rng, typename F>
            requires std::ranges::input_range<Rng> &&
                     std::constructible_from<std::ranges::range_value_t<Rng>,
                                             std::ranges::range_reference_t<Rng>> &&
                     detail::submittable<F&, std::ranges::range_value_t<Rng>>
        [[nodiscard]]
        auto submit_each(Rng&& rng, F&& f)
            -> std::expected<std::vector<task<detail::submit_result_t<
                                 F, std::ranges::range_value_t<Rng>>>>,
                             submit_error> {
            using elem_t = std::ranges::range_value_t<Rng>;
            using R = detail::submit_result_t<F, elem_t>;
            const std::size_t self = self_worker();
            if (self == no_worker && gate_.load(std::memory_order_acquire) != gate_state::open)
                [[unlikely]] {
                return std::unexpected(submit_error::stopped);
            }

            std::vector<task<R>> out;
            if constexpr (std::ranges::sized_range<Rng>) {
                const auto n = std::ranges::size(rng);
                if (exceeds_max_size(n, out.max_size())) [[unlikely]] {
                    return std::unexpected(submit_error::out_of_memory);
                }
                try {
                    out.reserve(static_cast<std::size_t>(n));
                } catch (const std::bad_alloc&) {
                    return std::unexpected(submit_error::out_of_memory);
                }
            }
            auto ok = emit_each(self, rng, [&](auto&& e) -> std::pair<header_t*, tracer_t> {
                if (out.size() == out.max_size()) [[unlikely]] {
                    return {nullptr, {}};
                }
                out.emplace_back();
                detail::state_ptr<detail::shared_state<R>> st;
                auto built = build_submit_node<R>(task_priority::normal, st, f,
                                                  elem_t(std::forward<decltype(e)>(e)));
                if (built.first) {
                    out.back() = detail::task_access::make(std::move(st));
                }
                return built;
            });
            if (!ok) {
                return std::unexpected(ok.error());
            }
            return out;
        }

        /**
         * @brief 即发即忘执行(无结果通道). 任务体调用必须 noexcept - 编译期强制
         */
        template <typename F, typename... Args>
            requires(!std::same_as<std::remove_cvref_t<F>, task_priority>) &&
                    detail::capturable<F, Args...> &&
                    std::is_nothrow_invocable_v<std::decay_t<F>&&, std::decay_t<Args>&&...>
        submit_status execute(F&& f, Args&&... args) {
            return guard_oom([&] {
                return execute_impl(task_priority::normal, std::forward<F>(f),
                                    std::forward<Args>(args)...);
            });
        }

        /// 即发即忘 + 优先级 @requires priority 标签
        template <typename F, typename... Args>
            requires(PRIORITY) && detail::capturable<F, Args...> &&
                    std::is_nothrow_invocable_v<std::decay_t<F>&&, std::decay_t<Args>&&...>
        submit_status execute(task_priority prio, F&& f, Args&&... args) {
            return guard_oom(
                [&] { return execute_impl(prio, std::forward<F>(f), std::forward<Args>(args)...); });
        }

        /// 可取消的即发即忘执行, 返回取消源
        template <typename F, typename... Args>
            requires(!std::same_as<std::remove_cvref_t<F>, task_priority>) &&
                    detail::capturable<F, Args...> && detail::takes_token_v<F, Args...> &&
                    std::is_nothrow_invocable_v<std::decay_t<F>&&, std::stop_token,
                                                std::decay_t<Args>&&...>
        [[nodiscard]]
        std::expected<std::stop_source, submit_error> execute(F&& f, Args&&... args) {
            return guard_oom([&] {
                return execute_cancellable_impl(task_priority::normal, std::forward<F>(f),
                                                std::forward<Args>(args)...);
            });
        }

        /// 可取消 + 优先级 @requires priority 标签
        template <typename F, typename... Args>
            requires(PRIORITY) && detail::capturable<F, Args...> &&
                    detail::takes_token_v<F, Args...> &&
                    std::is_nothrow_invocable_v<std::decay_t<F>&&, std::stop_token,
                                                std::decay_t<Args>&&...>
        [[nodiscard]]
        std::expected<std::stop_source, submit_error> execute(task_priority prio, F&& f,
                                                              Args&&... args) {
            return guard_oom([&] {
                return execute_cancellable_impl(prio, std::forward<F>(f),
                                                std::forward<Args>(args)...);
            });
        }

        /**
         * @brief 结构化 work-first 并行分治: f 入队供窃取, g 由调用线程内联执行,
         *        阻塞等待两支均完成后汇合返回
         *
         * 相比非阻塞派生, 本接口保证返回前两支均已结束:
         *  - 零堆分配(任务节点驻留调用栈);
         *  - 可安全按引用捕获调用方栈局部变量;
         *  - 支持返回值(双非 void 返回 pair<R1, R2>, 单非 void 返回该值, 双 void 返回 void);
         *  - 任一分支异常经 expected 透传(两支同抛保留 f 的异常);
         *  - 在本池 worker 内嵌套调用时通过工作窃取协助推进, 永不因 worker 占满而死锁
         *    (f 未被窃取时直接从本地 LIFO 弹回内联执行, 保有缓存热度);
         *  - 池已关闭时两支均不执行, 返回 submit_error::stopped
         */
        template <typename F1, typename F2>
            requires std::invocable<F1&> && std::invocable<F2&>
        [[nodiscard]]
        auto fork_join(F1&& f, F2&& g)
            -> std::expected<detail::fork_join_result_t<std::invoke_result_t<F1&>,
                                                        std::invoke_result_t<F2&>>,
                             std::exception_ptr> {
            using R1 = std::invoke_result_t<F1&>;
            using R2 = std::invoke_result_t<F2&>;
            using Result = detail::fork_join_result_t<R1, R2>;

            const std::size_t self = self_worker();
            const bool external = (self == no_worker);

            struct join_node : header_t {
                std::remove_reference_t<F1>* fn;
                detail::value_slot<R1>* out;
                std::exception_ptr* err;
                const basic_pool* pool;
                std::atomic<bool> done{false};
                bool notify_external;
                [[no_unique_address]] tracer_t tracer;

                static void run_entry(header_t* hdr, void*, std::size_t,
                                      detail::task_action action) noexcept {
                    auto* n = static_cast<join_node*>(hdr);
                    if (action == detail::task_action::destroy) {
                        return;
                    }
                    if (action == detail::task_action::cancel) {
                        *n->err = detail::shared_error<operation_cancelled>();
                        n->tracer.end(task_outcome::cancelled);
                    } else {
                        task_outcome o = task_outcome::completed;
                        n->tracer.begin();
                        try {
                            if constexpr (std::is_void_v<R1>) {
                                std::invoke(*n->fn);
                            } else {
                                n->out->emplace(std::invoke(*n->fn));
                            }
                        } catch (...) {
                            *n->err = std::current_exception();
                            o = task_outcome::failed;
                        }
                        n->tracer.end(o);
                    }
                    // 先取出通知所需标量, 再发布 done: done 置位后调用方随时可能销毁栈上的 node
                    const basic_pool* p = n->pool;
                    const bool notify = n->notify_external;
                    n->done.store(true, std::memory_order_seq_cst);
                    if (notify) {
                        p->bump_idle();
                    }
                }
            };

            detail::value_slot<R1> r1;
            detail::value_slot<R2> r2;
            std::exception_ptr err1;
            std::exception_ptr err2;

            join_node node{};
            node.exec = &join_node::run_entry;
            node.fn = std::addressof(f);
            node.out = std::addressof(r1);
            node.err = std::addressof(err1);
            node.pool = this;
            node.notify_external = external;
            node.tracer = make_tracer(task_priority::normal);

            if (auto ok = admit(self, 1, []() noexcept {}); !ok) {
                return std::unexpected(detail::submit_error_ptr(ok.error()));
            }
            publish(self, level_of(task_priority::normal), &node, node.tracer);
            notify_wake();

            try {
                if constexpr (std::is_void_v<R2>) {
                    std::invoke(g);
                } else {
                    r2.emplace(std::invoke(g));
                }
            } catch (...) {
                err2 = std::current_exception();
            }

            auto finished = [&] noexcept { return node.done.load(std::memory_order_seq_cst); };
            if (!external) {
                help_until(finished, []() noexcept {});
            } else {
                while (!finished()) {
                    sleep_until_bumped(finished);
                }
            }

            if (err1) {
                return std::unexpected(std::move(err1));
            }
            if (err2) {
                return std::unexpected(std::move(err2));
            }
            if constexpr (std::is_void_v<Result>) {
                return {};
            } else {
                try {
                    if constexpr (std::is_void_v<R1>) {
                        return r2.take();
                    } else if constexpr (std::is_void_v<R2>) {
                        return r1.take();
                    } else {
                        return std::pair<R1, R2>{r1.take(), r2.take()};
                    }
                } catch (...) {
                    return std::unexpected(std::current_exception());
                }
            }
        }

        /// 阻塞直至全部任务完成(排队 + 运行中). 虚假唤醒安全.
        /// @pre 调用者不得运行在本池的 worker 上
        void wait() const noexcept {
            NEXUS_CONTRACT_ASSERT(!in_own_worker());
            if (is_idle()) {
                return; // 已空: 不登记, 不碰等待者计数所在的共享行
            }
            const idle_waiter registered{*this};
            for (;;) {
                const std::uint32_t g = idle_gen_.load(std::memory_order_seq_cst);
                if (is_idle()) {
                    return;
                }
                idle_gen_.wait(g); // futex 睡眠; 通告方 bump 代际唤醒
            }
        }

        /// @return true=全部完成; false=超时(事件驱动唤醒, 无轮询)
        template <typename Rep, typename Period>
        [[nodiscard]]
        bool wait_for(const std::chrono::duration<Rep, Period>& d) const noexcept {
            return wait_until(std::chrono::steady_clock::now() + d);
        }

        /// @return true=全部完成; false=到点未完(事件驱动唤醒, 无轮询)
        template <typename Clock, typename Dur>
        [[nodiscard]]
        bool wait_until(const std::chrono::time_point<Clock, Dur>& tp) const noexcept {
            if (is_idle()) {
                return true;
            }
            if (Clock::now() >= tp) {
                return false;
            }
            const idle_waiter registered{*this};
            timed_waiters_.fetch_add(1, std::memory_order_seq_cst);
            struct waiter_guard {
                const basic_pool& pool;
                ~waiter_guard() { pool.timed_waiters_.fetch_sub(1, std::memory_order_release); }
            } guard{*this};
            std::unique_lock lk{timed_mtx_};
            return timed_cv_.wait_until(lk, tp, [this] { return is_idle(); });
        }

        /// 关闭. drain: 排空后退出(默认); discard: 丢弃未开始的任务立即退出
        /// @pre 调用者不得运行在本池的 worker 上
        void shutdown(shutdown_policy policy = shutdown_policy::drain) noexcept {
            NEXUS_CONTRACT_ASSERT(!in_own_worker());
            std::lock_guard lock{shutdown_mtx_};
            gate_state expected = gate_state::open;
            const bool first = gate_.compare_exchange_strong(
                expected,
                policy == shutdown_policy::drain ? gate_state::draining : gate_state::discarding,
                std::memory_order_seq_cst);
            if (!first) {
                flush_freelists();
                return;
            }
            if (policy == shutdown_policy::drain) {
                wait();
                retire_workers();
            } else {
                drop_all_queued();
                retire_workers();
            }
        }

        [[nodiscard]]
        bool running() const noexcept {
            return gate_.load(std::memory_order_acquire) == gate_state::open;
        }

        [[nodiscard]]
        std::size_t thread_count() const noexcept {
            return n_threads_;
        }

    private:
        template <typename Size>
        [[nodiscard]]
        static constexpr bool exceeds_max_size(Size n, std::size_t max_n) noexcept {
            if constexpr (sizeof(Size) > sizeof(std::size_t)) {
                return n > static_cast<Size>(max_n);
            } else {
                return static_cast<std::size_t>(n) > max_n;
            }
        }

        template <typename Impl>
        [[nodiscard]]
        static auto guard_oom(Impl&& impl) -> decltype(impl()) {
            try {
                return impl();
            } catch (const std::bad_alloc&) {
                return std::unexpected(submit_error::out_of_memory);
            }
        }

        /// 任务的 trace 句柄(所属池 + 任务编号 + 优先级), 各阶段钩子经此触发
        struct tracer_on {
            basic_pool* pool = nullptr;
            std::uint64_t id = 0;
            task_priority prio = task_priority::normal;

            void enqueue() const noexcept {
                fire(pool->hooks_.on_enqueue, task_phase::enqueue, task_outcome::completed,
                     pool->in_own_worker() ? detail::tls_worker : no_worker);
            }
            void begin() const noexcept {
                fire(pool->hooks_.on_begin, task_phase::begin, task_outcome::completed,
                     detail::tls_worker);
            }
            void end(task_outcome o) const noexcept {
                fire(pool->hooks_.on_end, task_phase::end, o,
                     pool->in_own_worker() ? detail::tls_worker : no_worker);
            }

            void fire(auto& hook, task_phase phase, task_outcome o,
                      std::size_t worker) const noexcept {
                if (hook) {
                    hook({id, phase, o, prio, worker});
                }
            }
        };
        /// trace 关闭时的空句柄: 零尺寸, 各阶段为空操作, 不触碰 id_seq_
        struct tracer_off {
            static void enqueue() noexcept {}
            static void begin() noexcept {}
            static void end(task_outcome) noexcept {}
        };
        using tracer_t = std::conditional_t<TRACE, tracer_on, tracer_off>;

        [[nodiscard]]
        tracer_t make_tracer([[maybe_unused]] task_priority prio) noexcept {
            if constexpr (TRACE) {
                return {this, id_seq_.fetch_add(1, std::memory_order_relaxed) + 1, prio};
            } else {
                return {};
            }
        }

        template <typename Body>
        struct task_closure {
            [[no_unique_address]] tracer_t tracer;
            Body body;

            void operator()(bool run) noexcept { body(run, tracer); }
        };

        template <typename FD>
        static void run_inplace(header_t* hdr, void* pool_ptr, std::size_t worker,
                                detail::task_action action) noexcept {
            auto* node = static_cast<node_t*>(hdr);
            auto* fn = std::launder(reinterpret_cast<FD*>(node->storage));
            if (action != detail::task_action::destroy) {
                (*fn)(action == detail::task_action::run);
            }
            std::destroy_at(fn);
            auto* pool = static_cast<basic_pool*>(pool_ptr);
            if (action == detail::task_action::cancel) {
                delete node;
            } else if (worker != no_worker) {
                pool->recycle_node(node, worker);
            } else {
                pool->release_external_node(node);
            }
        }

        template <typename FD>
        static void run_heap(header_t* hdr, void* pool_ptr, std::size_t worker,
                             detail::task_action action) noexcept {
            auto* node = static_cast<node_t*>(hdr);
            FD* fn = *std::launder(reinterpret_cast<FD**>(node->storage));
            if (action != detail::task_action::destroy) {
                (*fn)(action == detail::task_action::run);
            }
            delete fn;
            auto* pool = static_cast<basic_pool*>(pool_ptr);
            if (action == detail::task_action::cancel) {
                delete node;
            } else if (worker != no_worker) {
                pool->recycle_node(node, worker);
            } else {
                pool->release_external_node(node);
            }
        }

        /// 取一个 64B 池化节点并就地构造任务闭包(超 48B 或强对齐自动落堆)
        template <typename Factory>
        node_t* make_pooled_node(std::size_t self, Factory&& make) {
            using FD = std::decay_t<std::invoke_result_t<Factory>>;
            static constexpr bool inplace =
                sizeof(FD) <= node_t::sbo_bytes && alignof(FD) <= alignof(std::max_align_t);

            node_t* node = acquire_node(self);
            if (!node) [[unlikely]] {
                return nullptr;
            }
            try {
                if constexpr (inplace) {
                    ::new (static_cast<void*>(node->storage)) FD(std::forward<Factory>(make)());
                    node->exec = &run_inplace<FD>;
                } else {
                    FD* p = new FD(std::forward<Factory>(make)());
                    ::new (static_cast<void*>(node->storage)) FD*(p);
                    node->exec = &run_heap<FD>;
                }
            } catch (...) {
                release_node(node, self);
                throw;
            }
            return node;
        }

        /// 融合 submit 节点: shared_state<R> + task_header + 闭包合为单次分配,
        /// 零 task_node 争用, 零 shared_ptr 控制块与初始引用计数原子递增
        template <typename R, bool TakesToken, typename Fn>
        struct submit_state final : detail::shared_state<R>, header_t {
            [[no_unique_address]] tracer_t tracer;
            detail::value_slot<Fn> closure;

            template <typename Factory>
            submit_state(tracer_t tr, Factory&& make)
                : detail::shared_state<R>(2), tracer(tr) {
                if constexpr (TakesToken) {
                    this->enable_stop();
                }
                closure.emplace(std::forward<Factory>(make)());
                this->exec = &run_entry;
            }

            static void run_entry(header_t* hdr, void*, std::size_t,
                                  detail::task_action action) noexcept {
                auto* self = static_cast<submit_state*>(hdr);
                if (action == detail::task_action::destroy) {
                    self->closure.destroy();
                    self->release_ref();
                    return;
                }
                if (action == detail::task_action::cancel) {
                    self->closure.destroy();
                    self->set_cancelled();
                    self->tracer.end(task_outcome::cancelled);
                    self->finish();
                    self->release_ref();
                    return;
                }
                task_outcome o = task_outcome::completed;
                self->tracer.begin();
                if (self->stop_requested()) {
                    self->closure.destroy();
                    self->set_cancelled();
                    o = task_outcome::cancelled;
                } else {
                    try {
                        if constexpr (std::is_void_v<R>) {
                            std::invoke(std::move(self->closure.get()), *self);
                        } else {
                            self->emplace_value(std::invoke(std::move(self->closure.get()), *self));
                        }
                    } catch (...) {
                        self->set_exception(std::current_exception());
                        o = task_outcome::failed;
                    }
                    self->closure.destroy();
                }
                self->tracer.end(o);
                self->finish();
                self->release_ref();
            }
        };

        /// 单任务提交收尾: 登记 + 发布 + 唤醒
        std::expected<void, submit_error> emit(std::size_t self, header_t* node, task_priority prio,
                                               const tracer_t& tracer) noexcept {
            if (auto ok = admit(self, 1, [&]() noexcept { release_unrun(node, self); }); !ok) {
                return ok;
            }
            publish(self, level_of(prio), node, tracer);
            notify_wake();
            return {};
        }

        /**
         * @brief 两阶段批量提交骨架(submit_each / execute_each 共用)
         */
        template <typename Rng, typename Build>
        std::expected<void, submit_error> emit_each(std::size_t self, Rng&& rng, Build&& build) {
            header_t* head = nullptr;
            header_t* tail = nullptr;
            std::size_t count = 0;
            std::conditional_t<TRACE, std::vector<tracer_t>, std::monostate> tracers;
            auto rollback = [&]() noexcept {
                while (head) {
                    header_t* next = head->next;
                    release_unrun(head, self);
                    head = next;
                }
            };

            try {
                if constexpr (TRACE && std::ranges::sized_range<Rng>) {
                    const auto n = std::ranges::size(rng);
                    if (exceeds_max_size(n, tracers.max_size())) [[unlikely]] {
                        return std::unexpected(submit_error::out_of_memory);
                    }
                    tracers.reserve(static_cast<std::size_t>(n));
                }
                for (auto&& e : rng) {
                    if constexpr (TRACE) {
                        if (tracers.size() == tracers.max_size()) [[unlikely]] {
                            rollback();
                            return std::unexpected(submit_error::out_of_memory);
                        }
                    }
                    auto [node, tracer] = build(std::forward<decltype(e)>(e));
                    if (!node) [[unlikely]] {
                        rollback();
                        return std::unexpected(submit_error::out_of_memory);
                    }
                    node->next = nullptr;
                    if (tail) {
                        tail->next = node;
                    } else {
                        head = node;
                    }
                    tail = node;
                    ++count;
                    if constexpr (TRACE) {
                        tracers.push_back(tracer);
                    }
                }
            } catch (const std::bad_alloc&) {
                rollback();
                return std::unexpected(submit_error::out_of_memory);
            } catch (...) {
                rollback();
                throw;
            }

            if (!head) {
                return {};
            }
            if (auto ok = admit(self, count, rollback); !ok) {
                return ok;
            }
            constexpr int level = level_of(task_priority::normal);
            if constexpr (!TRACE) {
                if (self == no_worker && count > GLOBAL_LANE_CAP) {
                    global_lane(detail::tls_external_cell, level).push_list(head, tail, count);
                    notify_wake_n(count);
                    return {};
                }
            }
            for (std::size_t i = 0; head; ++i) {
                header_t* node = std::exchange(head, head->next);
                if constexpr (TRACE) {
                    publish(self, level, node, tracers[i]);
                } else {
                    publish(self, level, node, {});
                }
            }
            notify_wake_n(count);
            return {};
        }

        /// 整批即发即忘(parallel_for_chunked 的底座)
        template <typename Rng, typename Make>
        std::expected<void, submit_error> execute_each(Rng&& rng, Make&& make) {
            const std::size_t self = self_worker();
            return emit_each(self, rng, [&](auto&& e) -> std::pair<header_t*, tracer_t> {
                const tracer_t tracer = make_tracer(task_priority::normal);
                node_t* node = make_pooled_node(self, [&] {
                    return task_closure{tracer, [g = make(std::forward<decltype(e)>(e))](
                                                    bool run, const tracer_t& tr) mutable noexcept {
                                            if (!run) {
                                                tr.end(task_outcome::cancelled);
                                                g(false);
                                                return;
                                            }
                                            tr.begin();
                                            g(true);
                                            tr.end(task_outcome::completed);
                                        }};
                });
                return {node, tracer};
            });
        }

        /// 零分配侵入式节点基座(供 parallel_for / execution.hpp 经 pool_access 使用)
        struct intrusive_node : header_t {
            [[no_unique_address]] tracer_t tracer{};
        };

        /// 单侵入式节点提交(P2300 schedule_op): 零节点分配, 零锁
        std::expected<void, submit_error> submit_intrusive(intrusive_node& node) noexcept {
            const std::size_t self = self_worker();
            node.tracer = make_tracer(task_priority::normal);
            if (auto ok = admit(self, 1, []() noexcept {}); !ok) {
                return ok;
            }
            publish(self, level_of(task_priority::normal), &node, node.tracer);
            notify_wake();
            return {};
        }

        /// 批量侵入式节点提交(parallel_for bulk_for): 节点位于调用方栈上, 零堆分配
        template <typename Node>
            requires std::derived_from<Node, intrusive_node>
        std::expected<void, submit_error> submit_intrusive_batch(Node* nodes,
                                                                 std::size_t count) noexcept {
            if (count == 0) {
                return {};
            }
            const std::size_t self = self_worker();
            if (auto ok = admit(self, count, []() noexcept {}); !ok) {
                return ok;
            }
            constexpr int level = level_of(task_priority::normal);
            for (std::size_t i = 0; i < count; ++i) {
                nodes[i].tracer = make_tracer(task_priority::normal);
                publish(self, level, &nodes[i], nodes[i].tracer);
            }
            notify_wake_n(count);
            return {};
        }

        /**
         * @brief 帮助式汇合: 阻塞至 done() 成立
         *
         * 调用者是本池 worker 时边等边执行排队任务, 嵌套汇合永不死锁;
         * 外部调用者直接调用 block() 阻塞等待
         */
        template <typename Done, typename Block>
        void help_until(Done&& done, Block&& block) noexcept {
            if (!in_own_worker()) {
                while (!done()) {
                    block();
                }
                return;
            }
            const std::size_t idx = detail::tls_worker;
            std::uint32_t seed = static_cast<std::uint32_t>(idx) * 0x9E3779B9u + 1u;
            int idle_spins = 0;
            std::chrono::microseconds sleep_us{50};
            while (!done()) {
                if (header_t* n = try_acquire(idx, seed)) {
                    execute_node(n, idx);
                    idle_spins = 0;
                    sleep_us = std::chrono::microseconds{50};
                    continue;
                }
                if (idle_spins < PAUSE_BATCH) {
                    detail::cpu_relax();
                    ++idle_spins;
                } else if (idle_spins == PAUSE_BATCH) {
                    std::this_thread::yield();
                    ++idle_spins;
                } else {
                    std::this_thread::sleep_for(sleep_us);
                    sleep_us = std::min(sleep_us * 2, std::chrono::microseconds{500});
                }
            }
        }

        /// 睡在空闲代际上直至 done() 可能成立; done 的置位方须随后调用 bump_idle.
        template <typename Done>
        void sleep_until_bumped(Done&& done) const noexcept {
            const std::uint32_t g = idle_gen_.load(std::memory_order_seq_cst);
            if (!done()) {
                idle_gen_.wait(g);
            }
        }

        /// 构建融合 submit 节点(shared_state<R> + task_header + 闭包), 未入队
        template <typename R, typename F, typename... Args>
        std::pair<header_t*, tracer_t>
        build_submit_node(task_priority prio, detail::state_ptr<detail::shared_state<R>>& st, F&& f,
                          Args&&... args) {
            constexpr bool takes_tok = detail::takes_token_v<F, Args...>;
            const tracer_t tracer = make_tracer(prio);
            auto make_fn = [&] {
                return [f = std::forward<F>(f),
                        ... a = std::forward<Args>(args)](detail::shared_state<R>& s) mutable -> R {
                    if constexpr (takes_tok) {
                        return std::invoke(std::move(f), s.get_token(), std::move(a)...);
                    } else {
                        return std::invoke(std::move(f), std::move(a)...);
                    }
                };
            };
            using fn_t = decltype(make_fn());
            using state_node_t = submit_state<R, takes_tok, fn_t>;

            auto* raw = new state_node_t(tracer, make_fn);
            st = detail::state_ptr<detail::shared_state<R>>::adopt(raw);
            return {static_cast<header_t*>(raw), tracer};
        }

        template <typename R, typename F, typename... Args>
        task<R> submit_impl(task_priority prio, F&& f, Args&&... args) {
            const std::size_t self = self_worker();
            if (self == no_worker && gate_.load(std::memory_order_acquire) != gate_state::open)
                [[unlikely]] {
                return detail::failed_submit_task<R>(submit_error::stopped);
            }
            detail::state_ptr<detail::shared_state<R>> st;
            std::pair<header_t*, tracer_t> built{};
            try {
                built = build_submit_node<R>(prio, st, std::forward<F>(f),
                                             std::forward<Args>(args)...);
            } catch (const std::bad_alloc&) {
                return detail::failed_submit_task<R>(submit_error::out_of_memory);
            }
            const auto& [node, tracer] = built;
            if (auto ok = emit(self, node, prio, tracer); !ok) {
                return failed_submit(std::move(st), ok.error());
            }
            return detail::task_access::make(std::move(st));
        }

        template <typename R>
        [[nodiscard]]
        static task<R> failed_submit(detail::state_ptr<detail::shared_state<R>> st,
                                     submit_error e) noexcept {
            if (!st) [[unlikely]] {
                return detail::failed_submit_task<R>(e);
            }
            st->set_exception(detail::submit_error_ptr(e));
            st->finish();
            return detail::task_access::make(std::move(st));
        }

        template <typename F, typename... Args>
        std::expected<void, submit_error> execute_impl(task_priority prio, F&& f, Args&&... args) {
            const std::size_t self = self_worker();
            if (self == no_worker && gate_.load(std::memory_order_acquire) != gate_state::open)
                [[unlikely]] {
                return std::unexpected(submit_error::stopped);
            }
            const tracer_t tracer = make_tracer(prio);
            node_t* node = make_pooled_node(self, [&] {
                return task_closure{tracer,
                                    [f = std::forward<F>(f), ... a = std::forward<Args>(args)](
                                        bool run, const tracer_t& tr) mutable noexcept {
                                        if (!run) {
                                            tr.end(task_outcome::cancelled);
                                            return;
                                        }
                                        tr.begin();
                                        std::invoke(std::move(f), std::move(a)...);
                                        tr.end(task_outcome::completed);
                                    }};
            });
            if (!node) [[unlikely]] {
                return std::unexpected(submit_error::out_of_memory);
            }
            return emit(self, node, prio, tracer);
        }

        template <typename F, typename... Args>
        std::expected<std::stop_source, submit_error>
        execute_cancellable_impl(task_priority prio, F&& f, Args&&... args) {
            const std::size_t self = self_worker();
            if (self == no_worker && gate_.load(std::memory_order_acquire) != gate_state::open)
                [[unlikely]] {
                return std::unexpected(submit_error::stopped);
            }
            std::stop_source source;
            const tracer_t tracer = make_tracer(prio);
            node_t* node = make_pooled_node(self, [&] {
                return task_closure{
                    tracer, [source, f = std::forward<F>(f), ... a = std::forward<Args>(args)](
                                bool run, const tracer_t& tr) mutable noexcept {
                        if (!run) {
                            tr.end(task_outcome::cancelled);
                            return;
                        }
                        tr.begin();
                        if (source.stop_requested()) {
                            tr.end(task_outcome::cancelled);
                            return;
                        }
                        std::invoke(std::move(f), source.get_token(), std::move(a)...);
                        tr.end(task_outcome::completed);
                    }};
            });
            if (!node) [[unlikely]] {
                return std::unexpected(submit_error::out_of_memory);
            }
            if (auto ok = emit(self, node, prio, tracer); !ok) {
                return std::unexpected(ok.error());
            }
            return source;
        }

        /**
         * @brief 提交登记: 整批 k 个节点一次通过关闭闸门并记入提交数
         */
        template <typename OnReject>
        std::expected<void, submit_error> admit(std::size_t self, std::size_t k,
                                                OnReject&& on_reject) noexcept {
            if (self != no_worker) {
                const auto g = gate_.load(std::memory_order_acquire);
                if (g == gate_state::discarding ||
                    (g == gate_state::draining && !take_drain_budget(k))) [[unlikely]] {
                    on_reject();
                    return std::unexpected(submit_error::stopped);
                }
                add_owned(cells_[self].submitted, k);
                return {};
            }
            if (gate_.load(std::memory_order_acquire) != gate_state::open) [[unlikely]] {
                on_reject();
                return std::unexpected(submit_error::stopped);
            }
            const std::size_t slot = external_slot();
            const std::uint64_t bit = std::uint64_t{1} << slot;
            if ((external_cells_used_.load(std::memory_order_relaxed) & bit) == 0) [[unlikely]] {
                external_cells_used_.fetch_or(bit, std::memory_order_seq_cst);
            }
            const std::size_t cell = n_threads_ + slot;
            cells_[cell].submitted.fetch_add(k, std::memory_order_seq_cst);
            if (gate_.load(std::memory_order_seq_cst) != gate_state::open) [[unlikely]] {
                on_reject();
                cells_[cell].completed.fetch_add(k, std::memory_order_seq_cst);
                announce_idle();
                return std::unexpected(submit_error::stopped);
            }
            return {};
        }

        /// 发布一个已获准的节点. trace 先于入队触发, 确保 on_enqueue 先于 on_begin
        void publish(std::size_t self, int level, header_t* node, const tracer_t& tracer) noexcept {
            tracer.enqueue();
            if (self != no_worker && ctxs_[self].local[level].push(node)) [[likely]] {
                return;
            }
            global_lane(self == no_worker ? detail::tls_external_cell : self, level).push(node);
        }

        gq_t& global_lane(std::size_t producer, int level) noexcept {
            const std::size_t lane = producer & (GLOBAL_LANES - 1);
            return (*globals_)[level * GLOBAL_LANES + lane];
        }

        [[nodiscard]]
        bool in_own_worker() const noexcept {
            return detail::tls_pool == static_cast<const void*>(this);
        }

        [[nodiscard]]
        std::size_t self_worker() const noexcept {
            return in_own_worker() ? detail::tls_worker : no_worker;
        }

        /// 外部线程分片槽号 [0, EXTERNAL_CELLS)
        [[nodiscard]]
        static std::size_t external_slot() noexcept {
            if (detail::tls_external_cell == SIZE_MAX) [[unlikely]] {
                detail::tls_external_cell =
                    detail::g_cell_seq.fetch_add(1, std::memory_order_relaxed) &
                    (EXTERNAL_CELLS - 1);
            }
            return detail::tls_external_cell;
        }

        /// worker 独占单元的单写者递增(免 lock 前缀)
        static void add_owned(std::atomic<std::uint64_t>& counter, std::uint64_t k) noexcept {
            counter.store(counter.load(std::memory_order_relaxed) + k, std::memory_order_release);
        }

        [[nodiscard]]
        bool take_drain_budget(std::size_t k) noexcept {
            const auto n = static_cast<std::int64_t>(k);
            return drain_nested_budget_.fetch_sub(n, std::memory_order_relaxed) >= n;
        }

        /// 执行一个节点(节点自行析构闭包并在需要时回收自身)后发布完成计数
        void execute_node(header_t* n, std::size_t worker) noexcept {
            n->exec(n, this, worker, detail::task_action::run);
            complete_one(worker);
        }

        /// 干净空壳节点的归还: 本地缓存 -> 全局空闲池 -> 分配器
        void recycle_node(node_t* n, std::size_t worker) noexcept {
            if (!ctxs_[worker].cache.push(n)) {
                recycle_batch(n, worker);
            }
        }

        [[gnu::noinline]]
        void recycle_batch(node_t* n, std::size_t worker) noexcept {
            auto& cache = ctxs_[worker].cache;
            n->next = nullptr;
            for (std::size_t i = 1; i < NODE_BATCH; ++i) {
                header_t* spare = cache.pop();
                spare->next = n->next;
                n->next = spare;
            }
            if (!node_pool_->try_push(n)) {
                delete_batch(n);
            }
        }

        void release_external_node(node_t* n) noexcept {
            auto& cache = producer_caches_[external_slot()];
            {
                std::lock_guard lock{cache.lock};
                if (cache.nodes.push(n)) {
                    return;
                }
            }
            delete n;
        }

        void release_node(node_t* n, std::size_t self) noexcept {
            if (self != no_worker) {
                recycle_node(n, self);
            } else {
                release_external_node(n);
            }
        }

        [[nodiscard]]
        std::uint64_t idle_after_publish() noexcept {
            std::atomic_thread_fence(std::memory_order_seq_cst);
            const std::uint64_t s = idle_state_.load(std::memory_order_acquire);
            if (s & DISCARD_WAITER) [[unlikely]] {
                bump_idle();
            }
            return s;
        }

        void notify_wake() noexcept {
            const auto s = idle_after_publish();
            if (spinner_count(s) == 0 && sleeper_count(s) != 0) {
                wake_gen_.fetch_add(1, std::memory_order_release);
                wake_gen_.notify_one();
            }
        }

        void notify_wake_n(std::size_t n) noexcept {
            if (n <= 1) [[unlikely]] {
                notify_wake();
                return;
            }
            const auto s = idle_after_publish();
            const std::uint64_t sleepers = sleeper_count(s);
            const std::uint64_t spinners = spinner_count(s);
            if (sleepers == 0 || n <= spinners) {
                return;
            }
            wake_gen_.fetch_add(1, std::memory_order_release);
            const std::uint64_t want = n - spinners;
            if (want >= sleepers) {
                wake_gen_.notify_all();
                return;
            }
            for (std::uint64_t i = 0; i < want; ++i) {
                wake_gen_.notify_one();
            }
        }

        /// 空闲代际推进: 唤醒挂在 idle_gen_ 上的全部等待者(wait / 排空 / 超时等待 / 外部汇合)
        void bump_idle() const noexcept {
            idle_gen_.fetch_add(1, std::memory_order_seq_cst);
            idle_gen_.notify_all();
            if (timed_waiters_.load(std::memory_order_acquire) != 0) [[unlikely]] {
                std::scoped_lock lk{timed_mtx_};
                timed_cv_.notify_all();
            }
        }

        void announce_idle() const noexcept {
            if (idle_waiters_.load(std::memory_order_seq_cst) != 0 && is_idle()) {
                bump_idle();
            }
        }

        void complete_one(std::size_t worker) noexcept {
            add_owned(cells_[worker].completed, 1);
        }

        static constexpr int level_of(task_priority p) noexcept {
            NEXUS_CONTRACT_ASSERT(!PRIORITY || std::to_underlying(p) < LEVELS);
            return PRIORITY ? LEVELS - 1 - static_cast<int>(std::to_underlying(p)) : 0;
        }

        node_t* acquire_node(std::size_t self) noexcept {
            if (self != no_worker) {
                if (auto* n = ctxs_[self].cache.pop()) [[likely]] {
                    return static_cast<node_t*>(n);
                }
                if (auto* n = refill_nodes(ctxs_[self].cache)) {
                    return static_cast<node_t*>(n);
                }
                return new (std::nothrow) node_t;
            }
            auto& cache = producer_caches_[external_slot()];
            {
                std::lock_guard lock{cache.lock};
                if (auto* n = cache.nodes.pop()) [[likely]] {
                    return static_cast<node_t*>(n);
                }
                if (auto* n = refill_nodes(cache.nodes)) {
                    return static_cast<node_t*>(n);
                }
            }
            return new (std::nothrow) node_t;
        }

        template <std::size_t Capacity>
        header_t* refill_nodes(detail::node_cache<header_t, Capacity>& cache) noexcept {
            static_assert(Capacity >= NODE_BATCH);
            NEXUS_CONTRACT_ASSERT(cache.size() == 0);
            header_t* node = node_pool_->try_pop();
            if (!node) {
                return nullptr;
            }
            header_t* rest = std::exchange(node->next, nullptr);
            cache.adopt(rest, NODE_BATCH - 1);
            return node;
        }

        static void delete_batch(header_t* node) noexcept {
            while (node) {
                header_t* next = node->next;
                delete static_cast<node_t*>(node);
                node = next;
            }
        }

        void abandon(header_t* n) noexcept {
            n->exec(n, this, no_worker, detail::task_action::cancel);
        }

        void release_unrun(header_t* n, std::size_t self) noexcept {
            n->exec(n, this, self, detail::task_action::destroy);
        }

        void spawn_workers() {
            workers_.reserve(n_threads_);
            for (std::size_t i = 0; i < n_threads_; ++i) {
                workers_.emplace_back([this, i] { worker_main(i); });
            }
        }

        void retire_workers() noexcept {
            quitting_.store(true, std::memory_order_release);
            wake_gen_.fetch_add(1, std::memory_order_release);
            wake_gen_.notify_all();
            workers_.clear();
            flush_freelists();
        }

        /// 尝试登记为自旋者(受 MAX_SPINNERS 上限约束): 避免稀疏负载下全核空烧
        [[nodiscard]]
        bool try_enter_spinner() noexcept {
            const std::uint64_t limit = std::min<std::uint64_t>(MAX_SPINNERS, n_threads_);
            std::uint64_t cur = idle_state_.load(std::memory_order_relaxed);
            while (spinner_count(cur) < limit) {
                if (idle_state_.compare_exchange_weak(cur, cur + SPINNER_UNIT,
                                                      std::memory_order_relaxed,
                                                      std::memory_order_relaxed)) {
                    return true;
                }
            }
            return false;
        }

        void worker_main(std::size_t idx) {
            detail::tls_pool = static_cast<const void*>(this);
            detail::tls_worker = idx;
            std::uint32_t seed = static_cast<std::uint32_t>(idx) * 0x9E3779B9u + 1u;

            while (true) {
                header_t* n = try_acquire(idx, seed);
                if (!n) {
                    announce_idle();
                }
                if (!n && spin_budget_ > std::chrono::microseconds{0}) {
                    // 先做极短无登记探测吸收热交接, 落空再竞争有限自旋者名额
                    for (int s = 0; s < PAUSE_BATCH && !n; ++s) {
                        detail::cpu_relax();
                        n = try_acquire(idx, seed);
                    }
                    if (!n && try_enter_spinner()) {
                        // 登记后先过 seq_cst 栅栏再通告空闲并巡检, 与 notify_wake 配对
                        std::atomic_thread_fence(std::memory_order_seq_cst);
                        announce_idle();
                        const auto deadline = std::chrono::steady_clock::now() + spin_budget_;
                        while (!n) {
                            for (int s = 0; s < PAUSE_BATCH && !n; ++s) {
                                detail::cpu_relax();
                                n = try_acquire(idx, seed);
                            }
                            if (n || std::chrono::steady_clock::now() >= deadline) {
                                break;
                            }
                        }
                        const std::uint64_t prev =
                            idle_state_.fetch_sub(SPINNER_UNIT, std::memory_order_relaxed);
                        if (spinner_count(prev) == 1) {
                            std::atomic_thread_fence(std::memory_order_seq_cst);
                            if (sleeper_count(idle_state_.load(std::memory_order_acquire)) != 0) {
                                wake_queued_workers();
                            }
                        }
                    }
                }
                if (n) {
                    execute_node(n, idx);
                    continue;
                }

                const std::uint32_t g = wake_gen_.load(std::memory_order_acquire);
                if (quitting_.load(std::memory_order_acquire)) [[unlikely]] {
                    break;
                }
                idle_state_.fetch_add(SLEEPER_UNIT, std::memory_order_relaxed);
                std::atomic_thread_fence(std::memory_order_seq_cst);
                if (header_t* m = try_acquire<true>(idx, seed)) {
                    idle_state_.fetch_sub(SLEEPER_UNIT, std::memory_order_relaxed);
                    execute_node(m, idx);
                    continue;
                }
                announce_idle();
                wake_gen_.wait(g);
                idle_state_.fetch_sub(SLEEPER_UNIT, std::memory_order_relaxed);
            }

            detail::tls_pool = nullptr;
        }

        /// 按队列近似深度按比例批量摘取: 粗粒度少量任务时每人取 1 个避免单 worker 吞尽全批,
        /// 积压较多时批量取走 GLOBAL_BATCH 摊薄 CAS 开销; 始终至少走一次完整 pop 保证线性化
        [[nodiscard]]
        header_t* acquire_global(std::size_t idx, int level, std::size_t queue) noexcept {
            auto& q = (*globals_)[queue];
            const std::size_t want =
                n_threads_ == 1
                    ? GLOBAL_BATCH
                    : std::clamp<std::size_t>(q.size_approx() / n_threads_, 1, GLOBAL_BATCH);
            if (want == 1) {
                return q.pop();
            }
            std::array<header_t*, GLOBAL_BATCH> batch;
            if (const auto count = q.pop_batch(std::span{batch.data(), want}); count != 0) {
                auto& self = ctxs_[idx];
                for (std::size_t i = 1; i < count; ++i) {
                    const std::size_t next = n_threads_ == 1 ? count - i : i;
                    const bool stored = self.local[level].push(batch[next]);
                    NEXUS_CONTRACT_ASSERT(stored);
                    static_cast<void>(stored);
                }
                if (count > 1 && n_threads_ > 1) {
                    notify_wake_n(count);
                }
                return batch[0];
            }
            return nullptr;
        }

        /// 取一个任务: 自有本地(高->低) -> 全局分片(高->低) -> 窃取他人本地(FIFO)
        template <bool ExactSteal = false>
        [[nodiscard]]
        header_t* try_acquire(std::size_t idx, std::uint32_t& seed) noexcept {
            auto& self = ctxs_[idx];
            for (int lv = 0; lv < LEVELS; ++lv) {
                if (auto* n = self.local[lv].pop()) [[likely]] {
                    return n;
                }
            }
            std::size_t first_lane = idx & (GLOBAL_LANES - 1);
            if constexpr (GLOBAL_LANES > 1) {
                const std::size_t round = ++self.global_round;
                if ((round & (GLOBAL_ROTATE_PROBES - 1)) == 0) {
                    first_lane = (idx + (round / GLOBAL_ROTATE_PROBES)) & (GLOBAL_LANES - 1);
                }
            }
            for (int lv = 0; lv < LEVELS; ++lv) {
                for (std::size_t step = 0; step < GLOBAL_LANES; ++step) {
                    const std::size_t lane = (first_lane + step) & (GLOBAL_LANES - 1);
                    const std::size_t queue = lv * GLOBAL_LANES + lane;
                    if (auto* n = acquire_global(idx, lv, queue)) {
                        return n;
                    }
                }
            }
            if (n_threads_ <= 1) {
                return nullptr;
            }
            std::size_t vi = bounded_rand(xorshift(seed), n_threads_);
            for (std::size_t k = 0; k < n_threads_; ++k) {
                if (++vi == n_threads_) {
                    vi = 0;
                }
                if (vi == idx) {
                    continue;
                }
                auto& victim = ctxs_[vi];
                for (int lv = 0; lv < LEVELS; ++lv) {
                    if (auto* n = victim.local[lv].template steal<ExactSteal>()) {
                        return n;
                    }
                }
            }
            return nullptr;
        }

        static std::uint32_t xorshift(std::uint32_t& s) noexcept {
            s ^= s << 13;
            s ^= s >> 17;
            s ^= s << 5;
            return s;
        }

        [[nodiscard]]
        static constexpr std::size_t bounded_rand(std::uint32_t r, std::size_t n) noexcept {
            return static_cast<std::size_t>((static_cast<std::uint64_t>(r) * n) >> 32);
        }

        [[gnu::noinline]]
        void wake_queued_workers() noexcept {
            std::size_t queued = 0;
            for (const auto& q : *globals_) {
                queued += q.size_approx();
            }
            for (int lv = 0; lv < LEVELS; ++lv) {
                for (std::size_t i = 0; i < n_threads_; ++i) {
                    queued += ctxs_[i].local[lv].size_approx();
                }
            }
            if (queued != 0) {
                notify_wake_n(queued);
            }
        }

        /// 排空全部未开始的任务, 并收敛与并发在途提交的竞争窗口(仅 discard 使用)
        void drop_all_queued() noexcept {
            const idle_waiter registered{*this};
            idle_state_.fetch_or(DISCARD_WAITER, std::memory_order_relaxed);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            const std::size_t slot = external_slot();
            const std::uint64_t bit = std::uint64_t{1} << slot;
            if ((external_cells_used_.load(std::memory_order_relaxed) & bit) == 0) {
                external_cells_used_.fetch_or(bit, std::memory_order_seq_cst);
            }
            const std::size_t cell = n_threads_ + slot;
            auto account_drop = [this, cell](header_t* n) noexcept {
                abandon(n);
                cells_[cell].completed.fetch_add(1, std::memory_order_seq_cst);
            };

            for (;;) {
                const auto generation = idle_gen_.load(std::memory_order_seq_cst);
                std::size_t got = 0;
                for (auto& queue : *globals_) {
                    while (auto* n = queue.pop()) {
                        account_drop(n);
                        ++got;
                    }
                }
                for (std::size_t i = 0; i < n_threads_; ++i) {
                    for (int lv = 0; lv < LEVELS; ++lv) {
                        while (auto* n = ctxs_[i].local[lv].template steal<true>()) {
                            account_drop(n);
                            ++got;
                        }
                    }
                }
                if (got == 0 && is_idle()) {
                    bump_idle();
                    break;
                }
                if (got == 0) {
                    idle_gen_.wait(generation);
                }
            }
            idle_state_.fetch_and(~DISCARD_WAITER, std::memory_order_relaxed);
        }

        void flush_freelists() noexcept {
            for (std::size_t i = 0; i < n_threads_; ++i) {
                while (auto* n = ctxs_[i].cache.pop()) {
                    delete static_cast<node_t*>(n);
                }
            }
            for (std::size_t i = 0; i < EXTERNAL_CELLS; ++i) {
                auto& cache = producer_caches_[i];
                std::lock_guard lock{cache.lock};
                while (auto* n = cache.nodes.pop()) {
                    delete static_cast<node_t*>(n);
                }
            }
            while (auto* batch = node_pool_->try_pop()) {
                delete_batch(batch);
            }
        }

        alignas(64) std::atomic<gate_state> gate_{gate_state::open};
        alignas(64) std::atomic<std::uint32_t> wake_gen_{0};
        alignas(64) mutable std::atomic<std::uint32_t> idle_gen_{0};
        mutable std::atomic<std::uint32_t> idle_waiters_{0};
        mutable std::atomic<std::uint32_t> timed_waiters_{0};
        alignas(64) std::atomic<std::uint64_t> external_cells_used_{0};
        alignas(64) std::atomic<std::uint64_t> idle_state_{0};
        alignas(64) std::atomic<bool> quitting_{false};
        alignas(64) std::atomic<std::uint64_t> id_seq_{0};

        std::mutex shutdown_mtx_;
        mutable std::mutex timed_mtx_;
        mutable std::condition_variable timed_cv_;
        std::atomic<std::int64_t> drain_nested_budget_{DRAIN_NESTED_BUDGET};

        std::unique_ptr<worker_ctx_t[]> ctxs_;
        std::unique_ptr<accounting_cell[]> cells_;
        std::unique_ptr<node_pool_t> node_pool_;
        std::unique_ptr<producer_cache[]> producer_caches_;
        std::vector<std::jthread> workers_;
        std::unique_ptr<global_array_t> globals_;
        [[no_unique_address]] std::conditional_t<TRACE, trace_hooks, std::monostate> hooks_;
        std::size_t n_threads_ = 0;
        std::chrono::microseconds spin_budget_;

        [[nodiscard]]
        static std::conditional_t<TRACE, trace_hooks, std::monostate> take_hooks(
            options& opts) noexcept {
            if constexpr (TRACE) {
                return std::move(opts.hooks);
            } else {
                return std::monostate{};
            }
        }

        friend struct detail::pool_access;
    };

    /// 默认别名: 无特性的基础形态
    using pool = basic_pool<>;

    namespace detail {
        template <typename Pool>
        inline constexpr bool is_basic_pool_v = false;

        template <auto... Flags>
        inline constexpr bool is_basic_pool_v<basic_pool<Flags...>> = true;

        struct pool_access {
            template <typename Pool>
            using intrusive_node = typename Pool::intrusive_node;

            template <typename Pool>
            static std::expected<void, submit_error>
            submit_intrusive(Pool& p, intrusive_node<Pool>& node) noexcept {
                return p.submit_intrusive(node);
            }
            template <typename Pool, typename Node>
            static std::expected<void, submit_error>
            submit_intrusive_batch(Pool& p, Node* nodes, std::size_t count) noexcept {
                return p.submit_intrusive_batch(nodes, count);
            }
            template <typename Pool, typename Rng, typename Make>
            static std::expected<void, submit_error> execute_each(Pool& p, Rng&& rng, Make&& make) {
                return p.execute_each(std::forward<Rng>(rng), std::forward<Make>(make));
            }
            template <typename Pool, typename Done, typename Block>
            static void help_until(Pool& p, Done&& done, Block&& block) noexcept {
                p.help_until(std::forward<Done>(done), std::forward<Block>(block));
            }
            template <typename Pool, typename Done>
            static void sleep_until_bumped(const Pool& p, Done&& done) noexcept {
                p.sleep_until_bumped(std::forward<Done>(done));
            }
            template <typename Pool>
            static void bump(const Pool& p) noexcept {
                p.bump_idle();
            }
        };
    } // namespace detail

} // namespace huxint::nexus
