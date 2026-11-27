#pragma once
#include "nexus/detail/chase_lev.hpp"
#include "nexus/detail/contract_assert.hpp"
#include "nexus/detail/cpu_relax.hpp"
#include "nexus/detail/global_queue.hpp"
#include "nexus/detail/mpmc_ring.hpp"
#include "nexus/detail/node_cache.hpp"
#include "nexus/detail/sbo_function.hpp"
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
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <inplace_vector>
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

        /// 任务节点: 窃取队列与全局队列上流转的实体. 稳态由每 worker 空闲链表回收;
        /// 队列槽中仅存指针(平凡可拷贝), 保证 Chase-Lev 读-CAS 语义安全
        ///
        /// 布局: 热字段连续排在节点头部 - 链接字(偏移 0), 闭包的分发表指针(8),
        /// 闭包本体(16 起). 节点在提交线程与执行线程之间来回流转, 构造、执行、
        /// 回收碰的都是这一段; 小闭包的任务因此多数只碰一条缓存行.
        /// 节点保持 128B, 按 max_align_t 对齐
        struct alignas(std::max_align_t) task_node {
            /// 闭包缓冲容量: 128B 减去链接字与分发表指针
            static constexpr std::size_t sbo_bytes = 128 - 2 * sizeof(void*);
            using body_t = sbo_function<sbo_bytes, void(bool), alignof(std::max_align_t)>;

            /// 批量提交暂存、全局队列溢出与空闲节点复用此链接, 每个节点同时只在一条链上.
            task_node* next = nullptr;
            /// 任务闭包. 实参 run: true = 执行; false = 已入队任务在关闭 discard 时被丢弃,
            /// 闭包据此完成取消收尾(终结结果通道、汇总计数或发出 cancelled 追踪事件)
            body_t body;
        };
        static_assert(sizeof(task_node) == 128, "task_node must remain 128 bytes");
        /// 闭包缓冲落在 max_align_t 对齐的地址上: 兑现 body_t 的 InplaceAlign
        static_assert((offsetof(task_node, body) + task_node::body_t::storage_offset) %
                              alignof(std::max_align_t) ==
                          0,
                      "task_node must place the closure buffer at a max-aligned offset");

        /// worker 线程上下文: 空闲节点缓存 + 分层本地 deque
        template <std::size_t Levels, std::size_t LocalCap, std::size_t CacheCap>
        struct alignas(64) worker_ctx {
            node_cache<task_node, CacheCap> cache; ///< 仅所有者线程访问, 带上限
            std::size_t global_round = 0;          ///< 仅所有者使用的全局分片轮询序号
            std::array<chase_lev_deque<task_node*, LocalCap>, Levels> local{};
        };

        /// 线程内当前池与 worker 身份(嵌套提交路由用). constinit: 常量
        /// 初始化, 免去 TLS 动态初始化守卫检查
        inline constinit thread_local const void* tls_pool = nullptr;
        inline constinit thread_local std::size_t tls_worker = 0;
        /// 非 worker 提交者(外部生产者 / 排空线程)的记账分片槽号: 首次
        /// 提交时自全局序号取模惰性分配, SIZE_MAX 为未分配哨兵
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

        /// 池私有设施的库内访问口: 批量汇合(parallel_for)与调度器(execution.hpp)经此接线
        struct pool_access;

    } // namespace detail

    /**
     * @brief 固定容量工作窃取线程池
     *
     * 架构: 每线程分层本地 deque(LIFO)+ Chase-Lev 窃取(FIFO, 随机 victim 起点)
     * + 分层全局可扩容队列兜底(Vyukov 环 + 溢出链). 外部提交进全局,
     * worker 内嵌套提交进本地, 本地溢出落全局; 全局环满则转入同序溢出链,
     * 提交不等待队列腾空, 不因容量耗尽被拒绝
     *
     * 计数: 提交与完成分别累加到调用线程的分片, worker 独占各自的缓存行
     * 并以单写者存储累加(热路径无 lock 指令). 空闲判定在两次稳定的提交快照
     * 之间核对完成总数, 同时取得任务写入的可见性. 外部提交的登记与关闭闸门
     * 以 seq_cst 定序(见 admit / is_idle)
     *
     * 零 throw: 库自身的一切失败经 std::expected / submit_status 或任务的结果通道报告
     * (submit 的提交失败折入 task, 经 submit_error_of 还原); submit / submit_each
     * 的任务体异常被捕获并透传至结果通道; execute 与 fork_join 的入队分支要求任务体
     * 调用本身 noexcept, 保证工作线程上遗忘型任务零异常逃逸. 所有按值捕获的提交入口
     * (含 submit, submit_each, execute, fork_join)在提交期运行的**用户代码**(callable
     * 与实参的拷贝/移动构造, 以及 submit_each 的输入区间求值)若抛出异常: bad_alloc 折成
     * submit_error::out_of_memory, 其余用户异常原样透传给调用方(不误标为 OOM)
     *
     * 取消: 每个任务状态都带取消标志, 未开跑即取消的任务体被跳过并标记
     * operation_cancelled; 真正的 stop_source 仅在 callable 轮询 token 时实体化
     *
     * @tparam Flags 特性标签(值, 无序): priority / trace / worker_cap<N> /
     *               queue_cap<Global, Local>, 如 basic_pool<priority, trace>
     */
    template <auto... Flags>
        requires(detail::pool_flag<decltype(Flags)> && ...)
    class basic_pool {
        static_assert(detail::worker_cap_count_v<decltype(Flags)...> <= 1,
                      "worker_cap<N> may appear at most once");
        static_assert(detail::queue_cap_count_v<decltype(Flags)...> <= 1,
                      "queue_cap<Global, Local> may appear at most once");

        static constexpr bool PRIORITY =
            detail::has_flag_v<detail::priority_flag, decltype(Flags)...>;
        static constexpr bool TRACE = detail::has_flag_v<detail::trace_flag, decltype(Flags)...>;
        static constexpr int LEVELS = PRIORITY ? 3 : 1;
        static constexpr std::size_t WORKER_CAP = detail::worker_capacity_v<decltype(Flags)...>;
        /// 本地 deque / 全局环每层容量, 由 queue_cap<Global, Local> 标签配置
        /// (合法性由标签类型约束, 取舍与缺省见 tags.hpp)
        static constexpr std::size_t LOCAL_CAP = detail::queue_local_cap_v<decltype(Flags)...>;
        static constexpr std::size_t GLOBAL_CAP = detail::queue_global_cap_v<decltype(Flags)...>;
        /// 每 worker 空闲节点缓存上限. 无上限时外部线程持续提交会让缓存长度
        /// 随累计任务数单调增长(节点归还进执行者的缓存, 外部生产者永远不来取)
        static constexpr std::size_t NODE_CACHE_CAP = 1024;
        /// 全局空闲节点池上限: worker 本地缓存溢出时归还于此, 供外部生产者
        /// 跨线程复用. 无此环节则每任务一次跨线程 free, 实测 fire-and-forget
        /// 吞吐掉约 4 倍
        static constexpr std::size_t NODE_POOL_CAP = 4096;
        static constexpr std::size_t NODE_BATCH = 8;
        static_assert(NODE_CACHE_CAP >= NODE_BATCH);
        // 总环容量分摊到分片, 每片至少两个槽; 每个外部线程固定路由到一片.
        static constexpr std::size_t GLOBAL_LANES = std::min<std::size_t>(GLOBAL_CAP / 2, 8);
        static constexpr std::size_t GLOBAL_LANE_CAP = GLOBAL_CAP / GLOBAL_LANES;
        static constexpr std::size_t GLOBAL_ROTATE_PROBES = 16;
        static constexpr std::size_t GLOBAL_BATCH = std::min<std::size_t>(LOCAL_CAP, 8);
        /// draining 期 worker 嵌套提交的放行预算: 防"自适应派生"型任务
        /// (派生速率不衰减)在关闭窗口内无限繁殖令 shutdown 永不返回.
        /// 覆盖约 depth-21 满二叉树的派生量, 耗尽退回拒绝(stopped);
        /// 正常运行零触碰
        static constexpr std::int64_t DRAIN_NESTED_BUDGET = 4'000'000;
        static constexpr int PAUSE_BATCH = 16; ///< 每轮探测间的让核步长
        static constexpr std::size_t MAX_THREADS = 65536;
        enum class gate_state : std::uint8_t { open, draining, discarding };
        /// 高 32 位计自旋者, 低 31 位计睡眠者, 第 31 位登记 discard 等待者.
        /// MAX_THREADS 使两侧计数不会进位到其他字段.
        static constexpr std::uint64_t SPINNER_UNIT = std::uint64_t{1} << 32;
        static constexpr std::uint64_t SLEEPER_UNIT = 1;
        static constexpr std::uint64_t DISCARD_WAITER = std::uint64_t{1} << 31;
        /// 外部线程共享固定数量的分片; worker 的分片单独分配, 不与生产者碰撞.
        static constexpr std::size_t EXTERNAL_CELLS = 256;

        [[nodiscard]]
        static constexpr std::uint64_t spinner_count(std::uint64_t s) noexcept {
            return s >> 32;
        }
        [[nodiscard]]
        static constexpr std::uint64_t sleeper_count(std::uint64_t s) noexcept {
            return s & (DISCARD_WAITER - 1);
        }

        /// 需扫描的记账单元数: worker 单元 + 已分配出去的外部分片. 外部线程
        /// 先领分片号(g_cell_seq, seq_cst)再首次登记提交, 故读取时尚未领号的
        /// 线程, 其登记在全序上晚于本次读取, 与观察结束后才发生的提交无异;
        /// 每轮扫描各自重读上界, 期间新领号者的登记使两次提交快照不等.
        /// 常见进程只有少数外部生产者, 免去每次扫满 EXTERNAL_CELLS 行
        [[nodiscard]]
        std::size_t live_cells() const noexcept {
            return n_threads_ +
                   std::min(detail::g_cell_seq.load(std::memory_order_seq_cst), EXTERNAL_CELLS);
        }

        [[nodiscard]]
        std::uint64_t submitted_count() const noexcept {
            std::uint64_t sum = 0;
            for (std::size_t i = 0, n = live_cells(); i < n; ++i) {
                sum += cells_[i].submitted.load(std::memory_order_seq_cst);
            }
            return sum;
        }

        /**
         * @brief 全池判空: 两趟提交快照夹一趟完成快照, 三者相等才算空
         *
         * 所有计数单调递增. 两趟提交总数相等, 即每个单元在两次读取之间未变;
         * 完成总数也与之相等才判空. 读取一律 seq_cst.
         *
         * 写入方分两类. 外部线程的单元用 seq_cst RMW(与关闭闸门同处全序, 见
         * admit). worker 的单元是单写者 release 存储(见 add_owned), 其正确性
         * 不靠全序, 靠 happens-before 链:
         *  - 读到某 worker 的完成数 c, 即与它"第 c 次完成发布"同步. 被完成的
         *    每个任务, 其提交登记先于入队, 入队先于取出执行(队列的 release/
         *    acquire), 故都先于该完成发布, 进而先于本线程的第二趟提交扫描 -
         *    第二趟必把它们全数计入(读一致性不许回退);
         *  - 于是"完成快照覆盖的任务集" ⊆ "第二趟提交快照覆盖的任务集",
         *    二者基数相等则集合相等: 被计入提交的任务全部已完成;
         *  - 已完成任务在体内派生的子任务, 其登记在程序序上先于父任务的完成
         *    发布, 同样被第二趟计入 - 结论对后代封闭.
         * 完成数的 acquire 观测同时发布任务体与捕获析构的写入.
         * 计数绕回的前提与队列索引相同: 一次观察期间不能发生 2^64 次操作.
         */
        [[nodiscard]]
        bool is_idle() const noexcept {
            const std::uint64_t submitted = submitted_count();
            std::uint64_t completed = 0;
            for (std::size_t i = 0, n = live_cells(); i < n; ++i) {
                completed += cells_[i].completed.load(std::memory_order_seq_cst);
            }
            return submitted == completed && submitted == submitted_count();
        }

        using node_t = detail::task_node;
        using gq_t = detail::global_queue<node_t, GLOBAL_LANE_CAP>;
        // 位图记录哪些队列已构造. 队列析构平凡, 归还存储时可一并结束其生命周期.
        static_assert(std::is_trivially_destructible_v<gq_t>);
        union global_lane_storage {
            gq_t queue;
            global_lane_storage() noexcept {} // 由 global_lane 在首次使用时 construct_at.
        };
        using global_array_t = std::array<global_lane_storage, LEVELS * GLOBAL_LANES>;
        using worker_ctx_t = detail::worker_ctx<LEVELS, LOCAL_CAP, NODE_CACHE_CAP>;
        using node_pool_t = detail::mpmc_ring<node_t*, NODE_POOL_CAP / NODE_BATCH>;
        struct alignas(64) accounting_cell {
            std::atomic<std::uint64_t> submitted{0};
            std::atomic<std::uint64_t> completed{0};
        };
        struct alignas(64) producer_cache {
            detail::node_cache<node_t, NODE_BATCH> nodes;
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

        static constexpr std::chrono::microseconds DEFAULT_SPIN_BUDGET{64};

    public:
        struct options {
            std::size_t threads = 0; ///< 0 -> hardware_concurrency()
            /// 睡眠前忙等时间预算. 任务常成簇到达(嵌套提交, 往返模式), 一小段
            /// 自旋即可吸收"生产者已在路上"的窗口, 免去每次 futex 睡/醒的内核
            /// 往返 - 实测将空池往返 P50 从 ~55µs 降至亚微秒级. 以时间而非
            /// 次数计, 跨主频可移植; 到期仍无任务才真正睡眠. 0 = 不自旋直接
            /// 睡. 另一面: 任务到达间隔稳定小于该值时 N 个 worker 会全程占核,
            /// 稀疏流量的服务型池宜调小
            std::chrono::microseconds spin_budget = DEFAULT_SPIN_BUDGET;
            trace_hooks hooks{}; ///< 仅 trace 标签下生效
        };

        /**
         * @brief 直接构造
         *
         * 这是全库唯一可能抛出的入口 - 构造期资源获取(worker 上下文分配,
         * 线程创建)失败无法经返回值表达. 需要严格零 throw 时请改用 try_create()
         *
         * @pre opts.threads ≤ MAX_THREADS
         * @pre 带 worker_cap<N> 标签时 opts.threads ≤ N
         */
        explicit basic_pool(options opts = {})
            : hooks_(take_hooks(opts)), spin_budget_(opts.spin_budget) {
            NEXUS_CONTRACT_ASSERT(opts.threads <= MAX_THREADS);
            NEXUS_CONTRACT_ASSERT(WORKER_CAP == 0 || opts.threads <= WORKER_CAP);
            n_threads_ = opts.threads
                             ? opts.threads
                             : std::max<std::size_t>(std::jthread::hardware_concurrency(), 1uz);
            // 契约在 release 构建下关闭, 而 inplace_vector 溢出会抛 -> 无条件收紧,
            // 保证"零 throw"不依赖构建选项
            if constexpr (WORKER_CAP != 0) {
                n_threads_ = std::min(n_threads_, WORKER_CAP);
            }

            // 队列先于 worker 就位, 且置于 try 之外: 收尾路径(flush_freelists)
            // 要解引用 node_pool_, 只有 worker 已启动的失败才需要那条路径
            ctxs_ = std::make_unique<worker_ctx_t[]>(n_threads_);
            node_pool_ = std::make_unique<node_pool_t>();
            producer_caches_ = std::make_unique<producer_cache[]>(EXTERNAL_CELLS);
            // 预留全部地址, 各分片在首次发布时按需构造.
            globals_ = std::make_unique_for_overwrite<global_array_t>();
            cells_ = std::make_unique<accounting_cell[]>(n_threads_ + EXTERNAL_CELLS);
            try {
                spawn_workers();
            } catch (...) {
                // 已就位的 worker 只在看到退出判据后才离场: 先置位并唤醒, 再
                // join, 最后清空节点缓存, 之后异常方可继续传播; 若跳过这步,
                // 成员析构中 jthread 的 join 会永久阻塞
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
         * get() 的错误经 submit_error_of 还原为 submit_error. 故提交与组合可
         * 直接串联: `when_all(p.submit(a), p.submit(b)).map(...)`
         *
         * @throws 提交期由**用户代码**(callable 与实参的拷贝/移动构造)抛出的
         *         非 bad_alloc 异常原样透传; bad_alloc 折成 out_of_memory
         */
        template <typename F, typename... Args>
            requires(!std::same_as<std::remove_cvref_t<F>, task_priority>) &&
                    detail::submittable<F, Args...> // 不可调用对象在重载处即报, 而非深入实现后才报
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
         * 与逐元素 submit 的差异仅在通知摊薄与两阶段提交:
         *  - 阶段一构建全部节点(不入队), 构建期失败整体回滚, 无半成品;
         *  - 阶段二整批一次登记, 仅池已关闭可败 - 此时整批回滚并以 stopped
         *    报错, 无一入队; 获准则依序发布
         *
         * 元素按值拷贝进各闭包(任务并发执行, 不得共享可变状态); 零拷贝
         * 需求请用 parallel_map/parallel_for. callable 同样支持 stop_token
         * 首参; 以 normal 优先级入队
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
            auto ok = emit_each(self, rng, [&](auto&& e) -> std::pair<node_t*, tracer_t> {
                // 句柄槽先于节点备好: 节点一经建成即归骨架回滚, 其后的登记不得再抛
                if (out.size() == out.max_size()) [[unlikely]] {
                    return {nullptr, {}};
                }
                out.emplace_back();
                std::shared_ptr<detail::shared_state<R>> st;
                auto built = build_submit_node(self, task_priority::normal, st, f,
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
         *
         * @return 失败仅在提交边界发生(池已停 / 内存不足); 提交期用户捕获构造抛出的
         *         非 bad_alloc 异常原样透传. 即发即忘的调用方通常不关心提交被拒,
         *         故不强制检查返回值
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
        /// 互斥约束: 无 token 也可调用的 callable 一律归普通重载 - 泛型
        /// callable(如 [](auto&&...) noexcept)对两条路皆可行, takes_token_v 排斥之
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
         * @brief 结构化 work-first 派生: f 提交入池, g 由调用线程内联执行
         *
         * 递归分治的惯用形态: 提交分支先入队供任何 worker 窃取, 内联分支
         * 沿调用栈深度优先执行, 保有缓存局部性; 每层只付一次提交通道,
         * 较双提交省一半入队与记账开销. 返回后两分支各自在途, 以池级
         * wait()/shutdown 汇合 - 自身不阻塞, 故在 worker 内调用安全(与
         * wait/shutdown 相反). f 须 noexcept(与 execute 同); g 直接内联,
         * 其异常按直接调用语义传播(worker 内由任务体的异常通道接住).
         * 提交失败(已停/OOM)则 g 不执行, 以免半棵计算树落空
         */
        template <typename F1, typename F2>
            requires detail::capturable<F1> &&
                     std::is_nothrow_invocable_v<std::decay_t<F1>&&> &&
                     std::invocable<F2&&>
        submit_status fork_join(F1&& f, F2&& g) {
            // 先入队的 f 先可窃取, 再跑内联分支(work-first). g 置于 OOM 守卫之外:
            // 其异常(含 bad_alloc)属直接调用语义, 不得被折成提交失败
            auto ok = guard_oom(
                [&] { return execute_impl(task_priority::normal, std::forward<F1>(f)); });
            if (ok) {
                std::invoke(std::forward<F2>(g));
            }
            return ok;
        }

        /// 阻塞直至全部任务完成(排队 + 运行中). 虚假唤醒安全.
        /// 唤醒由"干完手头活的 worker"在取活落空时发出(见 announce_idle),
        /// 常态紧跟最后一次完成, 登记竞态由自旋者登记与入睡前的通告收敛
        /// @pre 调用者不得运行在本池的 worker 上(含任务体、trace 钩子、内联续延及
        ///      捕获对象的析构) - 当前任务的完成计数尚未发布, 等待归零必自锁
        ///      (Debug 构建下契约断言终止)
        void wait() const noexcept {
            NEXUS_CONTRACT_ASSERT(!in_own_worker());
            if (is_idle()) {
                return; // 已空: 不登记, 不碰等待者计数所在的共享行
            }
            const idle_waiter registered{*this};
            for (;;) {
                // 先读代际再判空: 判空之后才发生的通告必令 wait(g) 立即返回
                const std::uint32_t g = idle_gen_.load(std::memory_order_acquire);
                if (is_idle()) {
                    return;
                }
                idle_gen_.wait(g); // futex 睡眠; 通告方 bump 代际唤醒
            }
        }

        /// @return true=全部完成; false=超时(轮询精度约 100µs)
        template <typename Rep, typename Period>
        [[nodiscard]]
        bool wait_for(const std::chrono::duration<Rep, Period>& d) const noexcept {
            return wait_until(std::chrono::steady_clock::now() + d);
        }

        /// @return true=全部完成; false=到点未完(轮询精度约 100µs)
        template <typename Clock, typename Dur>
        [[nodiscard]]
        bool wait_until(const std::chrono::time_point<Clock, Dur>& tp) const noexcept {
            while (!is_idle()) {
                const auto now = Clock::now();
                if (now >= tp) {
                    return false;
                }
                // 单轮睡眠不超过剩余时限: 到点即刻复检, 不因固定步长过冲
                std::this_thread::sleep_for(
                    std::min(std::chrono::duration_cast<std::chrono::nanoseconds>(tp - now),
                             std::chrono::nanoseconds(100'000)));
            }
            return true;
        }

        /// 关闭. drain: 排空后退出(默认); discard: 丢弃未开始的任务立即退出
        /// 运行中任务两种策略下都会等待完成(jthread join 的固有语义), discard
        /// 仅跳过排队任务的执行. drain 期间正在运行任务在 worker 内的嵌套
        /// 派生被放行(有限预算, 见 DRAIN_NESTED_BUDGET), 在途计算树得以
        /// 整体完成而非中途断链; discard 则连嵌套派生一并拒绝. 可并发调用:
        /// 首个调用者的 policy 生效, 后续调用等待拆除完成后清空残留空闲节点即返回
        /// @pre 调用者不得运行在本池的 worker 上(含任务体、trace 钩子、内联续延及
        ///      捕获对象的析构) - join 自身线程且等待尚未发布的当前任务完成计数归零,
        ///      必自锁(Debug 构建下契约断言终止)
        void shutdown(shutdown_policy policy = shutdown_policy::drain) noexcept {
            NEXUS_CONTRACT_ASSERT(!in_own_worker());
            // 策略选择、排空和拆除由同一调用者持有: 后来的调用必须等待其完成.
            std::lock_guard lock{shutdown_mtx_};
            // 与 admit 的登记及复查同处 seq_cst 全序, 关闭后的空闲检查
            // 必计入所有越过闸门但尚未发布到队列的提交.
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

        /// execute 系列的公共外壳: 提交路径唯一允许逃逸的异常是分配
        /// 失败, 就地转入 expected 的错误通道(库表面零 throw). 其余异常
        /// (F 与实参的拷贝/移动)属用户代码, 原样透传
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
            basic_pool* pool;
            std::uint64_t id;
            task_priority prio;

            /// 提交线程上触发: 嵌套提交归属其 worker, 外部提交为 no_worker
            void enqueue() const noexcept {
                fire(pool->hooks_.on_enqueue, task_phase::enqueue, task_outcome::completed,
                     pool->in_own_worker() ? detail::tls_worker : no_worker);
            }
            void begin() const noexcept {
                fire(pool->hooks_.on_begin, task_phase::begin, task_outcome::completed,
                     detail::tls_worker);
            }
            /// 执行结束或关闭丢弃时触发: 外部线程执行 discard 排空时为 no_worker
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
        /// trace 关闭时的空句柄: 各阶段为空操作, 不触碰 id_seq_
        struct tracer_off {
            static void enqueue() noexcept {}
            static void begin() noexcept {}
            static void end(task_outcome) noexcept {}
        };
        using tracer_t = std::conditional_t<TRACE, tracer_on, tracer_off>;

        /// 领取任务编号并打包 trace 句柄
        [[nodiscard]]
        tracer_t make_tracer([[maybe_unused]] task_priority prio) noexcept {
            if constexpr (TRACE) {
                return {this, id_seq_.fetch_add(1, std::memory_order_relaxed) + 1, prio};
            } else {
                return {};
            }
        }

        /// 节点上的任务闭包: body 以 (run, tracer) 调用(run 语义见 task_node::body).
        /// tracer 以 [[no_unique_address]] 存放 - trace 关闭时零尺寸, 闭包除
        /// 用户捕获与结果通道外零固定开销, SBO 预算全部留给用户
        template <typename Body>
        struct task_closure {
            [[no_unique_address]]
            tracer_t tracer;
            Body body;

            void operator()(bool run) noexcept { body(run, tracer); }
        };

        /// 取一个节点并把任务闭包就地构造在它的槽里: 免去"先建临时再移动
        /// 进来"的一次移动构造 + 析构. 构建(F/实参拷贝, sbo_function 堆模式
        /// 分配)是三条提交路径唯一可能抛的用户代码段, 抛出时节点仍是干净
        /// 空壳, 原样归还
        /// @return 空 = 仅因 bad_alloc(节点耗尽); 其余异常原样传播
        template <typename Factory>
        node_t* make_node(std::size_t self, Factory&& make) {
            node_t* node = acquire_node(self);
            if (!node) [[unlikely]] {
                return nullptr;
            }
            try {
                node->body.emplace_with(std::forward<Factory>(make));
            } catch (...) {
                release_node(node, self);
                throw;
            }
            return node;
        }

        /// 单任务提交的收尾: 登记 + 发布 + 唤醒一个 worker. 被拒的节点不经
        /// run=false 收尾(那是排队丢弃的取消语义), 闭包直接析构后节点归还;
        /// 有结果通道的调用方随后自行以 stopped 终结状态
        std::expected<void, submit_error> emit(std::size_t self, node_t* node, task_priority prio,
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
         *
         *  - 阶段一逐元素经 build(e) 构建节点(不入队), 构建期失败整体回滚,
         *    无半成品; 用节点的 next 保存提交顺序, 回滚时沿链释放未发布节点;
         *  - 阶段二整批一次登记, 仅池已关闭可败 - 此时整批未发布节点直接析构
         *    归还并以 stopped 报错, 无一入队; 获准则依序发布, 按批唤醒
         *
         * @param build 元素 -> (节点, trace 句柄); 节点为空 = 仅因 bad_alloc,
         *              其余异常(用户代码)原样透传
         */
        template <typename Rng, typename Build>
        std::expected<void, submit_error> emit_each(std::size_t self, Rng&& rng, Build&& build) {
            node_t* head = nullptr;
            node_t* tail = nullptr;
            std::size_t count = 0;
            std::conditional_t<TRACE, std::vector<tracer_t>, std::monostate> tracers;
            auto rollback = [&]() noexcept {
                while (head) {
                    node_t* next = head->next;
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
            } catch (const std::bad_alloc&) { // 容器扩容或闭包堆存储
                rollback();
                return std::unexpected(submit_error::out_of_memory);
            } catch (...) { // 用户代码(callable/元素拷贝)的异常原样透传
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
                    // 一个分片的环放不下整批时直接接链; 放得下的批次通过环边发边取.
                    global_lane(detail::tls_external_cell, level).push_list(head, tail, count);
                    notify_wake_n(count);
                    return {};
                }
            }
            // worker 逐项发布到本地 deque; trace 钩子仍紧邻各自的入队.
            for (std::size_t i = 0; head; ++i) {
                node_t* node = std::exchange(head, head->next);
                if constexpr (TRACE) {
                    publish(self, level, node, tracers[i]);
                } else {
                    publish(self, level, node, {});
                }
            }
            notify_wake_n(count);
            return {};
        }

        /// 整批即发即忘(parallel_for 的底座): make(e) 返回 noexcept 的 void(bool run)
        /// 可调用体, run 语义同 task_node::body - 被丢弃的元素也经它收尾
        template <typename Rng, typename Make>
        std::expected<void, submit_error> execute_each(Rng&& rng, Make&& make) {
            const std::size_t self = self_worker();
            return emit_each(self, rng, [&](auto&& e) -> std::pair<node_t*, tracer_t> {
                const tracer_t tracer = make_tracer(task_priority::normal);
                node_t* node = make_node(self, [&] {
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

        /// 原始即发即忘入口(execution.hpp 的 schedule_op 经 pool_access 调用):
        /// f 接收 bool run(true = 执行, false = 已入队任务在关闭 discard 时被丢弃)
        template <typename F>
            requires detail::capturable<F> &&
                     std::is_nothrow_invocable_v<std::decay_t<F>&&, bool>
        std::expected<void, submit_error> execute_raw(F&& f) {
            return guard_oom([&]() -> std::expected<void, submit_error> {
                const std::size_t self = self_worker();
                const tracer_t tracer = make_tracer(task_priority::normal);
                node_t* node = make_node(self, [&] {
                    return task_closure{
                        tracer, [f = std::forward<F>(f)](bool run, const tracer_t& tr) mutable noexcept {
                            if (!run) {
                                tr.end(task_outcome::cancelled);
                                std::invoke(std::move(f), false);
                                return;
                            }
                            tr.begin();
                            std::invoke(std::move(f), true);
                            tr.end(task_outcome::completed);
                        }};
                });
                if (!node) [[unlikely]] {
                    return std::unexpected(submit_error::out_of_memory);
                }
                return emit(self, node, task_priority::normal, tracer);
            });
        }

        /**
         * @brief 帮助式汇合: 阻塞至 done() 成立
         *
         * 调用者是本池 worker 时边等边执行排队任务 - 嵌套的批量汇合不会因
         * 全部 worker 同时阻塞而死锁. 各队列暂时取不到活时做有界自旋 ->
         * yield -> 有界短睡退避(50µs 倍增至 500µs), 绝不进入无限期阻塞的
         * block(): 所等工作后续派生的子任务仍需靠本池 worker 定时重扫认领.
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
                if (node_t* n = try_acquire(idx, seed)) {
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
        /// 先读代际再查判据: 置位若晚于本次读取, 其推进必令 wait 立即返回
        template <typename Done>
        void sleep_until_bumped(Done&& done) const noexcept {
            const std::uint32_t g = idle_gen_.load(std::memory_order_acquire);
            if (!done()) {
                idle_gen_.wait(g);
            }
        }

        /// 构建 submit 型节点(状态 + 闭包), 未入队
        /// @return 节点为空 = 仅因节点池耗尽且分配失败; 其余异常(状态/闭包分配或用户拷贝)原样传播
        template <typename R, typename F, typename... Args>
        std::pair<node_t*, tracer_t> build_submit_node(std::size_t self, task_priority prio,
                                                       std::shared_ptr<detail::shared_state<R>>& st,
                                                       F&& f, Args&&... args) {
            st = detail::make_state<R>();
            if constexpr (detail::takes_token_v<F, Args...>) {
                // 只有轮询 token 的任务需要真正的 stop_source(一次堆分配);
                // 其余任务的取消由状态内的原子标志承载. 此刻状态尚未交给
                // 任何其他线程, 实体化不与并发的 request_stop 竞争
                st->enable_stop();
            }

            const tracer_t tracer = make_tracer(prio);
            node_t* node = make_node(self, [&] {
                return task_closure{
                    tracer, [st, f = std::forward<F>(f), ... a = std::forward<Args>(args)](
                                bool run, const tracer_t& tr) mutable noexcept {
                        if (!run) {
                            // 已入队但未执行即被丢弃: 以取消语义终结, 持有 task
                            // 句柄的一方经错误通道观测 operation_cancelled
                            st->set_cancelled();
                            tr.end(task_outcome::cancelled);
                            st->finish();
                            return;
                        }
                        run_task_body(*st, tr, [&]() -> R {
                            if constexpr (detail::takes_token_v<F, Args...>) {
                                return std::invoke(std::move(f), st->get_token(), std::move(a)...);
                            } else {
                                return std::invoke(std::move(f), std::move(a)...);
                            }
                        });
                    }};
            });
            return {node, tracer};
        }

        template <typename R, typename F, typename... Args>
        task<R> submit_impl(task_priority prio, F&& f, Args&&... args) {
            const std::size_t self = self_worker();
            std::shared_ptr<detail::shared_state<R>> st;
            std::pair<node_t*, tracer_t> built{};
            try {
                built = build_submit_node(self, prio, st, std::forward<F>(f),
                                          std::forward<Args>(args)...);
            } catch (const std::bad_alloc&) { // 状态分配、闭包堆存储或捕获中的 bad_alloc
                return failed_submit(std::move(st), submit_error::out_of_memory);
            }
            const auto& [node, tracer] = built;
            if (!node) [[unlikely]] {
                return failed_submit(std::move(st), submit_error::out_of_memory);
            }
            if (auto ok = emit(self, node, prio, tracer); !ok) {
                return failed_submit(std::move(st), ok.error());
            }
            return detail::task_access::make(std::move(st));
        }

        /// 提交失败折入结果通道. 状态从未交给其他线程, 就地终结即可;
        /// 连状态都未分配出来时退回预置的失败任务
        template <typename R>
        [[nodiscard]]
        static task<R> failed_submit(std::shared_ptr<detail::shared_state<R>> st,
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
            const tracer_t tracer = make_tracer(prio);
            node_t* node = make_node(self, [&] {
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
            // stop_source 的拷贝共享同一停止状态: 闭包与调用方各持一份,
            // 调用方销毁句柄后任务仍可安全轮询
            std::stop_source source;
            const std::size_t self = self_worker();
            const tracer_t tracer = make_tracer(prio);
            node_t* node = make_node(self, [&] {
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

        /// 有状态任务的异常与取消进入结果通道, 完成后内联运行续延.
        template <typename State, typename Invoker>
        static void run_task_body(State& st, const tracer_t& tracer, Invoker&& invoke) noexcept {
            task_outcome o = task_outcome::completed;
            tracer.begin();
            if (st.stop_requested()) {
                st.set_cancelled();
                o = task_outcome::cancelled;
            } else {
                try {
                    if constexpr (std::is_void_v<typename State::value_type>) {
                        invoke();
                    } else {
                        st.emplace_value(invoke());
                    }
                } catch (...) {
                    st.set_exception(std::current_exception());
                    o = task_outcome::failed;
                }
            }
            tracer.end(o);
            st.finish(); // 先发布完成再跑续延(续延可能回查本状态)
        }

        /**
         * @brief 提交登记: 整批 k 个节点一次通过关闭闸门并记入提交数
         *
         * 被拒时经 on_reject 释放未发布的节点(先于完成数补偿发布), 无一入队.
         * 两类调用者走两条登记路径:
         *
         *  - **外部线程**: 登记(seq_cst RMW)、闸门复查与关闭 CAS 同处 SC 全序 -
         *    获准的提交先于关闭, 必被关闭方的提交快照看到. 预检拒绝已关闭闸门,
         *    以免外部重试不断改变提交数, 使关闭方无法取得稳定快照
         *  - **本池 worker(嵌套提交)**: discarding 直接拒绝, draining 消耗有限预算;
         *    获准时单写者递增(见 add_owned), 不带 lock 前缀, 也不做闸门复查.
         *    依据是父任务不变式: 嵌套提交发生在某个运行中任务的体内, 该任务的完成数
         *    此刻尚未发布, 池不可能判空, 关闭方必在其完成之后才收敛 - 而父任务的完成
         *    发布在程序序上晚于本次登记, 读到前者的线程必已(经 happens-before)看到
         *    后者(论证见 is_idle)
         *
         * @param self 调用线程的 worker 号(self_worker())
         * @return 空 = 获准, 调用方随后发布节点并唤醒 worker; 非空 = submit_error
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
            const std::size_t cell = external_cell();
            cells_[cell].submitted.fetch_add(k, std::memory_order_seq_cst);
            if (gate_.load(std::memory_order_seq_cst) != gate_state::open) [[unlikely]] {
                on_reject();
                cells_[cell].completed.fetch_add(k, std::memory_order_seq_cst);
                announce_idle();
                return std::unexpected(submit_error::stopped);
            }
            return {};
        }

        /// 发布一个已获准的节点. trace 先于入队触发: 节点一经入队即可能被
        /// 执行, 如此 on_enqueue 必先于同一任务的 on_begin
        void publish(std::size_t self, int level, node_t* node, const tracer_t& tracer) noexcept {
            tracer.enqueue();
            // worker 内嵌套提交: 优先本地 deque(LIFO 缓存热度)
            if (self != no_worker && ctxs_[self].local[level].push(node)) [[likely]] {
                return;
            }
            // 外部提交或本地溢出进入全局队列, 环满时由溢出链承接.
            global_lane(self == no_worker ? detail::tls_external_cell : self, level).push(node);
        }

        gq_t& global_lane(std::size_t producer, int level) noexcept {
            const std::size_t lane = producer & (GLOBAL_LANES - 1);
            const auto index = level * GLOBAL_LANES + lane;
            const std::uint32_t bit = std::uint32_t{1} << index;
            auto& storage = (*globals_)[index];
            if ((global_used_.load(std::memory_order_acquire) & bit) == 0) [[unlikely]] {
                std::lock_guard lock{global_init_locks_[index]};
                if (!(global_used_.load(std::memory_order_relaxed) & bit)) {
                    std::construct_at(&storage.queue);
                    global_used_.fetch_or(bit, std::memory_order_release);
                }
            }
            return storage.queue;
        }

        /// 调用者是否本池的 worker. 供 wait / shutdown 的前置契约使用:
        /// 这两者由 worker 调用必死锁(见各自 @pre)
        [[nodiscard]]
        bool in_own_worker() const noexcept {
            return detail::tls_pool == static_cast<const void*>(this);
        }

        /// 调用线程在本池的 worker 号; 外部线程(含别的池的 worker)为 no_worker.
        /// 提交路径在入口处读一次, 沿调用链下传: 记账、取节点、发布各环节
        /// 不再各自读 TLS 重新判定身份
        [[nodiscard]]
        std::size_t self_worker() const noexcept {
            return in_own_worker() ? detail::tls_worker : no_worker;
        }

        /// 外部线程的记账单元号: worker 独占前 n_threads_ 个单元, 外部线程
        /// 映射到其后的固定分片区(首次提交时惰性领号)
        [[nodiscard]]
        std::size_t external_cell() const noexcept {
            if (detail::tls_external_cell == SIZE_MAX) [[unlikely]] {
                detail::tls_external_cell =
                    detail::g_cell_seq.fetch_add(1, std::memory_order_seq_cst) % EXTERNAL_CELLS;
            }
            return n_threads_ + detail::tls_external_cell;
        }

        /// worker 独占单元的单写者递增: 一次载入加一次存储, 不带 lock 前缀.
        /// 该单元只有所属 worker 写入, 读者(is_idle)只需看到单调的前缀值 -
        /// release 发布足矣(定序论证见 is_idle). 省下的是 worker 提交/完成
        /// 路径上各一条 lock 指令, 递归派生场景里它们占单任务开销的近半
        static void add_owned(std::atomic<std::uint64_t>& counter, std::uint64_t k) noexcept {
            counter.store(counter.load(std::memory_order_relaxed) + k, std::memory_order_release);
        }

        /// draining 期 worker 的这批 k 个嵌套提交是否放行: 消耗有限预算
        /// (DRAIN_NESTED_BUDGET), 耗尽即拒.
        /// 父任务直到 callable 析构结束才记为完成, 因此子任务发布期间池不能判空.
        [[nodiscard]]
        bool take_drain_budget(std::size_t k) noexcept {
            const auto n = static_cast<std::int64_t>(k);
            return drain_nested_budget_.fetch_sub(n, std::memory_order_relaxed) >= n;
        }

        /// 执行一个节点并回收. body 在执行后立即析构 - 否则其捕获的实参与
        /// 共享状态引用会一直存活到该节点被复用/销毁, 形成可观的内存滞留
        void execute_node(node_t* n, std::size_t worker) noexcept {
            n->body.consume(true);
            recycle_node(n, worker);
            complete_one(worker);
        }

        /// 干净空壳节点的归还: 本地缓存(嵌套提交复用) -> 全局空闲池(外部
        /// 生产者跨线程复用) -> 分配器
        void recycle_node(node_t* n, std::size_t worker) noexcept {
            if (!ctxs_[worker].cache.push(n)) {
                recycle_batch(n, worker);
            }
        }

        // 跨线程归还只在缓存满时发生; 独立调用使 worker 循环的常态路径保持紧凑.
        [[gnu::noinline]]
        void recycle_batch(node_t* n, std::size_t worker) noexcept {
            auto& cache = ctxs_[worker].cache;
            n->next = nullptr;
            for (std::size_t i = 1; i < NODE_BATCH; ++i) {
                node_t* spare = cache.pop();
                spare->next = n->next;
                n->next = spare;
            }
            if (!node_pool_->try_push(n)) {
                delete_batch(n);
            }
        }

        /// 提交路径上的归还(闭包构建失败 / 提交被拒): 调用方未必是本池 worker
        void release_node(node_t* n, std::size_t self) noexcept {
            if (self != no_worker) {
                recycle_node(n, self);
            } else {
                auto& cache = producer_caches_[external_cell() - n_threads_];
                {
                    std::lock_guard lock{cache.lock};
                    if (cache.nodes.push(n)) {
                        return;
                    }
                }
                delete n;
            }
        }

        [[nodiscard]]
        std::uint64_t idle_after_publish() noexcept {
            // 不丢唤醒协议(两侧 seq_cst 栅栏, Eigen/taskflow notifier 路数):
            // 生产者 push 后过栅栏再读闲置状态; worker 先登记(自旋者或睡眠者)
            // 再过栅栏复查队列. 两道 seq_cst 栅栏在全序 S 中必分先后:
            //  - 生产者栅栏在先 -> worker 的复查必看到本次 push;
            //  - worker 栅栏在先 -> 生产者的读必看到 worker 的登记变更.
            // 二者必居其一, 故"见到自旋者就跳过唤醒"不会丢失唤醒: 该自旋者
            // 要么在自旋中扫到这个任务, 要么在入睡前的复查里扫到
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
                wake_gen_.notify_one(); // 单任务只唤醒一个 worker, 避免 notify_all 惊群
            }
        }

        /// 批量入队后的唤醒: 一批 n 个任务至多需要 n 个 worker. 单次
        /// notify_one 只唤醒一个, 整批落队却只叫醒一人时其余 worker 会一直
        /// 睡到该 worker 逐个消费完; 自旋者已在扫队列, 只为其余的活叫人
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

        /// 空闲代际推进: 唤醒挂在 idle_gen_ 上的全部等待者(wait / 排空)
        void bump_idle() const noexcept {
            idle_gen_.fetch_add(1, std::memory_order_release);
            idle_gen_.notify_all();
        }

        /**
         * @brief 空闲通告: 有人等全池空闲且此刻判空, 则推进空闲代际唤醒之
         *
         * 不丢唤醒靠"带栅栏的调用": 本线程发布完成数 -> seq_cst 栅栏 -> 本函数
         * (worker 登记自旋者时 / 入睡前 / 外部线程的拒绝收尾). 与等待方的
         * "登记(seq_cst) -> 判空"构成 Dekker 配对:
         *  - 本次读登记在等待方登记之前 -> 等待方随后的判空必看到栅栏前
         *    发布的完成数(SC 读对栅栏之前的任意写可见);
         *  - 反之本线程看到登记, 亲自判空并推代际.
         * 多个 worker 同时干完时, 栅栏在全序中最晚的那个看得到其余全部完成数,
         * 由它通告. 每个 worker 入睡前都经过带栅栏的调用, 故最后的完成者不会
         * 漏报.
         *
         * 不带栅栏的调用(worker 取活落空的第一时间)只是提速: 命中则等待者
         * 紧跟完成被唤醒, 落空无害. 无人等待时只付一次载入, 不扫记账单元
         */
        void announce_idle() const noexcept {
            if (idle_waiters_.load(std::memory_order_seq_cst) != 0 && is_idle()) {
                bump_idle();
            }
        }

        /// 完成发布覆盖任务体、续延和 callable 析构, 计数只写本 worker 的单元.
        /// 这里不做任何唤醒探测: 等待方由 announce_idle 在 worker 转入闲置时通告
        void complete_one(std::size_t worker) noexcept {
            add_owned(cells_[worker].completed, 1);
        }

        static constexpr int level_of(task_priority p) noexcept {
            NEXUS_CONTRACT_ASSERT(!PRIORITY || std::to_underlying(p) < LEVELS);
            // 枚举 low..high 升序而层索引反向(高优先级层号小): 一行完成映射
            return PRIORITY ? LEVELS - 1 - static_cast<int>(std::to_underlying(p)) : 0;
        }

        node_t* acquire_node(std::size_t self) noexcept {
            if (self != no_worker) {
                if (auto* n = ctxs_[self].cache.pop()) [[likely]] {
                    return n;
                }
            }
            return acquire_shared_node(self);
        }

        // 本地节点命中时不进入跨线程缓存与分配器路径, 便于将递归派生的取节点内联.
        [[gnu::noinline]]
        node_t* acquire_shared_node(std::size_t self) noexcept {
            if (self != no_worker) {
                if (auto* n = refill_nodes(ctxs_[self].cache)) {
                    return n;
                }
            } else {
                auto& cache = producer_caches_[external_cell() - n_threads_];
                // 外部线程号可能映射到同一分片, shutdown 也会排空这些缓存.
                std::lock_guard lock{cache.lock};
                if (auto* n = cache.nodes.pop()) {
                    return n;
                }
                if (auto* n = refill_nodes(cache.nodes)) {
                    return n;
                }
            }
            return new (std::nothrow) node_t;
        }

        template <std::size_t Capacity>
        node_t* refill_nodes(detail::node_cache<node_t, Capacity>& cache) noexcept {
            static_assert(Capacity >= NODE_BATCH);
            NEXUS_CONTRACT_ASSERT(cache.size() == 0);
            node_t* node = node_pool_->try_pop();
            if (!node) {
                return nullptr;
            }
            node_t* rest = std::exchange(node->next, nullptr);
            cache.adopt(rest, NODE_BATCH - 1);
            return node;
        }

        static void delete_batch(node_t* node) noexcept {
            while (node) {
                node_t* next = node->next;
                delete node;
                node = next;
            }
        }

        /// 已入队节点的丢弃出口: 先以 run=false 调用令闭包完成取消收尾(终结结果通道、
        /// 汇总计数或发出 cancelled 追踪事件), 再销毁节点
        void abandon(node_t* n) noexcept {
            if (n->body) {
                n->body.consume(false);
            }
            delete n;
        }

        /// 提交被拒的节点: 闭包不经 run=false 收尾而直接析构, 空壳归还
        void release_unrun(node_t* n, std::size_t self) noexcept {
            n->body.reset();
            release_node(n, self);
        }

        void spawn_workers() {
            workers_.reserve(n_threads_);
            for (std::size_t i = 0; i < n_threads_; ++i) {
                workers_.emplace_back([this, i] { worker_main(i); });
            }
        }

        /// 放 worker 离场: 置退出判据 -> 推代际唤醒全部睡眠者 -> jthread 析构
        /// join -> 清空节点缓存(join 之后再无并发访问者)
        void retire_workers() noexcept {
            quitting_.store(true, std::memory_order_release);
            wake_gen_.fetch_add(1, std::memory_order_release);
            wake_gen_.notify_all();
            workers_.clear();
            flush_freelists();
        }

        void worker_main(std::size_t idx) {
            detail::tls_pool = static_cast<const void*>(this);
            detail::tls_worker = idx;
            std::uint32_t seed = static_cast<std::uint32_t>(idx) * 0x9E3779B9u + 1u;

            while (true) {
                node_t* n = try_acquire(idx, seed);
                if (!n) {
                    // 取不到活 = 手头的干完了: 全池最后一个完成者必经此处, 等全池
                    // 空闲的一方由它唤醒, 紧跟完成而不等自旋批次. 这里是不带栅栏的
                    // 快速通告: 等待者通常早已登记, 一次只读载入即可命中. 漏掉的
                    // 只有"登记与本次完成擦肩"的几纳秒窗口, 由下方登记自旋者时的
                    // 带栅栏通告兜住(迟一批探测). 推代际是 lock 指令, 先行排空本
                    // 线程的写缓冲, 故被唤醒的等待者必能看到本线程的完成数
                    announce_idle();
                }
                if (!n && spin_budget_ > std::chrono::microseconds{0}) {
                    // 有界自旋: 每批让核后重新探测全队列; 预算耗尽(或配置为 0)
                    // 才进入 futex 睡眠协议
                    const auto deadline = std::chrono::steady_clock::now() + spin_budget_;
                    bool spinning = false;
                    while (!n) {
                        for (int s = 0; s < PAUSE_BATCH && !n; ++s) {
                            detail::cpu_relax();
                            n = try_acquire(idx, seed);
                        }
                        if (n || std::chrono::steady_clock::now() >= deadline) {
                            break;
                        }
                        if (!spinning) {
                            // 首批探测就落空才向 idle_state_ 登记为自旋者:
                            // 生产者见到自旋者即可跳过 futex 唤醒(稀疏到达下
                            // 省掉的正是"每次提交一次系统调用", 见 notify_wake
                            // 的不丢唤醒论证). 满载时任务间的取活间隙极短,
                            // 那种一闪而过的空转不值得写这条共享缓存行
                            idle_state_.fetch_add(SPINNER_UNIT, std::memory_order_relaxed);
                            spinning = true;
                            // 带栅栏的通告: 完成数以单写者存储发布, 过栅栏后再读
                            // 等待者登记才构成不丢唤醒的配对(见 announce_idle)
                            std::atomic_thread_fence(std::memory_order_seq_cst);
                            announce_idle();
                        }
                    }
                    if (spinning) {
                        const std::uint64_t prev =
                            idle_state_.fetch_sub(SPINNER_UNIT, std::memory_order_relaxed);
                        // 最后一个自旋者离场(无论取到活还是预算耗尽): 在其登记期间
                        // 生产者的推送都因"有自旋者"而省略或扣减了唤醒名额, 若此刻有
                        // 睡眠中的 worker 且队列仍有积压, 需接力唤醒之. 注销与复查之间
                        // 隔一道 seq_cst 栅栏, 与 notify_wake 的生产者侧栅栏配对;
                        // 无睡眠者时直接跳过全队列扫描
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
                // 免竞态睡眠协议: 代际必须先于"退出条件"与"有无工作"读取.
                // 二者的置位方都在改动后递增 wake_gen_, 故任何发生在本次读取
                // 之后的置位都会让下面的 wait(g) 立即返回; 反之若代际未变, 则
                // 置位方的写入必已先于本次 acquire 读可见, 下面两项检查看得到
                const std::uint32_t g = wake_gen_.load(std::memory_order_acquire);

                // 判据是 quitting_ 而非关闭闸门 gate_: draining 仅拒绝外部新提交,
                // 还要靠 worker 把在途队列消费干净. 若以 gate_ 为退出判据, worker
                // 会在 shutdown(drain) 的 wait() 期间提前离场, 令在途提交无人认领
                if (quitting_.load(std::memory_order_acquire)) [[unlikely]] {
                    break;
                }
                // 睡前终检使用 ExactSteal=true(跳过宽松预检并在窃取 CAS 竞争失败后
                // 重试), 防止因单次窃取竞争失手而带着就绪任务入睡; 取到则就地执行.
                //
                // 睡眠登记与复查之间必须隔一道 seq_cst 栅栏(与 notify_wake
                // 的生产者侧配对): 若复查错过刚 push 的活, 依全序本次登记
                // 必先于生产者读 idle_state_ - 后者看到登记便照常唤醒; 若登记
                // 晚于该读, 则 push 必已对复查可见, 复查不会错过. 两侧必居
                // 其一, 丢失唤醒不可能. 自旋者的注销同样先于本栅栏, 故
                // "生产者见到自旋者便跳过唤醒"落在同一论证内
                idle_state_.fetch_add(SLEEPER_UNIT, std::memory_order_relaxed);
                std::atomic_thread_fence(std::memory_order_seq_cst);
                if (node_t* m = try_acquire<true>(idx, seed)) {
                    idle_state_.fetch_sub(SLEEPER_UNIT, std::memory_order_relaxed);
                    execute_node(m, idx);
                    continue;
                }
                // 睡前再通告一次(已在上方栅栏之后): 自旋预算为 0 时不经自旋者
                // 登记; 另兜住自旋期间才登记的等待者
                announce_idle();
                wake_gen_.wait(g); // 全空则睡; 推送方 bump 代际唤醒
                idle_state_.fetch_sub(SLEEPER_UNIT, std::memory_order_relaxed);
            }

            detail::tls_pool = nullptr;
        }

        [[nodiscard]] [[gnu::noinline]]
        node_t* acquire_global(std::size_t idx, int level, std::size_t queue) noexcept {
            auto& self = ctxs_[idx];
            std::array<node_t*, GLOBAL_BATCH> batch;
            if (const auto count = (*globals_)[queue].queue.pop_batch(batch); count != 0) {
                // 单 worker 保持 FIFO; 多 worker 将较早的任务放在窃取端,
                // 使分治任务的大分支能及时分配给其他线程.
                for (std::size_t i = 1; i < count; ++i) {
                    const std::size_t next = n_threads_ == 1 ? count - i : i;
                    const bool stored = self.local[level].push(batch[next]);
                    NEXUS_CONTRACT_ASSERT(stored);
                    static_cast<void>(stored);
                }
                if (count > 1) {
                    // 批次暂存期间其他 worker 可能已入睡, 本地发布后须重新通知.
                    // 当前 worker 可能仍登记为闲置, 因此通知预算包含它.
                    notify_wake_n(count);
                }
                return batch[0];
            }
            return nullptr;
        }

        /// 取一个任务: 自有本地(高->低) -> 全局分片(高->低) -> 窃取他人本地(FIFO)
        /// worker 身份由调用方传入: worker_main 手上就有 idx, 免去 TLS 读;
        /// ExactSteal 仅在睡前终检启用, 热路径维持无栅栏预检与单次窃取尝试
        template <bool ExactSteal = false>
        [[nodiscard]]
        node_t* try_acquire(std::size_t idx, std::uint32_t& seed) noexcept {
            auto& self = ctxs_[idx];
            for (int lv = 0; lv < LEVELS; ++lv) {
                if (auto* n = self.local[lv].pop()) [[likely]] {
                    return n;
                }
            }
            // 未启用的分片无需探测. 入睡前的调用在 SC 栅栏后重读此位图,
            // 与发布方的"置位 -> 入队 -> SC 栅栏 -> 读闲置状态"配对.
            const std::uint32_t used = global_used_.load(std::memory_order_acquire);
            std::size_t first_lane = idx & (GLOBAL_LANES - 1);
            if constexpr (GLOBAL_LANES > 1) {
                // 持续繁忙时也轮换首选分片, 避免其他输入流长期排队.
                const std::size_t round = ++self.global_round;
                if ((round & (GLOBAL_ROTATE_PROBES - 1)) == 0) {
                    first_lane = (idx + (round / GLOBAL_ROTATE_PROBES)) & (GLOBAL_LANES - 1);
                }
            }
            for (int lv = 0; lv < LEVELS; ++lv) {
                constexpr std::uint32_t lane_bits = (std::uint32_t{1} << GLOBAL_LANES) - 1;
                const std::uint32_t queues = (used >> (lv * GLOBAL_LANES)) & lane_bits;
                std::uint32_t rotated =
                    ((queues >> first_lane) | (queues << (GLOBAL_LANES - first_lane))) & lane_bits;
                while (rotated != 0) {
                    const std::size_t lane =
                        (first_lane + std::countr_zero(rotated)) & (GLOBAL_LANES - 1);
                    rotated &= rotated - 1;
                    const std::size_t queue = lv * GLOBAL_LANES + lane;
                    if (auto* n = acquire_global(idx, lv, queue)) {
                        return n;
                    }
                }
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

        /// [0, n) 上的窃取起点(Lemire 乘移法). n_threads_ 是运行期值,
        /// 取模会编译成真正的 div - 而本函数落在每次探测的路径上
        [[nodiscard]]
        static constexpr std::size_t bounded_rand(std::uint32_t r, std::size_t n) noexcept {
            return static_cast<std::size_t>((static_cast<std::uint64_t>(r) * n) >> 32);
        }

        template <typename F>
        void for_each_active_global(F&& visit) noexcept {
            auto used = global_used_.load(std::memory_order_acquire);
            while (used != 0) {
                const auto index = std::countr_zero(used);
                used &= used - 1;
                visit((*globals_)[index].queue);
            }
        }

        // 最后的自旋者可能刚从别人的队列取走任务, 余项仍需睡眠中的 worker 接手.
        [[gnu::noinline]]
        void wake_queued_workers() noexcept {
            std::size_t queued = 0;
            for_each_active_global([&](const gq_t& q) { queued += q.size_approx(); });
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
        ///
        /// gate_ 置为 discarding 后新提交(含嵌套派生)均被拒, 但已越过闸门的在途
        /// 外部提交可能稍后才发布到队列. 发布方见到 DISCARD_WAITER 时会推进空闲代际;
        /// 一旦本轮未取到任何节点且 is_idle() 成立, 全部获准提交均已完结或丢弃,
        /// 无需再做额外空转轮次
        void drop_all_queued() noexcept {
            // 排空期间挂在空闲代际上等在途工作: 登记为等待者, worker 才会通告
            const idle_waiter registered{*this};
            // 一个已登记的提交可能还在初始化分片或执行 on_enqueue. 与发布方配对,
            // 让排空者也能被新入队的工作唤醒, 即使所有 worker 都被用户任务占用.
            idle_state_.fetch_or(DISCARD_WAITER, std::memory_order_relaxed);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            // 每个被丢弃的任务在结果通道终结、捕获析构后发布完成.
            const std::size_t cell = external_cell();
            auto account_drop = [this, cell](node_t* n) noexcept {
                abandon(n);
                cells_[cell].completed.fetch_add(1, std::memory_order_seq_cst);
            };

            for (;;) {
                const auto generation = idle_gen_.load(std::memory_order_acquire);
                std::size_t got = 0;
                for_each_active_global([&](gq_t& queue) {
                    while (auto* n = queue.pop()) {
                        account_drop(n);
                        ++got;
                    }
                });
                // 他人的 CL deque 只能经由 steal 清空; RetryOnContention=true 确保
                // 不会因窃取 CAS 竞争失手而把非空队列当作空队列去睡眠等待
                for (std::size_t i = 0; i < n_threads_; ++i) {
                    for (int lv = 0; lv < LEVELS; ++lv) {
                        while (auto* n = ctxs_[i].local[lv].template steal<true>()) {
                            account_drop(n);
                            ++got;
                        }
                    }
                }
                // 提交登记覆盖发布到队列之前的窗口; 运行中父任务未完时 is_idle() 为假.
                if (got == 0 && is_idle()) {
                    bump_idle(); // 排空归零: 唤醒挂在 idle_gen_ 上的其他等待者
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
                    delete n;
                }
            }
            for (std::size_t i = 0; i < EXTERNAL_CELLS; ++i) {
                auto& cache = producer_caches_[i];
                std::lock_guard lock{cache.lock};
                while (auto* n = cache.nodes.pop()) {
                    delete n;
                }
            }
            while (auto* batch = node_pool_->try_pop()) {
                delete_batch(batch);
            }
        }

        /// 三态提交闸门: open 放行; draining 拒绝外部提交并限量放行嵌套派生;
        /// discarding 拒绝一切提交. 与提交登记和空闲快照同处 seq_cst 全序
        alignas(64) std::atomic<gate_state> gate_{gate_state::open};
        /// 唤醒代际. 取 32 位而非 64: libstdc++ 只对 4 字节对象直接用 futex,
        /// 更宽的类型退化为哈希代理等待池 - 代理下 notify_one 只能保守地
        /// 唤醒全部等待者(惊群), 且不同对象会在池中相互干扰
        alignas(64) std::atomic<std::uint32_t> wake_gen_{0};
        alignas(64) mutable std::atomic<std::uint32_t> idle_gen_{0};
        /// 挂在 idle_gen_ 上等全池空闲的线程数(wait / 关闭排空). 与代际同行:
        /// 二者都只在等待与通告时触碰, 任务的提交/完成路径不读不写
        mutable std::atomic<std::uint32_t> idle_waiters_{0};
        /// 全局分片就绪位. 环构造完成后以 release 置位, 此后持续有效.
        alignas(64) std::atomic<std::uint32_t> global_used_{0};
        /// 闲置 worker 数与 discard 等待标志同处一个字, 使 notify_wake 一次载入即可
        /// 判定"是否需要进内核"; 与 worker 侧的"登记 -> 栅栏 -> 复查"构成
        /// 不丢唤醒协议, 详见 notify_wake 与 worker_main 的注释
        alignas(64) std::atomic<std::uint64_t> idle_state_{0};
        /// worker 的退出判据. 与关闭闸门 gate_ 分离: gate_ 一关闭即拒绝新提交,
        /// 而 worker 必须继续消费到排空收敛之后才可离场
        alignas(64) std::atomic<bool> quitting_{false};
        alignas(64) std::atomic<std::uint64_t> id_seq_{0};

        /// 仅拆除路径使用; 与热路径原子量无共享行
        std::mutex shutdown_mtx_;
        /// draining 期嵌套提交放行余额(见 DRAIN_NESTED_BUDGET), 仅 draining 期间触碰
        std::atomic<std::int64_t> drain_nested_budget_{DRAIN_NESTED_BUDGET};

        std::unique_ptr<worker_ctx_t[]> ctxs_;
        /// worker 各占一个缓存行, 外部提交者另有固定分片区. 提交与完成
        /// 分别单调累加, 空闲快照无需向这些热行写入或要求 worker 停顿.
        std::unique_ptr<accounting_cell[]> cells_;
        /// 空闲节点按 NODE_BATCH 个一组跨线程流转; 共享环容量按总节点数限定.
        std::unique_ptr<node_pool_t> node_pool_;
        std::unique_ptr<producer_cache[]> producer_caches_;
        std::conditional_t<WORKER_CAP != 0, std::inplace_vector<std::jthread, WORKER_CAP>,
                           std::vector<std::jthread>>
            workers_;
        /// 全局环体积随容量线性增长, 堆分配以保持池对象本身可安全栈上构造;
        /// 热路径仅多一次指针解引用
        std::unique_ptr<global_array_t> globals_;
        std::array<detail::spinlock, LEVELS * GLOBAL_LANES> global_init_locks_{};
        /// !TRACE 时零尺寸(monostate + [[no_unique_address]]), 三个
        /// move_only_function 槽位不占池对象空间
        [[no_unique_address]] std::conditional_t<TRACE, trace_hooks, std::monostate> hooks_;
        std::size_t n_threads_ = 0;
        /// 睡前忙等预算(options::spin_budget, 构造后只读)
        std::chrono::microseconds spin_budget_;

        /// 取走 options 里的钩子; 非 trace 池原样丢弃(存储为零尺寸 monostate)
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
            template <typename Pool, typename F>
            static std::expected<void, submit_error> execute_raw(Pool& p, F&& f) {
                return p.execute_raw(std::forward<F>(f));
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
