#pragma once
#include "nexus/detail/contract_assert.hpp"
#include "nexus/detail/sbo_function.hpp"
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <expected>
#include <functional>
#include <memory>
#include <new>
#include <optional>
#include <ranges>
#include <stop_token>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace huxint::nexus {

    /// 提交失败的错误类别
    enum class submit_error : std::uint8_t {
        stopped,       ///< 池已关闭, 拒绝新任务
        out_of_memory, ///< 内部分配失败
    };

    /// 即发即忘提交(execute / fork_join)的结果: 接口即 std::expected<void, submit_error>,
    /// 只是不强制检查 - 标准库把 expected 整个类型标成 [[nodiscard]], 而即发即忘
    /// 的调用方通常不关心提交是否被拒
    struct submit_status : std::expected<void, submit_error> {
        using std::expected<void, submit_error>::expected;
        submit_status(std::expected<void, submit_error> e) noexcept
            : std::expected<void, submit_error>(e) {}
    };

    /// 被取消任务的错误标记(经 get() 的错误通道返回)
    struct operation_cancelled {};

    /// 无效任务的错误标记: 默认构造的句柄经 get(), 或结果已被消费后的
    /// 再次领取. 具名类型使该路径可安全重抛, 也可被 is_cancelled /
    /// submit_error_of 判别为"非取消, 非提交失败"
    struct invalid_task {};

    namespace detail {
        /// 无载荷错误标记的共享错误指针: 关闭丢弃可能一次终结成千上万个
        /// 排队任务, 逐个 make_exception_ptr 即逐个堆分配. 标记是空类型,
        /// 多线程并发重抛同一对象无可变状态可竞争
        template <typename E>
        [[nodiscard]]
        const std::exception_ptr& shared_error() noexcept {
            static const std::exception_ptr e = std::make_exception_ptr(E{});
            return e;
        }

        /// submit_error 的共享错误指针: 提交失败折入结果通道时同样免去逐个分配
        [[nodiscard]]
        inline const std::exception_ptr& submit_error_ptr(submit_error e) noexcept {
            static const std::exception_ptr stopped = std::make_exception_ptr(submit_error::stopped);
            static const std::exception_ptr oom =
                std::make_exception_ptr(submit_error::out_of_memory);
            return e == submit_error::stopped ? stopped : oom;
        }
    } // namespace detail

    /// 错误通道中 invalid_task 的错误指针
    [[nodiscard]]
    inline std::exception_ptr invalid_task_error() noexcept {
        return detail::shared_error<invalid_task>();
    }

    namespace detail {
        /// 错误通道的类型判别与还原: exception_ptr 的动态类型只能经重抛
        /// 辨识. 零 throw 契约允许库内 catch - 异常不外泄
        template <typename E>
        [[nodiscard]]
        std::optional<E> error_as(const std::exception_ptr& e) noexcept {
            if (!e) {
                return std::nullopt;
            }
            try {
                std::rethrow_exception(e);
            } catch (const E& v) {
                return v;
            } catch (...) {
            }
            return std::nullopt;
        }
    } // namespace detail

    /// 该错误是否表示任务句柄无效(默认构造 / 结果已被消费)
    [[nodiscard]]
    inline bool is_invalid_task(const std::exception_ptr& e) noexcept {
        return detail::error_as<invalid_task>(e).has_value();
    }

    /// 该错误是否表示任务在排队期间被取消(任务体未曾执行)
    [[nodiscard]]
    inline bool is_cancelled(const std::exception_ptr& e) noexcept {
        return detail::error_as<operation_cancelled>(e).has_value();
    }

    /// 从错误通道辨识"提交阶段失败"
    /// @return 若该错误由 submit_error 承载则返回之, 否则 nullopt
    [[nodiscard]]
    inline std::optional<submit_error> submit_error_of(const std::exception_ptr& e) noexcept {
        return detail::error_as<submit_error>(e);
    }

    template <typename T>
    class task;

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
            /// 任务闭包. 实参 run: true = 执行; false = 从未执行即被丢弃(关闭
            /// discard / 提交被拒), 持有结果通道的闭包据此以取消语义终结之 -
            /// 若随节点直接湮灭, 用户侧 get() 将在 done 等待上永久阻塞.
            /// 丢弃收尾由闭包自身承载, 节点不另存钩子, 执行后也无陈旧状态可残留
            body_t body;
        };
        static_assert(sizeof(task_node) == 128,
                      "task_node must remain 128 bytes");
        /// 闭包缓冲落在 max_align_t 对齐的地址上: 兑现 body_t 的 InplaceAlign
        static_assert((offsetof(task_node, body) + task_node::body_t::storage_offset) %
                              alignof(std::max_align_t) ==
                          0,
                      "task_node must place the closure buffer at a max-aligned offset");

        /// 续延节点: 任务完成时被内联执行一次的类型擦除回调
        /// 不用虚函数是为了让节点保持平凡布局, 并省去 vptr 与虚析构的间接开销
        struct cont_node {
            cont_node* next = nullptr;
            /// 运行并销毁节点. 一切失败进入子状态错误通道.
            void (*consume)(cont_node* self, void* parent_state) noexcept = nullptr;
        };

        /// 组合子续延节点基座: 构造时把 Derived::run 绑定到类型擦除入口
        template <typename ParentState, typename Derived>
        struct cont_impl : cont_node {
            cont_impl() noexcept {
                consume = [](cont_node* self, void* p) noexcept {
                    auto* node = static_cast<Derived*>(self);
                    node->run(*static_cast<ParentState*>(p));
                    delete node;
                };
            }
        };

        /// 挂接可能尚未完成的父任务. 入链竞争失败时调用方执行节点.
        template <typename Node, typename State, typename... Args>
        [[nodiscard]]
        bool attach_pending(State& st, Args&&... args) {
            auto* n = new (std::nothrow) Node{{}, std::forward<Args>(args)...};
            if (!n) {
                return false;
            }
            if (!st.attach(n)) {
                n->run(st);
                delete n;
            }
            return true;
        }

        template <typename Node, typename State, typename... Args>
        [[nodiscard]]
        bool attach_or_run(State& st, Args&&... args) {
            if (st.is_done()) {
                Node node{{}, std::forward<Args>(args)...};
                node.run(st);
                return true;
            }
            return attach_pending<Node>(st, std::forward<Args>(args)...);
        }

        /// 前置声明: 深度守卫基础设施的签名需要(定义在下方)
        template <typename T>
        class shared_state;

        /// 续延链深度守卫: finish -> consume -> run -> dst->finish() 是递归,
        /// 栈深与 map/inspect 链长线性相关, 长链爆栈. 深度超限时把子状态的
        /// finish 登记到待重放队列, 由最外层 finish 的收尾在同线程排空
        /// (trampoline): 每次重放从浅深度重新进入, 栈深有界; 队列元素持
        /// shared_ptr 保活, 节点销毁不悬挂
        inline constexpr int cont_depth_limit = 64;

        inline constinit thread_local int cont_depth = 0;

        /// 待重放的 finish 请求: 状态引用 + 类型擦除的 finish 入口
        struct pending_finish {
            std::shared_ptr<void> state;
            void (*finish)(const std::shared_ptr<void>&) noexcept;
        };

        /// 待重放队列(函数内 TLS: 命名模块下 namespace 级 inline thread_local
        /// 非平凡变量会在模块单元与导入方各生成一份 TLS init wrapper, 链接冲突;
        /// 函数内 TLS 符号内部链接, 且仅首次超限时构造. cont_depth / in_drain
        /// 平凡可零初始化, 无 wrapper, 不受此限)
        inline std::vector<pending_finish>& pending_finishes() noexcept {
            thread_local std::vector<pending_finish> q;
            return q;
        }

        /// drain 进行中标志: 重入的排空请求直接返回(见 drain_pending_finishes)
        inline constinit thread_local bool in_drain = false;

        /// 排空待重放队列. 仅最外层 finish 收尾调用; 重入时直接返回 -
        /// 内层 finish 的收尾看见队列非空也无需自己动手, 本循环会继续消费,
        /// 嵌套 drain 会把栈深重新与链长挂钩
        inline void drain_pending_finishes() noexcept {
            if (in_drain) {
                return;
            }
            in_drain = true;
            auto& q = pending_finishes();
            while (!q.empty()) {
                pending_finish e = std::move(q.back());
                q.pop_back();
                e.finish(e.state); // 重放的 finish 可能再登记, 循环继续消费
            }
            in_drain = false;
        }

        /// finish 的深度守卫入口(续延末尾调用): 浅深度内联继续, 超限登记待重放.
        /// 登记需分配, 失败(bad_alloc)时退回内联 - 本路径及上游全链 noexcept,
        /// 逃逸的异常只会 terminate 并丢失结果值; OOM 下栈深风险是较小恶
        template <typename T>
        void finish_or_defer(const std::shared_ptr<shared_state<T>>& st) noexcept {
            if (cont_depth >= cont_depth_limit) [[unlikely]] {
                try {
                    pending_finishes().push_back(pending_finish{
                        st, // 拷贝而非移动: 分配失败时 st 仍持有引用, 可退回内联
                        [](const std::shared_ptr<void>& p) noexcept {
                            static_cast<shared_state<T>*>(p.get())->finish();
                        }});
                    return;
                } catch (...) {
                    // 登记失败: 落入下方内联路径
                }
            }
            st->finish();
        }

        /// 显式生命周期的值槽: 对齐裸存储 + 存活位. 析构时仍存活即销毁 -
        /// 结果值未被取走的状态(只 wait 不 get / 丢弃的组合子中间态 / 只迭代
        /// 半个 parallel_view)不漏掉 T 的析构
        template <typename T>
        class value_slot {
        public:
            value_slot() = default;
            value_slot(const value_slot&) = delete;
            value_slot& operator=(const value_slot&) = delete;
            ~value_slot() {
                if (live_) {
                    std::destroy_at(ptr());
                }
            }

            template <typename... A>
            void emplace(A&&... a) noexcept(std::is_nothrow_constructible_v<T, A...>) {
                ::new (static_cast<void*>(buf_)) T(std::forward<A>(a)...);
                live_ = true;
            }

            /// 按值取走并销毁源: 只移动不销毁, 移动后残壳持有的资源乃至只可
            /// 拷贝类型的整个对象都会滞留. 移动构造抛出时存活位不变, 交由析构收尾
            [[nodiscard]]
            T take() noexcept(std::is_nothrow_move_constructible_v<T>) {
                T out{std::move(*ptr())};
                std::destroy_at(ptr());
                live_ = false;
                return out;
            }

        private:
            T* ptr() noexcept { return std::launder(reinterpret_cast<T*>(buf_)); }

            alignas(T) std::byte buf_[sizeof(T)];
            bool live_ = false;
        };

        /// void 无值: 零体积占位, emplace() 为空操作, 使"发布值"在 void 与
        /// 非 void 上写法一致
        template <>
        class value_slot<void> {
        public:
            void emplace() noexcept {}
        };

        /**
         * @brief 任务共享状态: 单次堆分配. 完成等待走 futex(atomic::wait),
         *        热路径无互斥, 无条件变量; 取消标志是状态内的一个 atomic<bool>,
         *        使可取消与非可取消任务共用同一套类型
         *
         * 真正的 std::stop_source 仅在 callable 接受 stop_token 时实体化 -
         * libstdc++ 的 stop_source 默认构造即一次堆分配, 而不轮询 token 的
         * 任务只可能被 task::request_stop() 在开跑前取消, 一个原子标志足矣
         *
         * finish 先发布完成, 再内联续延 - 续延内部对父任务的等待不会死锁
         */
        template <typename T>
        class shared_state {
        public:
            using value_type = T;

            shared_state() = default;
            shared_state(const shared_state&) = delete ("task states are shared, never copied");
            shared_state& operator=(const shared_state&) = delete ("task states are never copied");

            /// 实体化真正的取消源. 只由提交路径在状态尚未交给任何其他线程时
            /// 调用(callable 接受 stop_token 时), 此后 source_ 只读
            void enable_stop() { source_ = std::stop_source{}; }

            [[nodiscard]]
            std::stop_token get_token() const noexcept {
                return source_.get_token();
            }

            void request_stop() noexcept {
                stop_.store(true, std::memory_order_release);
                source_.request_stop(); // 无状态源(未 enable_stop)上是无操作
            }

            [[nodiscard]]
            bool stop_requested() const noexcept {
                return stop_.load(std::memory_order_acquire);
            }

            /// 完成路径(任务体外壳恰好调用一次)
            void finish() noexcept {
                const auto observers = completion_.exchange(complete, std::memory_order_release);
                NEXUS_CONTRACT_ASSERT((observers & complete) == 0);
                if (observers & has_waiters) {
                    completion_.notify_all();
                }
                if (!(observers & has_continuations)) {
                    return;
                }
                // 续延链是 Treiber 栈, 以哨兵值封口: exchange 一步既取走全链
                // 又拒绝后来的 attach, 无需互斥. acq_rel 使 attach 侧看到
                // 封口时, 本状态的结果/异常/取消字段已然可见
                cont_node* list = conts_.exchange(closed(), std::memory_order_acq_rel);
                if (!list) {
                    return; // 已登记的 attach 尚未入链, 由它在看到封口时内联运行.
                }
                ++cont_depth; // 本帧的续延以内联深度计(见 cont_depth_limit)
                while (list) {
                    cont_node* n = std::exchange(list, list->next);
                    n->consume(n, static_cast<void*>(this));
                }
                --cont_depth;
                if (cont_depth == 0) {
                    // 最外层帧: 排空深层链登记的待重放 finish, 每次重放
                    // 从浅深度进入, 栈深不随链长增长
                    drain_pending_finishes();
                }
            }

            /// 附加续延; 若已完成返回 false(调用方需立即内联执行)
            [[nodiscard]]
            bool attach(cont_node* c) noexcept {
                // 先登记再入链. 若完成方已离场, acquire 接收结果并交回调用者执行.
                // 若登记在先, 完成方必封链, 下面的 CAS 与封口决定由谁执行续延.
                if (completion_.fetch_or(has_continuations, std::memory_order_acquire) & complete) {
                    return false;
                }
                cont_node* head = conts_.load(std::memory_order_acquire);
                do {
                    if (head == closed()) {
                        return false;
                    }
                    c->next = head;
                } while (!conts_.compare_exchange_weak(head, c, std::memory_order_acq_rel,
                                                       std::memory_order_acquire));
                return true;
            }

            void set_exception(std::exception_ptr e) noexcept { exc_ = std::move(e); }

            /// 取消即以 operation_cancelled 占据错误通道: get 与续延都只看
            /// 该通道, 无须另设标志
            void set_cancelled() noexcept { exc_ = shared_error<operation_cancelled>(); }

            template <typename... A>
            void emplace_value(A&&... a) noexcept(std::is_nothrow_constructible_v<T, A...>) {
                value_.emplace(std::forward<A>(a)...);
            }

            /// 结果的一次性闸门: 首个领取者(get 或某个续延)得 true, 其余 false.
            /// void 任务无值可搬, 单凭值槽存活位分不出"再次领取", 故闸门独立
            /// 于值槽; 两份句柄并发领取也由此收敛成一次原子交换
            [[nodiscard]]
            bool claim() noexcept {
                return !consumed_.exchange(true, std::memory_order_relaxed);
            }

            /// 搬走值. @pre claim() 已返回 true. 成员模板延迟实例化, T=void 不成形
            template <typename U = T>
                requires(!std::is_void_v<U>)
            [[nodiscard]]
            U take_value() noexcept(std::is_nothrow_move_constructible_v<U>) {
                return value_.take();
            }

            [[nodiscard]]
            std::exception_ptr raw_exception() const noexcept {
                return exc_;
            }

            [[nodiscard]]
            bool is_done() const noexcept {
                return (completion_.load(std::memory_order_acquire) & complete) != 0;
            }

            void wait_done() const {
                if (is_done()) [[likely]] {
                    return;
                }
                auto observed = completion_.fetch_or(has_waiters, std::memory_order_acquire) |
                                has_waiters;
                while (!(observed & complete)) {
                    completion_.wait(observed, std::memory_order_relaxed);
                    observed = completion_.load(std::memory_order_acquire);
                }
            }

            /// 取走结果. 错误可重复观测; 成功值恰好一次, 再次领取以 invalid_task 标记
            [[nodiscard]]
            std::expected<T, std::exception_ptr> take_result() {
                wait_done();
                if (exc_) {
                    return std::unexpected(exc_);
                }
                if (!claim()) {
                    return std::unexpected(invalid_task_error());
                }
                if constexpr (std::is_void_v<T>) {
                    return {};
                } else {
                    return take_value();
                }
            }

        private:
            /// 续延链的封口哨兵: conts_ 取此值即"已完成, 不再接受 attach".
            /// 用状态自身的地址, 与任何真实续延节点地址必然不同
            [[nodiscard]]
            cont_node* closed() const noexcept {
                return reinterpret_cast<cont_node*>(const_cast<shared_state*>(this));
            }

            std::atomic<cont_node*> conts_{nullptr};
            enum : std::uint32_t { complete = 1, has_waiters = 2, has_continuations = 4 };
            mutable std::atomic<std::uint32_t> completion_{0};
            std::atomic<bool> stop_{false};
            std::atomic<bool> consumed_{false};
            std::stop_source source_{std::nostopstate};
            std::exception_ptr exc_ = nullptr;
            [[no_unique_address]] value_slot<T> value_;
        };

        template <typename T>
        [[nodiscard]]
        std::shared_ptr<shared_state<T>> make_state() {
            // 元数据由成员初始化器就位, 值槽留给任务构造结果时写入.
            return std::make_shared_for_overwrite<shared_state<T>>();
        }

        /// 续延的共同骨架: 父任务失败(异常或取消)原样转交 on_error; 成功则
        /// 领取值交付 on_value(void 父任务无参). 领取失败(值已被 get 或另一
        /// 续延取走)与 on_value 抛出一律进 on_error, 一切出口 noexcept
        /// @return 值是否成功交付
        template <typename Parent, typename OnValue, typename OnError>
        bool deliver(Parent& parent, OnValue&& on_value, OnError&& on_error) noexcept {
            if (auto e = parent.raw_exception()) {
                on_error(std::move(e));
                return false;
            }
            if (!parent.claim()) {
                on_error(invalid_task_error());
                return false;
            }
            try {
                if constexpr (std::is_void_v<typename Parent::value_type>) {
                    on_value();
                } else {
                    on_value(parent.take_value());
                }
                return true;
            } catch (...) {
                on_error(std::current_exception());
                return false;
            }
        }

        template <typename T>
        concept tuple_like = requires { std::tuple_size<std::remove_cvref_t<T>>::value; };

        template <typename F, typename Tup,
                  typename = std::make_index_sequence<std::tuple_size_v<std::remove_cvref_t<Tup>>>>
        inline constexpr bool applicable_v = false;
        template <typename F, typename Tup, std::size_t... I>
        inline constexpr bool applicable_v<F, Tup, std::index_sequence<I...>> =
            std::invocable<F, decltype(std::get<I>(std::declval<Tup>()))...>;

        /// f 能否以元组各元素为实参调用. std::apply 本身不对 SFINAE 友好, 故逐元素判定
        template <typename F, typename Tup>
        concept applicable = tuple_like<Tup> && applicable_v<F, Tup>;

        /// 续延对值的调用: 值整体可作实参则直接调用; 否则值为元组时展开成多实参,
        /// 使 when_all(a, b).map([](int x, int y) { ... }) 成立. 整值优先 -
        /// 泛型的 [](auto&& tup) 照旧拿到整个元组. void 父任务无实参
        template <typename F, typename... V>
            requires(sizeof...(V) <= 1)
        decltype(auto) invoke_value(F& f, V&&... v) {
            if constexpr (std::invocable<F&, V&&...>) {
                return std::invoke(f, std::forward<V>(v)...);
            } else {
                static_assert((applicable<F&, V&&> && ...),
                              "continuation is not invocable with the value or its tuple elements");
                return std::apply(f, std::forward<V>(v)...);
            }
        }

        /// task 内部状态的库内访问口: 组合子经此接线, st_ 对库外保持私有
        struct task_access {
            template <typename T>
            [[nodiscard]]
            static const std::shared_ptr<shared_state<T>>& state(const task<T>& t) noexcept {
                return t.st_;
            }
            template <typename T>
            [[nodiscard]]
            static std::shared_ptr<shared_state<T>> release(task<T>&& t) noexcept {
                return std::move(t.st_);
            }
        };

        template <typename ParentState, typename F, typename U>
        struct map_cont final : cont_impl<ParentState, map_cont<ParentState, F, U>> {
            std::shared_ptr<shared_state<U>> dst;
            F fn;

            void run(ParentState& parent) noexcept {
                deliver(
                    parent,
                    [&](auto&&... v) {
                        if constexpr (std::is_void_v<U>) {
                            invoke_value(fn, std::forward<decltype(v)>(v)...);
                        } else {
                            dst->emplace_value(invoke_value(fn, std::forward<decltype(v)>(v)...));
                        }
                    },
                    [&](std::exception_ptr e) { dst->set_exception(std::move(e)); });
                finish_or_defer(dst);
            }
        };

        template <typename ParentState, typename F>
        struct inspect_cont final : cont_impl<ParentState, inspect_cont<ParentState, F>> {
            std::shared_ptr<ParentState> dst;
            F fn;

            void run(ParentState& parent) noexcept {
                deliver(
                    parent,
                    [&](auto&&... v) {
                        invoke_value(fn, v...); // 旁观以左值交付, 值随后原样转入子状态
                        dst->emplace_value(std::move(v)...);
                    },
                    [&](std::exception_ptr e) { dst->set_exception(std::move(e)); });
                finish_or_defer(dst);
            }
        };

        /// @tparam InnerTask 用户绑定返回的任务类型(经 task_access 接线,
        ///                   完整性在实例化点成立)
        template <typename ParentState, typename F, typename InnerTask>
        struct and_then_cont final
            : cont_impl<ParentState, and_then_cont<ParentState, F, InnerTask>> {
            using U = typename InnerTask::value_type;
            using inner_state_t = shared_state<U>;

            std::shared_ptr<shared_state<U>> dst;
            F fn;

            /// 内层任务完成 -> 结果原样转入本状态
            struct forward final : cont_impl<inner_state_t, forward> {
                std::shared_ptr<shared_state<U>> dst;

                void run(inner_state_t& src) noexcept {
                    deliver(
                        src,
                        [&](auto&&... v) { dst->emplace_value(std::forward<decltype(v)>(v)...); },
                        [&](std::exception_ptr e) { dst->set_exception(std::move(e)); });
                    finish_or_defer(dst);
                }
            };

            void run(ParentState& parent) noexcept {
                auto fail = [&](std::exception_ptr e) {
                    dst->set_exception(std::move(e));
                    finish_or_defer(dst);
                };
                std::shared_ptr<inner_state_t> inner;
                if (!deliver(
                        parent,
                        [&](auto&&... v) {
                            inner = task_access::release(
                                invoke_value(fn, std::forward<decltype(v)>(v)...));
                        },
                        fail)) {
                    return;
                }
                if (!inner) {
                    return fail(invalid_task_error()); // 绑定返回了无效任务
                }
                if (!attach_or_run<forward>(*inner, dst)) {
                    return fail(std::make_exception_ptr(std::bad_alloc{}));
                }
            }
        };

        template <typename... Ts>
            requires((!std::is_void_v<Ts>) && ...)
        class when_all_core {
        public:
            explicit when_all_core(std::shared_ptr<shared_state<std::tuple<Ts...>>> d) noexcept
                : dst_(std::move(d)) {}

            /// 首错优先: 交换闸门决出唯一写者, 其写入经 remaining_ 上 RMW 的
            /// 释放序列传递给最后一个 settle_one(acq_rel), 无须互斥
            void record_error(std::exception_ptr e) noexcept {
                if (!errored_.exchange(true, std::memory_order_relaxed)) {
                    first_err_ = std::move(e);
                }
            }

            template <std::size_t I, typename V>
            void put(V&& v) noexcept(std::is_nothrow_move_constructible_v<V>) {
                std::get<I>(slots_).emplace(std::forward<V>(v));
            }

            void settle_one() noexcept {
                if (remaining_.fetch_sub(1, std::memory_order_acq_rel) != 1) {
                    return;
                }
                if (errored_.load(std::memory_order_relaxed)) {
                    // 部分槽未填充: 绝不可组装 tuple, 直接以首错失败
                    dst_->set_exception(std::move(first_err_));
                } else {
                    try {
                        dst_->emplace_value(assemble());
                    } catch (...) {
                        dst_->set_exception(std::current_exception());
                    }
                }
                // remaining_ 归零仅一次, 本分支负责完成 dst_.
                finish_or_defer(dst_);
            }

        private:
            /// 结构化绑定包(C++26 P1061)展开各槽, 免去 index_sequence 辅助
            [[nodiscard]]
            std::tuple<Ts...> assemble() noexcept(
                (std::is_nothrow_move_constructible_v<Ts> && ...)) {
                auto& [...slot] = slots_;
                return std::tuple<Ts...>(slot.take()...);
            }

            std::shared_ptr<shared_state<std::tuple<Ts...>>> dst_;
            std::atomic<std::uint32_t> remaining_{sizeof...(Ts)};
            std::atomic<bool> errored_{false};
            std::exception_ptr first_err_;
            std::tuple<value_slot<Ts>...> slots_;
        };

        template <std::size_t I, typename ParentState, typename Core>
        struct deposit_cont final : cont_impl<ParentState, deposit_cont<I, ParentState, Core>> {
            std::shared_ptr<Core> core;

            void run(ParentState& parent) noexcept {
                deliver(
                    parent, [&](auto&& v) { core->template put<I>(std::forward<decltype(v)>(v)); },
                    [&](std::exception_ptr e) { core->record_error(std::move(e)); });
                core->settle_one();
            }
        };

        /// 区间汇合的结果类型: 值任务汇成 vector, void 任务汇成 void
        template <typename T>
        using when_all_range_t = std::conditional_t<std::is_void_v<T>, void, std::vector<T>>;

        /// 区间版汇合核心: 与 when_all_core 同一协议, 槽位数在运行期确定
        template <typename T>
        class when_all_range_core {
            using result_t = when_all_range_t<T>;

        public:
            when_all_range_core(std::shared_ptr<shared_state<result_t>> d, std::size_t n)
                : dst_(std::move(d)) {
                if constexpr (!std::is_void_v<T>) {
                    values_.reserve(n);
                }
            }

            // 首个未完成任务之前, 只有调用线程领取结果, 可以直接按序写入最终向量.
            void append_ready(shared_state<T>& parent) noexcept {
                deliver(parent, [&](auto&&... v) {
                    if constexpr (!std::is_void_v<T>) {
                        values_.emplace_back(std::forward<decltype(v)>(v)...);
                    }
                }, [&](std::exception_ptr e) { record_error(std::move(e)); });
            }

            void start_async(std::size_t count) {
                if constexpr (!std::is_void_v<T>) {
                    slots_ = std::make_unique<value_slot<T>[]>(count);
                    size_ = count;
                }
                remaining_.store(count, std::memory_order_relaxed);
            }

            void record_error(std::exception_ptr e) noexcept {
                if (!errored_.exchange(true, std::memory_order_relaxed)) {
                    first_err_ = std::move(e);
                }
            }

            void deposit(shared_state<T>& parent, std::size_t i) noexcept {
                deliver(parent, [&](auto&&... v) {
                    if constexpr (!std::is_void_v<T>) {
                        slots_[i].emplace(std::forward<decltype(v)>(v)...);
                    }
                }, [&](std::exception_ptr e) { record_error(std::move(e)); });
            }

            void settle(std::size_t count) noexcept {
                if (remaining_.fetch_sub(count, std::memory_order_acq_rel) == count) {
                    finish();
                }
            }

            void finish() noexcept {
                if (errored_.load(std::memory_order_relaxed)) {
                    dst_->set_exception(std::move(first_err_));
                } else {
                    try {
                        if constexpr (std::is_void_v<T>) {
                            dst_->emplace_value();
                        } else {
                            for (std::size_t i = 0; i < size_; ++i) {
                                values_.push_back(slots_[i].take());
                            }
                            dst_->emplace_value(std::move(values_));
                        }
                    } catch (...) {
                        dst_->set_exception(std::current_exception());
                    }
                }
                finish_or_defer(dst_);
            }

        private:
            struct no_slots {};

            std::shared_ptr<shared_state<result_t>> dst_;
            std::atomic<std::size_t> remaining_{0};
            std::atomic<bool> errored_{false};
            std::exception_ptr first_err_;
            [[no_unique_address]] std::conditional_t<std::is_void_v<T>, no_slots, std::vector<T>>
                values_;
            [[no_unique_address]]
            std::conditional_t<std::is_void_v<T>, no_slots, std::unique_ptr<value_slot<T>[]>>
                slots_;
            std::size_t size_ = 0;
        };

        template <typename ParentState, typename Core>
        struct range_deposit_cont final
            : cont_impl<ParentState, range_deposit_cont<ParentState, Core>> {
            std::shared_ptr<Core> core;
            std::size_t index;

            void run(ParentState& parent) noexcept {
                core->deposit(parent, index);
                core->settle(1);
            }
        };

        template <typename T>
        inline constexpr bool is_task_v = false;
        template <typename T>
        inline constexpr bool is_task_v<task<T>> = true;

        /// 失败出口声明(定义置于 task 完整定义之后)
        template <typename T>
        [[nodiscard]]
        task<T> failed_task(std::exception_ptr e) noexcept;

        /// 续延体的结果类型: void 父任务的续延无参, 非 void 按 invoke_value 调用.
        /// 特化而非 std::conditional_t, 避免 T=void 时形成 void&&
        template <typename T, typename F>
        struct cont_result {
            using type = decltype(invoke_value(std::declval<F&>(), std::declval<T&&>()));
        };
        template <typename F>
        struct cont_result<void, F> {
            using type = std::invoke_result_t<F&>;
        };
        template <typename T, typename F>
        using cont_result_t = typename cont_result<T, F>::type;

    } // namespace detail

    /**
     * @brief 任务句柄. 零 throw 契约下的结果载体: get() 返回 expected,
     *        任务体异常经 exception_ptr 透传, 取消以 operation_cancelled 标记
     *
     * 单子表面: map(变换)/ and_then(绑定)/ inspect(旁观)均在完成任务
     * 的工作线程上内联执行, 构造期零入队. 结果值恰好可领取一次 - 不论经
     * get 还是某个续延, 其余领取者得到 invalid_task
     */
    template <typename T>
    class task {
        using state_t = detail::shared_state<T>;

    public:
        using value_type = T;

        task() = default;

        /// 内部构造(池与组合子使用)
        explicit task(std::shared_ptr<state_t> s) noexcept : st_(std::move(s)) {}

        /// 阻塞直至完成并取走结果
        [[nodiscard]]
        std::expected<T, std::exception_ptr> get() {
            if (!st_) {
                return std::unexpected(invalid_task_error());
            }
            return st_->take_result();
        }

        /// 阻塞等待完成但不取值
        void wait() const {
            if (st_) {
                st_->wait_done();
            }
        }

        /// 请求取消(仅当任务体轮询 token 或尚未开跑时有意义)
        void request_stop() noexcept {
            if (st_) {
                st_->request_stop();
            }
        }

        [[nodiscard]]
        bool valid() const noexcept {
            return st_ != nullptr;
        }

        /// 是否已完成(不阻塞); 无效句柄为 false
        [[nodiscard]]
        bool ready() const noexcept {
            return st_ && st_->is_done();
        }

        /// 变换成功值: f 接收 T&&(void 任务无参; 元组值可按元素展开接收),
        /// 在完成任务的工作线程上内联执行
        template <typename F>
        task<detail::cont_result_t<T, std::decay_t<F>>> map(F&& f) {
            using U = detail::cont_result_t<T, std::decay_t<F>>;
            return attach_cont<U, detail::map_cont<state_t, std::decay_t<F>, U>>(
                std::forward<F>(f));
        }

        /// 绑定: f 接收 T&& 返回后续 task, 其结果透传为本次结果
        template <typename F>
        auto and_then(F&& f)
            -> task<typename detail::cont_result_t<T, std::decay_t<F>>::value_type> {
            using inner_t = detail::cont_result_t<T, std::decay_t<F>>;
            return attach_cont<typename inner_t::value_type,
                               detail::and_then_cont<state_t, std::decay_t<F>, inner_t>>(
                std::forward<F>(f));
        }

        /// 旁观副作用: f 接收 T&(void 任务无参), 不改变结果与错误通道
        template <typename F>
        task inspect(F&& f) {
            return attach_cont<T, detail::inspect_cont<state_t, std::decay_t<F>>>(
                std::forward<F>(f));
        }

    private:
        /// 组合子共用骨架: 无效任务的组合仍是无效任务; 否则建子状态 -> 续延
        /// 节点 nothrow 分配 -> 挂接(父任务已完成则立即内联执行) -> 返回子任务
        template <typename U, typename Node, typename... A>
        task<U> attach_cont(A&&... a) {
            const auto parent = st_; // 用户 callable 的构造或调用可重置源句柄.
            if (!parent) [[unlikely]] {
                return task<U>{};
            }
            try {
                auto child = detail::make_state<U>();
                if (parent->is_done()) {
                    Node node{{}, std::move(child), std::forward<A>(a)...};
                    node.run(*parent);
                    return task<U>{std::move(node.dst)};
                }
                if (!detail::attach_pending<Node>(*parent, child, std::forward<A>(a)...)) {
                    return detail::failed_task<U>(std::make_exception_ptr(std::bad_alloc{}));
                }
                return task<U>{std::move(child)};
            } catch (...) {
                // make_state 的 bad_alloc, 或 f 拷贝/移动进节点时的用户异常:
                // 原样进入结果通道, 不误标为 OOM
                return detail::failed_task<U>(std::current_exception());
            }
        }

        friend struct detail::task_access;

        std::shared_ptr<state_t> st_;
    };

    namespace detail {

        template <typename T>
        [[nodiscard]]
        task<T> failed_task(std::exception_ptr e) noexcept {
            try {
                auto st = make_state<T>();
                st->set_exception(std::move(e));
                st->finish();
                return task<T>{std::move(st)};
            } catch (...) {
                return task<T>{};
            }
        }

    } // namespace detail

    /**
     * @brief 汇合全部任务: 全部成功 -> task<tuple<...>>; 任一失败/取消 -> 以首个错误失败
     * @note 不接受 task<void>; "等全部跑完"请用 execute + pool::wait 表达
     */
    template <typename... Ts>
        requires((!std::is_void_v<Ts>) && ...)
    [[nodiscard]]
    task<std::tuple<Ts...>> when_all(task<Ts>... ts) {
        try {
            auto dst = detail::make_state<std::tuple<Ts...>>();
            if constexpr (sizeof...(Ts) == 0) {
                dst->emplace_value();
                dst->finish();
            } else {
                using core_t = detail::when_all_core<Ts...>;
                auto core = std::make_shared<core_t>(dst);
                auto miss = [&](std::exception_ptr e) {
                    core->record_error(std::move(e));
                    core->settle_one();
                };
                auto attach_one = [&]<std::size_t I>(task<Ts...[I]>& t) {
                    const auto& st = detail::task_access::state(t);
                    if (!st) [[unlikely]] {
                        return miss(invalid_task_error()); // 无效入参: 具名标记沉淀, 不解引用
                    }
                    using node = detail::deposit_cont<I, detail::shared_state<Ts...[I]>, core_t>;
                    if (!detail::attach_or_run<node>(*st, core)) {
                        // 单槽 OOM 降级为该槽失败, 不放大为整批失败
                        return miss(std::make_exception_ptr(std::bad_alloc{}));
                    }
                };
                [&]<std::size_t... I>(std::index_sequence<I...>) {
                    (attach_one.template operator()<I>(ts...[I]), ...);
                }(std::index_sequence_for<Ts...>{});
            }
            return task<std::tuple<Ts...>>{std::move(dst)};
        } catch (...) { // make_state / 汇合核心的 bad_alloc
            return detail::failed_task<std::tuple<Ts...>>(std::current_exception());
        }
    }

    /**
     * @brief 汇合一组同类任务: 全部成功 -> task<vector<T>>(按区间原序; void 任务
     *        汇成 task<void>); 任一失败/取消 -> 以首个错误失败
     *
     * 句柄被逐个取走, 故只接受右值区间: when_all(std::move(tasks))
     */
    template <std::ranges::sized_range R>
        requires detail::is_task_v<std::ranges::range_value_t<R>> &&
                 (!std::is_lvalue_reference_v<R>)
    [[nodiscard]]
    auto when_all(R&& tasks)
        -> task<detail::when_all_range_t<typename std::ranges::range_value_t<R>::value_type>> {
        using T = typename std::ranges::range_value_t<R>::value_type;
        using result_t = detail::when_all_range_t<T>;
        try {
            auto dst = detail::make_state<result_t>();
            const auto n = static_cast<std::size_t>(std::ranges::size(tasks));
            if (n == 0) {
                dst->emplace_value();
                dst->finish();
                return task<result_t>{std::move(dst)};
            }
            using core_t = detail::when_all_range_core<T>;
            auto core = std::make_shared<core_t>(dst, n);
            std::size_t prefix = 0;
            std::size_t suffix = 0;
            std::size_t inline_count = 0;
            for (auto&& t : tasks) {
                auto st = detail::task_access::release(std::move(t));
                const bool ready = st && st->is_done();
                if (suffix == 0) {
                    if (ready) {
                        core->append_ready(*st);
                        ++prefix;
                        continue;
                    }
                    core->start_async(n - prefix);
                }
                const std::size_t index = suffix++;
                using node = detail::range_deposit_cont<detail::shared_state<T>, core_t>;
                if (!st) [[unlikely]] {
                    core->record_error(invalid_task_error());
                } else if (ready) {
                    core->deposit(*st, index);
                } else if (detail::attach_pending<node>(*st, core, index)) {
                    continue;
                } else {
                    core->record_error(std::make_exception_ptr(std::bad_alloc{}));
                }
                ++inline_count;
            }
            if (suffix == 0) {
                core->finish();
            } else if (inline_count != 0) {
                core->settle(inline_count);
            }
            return task<result_t>{std::move(dst)};
        } catch (...) { // make_state / 汇合核心的 bad_alloc
            return detail::failed_task<result_t>(std::current_exception());
        }
    }

} // namespace huxint::nexus
