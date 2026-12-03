#pragma once
#include "nexus/detail/contract_assert.hpp"
#include <atomic>
#include <concepts>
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

    /// 即发即忘提交(execute)的结果: 接口即 std::expected<void, submit_error>,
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
            static const std::exception_ptr stopped =
                std::make_exception_ptr(submit_error::stopped);
            static const std::exception_ptr oom =
                std::make_exception_ptr(submit_error::out_of_memory);
            return e == submit_error::stopped ? stopped : oom;
        }

        /// 错误通道中 invalid_task 的共享错误指针
        [[nodiscard]]
        inline const std::exception_ptr& invalid_task_error() noexcept {
            return shared_error<invalid_task>();
        }

        /// 错误通道的类型判别与还原: 先以指针相等直判库内单例错误(免异常展开),
        /// 未命中再退回重抛以兼容用户手动抛出的同类错误
        template <typename E>
        [[nodiscard]]
        std::optional<E> error_as(const std::exception_ptr& e) noexcept {
            if (!e) {
                return std::nullopt;
            }
            if constexpr (std::is_empty_v<E>) {
                if (e == shared_error<E>()) {
                    return E{};
                }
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
        if (!e) {
            return std::nullopt;
        }
        if (e == detail::submit_error_ptr(submit_error::stopped)) {
            return submit_error::stopped;
        }
        if (e == detail::submit_error_ptr(submit_error::out_of_memory)) {
            return submit_error::out_of_memory;
        }
        return detail::error_as<submit_error>(e);
    }

    template <typename T>
    class task;

    namespace detail {

        /// 续延节点: 任务完成时被内联执行一次的类型擦除回调
        /// 不用虚函数是为了让节点保持平凡布局, 并省去 vptr 与虚析构的间接开销
        struct cont_node {
            cont_node* next = nullptr;
            /// 运行并收尾节点(堆节点自销毁, 内嵌/批量节点仅执行回调).
            void (*consume)(cont_node* self, void* parent_state) noexcept = nullptr;
        };

        /// 堆分配的组合子续延节点基座: 构造时把 Derived::run 绑定到类型擦除入口并在执行后 delete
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

        /// 逐个运行并收尾已封链取出的续延列表
        inline void run_cont_list(void* state, cont_node* list) noexcept {
            while (list) {
                cont_node* n = std::exchange(list, list->next);
                n->consume(n, state);
            }
        }

        class shared_state_base;

        /// 侵入式引用计数指针(8B, 替代 16B std::shared_ptr + 独立控制块)
        template <typename State>
        class state_ptr {
        public:
            constexpr state_ptr() noexcept = default;
            constexpr state_ptr(std::nullptr_t) noexcept {}

            /// 接管调用方已持有的 1 份引用计数(不递增)
            [[nodiscard]]
            static state_ptr adopt(State* p) noexcept {
                state_ptr out;
                out.ptr_ = p;
                return out;
            }

            /// 借用裸指针并递增引用计数
            [[nodiscard]]
            static state_ptr retain(State* p) noexcept {
                if (p) {
                    p->add_ref();
                }
                return adopt(p);
            }

            state_ptr(const state_ptr& other) noexcept : ptr_(other.ptr_) {
                if (ptr_) {
                    ptr_->add_ref();
                }
            }

            state_ptr(state_ptr&& other) noexcept : ptr_(std::exchange(other.ptr_, nullptr)) {}

            template <typename Derived>
                requires std::convertible_to<Derived*, State*>
            state_ptr(const state_ptr<Derived>& other) noexcept : ptr_(other.get()) {
                if (ptr_) {
                    ptr_->add_ref();
                }
            }

            template <typename Derived>
                requires std::convertible_to<Derived*, State*>
            state_ptr(state_ptr<Derived>&& other) noexcept : ptr_(other.release()) {}

            ~state_ptr() { reset(); }

            state_ptr& operator=(const state_ptr& other) noexcept {
                if (this != &other) {
                    if (other.ptr_) {
                        other.ptr_->add_ref();
                    }
                    reset();
                    ptr_ = other.ptr_;
                }
                return *this;
            }

            state_ptr& operator=(state_ptr&& other) noexcept {
                if (this != &other) {
                    reset();
                    ptr_ = std::exchange(other.ptr_, nullptr);
                }
                return *this;
            }

            void reset() noexcept {
                if (State* p = std::exchange(ptr_, nullptr)) {
                    p->release_ref();
                }
            }

            [[nodiscard]]
            State* release() noexcept {
                return std::exchange(ptr_, nullptr);
            }

            [[nodiscard]]
            State* get() const noexcept {
                return ptr_;
            }

            [[nodiscard]]
            State* operator->() const noexcept {
                return ptr_;
            }

            [[nodiscard]]
            State& operator*() const noexcept {
                return *ptr_;
            }

            [[nodiscard]]
            explicit operator bool() const noexcept {
                return ptr_ != nullptr;
            }

        private:
            State* ptr_ = nullptr;
        };

        /// 续延链深度守卫: finish -> consume -> run -> finish_or_defer 是递归,
        /// 栈深与 map/inspect 链长线性相关, 长链爆栈. 完成位的发布始终立即执行,
        /// 仅在存在下游续延且深度超限时把已窃取的续延链登记到待重放队列, 由最外层
        /// finish 收尾在同线程排空(trampoline): 既消除深层同步等待的自死锁, 又避免
        /// 常规浅层续延触碰非平凡 TLS 队列
        inline constexpr int cont_depth_limit = 64;

        inline constinit thread_local int cont_depth = 0;
        inline constinit thread_local bool has_pending = false;
        /// drain 进行中标志: 重入的排空请求直接返回(见 drain_pending_finishes)
        inline constinit thread_local bool in_drain = false;

        /// 待重放的续延批次: 父状态保活引用 + 已窃取的续延链头
        struct pending_finish {
            state_ptr<shared_state_base> state;
            cont_node* list;
        };

        /// 待重放队列(函数内 TLS: 命名模块下 namespace 级 inline thread_local
        /// 非平凡变量会在模块单元与导入方各生成一份 TLS init wrapper, 链接冲突;
        /// 函数内 TLS 符号内部链接, 且仅首次超限时构造. cont_depth / has_pending /
        /// in_drain 平凡可零初始化, 无 wrapper, 不受此限)
        inline std::vector<pending_finish>& pending_finishes() noexcept {
            thread_local std::vector<pending_finish> q;
            return q;
        }

        /// 排空待重放队列. 仅最外层收尾在 has_pending 置位时调用; 重入时直接返回 -
        /// 每次重放以深度 1 运行, 更深链再次超限时重新登记回本队列继续消费
        inline void drain_pending_finishes() noexcept {
            if (in_drain) {
                return;
            }
            in_drain = true;
            has_pending = false;
            auto& q = pending_finishes();
            while (!q.empty()) {
                pending_finish e = std::move(q.back());
                q.pop_back();
                ++cont_depth;
                run_cont_list(e.state.get(), e.list);
                --cont_depth;
            }
            has_pending = false;
            in_drain = false;
        }

        /// 显式生命周期的值槽: 对齐裸存储 + 存活位. 析构时仍存活即销毁 -
        /// 结果值未被取走的状态(只 wait 不 get / 丢弃的组合子中间态 / 只迭代
        /// 半个 parallel_view)不漏掉 T 的析构; 平凡可析构类型保持平凡析构
        template <typename T>
        class value_slot {
        public:
            value_slot() = default;
            value_slot(const value_slot&) = delete;
            value_slot& operator=(const value_slot&) = delete;
            ~value_slot()
                requires std::is_trivially_destructible_v<T>
            = default;
            ~value_slot()
                requires(!std::is_trivially_destructible_v<T>)
            {
                if (live_) {
                    std::destroy_at(ptr());
                }
            }

            template <typename... A>
            void emplace(A&&... a) noexcept(std::is_nothrow_constructible_v<T, A...>) {
                ::new (static_cast<void*>(buf_)) T(std::forward<A>(a)...);
                live_ = true;
            }

            void destroy() noexcept {
                if (live_) {
                    std::destroy_at(ptr());
                    live_ = false;
                }
            }

            [[nodiscard]]
            T& get() noexcept {
                return *ptr();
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
        static_assert(std::is_trivially_destructible_v<value_slot<int>>);

        /// void 无值: 零体积占位, emplace() 为空操作, 使"发布值"在 void 与
        /// 非 void 上写法一致
        template <>
        class value_slot<void> {
        public:
            void emplace() noexcept {}
            void destroy() noexcept {}
        };

        /**
         * @brief 任务共享状态非模板基座: 侵入式引用计数 + 单字状态位 + futex 等待
         *        + Treiber 续延栈 + 延迟实体化 stop_source
         *
         * 相比 std::shared_ptr<shared_state<T>> 省去独立控制块与 16B 胖指针,
         * 同步状态(完成/等待/续延/取消/消费)收拢进单个 32 位原子字,
         * 静态错误态以高位不朽标记实现零原子 RMW 复制与销毁
         */
        class shared_state_base {
        public:
            static constexpr std::uint32_t immortal_ref = std::uint32_t{1} << 31;

            explicit shared_state_base(std::uint32_t initial_refs = 1) noexcept
                : refs_(initial_refs) {}
            virtual ~shared_state_base() = default;

            shared_state_base(const shared_state_base&) = delete;
            shared_state_base& operator=(const shared_state_base&) = delete;

            void add_ref() noexcept {
                if ((refs_.load(std::memory_order_relaxed) & immortal_ref) == 0) {
                    refs_.fetch_add(1, std::memory_order_relaxed);
                }
            }

            void release_ref() noexcept {
                if ((refs_.load(std::memory_order_relaxed) & immortal_ref) == 0 &&
                    refs_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                    delete this;
                }
            }

            /// 实体化真正的取消源. 只由提交路径在状态尚未交给任何其他线程时
            /// 调用(callable 接受 stop_token 时), 此后 source_ 只读
            void enable_stop() { source_ = std::stop_source{}; }

            [[nodiscard]]
            std::stop_token get_token() const noexcept {
                return source_.get_token();
            }

            void request_stop() noexcept {
                state_.fetch_or(stopped, std::memory_order_release);
                source_.request_stop(); // 无状态源(未 enable_stop)上是无操作
            }

            [[nodiscard]]
            bool stop_requested() const noexcept {
                return (state_.load(std::memory_order_acquire) & stopped) != 0;
            }

            /// 立即发布完成位并唤醒等待者; 若已有续延登记则封口并取走整条续延链
            [[nodiscard]]
            cont_node* publish_complete() noexcept {
                const auto observers = state_.fetch_or(complete, std::memory_order_acq_rel);
                NEXUS_CONTRACT_ASSERT((observers & complete) == 0);
                if (observers & has_waiters) {
                    state_.notify_all();
                }
                if (!(observers & has_continuations)) {
                    return nullptr;
                }
                // 续延链是 Treiber 栈, 以哨兵值封口: exchange 一步既取走全链
                // 又拒绝后来的 attach, 无需互斥. acq_rel 使 attach 侧看到
                // 封口时, 本状态的结果/异常/取消字段已然可见
                return conts_.exchange(closed(), std::memory_order_acq_rel);
            }

            /// 完成路径(任务体外壳恰好调用一次)
            void finish() noexcept {
                if (cont_node* list = publish_complete()) {
                    ++cont_depth;
                    run_cont_list(this, list);
                    --cont_depth;
                    if (cont_depth == 0 && has_pending) [[unlikely]] {
                        drain_pending_finishes();
                    }
                }
            }

            /// 附加续延; 若已完成返回 false(调用方需立即内联执行)
            [[nodiscard]]
            bool attach(cont_node* c) noexcept {
                // 先登记再入链. 若完成方已离场, acquire 接收结果并交回调用者执行.
                // 若登记在先, 完成方必封链, 下面的 CAS 与封口决定由谁执行续延.
                if (state_.fetch_or(has_continuations, std::memory_order_acquire) & complete) {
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

            /// 结果的一次性闸门: 首个领取者(get 或某个续延)得 true, 其余 false.
            /// void 任务无值可搬, 单凭值槽存活位分不出"再次领取", 故闸门独立于值槽
            [[nodiscard]]
            bool claim() noexcept {
                return (state_.fetch_or(consumed, std::memory_order_relaxed) & consumed) == 0;
            }

            [[nodiscard]]
            std::exception_ptr raw_exception() const noexcept {
                return exc_;
            }

            [[nodiscard]]
            bool is_done() const noexcept {
                return (state_.load(std::memory_order_acquire) & complete) != 0;
            }

            void wait_done() const noexcept {
                if (is_done()) [[likely]] {
                    return;
                }
                auto observed = state_.fetch_or(has_waiters, std::memory_order_acquire) |
                                has_waiters;
                while (!(observed & complete)) {
                    state_.wait(observed, std::memory_order_relaxed);
                    observed = state_.load(std::memory_order_acquire);
                }
            }

        protected:
            enum : std::uint32_t {
                complete = 1,
                has_waiters = 2,
                has_continuations = 4,
                stopped = 8,
                consumed = 16,
            };

            [[nodiscard]]
            cont_node* closed() const noexcept {
                return reinterpret_cast<cont_node*>(const_cast<shared_state_base*>(this));
            }

            std::atomic<std::uint32_t> refs_;
            mutable std::atomic<std::uint32_t> state_{0};
            std::atomic<cont_node*> conts_{nullptr};
            std::stop_source source_{std::nostopstate};
            std::exception_ptr exc_ = nullptr;
        };

        /**
         * @brief 任务共享状态: 单次堆分配(submit 场景与任务节点/闭包进一步融合为单次分配)
         */
        template <typename T>
        class shared_state : public shared_state_base {
        public:
            using value_type = T;

            explicit shared_state(std::uint32_t initial_refs = 1) noexcept
                : shared_state_base(initial_refs) {}

            template <typename... A>
            void emplace_value(A&&... a) noexcept(std::is_nothrow_constructible_v<T, A...>) {
                value_.emplace(std::forward<A>(a)...);
            }

            /// 搬走值. @pre claim() 已返回 true. 成员模板延迟实例化, T=void 不成形
            template <typename U = T>
                requires(!std::is_void_v<U>)
            [[nodiscard]]
            U take_value() noexcept(std::is_nothrow_move_constructible_v<U>) {
                return value_.take();
            }

            /// 取走结果. 错误可重复观测; 成功值恰好一次, 再次领取以 invalid_task 标记
            [[nodiscard]]
            std::expected<T, std::exception_ptr> take_result() noexcept {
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
                    try {
                        return take_value();
                    } catch (...) {
                        return std::unexpected(std::current_exception());
                    }
                }
            }

        private:
            [[no_unique_address]] value_slot<T> value_;
        };

        /// 续延末尾的完成入口: 完成位总是立即发布; 无下游续延时直接返回,
        /// 有下游续延且深度超限时将续延链推入待重放队列(分配失败退回内联)
        template <typename T>
        void finish_or_defer(const state_ptr<shared_state<T>>& st) noexcept {
            cont_node* list = st->publish_complete();
            if (!list) {
                return;
            }
            if (cont_depth >= cont_depth_limit) [[unlikely]] {
                try {
                    pending_finishes().push_back(pending_finish{st, list});
                    has_pending = true;
                    return;
                } catch (...) {
                }
            }
            ++cont_depth;
            run_cont_list(st.get(), list);
            --cont_depth;
            if (cont_depth == 0 && has_pending) [[unlikely]] {
                drain_pending_finishes();
            }
        }

        template <typename T>
        [[nodiscard]]
        state_ptr<shared_state<T>> make_state() {
            return state_ptr<shared_state<T>>::adopt(new shared_state<T>());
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

        template <typename F, typename Tup>
        inline constexpr bool applicable_v = false;
        template <typename F, tuple_like Tup>
        inline constexpr bool applicable_v<F, Tup> =
            []<std::size_t... I>(std::index_sequence<I...>) {
                if constexpr ((requires { std::get<I>(std::declval<Tup>()); } && ...)) {
                    return std::invocable<F, decltype(std::get<I>(std::declval<Tup>()))...>;
                } else {
                    return false;
                }
            }(std::make_index_sequence<std::tuple_size_v<std::remove_cvref_t<Tup>>>{});

        /// f 能否以元组各元素为实参调用. std::apply 本身不对 SFINAE 友好, 故先校验 std::get
        template <typename F, typename Tup>
        concept applicable = tuple_like<Tup> && applicable_v<F, Tup>;

        template <typename F, typename T>
        inline constexpr bool cont_invocable_v = std::invocable<F&, T&&> || applicable<F&, T&&>;
        template <typename F>
        inline constexpr bool cont_invocable_v<F, void> = std::invocable<F&>;

        template <typename F, typename T>
        concept cont_invocable = cont_invocable_v<F, T>;

        template <typename F, typename T>
        inline constexpr bool inspect_invocable_v = std::invocable<F&, T&> || applicable<F&, T&>;
        template <typename F>
        inline constexpr bool inspect_invocable_v<F, void> = std::invocable<F&>;

        template <typename F, typename T>
        concept inspect_invocable = inspect_invocable_v<F, T>;

        /// 续延对值的调用: 值整体可作实参则直接调用; 否则值为元组时展开成多实参,
        /// 使 when_all(a, b).map([](int x, int y) { ... }) 成立. 整值优先 -
        /// 泛型的 [](auto&& tup) 照旧拿到整个元组. void 父任务无实参
        template <typename F, typename... V>
            requires(sizeof...(V) <= 1) &&
                    (std::invocable<F&, V&&...> || (applicable<F&, V&&> || ...))
        decltype(auto) invoke_value(F& f, V&&... v) {
            if constexpr (std::invocable<F&, V&&...>) {
                return std::invoke(f, std::forward<V>(v)...);
            } else {
                return std::apply(f, std::forward<V>(v)...);
            }
        }

        /// task 内部状态的库内访问口: 池与组合子经此构造或拆解, 内部构造与 st_ 对库外保持私有
        struct task_access {
            template <typename T>
            [[nodiscard]]
            static task<T> make(state_ptr<shared_state<T>> s) noexcept {
                return task<T>{std::move(s)};
            }

            template <typename T>
            [[nodiscard]]
            static state_ptr<shared_state<T>> release(task<T>&& t) noexcept {
                return std::move(t.st_);
            }
        };

        template <typename ParentState, typename F, typename U>
        struct map_cont final : cont_impl<ParentState, map_cont<ParentState, F, U>> {
            state_ptr<shared_state<U>> dst;
            F fn;

            void run(ParentState& parent) noexcept {
                deliver(
                    parent,
                    [&](auto&&... v) {
                        if (dst->stop_requested()) {
                            dst->set_cancelled();
                            return;
                        }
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
            state_ptr<ParentState> dst;
            F fn;

            void run(ParentState& parent) noexcept {
                deliver(
                    parent,
                    [&](auto&&... v) {
                        if (dst->stop_requested()) {
                            dst->set_cancelled();
                            return;
                        }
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

            state_ptr<shared_state<U>> dst;
            F fn;

            /// 内层任务完成 -> 结果原样转入本状态
            struct forward final : cont_impl<inner_state_t, forward> {
                state_ptr<shared_state<U>> dst;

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
                bool cancelled = false;
                state_ptr<inner_state_t> inner;
                if (!deliver(
                        parent,
                        [&](auto&&... v) {
                            if (dst->stop_requested()) {
                                cancelled = true;
                                return;
                            }
                            inner = task_access::release(
                                invoke_value(fn, std::forward<decltype(v)>(v)...));
                        },
                        fail)) {
                    return;
                }
                if (cancelled) {
                    dst->set_cancelled();
                    finish_or_defer(dst);
                    return;
                }
                if (!inner) {
                    return fail(invalid_task_error()); // 绑定返回了无效任务
                }
                if (!attach_or_run<forward>(*inner, dst)) {
                    return fail(shared_error<std::bad_alloc>());
                }
            }
        };

        /// 多路汇合的完成计数与首错闸门: 交换闸门决出唯一错误写者, 其写入经
        /// remaining 上 RMW 的释放序列传递给最终归零的 settle(acq_rel), 无须互斥
        struct join_latch {
            std::atomic<std::size_t> remaining{0};
            std::atomic<bool> errored{false};
            std::exception_ptr first_err;

            explicit join_latch(std::size_t count = 0) noexcept : remaining{count} {}

            join_latch(std::size_t count, std::exception_ptr err) noexcept
                : remaining{count}, errored{err != nullptr}, first_err{std::move(err)} {}

            void record_error(std::exception_ptr e) noexcept {
                if (!errored.exchange(true, std::memory_order_relaxed)) {
                    first_err = std::move(e);
                }
            }

            [[nodiscard]]
            bool settle(std::size_t count) noexcept {
                return remaining.fetch_sub(count, std::memory_order_acq_rel) == count;
            }
        };

        /// 变参版汇合核心: 全部续延节点直接内嵌于 core 中, 整批汇合仅 1 次堆分配,
        /// 无每任务续延 new/delete 与 shared_ptr 控制块争用. 归零线程负责释放本对象
        template <typename... Ts>
            requires((!std::is_void_v<Ts>) && ...)
        class when_all_core {
            template <std::size_t I>
            struct slot_cont : cont_node {
                when_all_core* core = nullptr;

                void bind(when_all_core* c) noexcept {
                    core = c;
                    consume = [](cont_node* self, void* p) noexcept {
                        auto* node = static_cast<slot_cont*>(self);
                        auto* owner = node->core;
                        owner->template deposit<I>(*static_cast<shared_state<Ts...[I]>*>(p));
                        owner->settle(1);
                    };
                }
            };

        public:
            explicit when_all_core(state_ptr<shared_state<std::tuple<Ts...>>> d) noexcept
                : dst_(std::move(d)), latch_(sizeof...(Ts) + 1) {}

            void record_error(std::exception_ptr e) noexcept { latch_.record_error(std::move(e)); }

            template <std::size_t I>
            void deposit(shared_state<Ts...[I]>& parent) noexcept {
                deliver(
                    parent,
                    [&](auto&& v) { std::get<I>(slots_).emplace(std::forward<decltype(v)>(v)); },
                    [&](std::exception_ptr e) { record_error(std::move(e)); });
            }

            template <std::size_t I>
            bool attach(shared_state<Ts...[I]>& parent) noexcept {
                auto& node = std::get<I>(conts_);
                node.bind(this);
                return parent.attach(&node);
            }

            void settle(std::size_t count) noexcept {
                if (!latch_.settle(count)) {
                    return;
                }
                auto dst = std::move(dst_);
                if (latch_.errored.load(std::memory_order_relaxed)) {
                    // 部分槽未填充: 绝不可组装 tuple, 直接以首错失败
                    dst->set_exception(std::move(latch_.first_err));
                } else {
                    try {
                        dst->emplace_value(assemble());
                    } catch (...) {
                        dst->set_exception(std::current_exception());
                    }
                }
                delete this;
                finish_or_defer(dst);
            }

        private:
            /// 结构化绑定包(C++26 P1061)展开各槽, 免去 index_sequence 辅助
            [[nodiscard]]
            std::tuple<Ts...> assemble() noexcept(
                (std::is_nothrow_move_constructible_v<Ts> && ...)) {
                auto& [... slot] = slots_;
                return std::tuple<Ts...>(slot.take()...);
            }

            template <std::size_t... I>
            static auto make_cont_tuple(std::index_sequence<I...>) -> std::tuple<slot_cont<I>...>;

            state_ptr<shared_state<std::tuple<Ts...>>> dst_;
            join_latch latch_;
            std::tuple<value_slot<Ts>...> slots_;
            decltype(make_cont_tuple(std::index_sequence_for<Ts...>{})) conts_{};
        };

        /// 区间汇合的结果类型: 值任务汇成 vector, void 任务汇成 void
        template <typename T>
        using when_all_range_t = std::conditional_t<std::is_void_v<T>, void, std::vector<T>>;

        struct no_slots {};

        /// 区间版汇合核心: 仅在遇到首个未完成任务时惰性构造, 续延节点一次性连续分配,
        /// 消除逐任务 new/delete 与 shared_ptr 引用计数缓存行乒乓. 归零线程负责释放本对象
        template <typename T>
        class when_all_range_core {
            using result_t = when_all_range_t<T>;
            using prefix_t = std::conditional_t<std::is_void_v<T>, no_slots, std::vector<T>>;
            using slots_t =
                std::conditional_t<std::is_void_v<T>, no_slots, std::unique_ptr<value_slot<T>[]>>;
            using count_t = std::conditional_t<std::is_void_v<T>, no_slots, std::size_t>;

            struct range_cont : cont_node {
                when_all_range_core* core = nullptr;
                std::size_t index = 0;

                void bind(when_all_range_core* c, std::size_t idx) noexcept {
                    core = c;
                    index = idx;
                    consume = [](cont_node* self, void* p) noexcept {
                        auto* node = static_cast<range_cont*>(self);
                        auto* owner = node->core;
                        const std::size_t i = node->index;
                        owner->deposit(*static_cast<shared_state<T>*>(p), i);
                        owner->settle(1);
                    };
                }
            };

        public:
            when_all_range_core(state_ptr<shared_state<result_t>> d, std::size_t tail_count,
                                prefix_t values, std::exception_ptr first_err)
                : dst_(std::move(d)), latch_(tail_count + 1, std::move(first_err)),
                  values_(std::move(values)),
                  conts_(std::make_unique<range_cont[]>(tail_count)) {
                if constexpr (!std::is_void_v<T>) {
                    slots_ = std::make_unique<value_slot<T>[]>(tail_count);
                    size_ = tail_count;
                }
            }

            void record_error(std::exception_ptr e) noexcept { latch_.record_error(std::move(e)); }

            void deposit(shared_state<T>& parent, [[maybe_unused]] std::size_t i) noexcept {
                deliver(
                    parent,
                    [&](auto&&... v) {
                        if constexpr (!std::is_void_v<T>) {
                            slots_[i].emplace(std::forward<decltype(v)>(v)...);
                        }
                    },
                    [&](std::exception_ptr e) { record_error(std::move(e)); });
            }

            [[nodiscard]]
            bool attach(shared_state<T>& parent, std::size_t i) noexcept {
                conts_[i].bind(this, i);
                return parent.attach(&conts_[i]);
            }

            void settle(std::size_t count) noexcept {
                if (!latch_.settle(count)) {
                    return;
                }
                auto dst = std::move(dst_);
                if (latch_.errored.load(std::memory_order_relaxed)) {
                    dst->set_exception(std::move(latch_.first_err));
                } else {
                    try {
                        if constexpr (std::is_void_v<T>) {
                            dst->emplace_value();
                        } else {
                            for (std::size_t i = 0; i < size_; ++i) {
                                values_.push_back(slots_[i].take());
                            }
                            dst->emplace_value(std::move(values_));
                        }
                    } catch (...) {
                        dst->set_exception(std::current_exception());
                    }
                }
                delete this;
                finish_or_defer(dst);
            }

        private:
            state_ptr<shared_state<result_t>> dst_;
            join_latch latch_;
            [[no_unique_address]] prefix_t values_;
            [[no_unique_address]] slots_t slots_;
            [[no_unique_address]] count_t size_{};
            std::unique_ptr<range_cont[]> conts_;
        };

        template <typename T>
        inline constexpr bool is_task_v = false;
        template <typename T>
        inline constexpr bool is_task_v<task<T>> = true;

        /// 失败出口声明(定义置于 task 完整定义之后)
        template <typename T, typename E>
        [[nodiscard]]
        task<T> static_error_task() noexcept;

        template <typename T>
        [[nodiscard]]
        task<T> failed_submit_task(submit_error e) noexcept;

        template <typename T>
        [[nodiscard]]
        task<T> failed_task(std::exception_ptr e) noexcept;

        /// 续延体的结果类型: void 父任务的续延无参, 非 void 按 invoke_value 调用.
        /// 特化与关联约束避免 T=void 形成 void&&, 并在不可调用时保持 SFINAE 友好
        template <typename T, typename F>
        struct cont_result {};
        template <typename T, typename F>
            requires(!std::is_void_v<T> && cont_invocable<F, T>)
        struct cont_result<T, F> {
            using type = decltype(invoke_value(std::declval<F&>(), std::declval<T&&>()));
        };
        template <typename F>
            requires cont_invocable<F, void>
        struct cont_result<void, F> {
            using type = std::invoke_result_t<F&>;
        };
        template <typename T, typename F>
        using cont_result_t = typename cont_result<T, F>::type;

    } // namespace detail

    /**
     * @brief 任务句柄(单指针尺寸). 零 throw 契约下的结果载体: get() 返回 expected,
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

        /// 阻塞直至完成并取走结果
        [[nodiscard]]
        std::expected<T, std::exception_ptr> get() noexcept {
            if (!st_) {
                return std::unexpected(detail::invalid_task_error());
            }
            return st_->take_result();
        }

        /// 阻塞等待完成但不取值
        void wait() const noexcept {
            if (st_) {
                st_->wait_done();
            }
        }

        /// 请求取消: 未开跑的池任务或未启动的组合子回调直接跳过并以
        /// operation_cancelled 终结, 已开跑的任务经 stop_token 协作响应;
        /// 组合子句柄上的取消仅作用于本级回调, 不向上游父任务传播
        void request_stop() noexcept {
            if (st_) {
                st_->request_stop();
            }
        }

        [[nodiscard]]
        bool valid() const noexcept {
            return static_cast<bool>(st_);
        }

        /// 是否已完成(不阻塞); 无效句柄为 false
        [[nodiscard]]
        bool ready() const noexcept {
            return st_ && st_->is_done();
        }

        /// 变换成功值: f 接收 T&&(void 任务无参; 元组值可按元素展开接收),
        /// 在完成任务的工作线程上内联执行
        template <typename F>
            requires detail::cont_invocable<std::decay_t<F>, T>
        [[nodiscard]]
        task<detail::cont_result_t<T, std::decay_t<F>>> map(F&& f) {
            using U = detail::cont_result_t<T, std::decay_t<F>>;
            return attach_cont<U, detail::map_cont<state_t, std::decay_t<F>, U>>(
                std::forward<F>(f));
        }

        /// 绑定: f 接收 T&& 返回后续 task, 其结果透传为本次结果
        template <typename F>
            requires detail::cont_invocable<std::decay_t<F>, T> &&
                     detail::is_task_v<detail::cont_result_t<T, std::decay_t<F>>>
        [[nodiscard]]
        auto and_then(F&& f)
            -> task<typename detail::cont_result_t<T, std::decay_t<F>>::value_type> {
            using inner_t = detail::cont_result_t<T, std::decay_t<F>>;
            return attach_cont<typename inner_t::value_type,
                               detail::and_then_cont<state_t, std::decay_t<F>, inner_t>>(
                std::forward<F>(f));
        }

        /// 旁观副作用: f 接收 T&(void 任务无参; 元组值可按左值元素展开), 不改变结果与错误通道
        template <typename F>
            requires detail::inspect_invocable<std::decay_t<F>, T>
        [[nodiscard]]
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
                    return detail::task_access::make(std::move(node.dst));
                }
                if (!detail::attach_pending<Node>(*parent, child, std::forward<A>(a)...)) {
                    child->set_exception(detail::shared_error<std::bad_alloc>());
                    child->finish();
                    return detail::task_access::make(std::move(child));
                }
                return detail::task_access::make(std::move(child));
            } catch (...) {
                // make_state 的 bad_alloc, 或 f 拷贝/移动进节点时的用户异常:
                // 原样进入结果通道, 不误标为 OOM
                return detail::failed_task<U>(std::current_exception());
            }
        }

        explicit task(detail::state_ptr<state_t> s) noexcept : st_(std::move(s)) {}

        friend struct detail::task_access;

        detail::state_ptr<state_t> st_;
    };

    namespace detail {

        /// 零堆分配的静态已完成错误任务: 以不朽引用计数标记免除原子增减与销毁
        template <typename T, typename E>
        [[nodiscard]]
        task<T> static_error_task() noexcept {
            static shared_state<T>& st = []() noexcept -> shared_state<T>& {
                static shared_state<T> s{shared_state_base::immortal_ref};
                s.set_exception(shared_error<E>());
                s.finish();
                return s;
            }();
            return task_access::make(state_ptr<shared_state<T>>::adopt(&st));
        }

        /// 提交失败的零堆分配错误任务(供池在无现成状态可复用时直接返回)
        template <typename T>
        [[nodiscard]]
        task<T> failed_submit_task(submit_error e) noexcept {
            if (e == submit_error::stopped) {
                static shared_state<T>& stopped = []() noexcept -> shared_state<T>& {
                    static shared_state<T> s{shared_state_base::immortal_ref};
                    s.set_exception(submit_error_ptr(submit_error::stopped));
                    s.finish();
                    return s;
                }();
                return task_access::make(state_ptr<shared_state<T>>::adopt(&stopped));
            }
            static shared_state<T>& oom = []() noexcept -> shared_state<T>& {
                static shared_state<T> s{shared_state_base::immortal_ref};
                s.set_exception(submit_error_ptr(submit_error::out_of_memory));
                s.finish();
                return s;
            }();
            return task_access::make(state_ptr<shared_state<T>>::adopt(&oom));
        }

        template <typename T>
        [[nodiscard]]
        task<T> failed_task(std::exception_ptr e) noexcept {
            try {
                auto st = make_state<T>();
                st->set_exception(std::move(e));
                st->finish();
                return task_access::make(std::move(st));
            } catch (...) {
                return static_error_task<T, std::bad_alloc>();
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
                auto* core = new core_t(dst);
                std::size_t inline_count = 0;
                auto attach_one = [&]<std::size_t I>(task<Ts...[I]>& t) noexcept {
                    auto st = detail::task_access::release(std::move(t));
                    if (!st) [[unlikely]] {
                        core->record_error(detail::invalid_task_error());
                        ++inline_count;
                        return;
                    }
                    if (st->is_done() || !core->template attach<I>(*st)) {
                        core->template deposit<I>(*st);
                        ++inline_count;
                    }
                };
                [&]<std::size_t... I>(std::index_sequence<I...>) noexcept {
                    (attach_one.template operator()<I>(ts...[I]), ...);
                }(std::index_sequence_for<Ts...>{});
                core->settle(inline_count + 1);
            }
            return detail::task_access::make(std::move(dst));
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
        using core_t = detail::when_all_range_core<T>;
        detail::state_ptr<detail::shared_state<result_t>> dst;
        core_t* core = nullptr;
        std::size_t tail_count = 0;
        std::size_t suffix = 0;
        std::size_t inline_count = 0;
        try {
            dst = detail::make_state<result_t>();
            const auto n = static_cast<std::size_t>(std::ranges::size(tasks));
            if (n == 0) {
                dst->emplace_value();
                dst->finish();
                return detail::task_access::make(std::move(dst));
            }
            using prefix_t =
                std::conditional_t<std::is_void_v<T>, detail::no_slots, std::vector<T>>;
            prefix_t values{};
            if constexpr (!std::is_void_v<T>) {
                values.reserve(n);
            }
            std::exception_ptr first_err;
            auto record_local_error = [&](std::exception_ptr e) noexcept {
                if (!first_err) {
                    first_err = std::move(e);
                }
            };

            std::size_t prefix = 0;
            for (auto&& t : tasks) {
                auto st = detail::task_access::release(std::move(t));
                if (!core) {
                    if (!st) [[unlikely]] {
                        record_local_error(detail::invalid_task_error());
                        ++prefix;
                        continue;
                    }
                    if (st->is_done()) {
                        detail::deliver(
                            *st,
                            [&](auto&&... v) {
                                if constexpr (!std::is_void_v<T>) {
                                    values.emplace_back(std::forward<decltype(v)>(v)...);
                                }
                            },
                            record_local_error);
                        ++prefix;
                        continue;
                    }
                    tail_count = n - prefix;
                    core = new core_t(dst, tail_count, std::move(values), std::move(first_err));
                }
                const std::size_t index = suffix++;
                if (!st) [[unlikely]] {
                    core->record_error(detail::invalid_task_error());
                    ++inline_count;
                } else if (st->is_done() || !core->attach(*st, index)) {
                    core->deposit(*st, index);
                    ++inline_count;
                }
            }
            if (!core) {
                if (first_err) {
                    dst->set_exception(std::move(first_err));
                } else if constexpr (std::is_void_v<T>) {
                    dst->emplace_value();
                } else {
                    dst->emplace_value(std::move(values));
                }
                dst->finish();
                return detail::task_access::make(std::move(dst));
            }
            // 同时释放循环自身持有的 +1 引用以及未到尾部的冗余项(若实际迭代少于 size)
            core->settle(inline_count + (tail_count - suffix) + 1);
            return detail::task_access::make(std::move(dst));
        } catch (...) {
            if (core) {
                core->record_error(std::current_exception());
                core->settle(inline_count + (tail_count - suffix) + 1);
                return detail::task_access::make(std::move(dst));
            }
            return detail::failed_task<result_t>(std::current_exception());
        }
    }

} // namespace huxint::nexus
