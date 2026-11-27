// 模块冒烟测试: 证明 `import huxint.nexus;` 真能替代头文件引入
//
// 模式示例: 标准库头在前, import 在后(见 module/nexus.cppm 顶部"混用须知"); 下列为本文件所需
#include <atomic>
#include <chrono>
#include <concepts>
#include <exception>
#include <expected>
#include <functional>
#include <generator>
#include <memory>
#include <new>
#include <numeric>
#include <optional>
#include <ranges>
#include <stop_token>
#include <system_error>
#include <tuple>
#include <typeinfo>
#include <utility>
#include <variant>
#include <vector>

import huxint.nexus;

int main() {
    huxint::nexus::basic_pool<huxint::nexus::priority> p({.threads = 2});

    // submit + 结果通道
    auto t = p.submit([](int x) { return x * 2; }, 21);
    if (t.get().value_or(0) != 42) {
        return 1;
    }

    // fire-and-forget(noexcept 强制)与协作取消重载
    int hits = 0;
    if (huxint::nexus::submit_status e = p.execute([&hits]() noexcept { ++hits; }); !e) {
        return 1;
    }
    auto src = p.execute([](std::stop_token) noexcept {});
    if (!src) {
        return 1;
    }
    auto created = huxint::nexus::pool::try_create({.threads = 1});
    static_assert(
        std::same_as<decltype(created),
                     std::expected<std::unique_ptr<huxint::nexus::pool>, std::error_code>>);
    if (!created) {
        return 1;
    }

    // 组合子: when_all + map
    auto a = p.submit([] { return 1; });
    auto b = p.submit([] { return 2; });
    auto sum = huxint::nexus::when_all(std::move(a), std::move(b)).map([](auto&& tup) {
        return std::get<0>(tup) + std::get<1>(tup);
    });

    // 惰性批量: 原生数组区间, begin/end 迭代按序取回
    int data[4] = {1, 2, 3, 4};
    auto view = huxint::nexus::parallel_map(p, data, [](int x) noexcept { return x * 10; });
    int total = 0;
    for (auto it = view.begin(); it != view.end(); ++it) {
        if (!*it) {
            return 1;
        }
        total += **it;
    }

    // 分块入口与视图类型经模块可达: parallel_view 模板名可命名(任意合法实例化),
    // chunked 求和按块取回
    int data2[6] = {1, 2, 3, 4, 5, 6};
    auto cv = huxint::nexus::parallel_map_chunked(
        p, data2, [](auto&& c) { return std::accumulate(c.begin(), c.end(), 0); }, 3);
    using pv_proof =
        huxint::nexus::parallel_view<decltype(p), decltype(std::views::all(data2)), int (*)(int)>;
    static_assert(
        std::same_as<typename pv_proof::value_type, std::expected<int, std::exception_ptr>>);
    int ctotal = 0;
    for (auto&& r : cv) {
        if (!r) {
            return 1;
        }
        ctotal += *r;
    }

    p.wait();
    if (sum.get().value_or(0) != 3 || hits != 1 || total != 100) {
        return 1;
    }
    if (ctotal != 21) { // 1..6 之和
        return 1;
    }
    if (!huxint::nexus::parallel_for(p, data2, [](int& x) { x *= 2; }) ||
        std::accumulate(std::begin(data2), std::end(data2), 0) != 42) {
        return 1;
    }
    auto modified = huxint::nexus::parallel_for_chunked(p, data2, [](auto block) {
        for (auto& x : block) {
            ++x;
        }
    }, 3);
    if (!modified || std::accumulate(std::begin(data2), std::end(data2), 0) != 48) {
        return 1;
    }
    return 0;
}
