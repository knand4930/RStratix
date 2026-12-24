#pragma once
// Bridges between callbacks and coroutines, for the Kafka gateway.
#include <atomic>
#include <boost/asio.hpp>
#include <memory>
#include <optional>
#include <utility>

namespace rstratix::kafka {

// Suspends the coroutine until `start` 's callback runs (once, on any thread) and `start`
// has returned. The second matters: `start` and what it refers to live in the coroutine. A
// callback that comes back quickly on another thread would otherwise resume, and end, the
// coroutine while `start` still uses them.
template <class T, class Start>
boost::asio::awaitable<T> await_callback(Start start) {
  namespace asio = boost::asio;
  co_return co_await asio::async_initiate<decltype(asio::use_awaitable), void(T)>(
      [&](auto handler) {
        struct State {
          decltype(handler) h;
          std::optional<T> v;
          std::atomic<bool> half{false};  // one of the two has happened
        };
        auto ex = asio::get_associated_executor(handler);
        auto s = std::make_shared<State>(std::move(handler));
        auto done = [ex](const std::shared_ptr<State>& s) {
          if (s->half.exchange(true, std::memory_order_acq_rel))
            asio::post(ex, [s] { std::move(s->h)(std::move(*s->v)); });
        };
        start([s, done](T v) {
          s->v.emplace(std::move(v));
          done(s);
        });
        done(s);  // from here on only locals
      },
      asio::use_awaitable);
}

}  // namespace rstratix::kafka
