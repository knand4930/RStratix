#pragma once
// Bridges between callbacks and coroutines, for the Kafka gateway.
#include <boost/asio.hpp>
#include <memory>
#include <utility>

namespace rstratix::kafka {

// Suspends the coroutine until `start` 's callback runs (once, on any thread).
template <class T, class Start>
boost::asio::awaitable<T> await_callback(Start start) {
  namespace asio = boost::asio;
  co_return co_await asio::async_initiate<decltype(asio::use_awaitable), void(T)>(
      [&](auto handler) {
        auto ex = asio::get_associated_executor(handler);
        auto h = std::make_shared<decltype(handler)>(std::move(handler));
        start([h, ex](T v) {
          asio::post(ex, [h, v = std::move(v)]() mutable { std::move (*h)(std::move(v)); });
        });
      },
      asio::use_awaitable);
}

}  // namespace rstratix::kafka
