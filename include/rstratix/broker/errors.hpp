#pragma once
#include <expected>
#include <string>

namespace rstratix {

enum class Errc : std::uint8_t {
  ok = 0, not_found, already_exists, invalid_argument, limit_exceeded, forbidden, conflict,
  no_responders, rejected, unavailable, internal, unauthenticated,
};

struct Error {
  Errc code = Errc::internal;
  std::string message;
};

template <class T>
using Result = std::expected<T, Error>;

inline std::unexpected<Error> err(Errc c, std::string m) { return std::unexpected(Error{c, std::move(m)}); }

inline const char* errc_name(Errc c) {
  switch (c) {
    case Errc::ok: return "ok";
    case Errc::not_found: return "not_found";
    case Errc::already_exists: return "already_exists";
    case Errc::invalid_argument: return "invalid_argument";
    case Errc::limit_exceeded: return "limit_exceeded";
    case Errc::forbidden: return "forbidden";
    case Errc::conflict: return "conflict";
    case Errc::no_responders: return "no_responders";
    case Errc::rejected: return "rejected";
    case Errc::unavailable: return "unavailable";
    case Errc::internal: return "internal";
    case Errc::unauthenticated: return "unauthenticated";
  }
  return "unknown";
}

}  // namespace rstratix
