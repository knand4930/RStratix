#pragma once
#include <string>
#include <string_view>
#include <vector>

namespace rstratix {

// Subjects are '.'-separated tokens ("orders.eu.created").
// Filters support:
//   *  exactly one token            (NATS, AMQP topic exchange)
//   >  one or more trailing tokens  (NATS; only valid as last token)
//   #  zero or more tokens          (AMQP topic exchange; anywhere)
bool valid_subject(std::string_view s);
bool valid_filter(std::string_view f);
bool subject_matches(std::string_view filter, std::string_view subject);
bool is_literal(std::string_view filter);
std::vector<std::string_view> tokenize(std::string_view s);

// NATS-style subject mapping: "orders.*.*" -> "regional.{{wildcard(2)}}.{{wildcard(1)}}".
// Returns empty string if `subject` does not match `src_filter`.
std::string map_subject(std::string_view src_filter, std::string_view dest_template, std::string_view subject);

}  // namespace rstratix
