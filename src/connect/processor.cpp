#include "rstratix/connect/processor.hpp"

#include <algorithm>
#include <format>
#include <stdexcept>

#include "rstratix/common/bytes.hpp"
#include "rstratix/common/json_util.hpp"

namespace rstratix::connect {

namespace json = boost::json;

namespace {
constexpr auto kNever = std::numeric_limits<std::int64_t>::min();
constexpr std::uint8_t kStep = 1, kSnapshot = 2;
constexpr std::size_t kStepBytes = 256 << 10;  // a step ends when it holds this much
constexpr std::size_t kPartBytes = 512 << 10;  // of a snapshot
// The state stream is compacted. Snapshots, and the steps after them, use two sets of keys in
// turn. So snapshot n and its steps replace snapshot n-2 and its steps, which are not needed
// because snapshot n-1 is complete.
constexpr std::uint64_t kSnapshotSteps = 1000;
constexpr std::size_t kEntry = 64;  // what an entry costs besides its bytes
}  // namespace

void Context::put(std::string key, std::string value) {
  if (auto* old = get(key); old && *old == value) return;
  step_bytes_ += key.size() + value.size() + 8;
  changes_[key] = value;
  auto [it, added] = state_.try_emplace(std::move(key));
  if (added) state_bytes_ += it->first.size() + kEntry;
  else state_bytes_ -= it->second.size();
  state_bytes_ += value.size();
  it->second = std::move(value);
}
void Context::erase(std::string_view key) {
  auto it = state_.find(key);
  if (it == state_.end()) return;
  step_bytes_ += key.size() + 8;
  changes_[it->first] = std::nullopt;
  state_bytes_ -= it->first.size() + it->second.size() + kEntry;
  state_.erase(it);
}
void Context::emit(Message m) {
  step_bytes_ += m.approx_bytes();
  out_.push_back(std::move(m));
}

Worker::Worker(const ProcessorConfig& cfg, client::ClusterClient& c, std::uint32_t partition)
    : cfg_(cfg), c_(c), partition_(partition), producer_(std::format("process-{}-{}", cfg.name, partition)) {}

void Worker::write_progress(Writer& w) const {
  w.varint(in_.size());
  for (auto& i : in_) {
    w.varint(i.next);
    w.svarint(i.newest);
  }
  w.varint(next_out_);
  w.varint(ctx_.late_);
  w.varint(ctx_.skipped_);
}
void Worker::read_progress(Reader& r) {
  if (r.varint() != in_.size()) throw std::runtime_error("the state was written with another number of inputs");
  for (auto& i : in_) {
    i.next = r.varint();
    i.newest = r.svarint();
  }
  next_out_ = r.varint();
  ctx_.late_ = r.varint();
  ctx_.skipped_ = r.varint();
}

void Worker::advance() {
  auto w = std::numeric_limits<std::int64_t>::max();
  for (auto& i : in_) w = std::min(w, i.newest == kNever ? kNever : i.newest - cfg_.grace_ms);
  ctx_.watermark_ = std::max(ctx_.watermark_, w);
}

Result<void> Worker::load() {
  proc_ = ProcessorKinds::instance().create(cfg_.kind, cfg_.settings);
  auto blank = [&] {
    ctx_ = Context{};
    in_.assign(cfg_.inputs.size(), {});
    next_out_ = 1;
  };
  blank();
  number_ = last_step_ = snapshots_ = since_snapshot_ = bytes_since_snapshot_ = 0;
  bool whole = true;  // the state is complete up to last_step_
  std::vector<std::string> parts;  // of a snapshot being read
  std::uint64_t parts_from = 0;
  std::vector<Message> pending;
  std::uint64_t pending_first = 1;
  auto off = c_.offsets(cfg_.state_stream, partition_, -1);
  if (!off) return std::unexpected(off.error());
  for (auto at = off->at;;) {
    auto ms = c_.fetch(cfg_.state_stream, partition_, at, 1000, 8 << 20);
    if (!ms) return std::unexpected(ms.error());
    if (ms->empty()) break;
    for (auto& m : *ms) {
      at = m.offset + 1;
      Reader r(m.payload);
      auto kind = r.u8();
      number_ = r.varint();
      if (kind == kStep) {
        auto before = r.varint();
        whole = whole && before == last_step_;
        if (!whole) continue;  // older than the snapshot that is still to come
        last_step_ = number_;
        pending_first = next_out_;
        read_progress(r);
        for (auto n = r.varint(); n; --n) {
          auto key = r.str_view();
          if (r.u8()) {
            ctx_.put(std::string(key), r.str());
          } else {
            ctx_.erase(key);
          }
        }
        pending.clear();
        for (auto n = r.varint(); n; --n) pending.push_back(decode_message(r));
        advance();
        ++since_snapshot_;
        bytes_since_snapshot_ += m.payload.size();
      } else if (kind == kSnapshot) {
        auto first = r.varint(), index = r.varint(), total = r.varint(), id = r.varint();
        if (index == 0) {
          parts.clear();
          parts_from = first;
        }
        if (first != parts_from || index != parts.size()) continue;  // the rest of one that was cut off
        parts.push_back(std::move(m.payload));
        if (parts.size() < total) continue;
        blank();
        for (auto& p : parts) {
          Reader q(p);
          q.u8();
          for (int i = 0; i < 5; ++i) q.varint();
          last_step_ = q.varint();
          read_progress(q);
          for (auto n = q.varint(); n; --n) {
            auto key = q.str();
            ctx_.put(std::move(key), q.str());
          }
        }
        advance();
        parts.clear();
        pending.clear();
        snapshots_ = id;
        since_snapshot_ = bytes_since_snapshot_ = 0;
        whole = true;
      } else {
        return err(Errc::internal, cfg_.state_stream + " holds messages of something else");
      }
      ctx_.changes_.clear();
      ctx_.step_bytes_ = 0;
    }
  }
  if (!whole) return err(Errc::internal, std::format("{}/{} is incomplete: messages of it were deleted", cfg_.state_stream, partition_));
  for (std::size_t i = 0; i < in_.size(); ++i) {
    in_[i].fetch_at = in_[i].next;
    auto o = c_.offsets(cfg_.inputs[i], partition_, -1);
    if (!o) return std::unexpected(o.error());
    if (in_[i].next && o->at > in_[i].next)
      return err(Errc::conflict, std::format("messages {} to {} of {}/{} were deleted before they were processed", in_[i].next, o->at - 1, cfg_.inputs[i], partition_));
    if (in_[i].next > o->end) return err(Errc::conflict, std::format("{}/{} is shorter than what was processed: it was deleted and created again", cfg_.inputs[i], partition_));
  }
  // Perhaps the program ended before these were sent.
  return send(std::move(pending), pending_first);
}

std::int64_t Worker::event_time(const Message& m, bool& ok) const {
  ok = true;
  if (cfg_.time_field.empty()) return m.timestamp_ms;
  boost::system::error_code ec;
  auto v = json::parse(m.payload, ec);
  if (!ec && v.is_object())
    if (auto* t = v.as_object().if_contains(cfg_.time_field); t && t->is_number()) {
      auto n = t->to_number<std::int64_t>(ec);
      // Within some 100,000 years: sums with window sizes cannot overflow.
      if (!ec && std::abs(n) < 4'000'000'000'000'000) return n;
    }
  ok = false;
  return 0;
}

Result<void> Worker::append(std::string key, std::string body) {
  Message m;
  m.subject = cfg_.state_stream;
  m.key = std::move(key);
  m.msg_id = std::format("{}:{}", producer_, number_ + 1);
  m.payload = std::move(body);
  auto a = c_.publish_stream(cfg_.state_stream, std::move(m), partition_);
  if (!a) return std::unexpected(a.error());
  // Also after a lost answer to our own message. Loading the state again is right for both.
  if (a->streams.empty() || a->streams[0].duplicate) return err(Errc::conflict, "another program took this step");
  ++number_;
  return {};
}

Result<void> Worker::send(std::vector<Message> out, std::uint64_t first) {
  constexpr std::size_t kAtOnce = 1000;
  for (std::size_t b = 0; b < out.size(); b += kAtOnce) {
    std::vector<Message> part;
    for (auto i = b; i < std::min(out.size(), b + kAtOnce); ++i) {
      out[i].msg_id = std::format("{}:{}", producer_, first + i);
      out[i].subject = cfg_.output;
      part.push_back(std::move(out[i]));
    }
    if (auto a = c_.publish_batch(cfg_.output, std::move(part)); !a) return std::unexpected(a.error());
  }
  return {};
}

Result<void> Worker::snapshot() {
  auto first = number_ + 1, id = snapshots_ + 1;
  std::vector<std::string> bodies;
  auto it = ctx_.state_.begin();
  do {
    std::string entries;
    Writer w(entries);
    std::uint64_t n = 0;
    for (; it != ctx_.state_.end() && entries.size() < kPartBytes; ++it, ++n) {
      w.str(it->first);
      w.str(it->second);
    }
    std::string b;
    Writer h(b);
    h.varint(last_step_);
    write_progress(h);
    h.varint(n);
    bodies.push_back(b + entries);
  } while (it != ctx_.state_.end());
  for (std::size_t i = 0; i < bodies.size(); ++i) {
    std::string b;
    Writer h(b);
    h.u8(kSnapshot);
    h.varint(number_ + 1);
    h.varint(first);
    h.varint(i);
    h.varint(bodies.size());
    h.varint(id);
    if (auto r = append(std::format("snapshot/{}/{}", id % 2, i), b + bodies[i]); !r) return r;
  }
  snapshots_ = id;
  since_snapshot_ = bytes_since_snapshot_ = 0;
  return {};
}

Result<bool> Worker::step() {
  ctx_.changes_.clear();
  ctx_.out_.clear();
  ctx_.step_bytes_ = 0;
  auto first_out = next_out_;
  std::size_t taken = 0;
  std::vector<bool> had(in_.size());  // messages at the start of this step
  bool due = true;  // work of the watermark may be left from the step before
  while (taken < cfg_.batch && ctx_.step_bytes_ < kStepBytes) {
    if (due) {
      due = proc_->on_time(ctx_);
      continue;
    }
    // Of the messages at hand the oldest first, so that the inputs stay in step.
    Input* next = nullptr;
    std::size_t which = 0;
    for (std::size_t i = 0; i < in_.size(); ++i) {
      auto& in = in_[i];
      if (in.waiting.empty() && taken == 0) {
        auto ms = c_.fetch(cfg_.inputs[i], partition_, in.fetch_at, static_cast<std::uint32_t>(cfg_.batch), 4 << 20);
        if (!ms) return std::unexpected(ms.error());
        for (auto& m : *ms) {
          in.fetch_at = m.offset + 1;
          in.waiting.push_back(std::move(m));
        }
      }
      if (taken == 0) had[i] = !in.waiting.empty();
      if (in.waiting.empty()) {
        // There may be more of this input: look before going on with the others.
        if (had[i]) {
          next = nullptr;
          break;
        }
        continue;
      }
      if (!next || in.waiting.front().timestamp_ms < next->waiting.front().timestamp_ms) {
        next = &in;
        which = i;
      }
    }
    if (!next) break;
    auto m = std::move(next->waiting.front());
    next->waiting.pop_front();
    next->next = m.offset + 1;
    ++taken;
    bool ok = false;
    m.timestamp_ms = event_time(m, ok);
    if (!ok) {
      ctx_.skipped();
      continue;
    }
    next->newest = std::max(next->newest, m.timestamp_ms);
    advance();
    proc_->on_message(m, which, ctx_);
    due = true;
    if (ctx_.state_bytes_ > cfg_.max_state_bytes)
      return err(Errc::limit_exceeded, std::format("the state of partition {} is larger than max_state_bytes", partition_));
  }
  if (!taken && ctx_.changes_.empty() && ctx_.out_.empty()) return false;
  next_out_ += ctx_.out_.size();
  std::string b;
  Writer w(b);
  w.u8(kStep);
  w.varint(number_ + 1);
  w.varint(last_step_);
  write_progress(w);
  w.varint(ctx_.changes_.size());
  for (auto& [k, v] : ctx_.changes_) {
    w.str(k);
    w.u8(v.has_value());
    if (v) w.str(*v);
  }
  w.varint(ctx_.out_.size());
  for (auto& m : ctx_.out_) encode_message(w, m);
  bytes_since_snapshot_ += b.size();
  if (auto r = append(std::format("step/{}/{}", snapshots_ % 2, since_snapshot_), std::move(b)); !r) return std::unexpected(r.error());
  last_step_ = number_;
  if (auto r = send(std::move(ctx_.out_), first_out); !r) return std::unexpected(r.error());
  ctx_.out_.clear();
  consumed_ += taken;
  if (++since_snapshot_ >= kSnapshotSteps || bytes_since_snapshot_ > std::max<std::size_t>(4 << 20, 2 * ctx_.state_bytes_))
    if (auto r = snapshot(); !r) return std::unexpected(r.error());
  return true;
}

Result<std::uint32_t> prepare(const ProcessorConfig& cfg, client::ClusterClient& c) {
  auto config_of = [&](const std::string& stream) -> Result<json::object> {
    auto i = c.admin({{"op", "stream.info"}, {"name", stream}});
    if (!i) return std::unexpected(i.error());
    auto& o = i->as_object();
    return o.contains("config") ? o.at("config").as_object() : o;
  };
  std::uint32_t partitions = 0;
  std::int64_t replicas = 1;
  for (auto& s : cfg.inputs) {
    auto i = config_of(s);
    if (!i) return std::unexpected(i.error());
    auto n = jsonu::num<std::uint32_t>(*i, "partitions", 1);
    if (partitions && n != partitions)
      return err(Errc::invalid_argument, std::format("the inputs {} and {} have different numbers of partitions: the same key is not in the same partition", cfg.inputs[0], s));
    partitions = n;
    replicas = std::max(replicas, jsonu::num<std::int64_t>(*i, "replicas", 1));
  }
  auto out = config_of(cfg.output);
  if (!out) return std::unexpected(out.error());
  if (!jsonu::boolean(*out, "producer_sequences")) return err(Errc::invalid_argument, "stream " + cfg.output + " needs producer_sequences = true: otherwise a result can be stored twice after a crash");
  auto st = config_of(cfg.state_stream);
  if (!st && st.error().code == Errc::not_found) {
    auto r = c.admin({{"op", "stream.create"}, {"config", {{"name", cfg.state_stream}, {"partitions", partitions}, {"replicas", replicas},
                                                           {"compact", true}, {"producer_sequences", true}, {"segment_bytes", 16 << 20}}}});
    if (!r && r.error().code != Errc::already_exists && r.error().code != Errc::conflict) return std::unexpected(r.error());
    st = config_of(cfg.state_stream);
  }
  if (!st) return std::unexpected(st.error());
  if (jsonu::num<std::uint32_t>(*st, "partitions", 1) != partitions || !jsonu::boolean(*st, "producer_sequences"))
    return err(Errc::invalid_argument, std::format("stream {} needs {} partition(s), as the inputs have, and producer_sequences = true", cfg.state_stream, partitions));
  if (jsonu::num<std::int64_t>(*st, "retention_ms", 0) > 0 || jsonu::num<std::int64_t>(*st, "retention_bytes", 0) > 0 || jsonu::num<std::int64_t>(*st, "max_msgs", 0) > 0)
    return err(Errc::invalid_argument, "stream " + cfg.state_stream + " must not have a retention limit: it would lose state");
  return partitions;
}

}  // namespace rstratix::connect
