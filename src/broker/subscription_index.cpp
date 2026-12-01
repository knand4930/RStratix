#include "rstratix/broker/subscription_index.hpp"

#include <algorithm>
#include <mutex>

#include "rstratix/broker/subject.hpp"

namespace rstratix {

struct SubscriptionIndex::Node {
  std::unordered_map<std::string, std::unique_ptr<Node>> children;
  std::unique_ptr<Node> star, gt, hash;
  std::vector<SubscriptionPtr> subs;
  bool empty() const { return children.empty() && !star && !gt && !hash && subs.empty(); }
};

SubscriptionIndex::SubscriptionIndex() : root_(std::make_unique<Node>()) {}
SubscriptionIndex::~SubscriptionIndex() = default;

std::uint64_t SubscriptionIndex::add(SubscriptionPtr sub) {
  if (!sub->id) sub->id = next_id_.fetch_add(1);
  std::unique_lock lk(mu_);
  Node* n = root_.get();
  for (auto t : tokenize(sub->filter)) {
    std::unique_ptr<Node>* slot;
    if (t == "*") slot = &n->star;
    else if (t == ">") slot = &n->gt;
    else if (t == "#") slot = &n->hash;
    else slot = &n->children[std::string(t)];
    if (!*slot) *slot = std::make_unique<Node>();
    n = slot->get();
  }
  n->subs.push_back(sub);
  by_id_[sub->id] = sub;
  {
    std::lock_guard cl(cache_mu_);
    cache_.clear();
  }
  return sub->id;
}

SubscriptionPtr SubscriptionIndex::remove(std::uint64_t id) {
  std::unique_lock lk(mu_);
  auto it = by_id_.find(id);
  if (it == by_id_.end()) return nullptr;
  auto sub = it->second;
  by_id_.erase(it);
  // walk path, remove, prune empty nodes
  std::vector<std::pair<Node*, std::unique_ptr<Node>*>> path;
  Node* n = root_.get();
  for (auto t : tokenize(sub->filter)) {
    std::unique_ptr<Node>* slot;
    if (t == "*") slot = &n->star;
    else if (t == ">") slot = &n->gt;
    else if (t == "#") slot = &n->hash;
    else {
      auto c = n->children.find(std::string(t));
      if (c == n->children.end()) return sub;
      slot = &c->second;
    }
    if (!*slot) return sub;
    path.emplace_back(n, slot);
    n = slot->get();
  }
  std::erase(n->subs, sub);
  for (auto i = path.size(); i-- > 0;) {
    auto [parent, slot] = path[i];
    if (!(*slot)->empty()) break;
    if (slot == &parent->star) parent->star.reset();
    else if (slot == &parent->gt) parent->gt.reset();
    else if (slot == &parent->hash) parent->hash.reset();
    else
      for (auto c = parent->children.begin(); c != parent->children.end(); ++c)
        if (&c->second == slot) {
          parent->children.erase(c);
          break;
        }
  }
  std::lock_guard cl(cache_mu_);
  cache_.clear();
  return sub;
}

std::vector<SubscriptionPtr> SubscriptionIndex::remove_owner(std::uint64_t owner) {
  std::vector<std::uint64_t> ids;
  {
    std::shared_lock lk(mu_);
    for (auto& [id, s] : by_id_)
      if (s->owner == owner) ids.push_back(id);
  }
  std::vector<SubscriptionPtr> out;
  for (auto id : ids)
    if (auto s = remove(id)) out.push_back(std::move(s));
  return out;
}

void SubscriptionIndex::collect(const Node* n, const std::vector<std::string_view>& toks, std::size_t i,
                                std::vector<SubscriptionPtr>& out) const {
  if (n->hash) {  // '#' matches zero or more tokens
    for (std::size_t k = i; k <= toks.size(); ++k) collect(n->hash.get(), toks, k, out);
  }
  if (i == toks.size()) {
    out.insert(out.end(), n->subs.begin(), n->subs.end());
    return;
  }
  if (n->gt) out.insert(out.end(), n->gt->subs.begin(), n->gt->subs.end());
  if (n->star) collect(n->star.get(), toks, i + 1, out);
  if (auto c = n->children.find(std::string(toks[i])); c != n->children.end())
    collect(c->second.get(), toks, i + 1, out);
}

void SubscriptionIndex::match(std::string_view subject, std::vector<SubscriptionPtr>& out) const {
  std::vector<SubscriptionPtr> raw;
  bool cached = false;
  {
    std::lock_guard cl(cache_mu_);
    if (auto it = cache_.find(std::string(subject)); it != cache_.end()) {
      raw = it->second;
      cached = true;
    }
  }
  if (!cached) {
    std::shared_lock lk(mu_);
    collect(root_.get(), tokenize(subject), 0, raw);
    // '#' may reach the same node via several paths; dedupe.
    std::sort(raw.begin(), raw.end());
    raw.erase(std::unique(raw.begin(), raw.end()), raw.end());
    std::lock_guard cl(cache_mu_);
    if (cache_.size() >= cache_limit_) cache_.clear();
    cache_.emplace(std::string(subject), raw);
  }
  std::map<std::string_view, std::vector<SubscriptionPtr>> groups;
  for (auto& s : raw) {
    if (s->queue_group.empty()) out.push_back(s);
    else groups[s->queue_group].push_back(s);
  }
  for (auto& [_, members] : groups) out.push_back(members[rr_.fetch_add(1, std::memory_order_relaxed) % members.size()]);
}

bool SubscriptionIndex::has_interest(std::string_view subject) const {
  std::vector<SubscriptionPtr> v;
  match(subject, v);
  return !v.empty();
}

std::size_t SubscriptionIndex::size() const {
  std::shared_lock lk(mu_);
  return by_id_.size();
}

std::vector<SubscriptionPtr> SubscriptionIndex::all() const {
  std::shared_lock lk(mu_);
  std::vector<SubscriptionPtr> v;
  for (auto& [_, s] : by_id_) v.push_back(s);
  return v;
}

}  // namespace rstratix
