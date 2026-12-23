#pragma once
// SCRAM-SHA-256 and SCRAM-SHA-512 (RFC 5802, RFC 7677), server side: the client proves
// that it knows the password without sending it. Channel binding is not offered.
#include <string>
#include <string_view>

namespace rstratix::auth {

// What the server keeps instead of the password:
// "SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>" (base64).
std::string make_scram_verifier(std::string_view password, bool sha512, unsigned iterations);

// One login. Messages are the SCRAM texts themselves; the transport frames them.
class ScramServer {
 public:
  explicit ScramServer(bool sha512) : sha512_(sha512) {}
  // client-first-message. false = malformed.
  bool first(std::string_view msg);
  const std::string& user() const { return user_; }
  bool sha512() const { return sha512_; }
  // server-first-message. An empty verifier (unknown user) gives a challenge that looks
  // like any other and is the same every time, and no proof will match.
  std::string challenge(std::string_view verifier);
  // client-final-message. true = the proof is right; `reply` is the server-final-message.
  bool finish(std::string_view msg, std::string& reply);

 private:
  bool sha512_;
  std::string user_, first_bare_, server_first_, nonce_, gs2_, stored_, server_key_;
};

}  // namespace rstratix::auth
