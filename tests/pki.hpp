#pragma once
// Certificates for tests, made with the openssl CLI.
#include <cstdlib>
#include <filesystem>
#include <string>

inline bool make_pki(const std::filesystem::path& d) {
  auto run = [&](const std::string& cmd) { return std::system(("cd " + d.string() + " && " + cmd + " >/dev/null 2>&1").c_str()) == 0; };
  if (std::system("command -v openssl >/dev/null 2>&1") != 0) return false;
  return run("openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 1 -subj /CN=test-ca") &&
         run("openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr -subj /CN=localhost") &&
         run("printf 'subjectAltName=DNS:localhost,IP:127.0.0.1' > san.ext") &&
         run("openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out server.pem -days 1 -extfile san.ext") &&
         run("openssl req -newkey rsa:2048 -nodes -keyout client.key -out client.csr -subj /CN=client1/O=acme") &&
         run("openssl x509 -req -in client.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out client.pem -days 1");
}
