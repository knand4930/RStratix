// Writes the built-in dashboard page to a file (shipped in the core package).
#include <fstream>
#include <iostream>

#include "rstratix/http/http_server.hpp"

int main(int argc, char** argv) {
  if (argc != 2) return std::cerr << "usage: export_dashboard OUTPUT.html\n", 2;
  std::ofstream(argv[1]) << rstratix::http::dashboard_html();
  return 0;
}
