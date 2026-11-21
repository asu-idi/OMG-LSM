// keygroup_exp/common/config.h
//
// Unified options for serverclient & userclient. Sources, in precedence order:
//   1) CLI  --key=value           (highest)
//   2) config file (--config=FILE) of `key = value` lines (# comments)
//   3) code defaults (passed to Str/Dbl/U64/I32)
// Dependency-free (no JSON/protobuf): flat scalar keys = same names as the CLI
// flags, so a config file and a CLI line are interchangeable. The one array
// (regions) is encoded inline: regions = c:d:s:sp, c:d:s:sp, ...
#pragma once
#include <cstdint>
#include <fstream>
#include <map>
#include <string>

namespace keygroup {

class Config {
 public:
  // parse CLI, then load --config file (file does NOT override CLI)
  void Init(int argc, char** argv) {
    for (int i = 1; i < argc; i++) {
      std::string a = argv[i];
      if (a.rfind("--", 0) != 0) continue;
      a = a.substr(2);
      auto eq = a.find('=');
      m_[a.substr(0, eq)] = (eq == std::string::npos) ? "" : a.substr(eq + 1);
    }
    auto it = m_.find("config");
    if (it != m_.end() && !it->second.empty()) LoadFile(it->second);
  }

  void LoadFile(const std::string& path) {
    std::ifstream in(path);
    std::string line;
    while (std::getline(in, line)) {
      auto h = line.find('#');
      if (h != std::string::npos) line = line.substr(0, h);
      auto eq = line.find('=');
      if (eq == std::string::npos) continue;
      std::string k = Trim(line.substr(0, eq)), v = Trim(line.substr(eq + 1));
      if (!k.empty() && !m_.count(k)) m_[k] = v;  // CLI wins
    }
  }

  std::string Str(const std::string& k, const std::string& d) const { auto it = m_.find(k); return it == m_.end() ? d : it->second; }
  double      Dbl(const std::string& k, double d) const { auto it = m_.find(k); return it == m_.end() ? d : std::stod(it->second); }
  uint64_t    U64(const std::string& k, uint64_t d) const { auto it = m_.find(k); return it == m_.end() ? d : std::stoull(it->second); }
  int         I32(const std::string& k, int d) const { auto it = m_.find(k); return it == m_.end() ? d : std::stoi(it->second); }

 private:
  static std::string Trim(std::string s) {
    size_t a = s.find_first_not_of(" \t\r\n");
    if (a == std::string::npos) return "";
    size_t b = s.find_last_not_of(" \t\r\n");
    return s.substr(a, b - a + 1);
  }
  std::map<std::string, std::string> m_;
};

}  // namespace keygroup
