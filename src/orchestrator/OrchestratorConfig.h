#ifndef PMS_ORCHESTRATOR_CONFIG_H
#define PMS_ORCHESTRATOR_CONFIG_H

// c++ headers
#include <string>
#include <thread>

// our headers
#include "db/CredType.h"

namespace PMS::Orchestrator {
enum class CredType {
  None = 0,
  PWD,
  X509,
};

struct Config {
  explicit Config(std::string_view fileName);

  std::string back_dbhost;
  std::string back_dbname;

  std::string front_dbhost;
  std::string front_dbname;
  // std::string front_dbuser;

  // DB::CredType front_dbcredtype;
  // std::string front_dbcredentials;

  unsigned int listeningPort = 0;
  // port for admin commands, which need no token: never expose it outside the cluster. 0 means disabled
  unsigned int adminPort = 0;

  unsigned int n_connection_threads = std::thread::hardware_concurrency();
  unsigned int n_IO_threads = 4 * std::thread::hardware_concurrency();

  unsigned int maxJobTransferQuerySize = 1000u;
};
} // namespace PMS::Orchestrator

#endif
