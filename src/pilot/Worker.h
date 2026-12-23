#ifndef PMS_PILOT_WORKER_H
#define PMS_PILOT_WORKER_H

// c++ headers
#include <chrono>
#include <latch>
#include <map>
#include <memory>
#include <stop_token>
#include <string_view>
#include <thread>
#include <utility>

// external headers
#include <boost/version.hpp>
#if BOOST_VERSION < 108800
#include <boost/process.hpp>
namespace bp = boost::process;
#else
#include <boost/process/v1/child.hpp>
#include <boost/process/v1/io.hpp>
#include <boost/process/v1/pipe.hpp>
#include <boost/process/v1/search_path.hpp>
#include <boost/process/v1/start_dir.hpp>
namespace bp = boost::process::v1;
#endif
#include <boost/uuid/uuid.hpp>
#include <nlohmann/json.hpp>

// our headers
#include "common/Job.h"
#include "pilot/JobUpdateSender.h"
#include "pilot/PilotConfig.h"
#include "pilot/client/Client.h"
#include "pilot/filetransfer/FileTransferQueue.h"

using json = nlohmann::json;
using namespace std::string_view_literals;

namespace PMS::Pilot {

struct Info;
class HeartBeat;

class Worker {
public:
  explicit Worker(Config config, std::unique_ptr<Client> &&wsClient)
      : m_config{std::move(config)}, m_wsClient{std::move(wsClient)}, m_wsConnection{
                                                                          m_wsClient->PersistentConnection()} {}

  ErrorOr<void> Register(const Info &);

  void Start();
  void Kill();

  void SetMaxJobs(unsigned int maxJobs) { m_maxJobs = maxJobs; }

  template <class Rep, class Period> void SetMaxTime(std::chrono::duration<Rep, Period> maxTime) {
    m_maxTime = std::chrono::duration_cast<std::chrono::seconds>(maxTime);
  }

private:
  enum class State { JOB_ACQUIRED, RUN, SLEEP, WAIT };

  Config m_config;
  std::unique_ptr<Client> m_wsClient;
  std::unique_ptr<Connection> m_wsConnection;

  State m_workerState = State::WAIT;
  std::stop_source m_stop_source;
  std::stop_token m_stop_token{m_stop_source.get_token()};
  std::thread m_workerThread;
  std::latch m_threadsReady{2};

  JobUpdateSender m_jobUpdates{[this](std::string_view message) { return m_wsConnection->SyncSend(message); },
                               [this]() { m_stop_source.request_stop(); }};
  std::thread m_jobUpdateThread;
  void SendJobUpdates(std::stop_token stoken);

  unsigned long int m_maxJobs = std::numeric_limits<unsigned long int>::max();
  std::chrono::seconds m_maxTime = std::chrono::seconds::max();

  bp::child m_jobProcess;
  boost::uuids::uuid m_uuid{};

  void MainLoop(std::stop_token stoken, HeartBeat &heartbeat);

  enum class EnvInfoType { NONE, Script, List };
  std::map<EnvInfoType, std::string_view> m_envInfoNames = {{EnvInfoType::Script, "script"sv},
                                                            {EnvInfoType::List, "list"sv}};
  EnvInfoType GetEnvType(const std::string &envName);

  std::map<std::chrono::system_clock::time_point, std::string> m_jobFailures;
  void UpdateJobStatus(const std::string &hash, const std::string &task, JobStatus status);

  std::vector<FileTransferInfo> ParseFileTransferRequest(FileTransferType, json, std::string_view);

  struct jobSTDIO {
    std::string stdin = "/dev/null";
    std::string stdout = "/dev/null";
    std::string stderr = "/dev/null";
  };
};
} // namespace PMS::Pilot

#endif
