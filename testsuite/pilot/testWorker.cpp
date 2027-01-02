#include <catch2/catch_test_macros.hpp>

// c++ headers
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>

// external headers
#include <boost/asio.hpp>
#include <magic_enum/magic_enum.hpp>
#include <unistd.h>

// our headers
#include "orchestrator/IDirector.h"
#include "orchestrator/Server.h"
#include "pilot/PilotInfo.h"
#include "pilot/Worker.h"

using namespace PMS;
using namespace PMS::Orchestrator;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

// Hands out one job, or none, and remembers what the pilot reports
class OneJobDirector : public IDirector {
public:
  explicit OneJobDirector(json job) : m_job(std::move(job)) {}

  std::vector<std::string> Events() const {
    std::lock_guard lock{m_mutex};
    return m_events;
  }

  Async<ErrorOr<json>> PilotClaimJob(std::string_view) override {
    std::lock_guard lock{m_mutex};
    m_events.emplace_back("claim");
    if (m_job.empty())
      co_return ErrorOr<json>{json{{"sleep", true}}};
    co_return ErrorOr<json>{std::exchange(m_job, json{})};
  }
  Async<ErrorOr<void>> UpdateJobStatus(std::string_view, std::string_view, std::string_view,
                                       JobStatus status) override {
    std::lock_guard lock{m_mutex};
    m_events.emplace_back(magic_enum::enum_name(status));
    co_return ErrorOr<void>{};
  }
  Async<ErrorOr<NewPilotResult>> RegisterNewPilot(std::string_view, std::string_view,
                                                  const std::vector<std::pair<std::string, std::string>> &,
                                                  const std::vector<std::string> &, const json &) override {
    co_return ErrorOr<NewPilotResult>{NewPilotResult{OperationResult::Success, {"task"}, {}}};
  }
  ErrorOr<void> UpdateHeartBeat(std::string_view) override { return ErrorOr<void>{}; }
  Async<ErrorOr<void>> DeleteHeartBeat(std::string_view) override {
    std::lock_guard lock{m_mutex};
    m_events.emplace_back("signed off");
    co_return ErrorOr<void>{};
  }

  // not used by pilots
  OperationResult ValidateTaskToken(std::string_view, std::string_view) const override {
    return OperationResult::Success;
  }
  OperationResult AddNewJob(const json &) override { return OperationResult::Success; }
  OperationResult AddNewJob(json &&) override { return OperationResult::Success; }
  Async<ErrorOr<void>> AddTaskDependency(const std::string &, const std::string &) override {
    co_return ErrorOr<void>{};
  }
  Async<ErrorOr<std::string>> CreateTask(const std::string &) override { co_return ErrorOr<std::string>{""}; }
  Async<ErrorOr<void>> ClearTask(const std::string &, bool) override { co_return ErrorOr<void>{}; }
  Async<ErrorOr<std::string>> Summary(const std::string &) override { co_return ErrorOr<std::string>{""}; }
  Async<ErrorOr<std::string>> QueryBackDB(QueryOperation, const json &, const json &) override {
    co_return ErrorOr<std::string>{""};
  }
  Async<ErrorOr<std::string>> QueryFrontDB(DBCollection, const json &, const json &) override {
    co_return ErrorOr<std::string>{""};
  }
  Async<ErrorOr<void>> ResetFailedJobs(std::string_view) override { co_return ErrorOr<void>{}; }
  Async<ErrorOr<std::size_t>> RetryJobs(std::string_view) override { co_return std::size_t{0}; }
  Async<ErrorOr<void>> RemoveSilentPilot(std::string_view) override { co_return ErrorOr<void>{}; }
  Async<ErrorOr<std::size_t>> StopPilot(std::string_view) override { co_return std::size_t{0}; }
  Async<ErrorOr<std::size_t>> StopTaskPilots(std::string_view) override { co_return std::size_t{0}; }
  Async<ErrorOr<void>> RecordAdminAction(const AdminAction &) override { co_return ErrorOr<void>{}; }

private:
  mutable std::mutex m_mutex;
  json m_job;
  std::vector<std::string> m_events;
};

bool port_is_available(unsigned short port) {
  boost::asio::io_context context;
  boost::asio::ip::tcp::acceptor acceptor{context};
  boost::system::error_code error;
  acceptor.open(boost::asio::ip::tcp::v4(), error);
  if (!error)
    acceptor.bind({boost::asio::ip::tcp::v4(), port}, error);
  return !error;
}

// one for users, one for pilots. Chosen at random, because tests can run at the same time
unsigned short find_port_pair() {
  std::random_device random;
  std::uniform_int_distribution<unsigned int> pairs{0, 4999};
  for (int i = 0; i < 100; ++i) {
    const auto port = static_cast<unsigned short>(20000 + 2 * pairs(random));
    if (port_is_available(port) && port_is_available(static_cast<unsigned short>(port + 1)))
      return port;
  }
  throw std::runtime_error{"No free ports"};
}

template <class Condition> bool eventually(Condition condition) {
  for (int i = 0; i < 500; ++i) {
    if (condition())
      return true;
    std::this_thread::sleep_for(10ms);
  }
  return false;
}

// A pilot that works for a real server, in a directory of its own
struct RunningPilot {
  fs::path dir = fs::temp_directory_path() / ("pms_worker_" + std::to_string(::getpid()));
  fs::path oldDir = fs::current_path();
  std::shared_ptr<OneJobDirector> director;
  unsigned short port = find_port_pair();
  Server server;
  std::thread serverThread{[this] { server.Start(); }};
  std::unique_ptr<Pilot::Worker> worker;
  std::future<void> done;

  explicit RunningPilot(json job)
      : director{std::make_shared<OneJobDirector>(std::move(job))}, server{port, director, 1, 0u} {
    fs::create_directories(dir);
    // NOTE: the pilot creates the directory of a job in the current one
    fs::current_path(dir);
    REQUIRE(eventually([this] { return !port_is_available(static_cast<unsigned short>(port + 1)); }));

    std::ofstream{"pilot.json"} << json{{"user", "anna"},
                                        {"server", "127.0.0.1:" + std::to_string(port + 1)},
                                        {"tasks", json::array({{{"name", "task"}, {"token", "token"}}})},
                                        {"tags", json::array()}};
    const Pilot::Config config{"pilot.json"};
    worker = std::make_unique<Pilot::Worker>(config, std::make_unique<Pilot::Client>("ws://" + config.server));
    REQUIRE(worker->Register(Pilot::Info{}).has_value());
    done = std::async(std::launch::async, [this] { worker->Start(); });
  }

  ~RunningPilot() {
    worker->Kill();
    done.wait();
    worker.reset();
    server.Stop();
    serverThread.join();
    fs::current_path(oldDir);
    fs::remove_all(dir);
  }
};

json make_job(const std::string &script, const fs::path &outputDir) {
  return {{"hash", "job-1"},
          {"task", "task"},
          {"executable", script},
          {"exe_args", json::array()},
          {"env", json::object()},
          {"output",
           {{"files",
             json::array({{{"protocol", "local"}, {"file", "result"}, {"destination", outputDir.string() + "/"}}})}}}};
}

} // namespace

SCENARIO("Worker: stops while it waits for jobs", "[Pilot][Worker]") {
  RunningPilot pilot{json{}};
  REQUIRE(eventually([&] { return !pilot.director->Events().empty(); }));

  pilot.worker->Kill();
  REQUIRE(pilot.done.wait_for(5s) == std::future_status::ready);
  REQUIRE(pilot.director->Events() == std::vector<std::string>{"claim", "signed off"});
}

SCENARIO("Worker: stops during a job", "[Pilot][Worker]") {
  const auto output = fs::temp_directory_path() / ("pms_worker_output_" + std::to_string(::getpid()));
  fs::create_directories(output);
  RunningPilot pilot{make_job("echo partial > result; sleep 300", output)};
  REQUIRE(eventually([&] { return fs::exists(pilot.dir / "job_job-1" / "result"); }));

  pilot.worker->Kill();
  REQUIRE(pilot.done.wait_for(10s) == std::future_status::ready);

  // the job is reported before the pilot signs off, and its incomplete output is not delivered
  REQUIRE(pilot.director->Events() == std::vector<std::string>{"claim", "Running", "Error", "signed off"});
  REQUIRE(fs::is_empty(output));
  REQUIRE_FALSE(fs::exists(pilot.dir / "job_job-1"));
  fs::remove_all(output);
}

SCENARIO("Worker: delivers the output of a job that ends by itself", "[Pilot][Worker]") {
  const auto output = fs::temp_directory_path() / ("pms_worker_output_" + std::to_string(::getpid()));
  fs::create_directories(output);
  RunningPilot pilot{make_job("echo complete > result", output)};
  const auto last_event = [&] { return pilot.director->Events().back(); };
  REQUIRE(eventually([&] { return !pilot.director->Events().empty() && last_event() == "Done"; }));

  REQUIRE(fs::exists(output / "result"));
  fs::remove_all(output);
}
