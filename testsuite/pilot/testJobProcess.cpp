#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>

#include <unistd.h>

#include "pilot/JobProcess.h"

using namespace PMS::Pilot;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

struct Sandbox {
  fs::path dir = fs::temp_directory_path() / ("pms_job_process_" + std::to_string(::getpid()));
  Sandbox() { fs::create_directories(dir); }
  ~Sandbox() { fs::remove_all(dir); }

  // the process id written by a job, once it is there
  pid_t WaitForPid(const std::string &name) const {
    for (int i = 0; i < 500; ++i) {
      pid_t pid = 0;
      if (std::ifstream file{dir / name}; file >> pid)
        return pid;
      std::this_thread::sleep_for(10ms);
    }
    return 0;
  }
};

bp::child launch(const Sandbox &sandbox, const std::string &script) {
  return bp::child{bp::search_path("sh"), "-c", script, bp::start_dir(sandbox.dir.string()), OwnProcessGroup{}};
}

bool is_running(pid_t pid) {
  // a process that ended but was not collected by its parent yet ("Z") doesn't count
  std::ifstream file{"/proc/" + std::to_string(pid) + "/stat"};
  std::string line;
  return std::getline(file, line) && line.substr(line.rfind(')') + 2, 1) != "Z";
}

} // namespace

SCENARIO("WaitForJob: a job that ends by itself", "[Pilot][JobProcess]") {
  Sandbox sandbox;
  std::stop_source stop;

  auto job = launch(sandbox, "exit 3");
  REQUIRE(WaitForJob(job, stop.get_token()) == JobOutcome::Finished);
  REQUIRE(job.exit_code() == 3);

  AND_WHEN("the stop request comes after the end of the job") {
    auto finished = launch(sandbox, "exit 0");
    std::this_thread::sleep_for(200ms);
    stop.request_stop();

    REQUIRE(WaitForJob(finished, stop.get_token()) == JobOutcome::Finished);
    REQUIRE(finished.exit_code() == 0);
  }
}

SCENARIO("WaitForJob: a stop request ends the job and the programs it started", "[Pilot][JobProcess]") {
  Sandbox sandbox;
  std::stop_source stop;

  auto job = launch(sandbox, "sleep 300 & echo $! > child; sleep 300");
  const auto child = sandbox.WaitForPid("child");
  REQUIRE(child > 0);

  std::jthread stopper{[&stop] {
    std::this_thread::sleep_for(100ms);
    stop.request_stop();
  }};
  const auto start = std::chrono::steady_clock::now();
  REQUIRE(WaitForJob(job, stop.get_token()) == JobOutcome::Interrupted);
  REQUIRE(std::chrono::steady_clock::now() - start < 4s);
  REQUIRE_FALSE(is_running(child));
}

SCENARIO("WaitForJob: a job can clean up when it is stopped", "[Pilot][JobProcess]") {
  Sandbox sandbox;
  std::stop_source stop;

  auto job = launch(sandbox, "trap 'echo 1 > cleaned; exit' TERM; echo $$ > ready; while :; do sleep 0.1; done");
  REQUIRE(sandbox.WaitForPid("ready") > 0);
  stop.request_stop();

  REQUIRE(WaitForJob(job, stop.get_token()) == JobOutcome::Interrupted);
  REQUIRE(fs::exists(sandbox.dir / "cleaned"));
}

SCENARIO("WaitForJob: a job that ignores the request is killed", "[Pilot][JobProcess]") {
  Sandbox sandbox;
  std::stop_source stop;

  auto job = launch(sandbox, "trap '' TERM; echo $$ > ready; while :; do sleep 0.1; done");
  const auto pid = sandbox.WaitForPid("ready");
  REQUIRE(pid > 0);
  stop.request_stop();

  REQUIRE(WaitForJob(job, stop.get_token(), 300ms) == JobOutcome::Interrupted);
  REQUIRE_FALSE(is_running(pid));
}
