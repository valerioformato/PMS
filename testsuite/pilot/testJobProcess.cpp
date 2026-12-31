#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include <unistd.h>

#include "pilot/JobProcess.h"

using namespace PMS::Pilot;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

// Waits until the condition holds, up to a generous deadline: false when it never does
template <class Condition> bool WaitFor(Condition &&condition) {
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  bool holds = condition();
  while (!holds && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(10ms);
    holds = condition();
  }
  return holds;
}

struct Sandbox {
  fs::path dir = fs::temp_directory_path() / ("pms_job_process_" + std::to_string(::getpid()));
  Sandbox() { fs::create_directories(dir); }
  ~Sandbox() { fs::remove_all(dir); }
};

bp::child launch(const Sandbox &sandbox, const std::string &script) {
  return bp::child{"/bin/sh", "-c", script, bp::start_dir(sandbox.dir.string()), OwnProcessGroup{}};
}

// The programs a job has started, as the kernel reports them: the kernel keeps track of parentage, so a job doesn't
// have to write down the ids of its children
std::vector<pid_t> StartedBy(pid_t parent) {
  std::ifstream file{"/proc/" + std::to_string(parent) + "/task/" + std::to_string(parent) + "/children"};
  std::vector<pid_t> children;
  pid_t pid = 0;
  while (file >> pid)
    children.push_back(pid);
  return children;
}

// Whether a job has set up: the first program it starts means it is up and running
bool IsUp(pid_t job) { return !StartedBy(job).empty(); }

bool is_running(pid_t pid) {
  // a process that ended but was not collected by its parent yet ("Z") doesn't count
  std::ifstream file{"/proc/" + std::to_string(pid) + "/stat"};
  std::string line;
  return std::getline(file, line) && line.substr(line.rfind(')') + 2, 1) != "Z";
}

// Whether none of the programs a job started is running any longer
bool AllEnded(const std::vector<pid_t> &pids) { return std::none_of(pids.begin(), pids.end(), is_running); }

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

  auto job = launch(sandbox, "sleep 300 & sleep 300");
  REQUIRE(WaitFor([&] { return IsUp(job.id()); }));
  const auto started = StartedBy(job.id());
  REQUIRE_FALSE(started.empty());

  std::jthread stopper{[&stop] {
    std::this_thread::sleep_for(100ms);
    stop.request_stop();
  }};
  const auto start = std::chrono::steady_clock::now();
  REQUIRE(WaitForJob(job, stop.get_token()) == JobOutcome::Interrupted);
  REQUIRE(std::chrono::steady_clock::now() - start < 4s);
  REQUIRE(WaitFor([&] { return AllEnded(started); }));
}

SCENARIO("WaitForJob: a job can clean up when it is stopped", "[Pilot][JobProcess]") {
  Sandbox sandbox;
  std::stop_source stop;

  // NOTE: the trap is in place before the first program of the loop is started, so an up job can be stopped
  auto job = launch(sandbox, "trap 'echo 1 > cleaned; exit' TERM; while :; do sleep 0.1; done");
  REQUIRE(WaitFor([&] { return IsUp(job.id()); }));
  stop.request_stop();

  REQUIRE(WaitForJob(job, stop.get_token()) == JobOutcome::Interrupted);
  REQUIRE(fs::exists(sandbox.dir / "cleaned"));
}

SCENARIO("WaitForJob: a job that ignores the request is killed", "[Pilot][JobProcess]") {
  Sandbox sandbox;
  std::stop_source stop;

  auto job = launch(sandbox, "trap '' TERM; while :; do sleep 0.1; done");
  REQUIRE(WaitFor([&] { return IsUp(job.id()); }));
  const auto started = StartedBy(job.id());
  REQUIRE_FALSE(started.empty());
  stop.request_stop();

  REQUIRE(WaitForJob(job, stop.get_token(), 300ms) == JobOutcome::Interrupted);
  REQUIRE(WaitFor([&] { return AllEnded(started); }));
}
