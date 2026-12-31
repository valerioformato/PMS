// c++ headers
#include <cerrno>
#include <csignal>
#include <system_error>
#include <thread>

// external headers
#include <spdlog/spdlog.h>

// our headers
#include "common/Utils.h"
#include "pilot/JobProcess.h"

namespace {

// Signals the whole process group of the job: the job together with every program it started. A group that is already
// gone is not an error, there is simply nothing left to signal.
void SignalGroup(pid_t group, int signal) {
  if (::kill(-group, signal) == -1 && errno != ESRCH) [[unlikely]]
    spdlog::error("Cannot signal the process group of the job: {}",
                  std::system_error(errno, std::generic_category()).what());
}

// Whether no member of the process group of the job is left any longer
bool GroupIsGone(pid_t group) { return ::kill(-group, 0) == -1 && errno == ESRCH; }

} // namespace

namespace PMS::Pilot {

JobOutcome WaitForJob(bp::child &job, const std::stop_token &stoken, std::chrono::milliseconds killDelay) {
  constexpr auto pollInterval = std::chrono::milliseconds{100};
  const auto group = job.id();
  std::error_code ec;

  // NOTE: a job that has ended by itself is never reported as interrupted
  while (job.running(ec)) {
    if (!stoken.stop_requested()) {
      Utils::InterruptibleSleepFor(pollInterval, stoken);
      continue;
    }

    spdlog::warn("Stop requested, terminating the running job");
    SignalGroup(group, SIGTERM);

    const auto killTime = std::chrono::steady_clock::now() + killDelay;
    while (std::chrono::steady_clock::now() < killTime) {
      // NOTE: also collects the exit status of the job, otherwise its group would never be empty
      job.running(ec);
      if (GroupIsGone(group))
        return JobOutcome::Interrupted;
      std::this_thread::sleep_for(pollInterval);
    }

    spdlog::warn("The job did not terminate in time, killing it");
    SignalGroup(group, SIGKILL);
    job.wait(ec);
    return JobOutcome::Interrupted;
  }

  return JobOutcome::Finished;
}

} // namespace PMS::Pilot
