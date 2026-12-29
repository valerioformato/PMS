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

namespace PMS::Pilot {

JobOutcome WaitForJob(bp::child &job, const std::stop_token &stoken, std::chrono::milliseconds killDelay) {
  constexpr auto pollInterval = std::chrono::milliseconds{100};
  const auto group = job.id();
  std::error_code ec;

  // NOTE: a job that has ended by itself is never reported as interrupted
  while (job.running(ec)) {
    if (!stoken.stop_requested()) {
      Utils::SleepFor(pollInterval, stoken);
      continue;
    }

    spdlog::warn("Stop requested, terminating the running job");
    ::kill(-group, SIGTERM);

    const auto killTime = std::chrono::steady_clock::now() + killDelay;
    while (std::chrono::steady_clock::now() < killTime) {
      // NOTE: also collects the exit status of the job, otherwise its group would never be empty
      job.running(ec);
      if (::kill(-group, 0) == -1 && errno == ESRCH)
        return JobOutcome::Interrupted;
      std::this_thread::sleep_for(pollInterval);
    }

    spdlog::warn("The job did not terminate in time, killing it");
    ::kill(-group, SIGKILL);
    job.wait(ec);
    return JobOutcome::Interrupted;
  }

  return JobOutcome::Finished;
}

} // namespace PMS::Pilot
