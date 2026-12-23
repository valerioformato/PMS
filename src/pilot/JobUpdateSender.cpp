// c++ headers
#include <optional>
#include <thread>

// external headers
#include <spdlog/spdlog.h>

// our headers
#include "common/JsonUtils.h"
#include "pilot/JobUpdateSender.h"

using namespace PMS::JsonUtils;

namespace PMS::Pilot {

void JobUpdateSender::Run(std::stop_token stoken) {
  using clock = std::chrono::steady_clock;

  std::optional<json> pending;
  std::optional<clock::time_point> giveUpTime;

  while (true) {
    if (stoken.stop_requested() && !giveUpTime) {
      giveUpTime = clock::now() + m_options.stopGracePeriod;
    }

    if (!pending) {
      if (m_queue.empty()) {
        if (stoken.stop_requested()) {
          return;
        }
        std::this_thread::sleep_for(m_options.pollInterval);
        continue;
      }
      pending = m_queue.pop();
    }

    const auto hash = to_string((*pending)["hash"]);
    const auto status = to_string((*pending)["status"]);

    spdlog::debug("Sending status update for job {}: {}", hash, status);
    auto maybe_reply = m_send(pending->dump());

    if (maybe_reply) {
      // the orchestrator has answered: sending the same update again would not change its mind
      if (maybe_reply.value() == "Ok") {
        spdlog::trace("Job update received by server");
      } else {
        spdlog::error("Server refused status update for job {} ({}): {}", hash, status, maybe_reply.value());
        m_onRefused();
      }
      pending.reset();
      continue;
    }

    if (giveUpTime && clock::now() >= *giveUpTime) {
      spdlog::error("Giving up on status update for job {} ({}): {}", hash, status, maybe_reply.error().Message());
      while (!m_queue.empty()) {
        auto lost = m_queue.pop();
        spdlog::error("Status update for job {} ({}) was never sent", to_string(lost["hash"]),
                      to_string(lost["status"]));
      }
      return;
    }

    spdlog::warn("Could not send status update for job {} ({}): {}. Trying again...", hash, status,
                 maybe_reply.error().Message());
    std::this_thread::sleep_for(m_options.retryDelay);
  }
}

} // namespace PMS::Pilot
