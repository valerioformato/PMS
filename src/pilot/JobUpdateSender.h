#ifndef PMS_PILOT_JOBUPDATESENDER_H
#define PMS_PILOT_JOBUPDATESENDER_H

// c++ headers
#include <chrono>
#include <functional>
#include <stop_token>
#include <string>
#include <string_view>

// external headers
#include <nlohmann/json.hpp>

// our headers
#include "common/Utils.h"
#include "common/queue.h"

using json = nlohmann::json;

namespace PMS::Pilot {

// Delivers job status updates to the orchestrator, in order. An update is dropped only once the orchestrator has
// answered: while it is unreachable the same update is sent again, so an outage delays updates but doesn't lose them.
class JobUpdateSender {
public:
  using SendFunction = std::function<ErrorOr<std::string>(std::string_view)>;
  using RefusedFunction = std::function<void()>;

  struct Options {
    std::chrono::milliseconds pollInterval{100};
    std::chrono::milliseconds retryDelay{std::chrono::seconds{5}};
    // how long to keep trying after a stop request, before giving up on an unreachable orchestrator
    std::chrono::milliseconds stopGracePeriod{std::chrono::minutes{5}};
  };

  JobUpdateSender(SendFunction send, RefusedFunction onRefused, Options options)
      : m_send{std::move(send)}, m_onRefused{std::move(onRefused)}, m_options{options} {}
  JobUpdateSender(SendFunction send, RefusedFunction onRefused)
      : JobUpdateSender{std::move(send), std::move(onRefused), Options{}} {}

  void Push(const json &update) { m_queue.push(update); }

  // Returns after a stop request, when all updates are delivered or the grace period is over.
  void Run(std::stop_token stoken);

private:
  SendFunction m_send;
  RefusedFunction m_onRefused;
  Options m_options;
  ts_queue<json> m_queue;
};

} // namespace PMS::Pilot

#endif
