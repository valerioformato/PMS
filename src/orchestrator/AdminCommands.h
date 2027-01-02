#ifndef PMS_ADMINCOMMANDS_H
#define PMS_ADMINCOMMANDS_H

// c++ headers
#include <array>
#include <string>
#include <string_view>

namespace PMS::Orchestrator {

using namespace std::string_view_literals;

// NOTE: these commands need no task token. They are only accepted on the admin port, which must not be reachable from
// outside the cluster. "user" is who asked for it, and is only used to keep a record

struct RetryJobs {
  std::string task;
  std::string user;

  constexpr static std::array requiredFields{"task"sv, "user"sv};
};

struct RemovePilot {
  std::string uuid;
  std::string user;

  constexpr static std::array requiredFields{"pilotUuid"sv, "user"sv};
};

// Ask a pilot to stop. Unlike RemovePilot this works on a pilot that is alive: the request is recorded on the pilot
// and served at its next job claim, which gets the "finished" reply instead of a job. The pilot is not removed, so it
// keeps its registration and keeps heartbeating until it exits by itself
struct StopPilot {
  std::string uuid;
  std::string user;

  constexpr static std::array requiredFields{"pilotUuid"sv, "user"sv};
};

// Same request, for every pilot subscribed to a task
struct StopTaskPilots {
  std::string task;
  std::string user;

  constexpr static std::array requiredFields{"task"sv, "user"sv};
};

} // namespace PMS::Orchestrator
#endif // PMS_ADMINCOMMANDS_H
