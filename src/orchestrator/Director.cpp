// c++ headers
#include <algorithm>
#include <iterator>
#include <ranges>
#include <unordered_set>

// external headers
#include <boost/uuid/random_generator.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <mongocxx/bulk_write.hpp>
#include <mongocxx/exception/exception.hpp>
#include <mongocxx/pipeline.hpp>
#include <nlohmann/json.hpp>
#include <spdlog/fmt/bundled/ostream.h>
#include <spdlog/fmt/bundled/ranges.h>

// our headers
#include "common/Async.h"
#include "common/Job.h"
#include "common/JsonUtils.h"
#include "orchestrator/Director.h"

using json = nlohmann::json;
using namespace PMS::JsonUtils;

namespace PMS::Orchestrator {
namespace {
std::vector<std::string_view> ActiveJobStatuses() {
  return {magic_enum::enum_name(JobStatus::Claimed), magic_enum::enum_name(JobStatus::Running),
          magic_enum::enum_name(JobStatus::InboundTransfer), magic_enum::enum_name(JobStatus::OutboundTransfer)};
}
} // namespace

void Director::Start() {
  auto tmpresult = m_backDB->Connect();
  tmpresult = m_frontDB->Connect();

  tmpresult = m_backDB->SetupIfNeeded();
  tmpresult = m_frontDB->SetupIfNeeded();

  m_threads.emplace_back(&Director::UpdateDeadPilots, this);
  m_threads.emplace_back(&Director::UpdateTasks, this);
  m_threads.emplace_back(&Director::JobInsert, this);
  m_threads.emplace_back(&Director::JobTransfer, this);
  m_threads.emplace_back(&Director::DBSync, this);
  m_threads.emplace_back(&Director::WriteJobUpdates, this);
  m_threads.emplace_back(&Director::WriteHeartBeatUpdates, this);
}

void Director::Stop() {
  m_exitSignal.set_value();

  for (auto &thread : m_threads)
    thread.join();
}

Director::OperationResult Director::AddNewJob(const json &job) {
  m_incomingJobs.push(job);
  return OperationResult::Success;
}

Director::OperationResult Director::AddNewJob(json &&job) {
  m_incomingJobs.push(job);
  return OperationResult::Success;
}

Async<ErrorOr<json>> Director::PilotClaimJob(std::string_view pilotUuid) {
  static constexpr std::string_view logPrefix = "PilotClaimJob: ";
  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);

  auto maybe_pilot_info = co_await GetPilotInfo(pilotUuid);
  if (!maybe_pilot_info) {
    co_return R"({"error": "unknown pilot"})"_json;
  }

  const auto &pilot_info = maybe_pilot_info.value();

  // NOTE(vformato): a pilot enlisted by an admin command leaves with the very same reply it would get once all its
  // tasks are inactive, so no pilot-side change is needed. The check comes first so that an enlisted pilot never picks
  // up a job it is about to hand back
  if (pilot_info.stopRequested) {
    m_logger->info("{} pilot {} is enlisted to stop, replying finished", logPrefix, pilot_info.uuid);
    co_return R"({"finished": true, "reason": "stopRequested"})"_json;
  }

  bool done = true;
  for (const auto &taskName : pilot_info.tasks) {
    done &= !(m_tasks[taskName].IsActive());
  }

  // NOTE(vformato): if all tasks are inactive, we can't assign any job
  if (done)
    co_return R"({"finished": true})"_json;

  done = true;
  for (const auto &taskName : pilot_info.tasks) {
    done &= (m_tasks[taskName].IsExhausted());
  }

  // NOTE(vformato): if at least one task is exhausted but not finished, we can't assign any job, but jobs are allowed
  // to go to error and be retried
  if (done)
    co_return R"({"sleep": true})"_json;

  // NOTE(vformato): check which tasks are currently active for this pilot
  std::vector<std::string_view> active_tasks;
  std::ranges::copy_if(pilot_info.tasks, std::back_inserter(active_tasks),
                       [this](const auto &taskName) { return m_tasks[taskName].IsActive(); });

  DB::Queries::Matches matches{
      {"status",
       std::vector<std::string_view>{magic_enum::enum_name(JobStatus::Pending), magic_enum::enum_name(JobStatus::Error),
                                     magic_enum::enum_name(JobStatus::OutboundTransferError),
                                     magic_enum::enum_name(JobStatus::InboundTransferError)},
       DB::Queries::ComparisonOp::IN},
      {"task", active_tasks, DB::Queries::ComparisonOp::IN},
  };
  if (pilot_info.tags.empty()) {
    matches.emplace_back("tags", "array", DB::Queries::ComparisonOp::TYPE);
    matches.emplace_back("tags", std::vector<std::string>(), DB::Queries::ComparisonOp::EQ);
  } else {
    matches.emplace_back("tags", pilot_info.tags, DB::Queries::ComparisonOp::ALL);
  }

  // NOTE(vformato): only keep fields that the pilot will actually need... This alleviates load on the DB
  json projection_opt = R"({"_id":0, "dataset":0, "jobName":0, "status":0, "tags":0, "user":0})"_json;
  DB::Queries::Updates update_action{
      {"status", magic_enum::enum_name(JobStatus::Claimed)},
      {"pilotUuid", pilotUuid},
      {"retries", 1, DB::Queries::UpdateOp::INC},
      {"lastUpdate", Utils::CurrentTimeToMillisSinceEpoch()},
  };

  auto maybe_query_result = co_await (m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                                          DB::Queries::FindOneAndUpdate{
                                                              .collection = "jobs",
                                                              .match = matches,
                                                              .update = update_action,
                                                              .filter = projection_opt,
                                                          }) |
                                      stdexec::continues_on(scheduler));

  if (!maybe_query_result) {
    m_logger->error("{} Failed to query frontend DB for jobs: {}", logPrefix, maybe_query_result.error().Message());
    co_return R"({"sleep": true})"_json;
  }

  if (maybe_query_result.value().empty()) {
    m_logger->trace("{} no matching job found for pilot {}", logPrefix, pilot_info.uuid);
    co_return R"({"sleep": true})"_json;
  }

  co_return maybe_query_result.value();
}

Async<ErrorOr<void>> Director::UpdateJobStatus(std::string_view pilotUuid, std::string_view hash, std::string_view task,
                                               JobStatus status) {
  auto maybe_pilotInfo = co_await GetPilotInfo(pilotUuid);
  if (!maybe_pilotInfo.has_value()) {
    co_return make_error(std::errc::invalid_argument, fmt::format("Unknown pilot {}", pilotUuid));
  }

  const auto &pilotInfo = maybe_pilotInfo.value();

  auto pilotTasks = pilotInfo.tasks;
  if (std::find(begin(pilotTasks), end(pilotTasks), task) == end(pilotTasks)) {
    co_return make_error(std::errc::invalid_argument,
                         fmt::format("Pilot {} is not allowed to work on task {}", pilotUuid, task));
  }

  DB::Queries::Matches matches{
      {"task", task},
      {"hash", hash},
      {"pilotUuid", pilotUuid},
  };

  if (status == JobStatus::Running || status == JobStatus::InboundTransfer || status == JobStatus::OutboundTransfer) {
    matches.emplace_back("status",
                         std::vector<std::string_view>{magic_enum::enum_name(JobStatus::Claimed),
                                                       magic_enum::enum_name(JobStatus::Running),
                                                       magic_enum::enum_name(JobStatus::InboundTransfer),
                                                       magic_enum::enum_name(JobStatus::OutboundTransfer)},
                         DB::Queries::ComparisonOp::IN);
  }

  auto update_time = Utils::CurrentTimeToMillisSinceEpoch();

  DB::Queries::Updates update_action{
      {"status", magic_enum::enum_name(status)},
  };

  switch (status) {
  case JobStatus::Running:
    update_action.emplace_back("startTime", update_time);
    break;
  case JobStatus::Error:
  case JobStatus::Done:
    update_action.emplace_back("endTime", update_time);
    break;
  default:
    break;
  }

  [[maybe_unused]] std::lock_guard lock{m_jobUpdateRequests_mx};
  m_jobUpdateRequests.push_back(DB::Queries::Update{
      .collection = "jobs",
      .options = {.limit = 1},
      .match = matches,
      .update = update_action,
  });

  co_return ErrorOr<void>{};
}

ErrorOr<std::size_t> Director::DrainJobUpdates() {
  std::vector<DB::Queries::Query> requests;
  {
    std::lock_guard lock{m_jobUpdateRequests_mx};
    std::swap(m_jobUpdateRequests, requests);
  }
  if (requests.empty())
    return 0;

  for (auto &query : requests) {
    auto &updates = std::get<DB::Queries::Update>(query).update;
    auto lastUpdate = std::ranges::find_if(updates, [](const auto &action) { return action.key == "lastUpdate"; });
    if (lastUpdate == updates.end())
      updates.emplace_back("lastUpdate", Utils::CurrentTimeToMillisSinceEpoch());
    else
      lastUpdate->value = Utils::CurrentTimeToMillisSinceEpoch();
  }

  auto write_result = m_frontDB->BulkWrite("jobs", requests);
  if (!write_result) {
    std::lock_guard lock{m_jobUpdateRequests_mx};
    m_jobUpdateRequests.insert(m_jobUpdateRequests.begin(), std::make_move_iterator(requests.begin()),
                               std::make_move_iterator(requests.end()));
    return std::unexpected(write_result.error());
  }
  return requests.size();
}

void Director::WriteJobUpdates() {
  static constexpr auto coolDown = std::chrono::seconds(1);

  do {
    std::lock_guard writeLock{m_jobWriter_mx};
    auto write_result = DrainJobUpdates();
    if (!write_result) {
      m_logger->error("Failed to write job updates: {}. Will retry...", write_result.error().Message());
      continue;
    }
    if (write_result.value() == 0)
      continue;

    DB::Queries::Matches matches{
        {"status",
         std::vector<std::string_view>{magic_enum::enum_name(JobStatus::Error),
                                       magic_enum::enum_name(JobStatus::InboundTransferError),
                                       magic_enum::enum_name(JobStatus::OutboundTransferError)},
         DB::Queries::ComparisonOp::IN},
        {"retries", m_maxRetries, DB::Queries::ComparisonOp::GTE}};

    DB::Queries::Updates update_action{{"status", magic_enum::enum_name(JobStatus::Failed)},
                                       {"lastUpdate", Utils::CurrentTimeToMillisSinceEpoch()}};

    auto result = m_frontDB->RunQuery(DB::Queries::Update{
        .collection = "jobs",
        .match = matches,
        .update = update_action,
    });

    if (!result)
      spdlog::error("Failed to update failed jobs");
  } while (m_exitSignalFuture.wait_for(coolDown) == std::future_status::timeout);
}

Async<ErrorOr<Director::NewPilotResult>>
Director::RegisterNewPilot(std::string_view pilotUuid, std::string_view user,
                           const std::vector<std::pair<std::string, std::string>> &tasks,
                           const std::vector<std::string> &tags, const json &host_info) {
  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);

  NewPilotResult result{OperationResult::Success, {}, {}};

  m_logger->trace("Registering new pilot: {}", pilotUuid);

  json query;
  query["uuid"] = pilotUuid;
  query["user"] = user;
  query["tasks"] = json::array({});
  for (const auto &[taskName, token] : tasks) {
    if (ValidateTaskToken(taskName, token) == OperationResult::Success) {
      query["tasks"].push_back(taskName);
      result.validTasks.push_back(taskName);
    } else {
      result.invalidTasks.push_back(taskName);
    }
  }
  query["tags"] = tags;
  query["host"] = host_info;
  query["lastHeartBeat"] = Utils::CurrentTimeToMillisSinceEpoch();

  m_activePilots[to_string(pilotUuid)] = PilotInfo{to_string(pilotUuid), result.validTasks, tags};

  auto insert_r = co_await (m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                                DB::Queries::Insert{
                                                    .collection = "pilots",
                                                    .documents = {query},
                                                }) |
                            stdexec::continues_on(scheduler));
  CO_TRY(insert_r);

  co_return result;
}

ErrorOr<void> Director::UpdateHeartBeat(std::string_view pilotUuid) {
  m_heartbeatUpdates.emplace(std::string{pilotUuid}, std::chrono::system_clock::now());
  return {};
}

void Director::WriteHeartBeatUpdates() {
  static constexpr auto coolDown = std::chrono::minutes(1);

  do {
    std::unordered_map<std::string, time_point> unique_hbs;
    auto hbs = m_heartbeatUpdates.consume_all();
    // NOTE: de-duplicate heartbeats. If all is correct, requests are ordered in time, so only most recent one survives
    std::for_each(begin(hbs), end(hbs), [&unique_hbs](const PilotHeartBeat &hb) { unique_hbs[hb.uuid] = hb.time; });

    std::vector<DB::Queries::Query> requests;
    for (const auto &[uuid, time] : unique_hbs) {
      // NOTE: if this pilot is not in the active cache *and* not in the front DB collection then it's either an unknown
      // pilot or it sent an update before dying and being removed from both cache and DB
      bool pilotKnown = m_activePilots.count(uuid) > 0;
      if (!pilotKnown) {
        auto db_result = m_frontDB->RunQuery(DB::Queries::Find{
            .collection = "pilots",
            .options{.limit = 1},
            .match = {{"uuid", uuid}},
        });
        pilotKnown = db_result.has_value() && !db_result->empty();
      }
      if (!pilotKnown)
        continue;

      auto millis_since_epoch = std::chrono::duration_cast<std::chrono::milliseconds>(time.time_since_epoch());

      DB::Queries::Matches matches{{"uuid", uuid}};
      DB::Queries::Updates update_action = {{"lastHeartBeat", millis_since_epoch.count()}};

      requests.push_back(DB::Queries::Update{
          .collection = "pilots",
          .options = {.limit = 1},
          .match = matches,
          .update = update_action,
      });
    }

    if (!requests.empty()) {
      m_logger->debug("Updating {} heartbeats", requests.size());
      auto write_result = m_frontDB->BulkWrite("pilots", requests);
      if (!write_result) {
        m_logger->error("Failed to write heartbeat updates: {}", write_result.error().Message());
      }
    }
  } while (m_exitSignalFuture.wait_for(coolDown) == std::future_status::timeout);
}

Async<ErrorOr<void>> Director::DeleteHeartBeat(std::string_view pilotUuid) {
  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);
  auto result =
      co_await (stdexec::on(m_io_thread_pool.get_scheduler(),
                            stdexec::just(std::string{pilotUuid}) |
                                stdexec::then([this](const std::string &uuid) { return RetirePilot(uuid); })) |
                stdexec::continues_on(scheduler));
  CO_TRY(result);
  co_return ErrorOr<void>{};
}

ErrorOr<void> Director::RetirePilot(std::string_view pilotUuid) {
  std::lock_guard writeLock{m_jobWriter_mx};
  TRY(DrainJobUpdates());

  DB::Queries::Matches job_match{{"pilotUuid", pilotUuid},
                                 {"status", ActiveJobStatuses(), DB::Queries::ComparisonOp::IN}};
  auto active_jobs = TRY(m_frontDB->RunQuery(DB::Queries::Find{
      .collection = "jobs",
      .match = job_match,
      .filter = R"({"_id":0,"hash":1})"_json,
  }));

  if (!active_jobs.empty()) {
    auto now = Utils::CurrentTimeToMillisSinceEpoch();
    DB::Queries::Updates job_update{
        {"status", magic_enum::enum_name(JobStatus::Error)}, {"endTime", now}, {"lastUpdate", now}};
    auto update_result = TRY(m_frontDB->RunQuery(DB::Queries::Update{
        .collection = "jobs",
        .match = job_match,
        .update = job_update,
    }));
    m_logger->info("Resolved {} active jobs before deleting pilot {}", update_result.value("modified_count", 0u),
                   pilotUuid);
  }

  TRY(m_frontDB->RunQuery(DB::Queries::Delete{
      .collection = "pilots",
      .options = {.limit = 1},
      .match = {{"uuid", pilotUuid}},
  }));
  m_activePilots.erase(std::string{pilotUuid});
  return {};
}

Async<ErrorOr<void>> Director::AddTaskDependency(const std::string &task, const std::string &dependsOn) {
  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);

  auto &thisTask = m_tasks[task];
  if (thisTask.name.empty()) {
    // this means task is newly created
    thisTask.name = task;
  }

  auto &dTask = m_tasks[dependsOn];
  if (dTask.name.empty()) {
    // this means task is newly created
    dTask.name = dependsOn;
  }

  thisTask.dependencies.push_back(dependsOn);

  DB::Queries::Matches matches{{"name", task}};
  DB::Queries::Updates update_action{{"dependencies", dependsOn, DB::Queries::UpdateOp::PUSH}};
  auto result = co_await (m_backDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                             DB::Queries::Update{
                                                 .collection = "tasks",
                                                 .options = {.limit = 1},
                                                 .match = matches,
                                                 .update = update_action,
                                             }) |
                          stdexec::continues_on(scheduler));

  CO_TRY(result);

  co_return ErrorOr<void>{};
}

Async<ErrorOr<std::string>> Director::CreateTask(const std::string &task) {
  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);

  if (m_tasks.find(task) != end(m_tasks)) {
    co_return make_error(std::errc::file_exists, "Task already exists");
  }

  m_logger->trace("Creating task {}", task);

  // generate a random token
  std::string token = boost::uuids::to_string(boost::uuids::random_generator()());

  auto &newTask = m_tasks[task];
  newTask.name = task;
  newTask.token = token;

  // insert new task in backend DB
  json insertQuery;
  insertQuery["name"] = newTask.name;
  insertQuery["token"] = newTask.token;

  auto result = co_await (m_backDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                             DB::Queries::Insert{
                                                 .collection = "tasks",
                                                 .documents = {insertQuery},
                                             }) |
                          stdexec::continues_on(scheduler));

  CO_TRY(result);

  co_return token;
}

Async<ErrorOr<void>> Director::ClearTask(const std::string &task, bool deleteTask) {
  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);

  DB::Queries::Matches filter{{"task", task}};

  auto [r1, r2] =
      co_await (stdexec::when_all(m_backDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                                     DB::Queries::Delete{.collection = "jobs", .match = filter}),
                                  m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                                      DB::Queries::Delete{.collection = "jobs", .match = filter})) |
                stdexec::continues_on(scheduler));
  CO_TRY(r1);
  CO_TRY(r2);

  if (deleteTask) {
    DB::Queries::Matches task_filter{{"name", task}};
    auto r3 = co_await (m_backDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                           DB::Queries::Delete{
                                               .collection = "tasks",
                                               .match = task_filter,
                                           }) |
                        stdexec::continues_on(scheduler));
    CO_TRY(r3);
    m_tasks.erase(task);
    m_logger->debug("Task {} deleted", task);
  }

  co_return ErrorOr<void>{};
}

void Director::JobInsert() {
  static constexpr auto coolDown = std::chrono::milliseconds(10);

  std::vector<json> toBeInserted;
  do {
    while (!m_incomingJobs.empty()) {
      auto job = m_incomingJobs.pop();

      json jobQuery;
      jobQuery["task"] = job["task"];
      jobQuery["hash"] = job["hash"];

      DB::Queries::Matches matches{
          {"task", job["task"]},
          {"hash", job["hash"]},
      };

      // check if this job is already in back-end database
      auto query_result = m_backDB->RunQuery(DB::Queries::Find{
          .collection = "jobs",
          .options = {.limit = 1},
          .match = matches,
      });

      if (!query_result) {
        m_logger->error("Failed to query backend DB for job {}", to_string_view(job["hash"]));
        continue;
      }

      if (query_result && !query_result.value().empty())
        continue;

      m_logger->trace("Queueing up job {} for insertion", to_string_view(job["hash"]));

      // job initial status should always be Pending :)
      job["status"] = magic_enum::enum_name(JobStatus::Pending);
      toBeInserted.push_back(job);
    }

    if (!toBeInserted.empty()) {
      m_logger->trace("Inserting {} new jobs into backend DB", toBeInserted.size());

      auto result = m_backDB->RunQuery(DB::Queries::Insert{
          .collection = "jobs",
          .documents = toBeInserted,
      });

      toBeInserted.clear();
    }
  } while (m_exitSignalFuture.wait_for(coolDown) == std::future_status::timeout);
}

void Director::JobTransfer() {
  static constexpr auto coolDown = std::chrono::seconds(1);

  m_logger->info("Job transfer thread started with {} jobs per query", m_maxJobTransferQuerySize);

  do {
    // collect jobs from each active task
    for (const auto &[name, task] : m_tasks) {
      std::vector<json> toBeInserted;
      std::vector<DB::Queries::Query> writeOps;

      if (!task.readyForScheduling || !task.IsActive()) {
        continue;
      }

      DB::Queries::Matches matches{
          {"task", task.name},
          {"inFrontDB", false, DB::Queries::ComparisonOp::EXISTS},
      };

      auto maybe_query_result = m_backDB->RunQuery(DB::Queries::Find{
          .collection = "jobs",
          .options = {.limit = m_maxJobTransferQuerySize},
          .match = matches,
      });

      if (!maybe_query_result) {
        m_logger->error("Failed to query backend DB for jobs: {}", maybe_query_result.error().Message());
        continue;
      }

      std::ranges::transform(maybe_query_result.value(), std::back_inserter(toBeInserted), [](auto &job) {
        job.erase("_id");
        return job;
      });

      if (!toBeInserted.empty()) {
        m_logger->debug("Inserting {} new jobs into frontend DB", toBeInserted.size());
        auto insert_result = m_frontDB->RunQuery(DB::Queries::Insert{
            .collection = "jobs",
            .documents = toBeInserted,
        });

        if (!insert_result) {
          m_logger->error("Failed to insert jobs into frontend DB: {}", insert_result.error().Message());
          continue;
        }

        std::ranges::transform(toBeInserted, std::back_inserter(writeOps), [](const auto &job) {
          return DB::Queries::Update{
              .collection = "jobs",
              .options = {.limit = 1},
              .match = {{"hash", job["hash"]}},
              .update = {{"inFrontDB", true}},
          };
        });

        auto write_result = m_backDB->BulkWrite("jobs", writeOps);
        if (!write_result) {
          m_logger->error("Failed to update jobs in backend DB: {}", write_result.error().Message());
        }
      }
    }
  } while (m_exitSignalFuture.wait_for(coolDown) == std::future_status::timeout);
}

void Director::UpdateTasks() {
  static constexpr auto coolDown = std::chrono::seconds(60);

  do {
    m_logger->debug("Updating tasks");

    // get list of all tasks
    auto maybe_tasksResult = m_backDB->RunQuery(DB::Queries::Find{
        .collection = "tasks",
        .filter = "{}"_json,
    });

    if (!maybe_tasksResult) {
      m_logger->error("Failed to query backend DB for tasks");
      continue;
    }

    auto tasksResult = maybe_tasksResult.value();

    for (const auto &tmpdoc : tasksResult) {

      // find task in internal task list
      std::string taskName = to_string(tmpdoc["name"]);

      Task &task = m_tasks[taskName];
      if (task.name.empty()) {
        m_logger->warn("Task {} is in DB but was not found in memory", taskName);

        task.name = taskName;
        task.token = to_string(tmpdoc["token"]);
        if (tmpdoc.contains("dependencies")) {
          std::ranges::transform(tmpdoc["dependencies"], std::back_inserter(task.dependencies),
                                 [](const auto &dep) { return to_string(dep); });
        }
      }

      // skip stale failed tasks, since failed jobs won't be tried anymore
      if (!task.IsActive() && task.IsFailed()) {
        continue;
      }

      auto markTaskAsFailed = [this](const std::string_view taskName) -> ErrorOr<void> {
        DB::Queries::Matches filter{
            {"task", taskName},
        };

        DB::Queries::Updates updateQuery{
            {"status", magic_enum::enum_name(JobStatus::Failed)},
            {"lastUpdate", Utils::CurrentTimeToMillisSinceEpoch()},
        };

        TRY(m_frontDB->RunQuery(DB::Queries::Update{
            .collection = "jobs",
            .match = filter,
            .update = updateQuery,
        }));

        return {};
      };

      if (task.dependencies.empty()) {
        task.readyForScheduling = true;
      } else if (!task.IsFailed()) {
        bool taskIsReady = true;
        for (const auto &requiredTaskName : task.dependencies) {
          auto requiredTaskIt = m_tasks.find(requiredTaskName);
          if (requiredTaskIt == end(m_tasks)) {
            m_logger->warn("Task {} required by task {} not found in internal map", requiredTaskName, taskName);
            task.readyForScheduling = false;
            break;
          }

          if (requiredTaskIt->second.IsFailed()) {
            if (auto maybe_result = markTaskAsFailed(task.name); !maybe_result) {
              m_logger->error("Failed to mark task {} as failed", task.name);
            }
            continue;
          }

          taskIsReady &= requiredTaskIt->second.IsFinished();
        }

        task.readyForScheduling = taskIsReady;
      }

      if (auto update_result = UpdateTaskCounts(task); !update_result) {
        m_logger->error("Failed to update task counts for task {}", task.name);
      }

      std::vector<std::string> statusSummary;
      for (auto status : magic_enum::enum_values<JobStatus>()) {
        statusSummary.push_back(fmt::format("{} {}", task.jobs[status], magic_enum::enum_name(status)));
      }

      m_logger->debug("Task {} updated - {} job{} ({}) - status: {}{}{}{}", task.name, task.totJobs,
                      task.totJobs > 1 ? "s" : "", fmt::join(statusSummary, ", "), task.IsActive() ? "A" : "",
                      task.IsExhausted() ? "E" : "", task.IsFinished() ? "F" : "", task.IsFailed() ? "X" : "");
    }

  } while (m_exitSignalFuture.wait_for(coolDown) == std::future_status::timeout);
}

ErrorOr<void> Director::UpdateTaskCounts(Task &task) { // update job counters in task
  DB::Queries::Matches matches{{"task", task.name}};
  for (auto status : magic_enum::enum_values<JobStatus>()) {
    matches = {{"task", task.name}, {"status", magic_enum::enum_name(status)}};
    auto query_result = TRY(m_backDB->RunQuery(DB::Queries::Count{
        .collection = "jobs",
        .match = matches,
    }));
    task.jobs[status] = query_result["count"].get<unsigned int>();
  }

  task.totJobs = std::accumulate(task.jobs.begin(), task.jobs.end(), 0u);

  return {};
}

void Director::UpdateDeadPilots() {
  static constexpr auto coolDown = std::chrono::minutes(10);

  static constexpr std::chrono::system_clock::duration gracePeriod = std::chrono::hours{1};

  do {
    auto last_valid_hearbeat_in_millis_since_epoch = std::chrono::duration_cast<std::chrono::milliseconds>(
        (std::chrono::system_clock::now() - gracePeriod).time_since_epoch());
    DB::Queries::Matches matches{
        {"lastHeartBeat", last_valid_hearbeat_in_millis_since_epoch.count(), DB::Queries::ComparisonOp::LT},
    };

    auto pilot_query_result = m_frontDB->RunQuery(DB::Queries::Find{
        .collection = "pilots",
        .match = matches,
    });

    if (!pilot_query_result) {
      m_logger->error("Failed to query frontend DB for dead pilots: {}", pilot_query_result.error().Message());
      ReconcileOrphanJobs();
      continue;
    }

    for (const auto &pilot : pilot_query_result.value()) {
      const auto uuid = to_string(pilot["uuid"]);
      if (auto result = RetirePilot(uuid); !result)
        m_logger->error("Failed to retire dead pilot {}: {}", uuid, result.error().Message());
    }

    ReconcileOrphanJobs();
  } while (m_exitSignalFuture.wait_for(coolDown) == std::future_status::timeout);
}

void Director::ReconcileOrphanJobs() {
  std::lock_guard writeLock{m_jobWriter_mx};
  if (auto result = DrainJobUpdates(); !result) {
    m_logger->error("Cannot reconcile orphan jobs before pending updates are written: {}", result.error().Message());
    return;
  }

  const auto cutoff = std::chrono::duration_cast<std::chrono::milliseconds>(
                          (std::chrono::system_clock::now() - std::chrono::hours{1}).time_since_epoch())
                          .count();
  auto active_jobs = m_frontDB->RunQuery(DB::Queries::Find{
      .collection = "jobs",
      .match = {{"status", ActiveJobStatuses(), DB::Queries::ComparisonOp::IN},
                {"lastUpdate", cutoff, DB::Queries::ComparisonOp::LT}},
      .filter = R"({"_id":0,"hash":1,"task":1,"pilotUuid":1,"status":1,"lastUpdate":1})"_json,
  });
  if (!active_jobs) {
    m_logger->error("Failed to query old active jobs: {}", active_jobs.error().Message());
    return;
  }

  std::vector<std::string> uuids;
  for (const auto &job : active_jobs.value()) {
    if (job.contains("pilotUuid") && job["pilotUuid"].is_string())
      uuids.push_back(to_string(job["pilotUuid"]));
  }
  if (uuids.empty())
    return;

  auto pilots = m_frontDB->RunQuery(DB::Queries::Find{
      .collection = "pilots",
      .match = {{"uuid", uuids, DB::Queries::ComparisonOp::IN}},
      .filter = R"({"_id":0,"uuid":1})"_json,
  });
  if (!pilots) {
    m_logger->error("Failed to query pilots for orphan reconciliation: {}", pilots.error().Message());
    return;
  }

  std::unordered_set<std::string> known_uuids;
  for (const auto &pilot : pilots.value())
    known_uuids.insert(to_string(pilot["uuid"]));

  std::size_t resolved = 0;
  for (const auto &job : active_jobs.value()) {
    if (!job.contains("pilotUuid") || !job["pilotUuid"].is_string() ||
        known_uuids.contains(to_string(job["pilotUuid"])))
      continue;

    auto now = Utils::CurrentTimeToMillisSinceEpoch();
    auto result = m_frontDB->RunQuery(DB::Queries::Update{
        .collection = "jobs",
        .options = {.limit = 1},
        .match = {{"hash", job["hash"]},
                  {"task", job["task"]},
                  {"pilotUuid", job["pilotUuid"]},
                  {"status", ActiveJobStatuses(), DB::Queries::ComparisonOp::IN},
                  {"lastUpdate", cutoff, DB::Queries::ComparisonOp::LT}},
        .update = {{"status", magic_enum::enum_name(JobStatus::Error)}, {"endTime", now}, {"lastUpdate", now}},
    });
    if (!result) {
      m_logger->error("Failed to resolve orphan job {}: {}", to_string_view(job["hash"]), result.error().Message());
      continue;
    }
    resolved += result.value().value("modified_count", 0u);
  }
  if (resolved > 0)
    m_logger->warn("Resolved {} active jobs whose pilot records were missing", resolved);
}

void Director::DBSync() {
  static constexpr auto coolDown = std::chrono::seconds(60);

  do {
    SyncStep();
  } while (m_exitSignalFuture.wait_for(coolDown) == std::future_status::timeout);
}

// NOTE: the time of the last sync lives in the backend DB and only moves forward after a successful sync, so nothing is
// skipped when the orchestrator restarts or when a sync fails: the next one covers the whole time since then
void Director::SyncStep() {
  // NOTE: as a safety measure, we add a 10 seconds buffer to the last sync time. Some jobs might get copied twice
  // but it's better than missing some
  static constexpr auto safetyBuffer = std::chrono::seconds(10);

  if (!m_lastSyncTime) {
    auto last_sync_time = LoadLastSyncTime();
    if (!last_sync_time) {
      m_logger->error("Failed to read the last sync time from backend DB: {}", last_sync_time.error().Message());
      return;
    }
    m_lastSyncTime = last_sync_time.value();
    if (*m_lastSyncTime == time_point{})
      m_logger->warn("No last sync time in backend DB, comparing all jobs");
  }

  const auto since = std::max(*m_lastSyncTime - safetyBuffer, time_point{});
  m_logger->debug("Syncing DBs... (lastUpdate > {})", Utils::ToMillisSinceEpoch(since));

  const auto start_time = std::chrono::system_clock::now();
  auto synced_jobs = SyncJobsUpdatedSince(since);
  if (!synced_jobs) {
    m_logger->error("Failed to sync DBs, will retry from the same time: {}", synced_jobs.error().Message());
    return;
  }
  m_lastSyncTime = start_time;
  m_logger->debug("DBs synced: {} jobs updated in backend DB", synced_jobs.value());

  if (auto result = SaveLastSyncTime(start_time); !result)
    m_logger->error("Failed to save the last sync time: {}", result.error().Message());
}

ErrorOr<Director::time_point> Director::LoadLastSyncTime() {
  auto result = TRY(m_backDB->RunQuery(DB::Queries::Find{
      .collection = "orchestrator",
      .options = {.limit = 1},
      .match = {{"name", "DBSync"}},
  }));

  if (result.empty() || !result[0].contains("lastSync") || !result[0]["lastSync"].is_number())
    return time_point{};
  return Utils::FromMillisSinceEpoch(result[0]["lastSync"].get<uint64_t>());
}

ErrorOr<void> Director::SaveLastSyncTime(time_point time) {
  TRY(m_backDB->RunQuery(DB::Queries::Update{
      .collection = "orchestrator",
      .options = {.limit = 1, .upsert = true},
      .match = {{"name", "DBSync"}},
      .update = {{"lastSync", Utils::ToMillisSinceEpoch(time)}},
  }));
  return {};
}

ErrorOr<std::size_t> Director::SyncJobsUpdatedSince(time_point time) {
  // NOTE: after a long outage this can match many jobs, so only ask for the fields we copy and write them in chunks
  static constexpr std::size_t chunkSize = 1000;

  const auto jobs = TRY(m_frontDB->RunQuery(DB::Queries::Find{
      .collection = "jobs",
      .match = {{"lastUpdate", Utils::ToMillisSinceEpoch(time), DB::Queries::ComparisonOp::GT}},
      .filter = R"({"_id":0,"hash":1,"status":1,"startTime":1,"endTime":1,"pilotUuid":1})"_json,
  }));

  m_logger->debug("...query done.");

  std::vector<DB::Queries::Query> writeOps;
  auto flush = [&]() -> ErrorOr<void> {
    if (!writeOps.empty())
      TRY(m_backDB->BulkWrite("jobs", std::exchange(writeOps, {})));
    return {};
  };

  for (const auto &job : jobs) {
    DB::Queries::Updates job_update_action = {{"status", job["status"]}};

    auto copy_field = [&](const char *field) {
      if (job.contains(field))
        job_update_action.emplace_back(field, job[field]);
    };

    const auto status = magic_enum::enum_cast<JobStatus>(to_string_view(job["status"]));
    if (status == JobStatus::Running) {
      copy_field("startTime");
      copy_field("pilotUuid");
    }
    if (status == JobStatus::Done || status == JobStatus::Error)
      copy_field("endTime");

    writeOps.push_back(DB::Queries::Update{
        .collection = "jobs",
        .options = {.limit = 1},
        .match = {{"hash", job["hash"]}},
        .update = job_update_action,
    });

    if (writeOps.size() == chunkSize)
      TRY(flush());
  }
  TRY(flush());

  return jobs.size();
}

Director::OperationResult Director::ValidateTaskToken(std::string_view task, std::string_view token) const {
  if (auto taskIt = m_tasks.find(std::string{task}); taskIt != end(m_tasks)) {
    return taskIt->second.token == token ? OperationResult::Success : OperationResult::ProcessError;
  }

  return OperationResult::DatabaseError;
}

Async<ErrorOr<Director::PilotInfo>> Director::GetPilotInfo(std::string_view uuid) {
  auto uuidString = std::string{uuid};
  if (m_activePilots.find(uuidString) != end(m_activePilots)) {
    co_return m_activePilots[uuidString];
  }

  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);

  PilotInfo result;
  result.uuid = uuid;

  auto r = co_await (m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                         DB::Queries::Find{
                                             .collection = "pilots",
                                             .options{.limit = 1},
                                             .match = {{"uuid", uuid}},
                                         }) |
                     stdexec::continues_on(scheduler));
  auto pilot_info_json = CO_TRY(r);
  auto pilot_info_from_db = pilot_info_json[0];

  std::ranges::transform(pilot_info_from_db["tasks"], std::back_inserter(result.tasks),
                         [](const auto &task) { return to_string(task); });
  std::ranges::transform(pilot_info_from_db["tags"], std::back_inserter(result.tags),
                         [](const auto &tag) { return to_string(tag); });
  // NOTE(vformato): pilots registered before the stop commands existed carry no such field
  if (const auto &flag = pilot_info_from_db.find("stopRequested");
      flag != pilot_info_from_db.end() && flag->is_boolean())
    result.stopRequested = flag->get<bool>();
  m_activePilots[uuidString] = result;
  co_return result;
}

Async<ErrorOr<std::string>> Director::Summary(const std::string &user) {
  json summary = json::array({});

  DB::Queries::Matches matches{{"user", user}};
  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);
  auto r = co_await (m_backDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                        DB::Queries::Distinct{
                                            .collection = "jobs",
                                            .field = "task",
                                            .match = matches,
                                        }) |
                     stdexec::continues_on(scheduler));
  auto tasksQueryResult = CO_TRY(r);

  for (auto item : tasksQueryResult) {
    auto taskName = to_string(item);

    if (m_tasks.find(taskName) == end(m_tasks)) {
      m_logger->error("Task {} not found in internal task list", taskName);
      continue;
    }

    Task task = m_tasks.at(taskName);

    json taskSummary;
    taskSummary["taskname"] = task.name;
    for (auto status : magic_enum::enum_values<JobStatus>()) {
      taskSummary[magic_enum::enum_name(status).data()] = task.jobs[status];
    }

    summary.push_back(taskSummary);
  }

  co_return summary.dump();
}

Async<ErrorOr<std::string>> Director::QueryBackDB(QueryOperation operation, const json &match, const json &option) {
  m_logger->debug("QueryBackDB: {} {} {}", magic_enum::enum_name(operation), match.dump(), option.dump());

  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);

  switch (operation) {
  case QueryOperation::UpdateOne: {
    auto matches = CO_TRY(PMS::DB::Queries::ToMatches(match));
    auto update_action = CO_TRY(PMS::DB::Queries::ToUpdates(option));
    update_action.emplace_back("lastUpdate", Utils::CurrentTimeToMillisSinceEpoch());

    auto r = co_await (m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                           DB::Queries::Update{
                                               .collection = "jobs",
                                               .options = {.limit = 1},
                                               .match = matches,
                                               .update = update_action,
                                           }) |
                       stdexec::continues_on(scheduler));
    CO_TRY(r);
    co_return fmt::format("Updated job {}", to_string_view(match["hash"]));
  }
  case QueryOperation::UpdateMany: {
    auto matches = CO_TRY(PMS::DB::Queries::ToMatches(match));
    auto update_action = CO_TRY(PMS::DB::Queries::ToUpdates(option));
    update_action.emplace_back("lastUpdate", Utils::CurrentTimeToMillisSinceEpoch());

    auto r = co_await (m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                           DB::Queries::Update{
                                               .collection = "jobs",
                                               .match = matches,
                                               .update = update_action,
                                           }) |
                       stdexec::continues_on(scheduler));
    auto result = CO_TRY(r);
    co_return fmt::format("Matched {} jobs. Updated {} jobs", result["matched_count"].get<size_t>(),
                          result["modified_count"].get<size_t>());
  }
  case QueryOperation::DeleteOne: {
    auto matches = CO_TRY(PMS::DB::Queries::ToMatches(match));
    auto [r1, r2] = co_await (
        stdexec::when_all(
            m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                DB::Queries::Delete{.collection = "jobs", .options = {.limit = 1}, .match = matches}),
            m_backDB->RunQuery(m_io_thread_pool.get_scheduler(),
                               DB::Queries::Delete{.collection = "jobs", .options = {.limit = 1}, .match = matches})) |
        stdexec::continues_on(scheduler));
    CO_TRY(r1);
    CO_TRY(r2);
    co_return fmt::format("Deleted job {}", to_string_view(match["hash"]));
  }
  case QueryOperation::DeleteMany: {
    auto matches = CO_TRY(PMS::DB::Queries::ToMatches(match));
    auto [r1, r2] =
        co_await (stdexec::when_all(m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                                        DB::Queries::Delete{.collection = "jobs", .match = matches}),
                                    m_backDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                                       DB::Queries::Delete{.collection = "jobs", .match = matches})) |
                  stdexec::continues_on(scheduler));
    CO_TRY(r1);
    auto back_result = CO_TRY(r2);
    co_return fmt::format("Deleted {} jobs", back_result["deleted_count"].get<size_t>());
  }
  case QueryOperation::Find: {
    json projectionOpt;
    if (option.empty()) {
      projectionOpt = R"({"_id":0})"_json;
    } else {
      projectionOpt = option;
      projectionOpt["_id"] = 0;
    }

    auto matches = CO_TRY(PMS::DB::Queries::ToMatches(match));
    auto r = co_await (m_backDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                          DB::Queries::Find{
                                              .collection = "jobs",
                                              .match = matches,
                                              .filter = projectionOpt,
                                          }) |
                       stdexec::continues_on(scheduler));
    json resp;
    resp["result"] = CO_TRY(r);
    co_return resp.dump();
  }
  }

  co_return make_error(std::errc::not_supported, "Operation not supported");
}

Async<ErrorOr<std::string>> Director::QueryFrontDB(DBCollection collection, const json &match, const json &filter) {
  m_logger->debug("QueryFrontDB: {} {} {}", magic_enum::enum_name(collection), match.dump(), filter.dump());

  std::string_view collection_name;
  switch (collection) {
  case DBCollection::Pilots:
    collection_name = "pilots";
    break;
  case DBCollection::Jobs:
    collection_name = "jobs";
    break;
  }

  json projectionOpt;
  if (filter.empty()) {
    projectionOpt = R"({"_id":0})"_json;
  } else {
    projectionOpt = filter;
    projectionOpt["_id"] = 0;
  }

  DB::Queries::Matches matches = CO_TRY(PMS::DB::Queries::ToMatches(match));
  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);
  auto r = co_await (m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                         DB::Queries::Find{
                                             .collection = collection_name.data(),
                                             .match = matches,
                                             .filter = projectionOpt,
                                         }) |
                     stdexec::continues_on(scheduler));
  auto query_result = CO_TRY(r);

  json resp;
  resp["result"] = query_result;

  co_return resp.dump();
}

Async<ErrorOr<void>> Director::ResetFailedJobs(std::string_view taskname) {
  auto result = co_await ResetJobsToPending(taskname, {magic_enum::enum_name(JobStatus::Failed)});
  CO_TRY(result);
  co_return ErrorOr<void>{};
}

Async<ErrorOr<std::size_t>> Director::RetryJobs(std::string_view taskname) {
  // NOTE: jobs in Error are also retried without this, but only until they run out of retries
  co_return co_await ResetJobsToPending(taskname, {magic_enum::enum_name(JobStatus::Failed),
                                                   magic_enum::enum_name(JobStatus::Error),
                                                   magic_enum::enum_name(JobStatus::InboundTransferError),
                                                   magic_enum::enum_name(JobStatus::OutboundTransferError)});
}

Async<ErrorOr<std::size_t>> Director::ResetJobsToPending(std::string_view taskname,
                                                         std::vector<std::string_view> statuses) {
  if (!m_tasks.contains(std::string{taskname}))
    co_return make_error(std::errc::invalid_argument, fmt::format("Task {} does not exist", taskname));

  DB::Queries::Matches matches = {
      {"task", taskname},
      {"status", statuses, DB::Queries::ComparisonOp::IN},
  };

  DB::Queries::Updates update_action{
      {"status", magic_enum::enum_name(JobStatus::Pending)},
      {"retries", 0},
  };

  // NOTE: the backend DB can be a minute behind, so a job might have moved on in the frontend DB while it still looks
  // failed in the backend one. With lastUpdate the next sync corrects that
  auto front_update_action = update_action;
  front_update_action.emplace_back("lastUpdate", Utils::CurrentTimeToMillisSinceEpoch());

  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);

  auto [r1, r2] = co_await (
      stdexec::when_all(
          m_frontDB->RunQuery(
              m_io_thread_pool.get_scheduler(),
              DB::Queries::Update{.collection = "jobs", .match = matches, .update = front_update_action}),
          m_backDB->RunQuery(m_io_thread_pool.get_scheduler(),
                             DB::Queries::Update{.collection = "jobs", .match = matches, .update = update_action})) |
      stdexec::continues_on(scheduler));

  auto front_result = CO_TRY(r1);
  auto back_result = CO_TRY(r2);
  m_logger->debug("Reset jobs of task {} to Pending: {} in front DB, {} in back DB", taskname,
                  front_result["matched_count"].get<unsigned int>(), back_result["matched_count"].get<unsigned int>());

  // the task could have been deleted in the meantime
  if (auto task = m_tasks.find(std::string{taskname}); task != end(m_tasks)) {
    auto tc_r = UpdateTaskCounts(task->second);
    CO_TRY(tc_r);
  }

  co_return front_result["matched_count"].get<std::size_t>();
}

Async<ErrorOr<void>> Director::RemoveSilentPilot(std::string_view pilotUuid) {
  // NOTE: pilots send a heartbeat every 15 seconds, and we write them to the DB every minute
  static constexpr auto silentAfter = std::chrono::minutes(3);

  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);
  auto r = co_await (m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                         DB::Queries::Find{
                                             .collection = "pilots",
                                             .options{.limit = 1},
                                             .match = {{"uuid", pilotUuid}},
                                         }) |
                     stdexec::continues_on(scheduler));
  auto pilots = CO_TRY(r);
  if (pilots.empty())
    co_return make_error(std::errc::invalid_argument, "This pilot is not registered (anymore)");

  const auto last_heartbeat = Utils::FromMillisSinceEpoch(pilots[0].value("lastHeartBeat", uint64_t{0}));
  if (last_heartbeat > std::chrono::system_clock::now() - silentAfter)
    co_return make_error(std::errc::operation_not_permitted, "This pilot is alive");

  co_return co_await DeleteHeartBeat(pilotUuid);
}

Async<ErrorOr<std::size_t>> Director::StopPilot(std::string_view pilotUuid) {
  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);

  auto result = co_await (m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                              DB::Queries::Update{
                                                  .collection = "pilots",
                                                  .options{.limit = 1},
                                                  .match = {{"uuid", pilotUuid}},
                                                  .update = {{"stopRequested", true}},
                                              }) |
                          stdexec::continues_on(scheduler));
  auto query_result = CO_TRY(result);

  // NOTE(vformato): matched, not modified, so that enlisting a pilot twice is not reported as a failure
  const auto matched = query_result.value("matched_count", 0u);
  if (matched == 0)
    co_return make_error(std::errc::no_such_file_or_directory, "This pilot is not registered (anymore)");

  // NOTE(vformato): the claim path reads pilots from this cache, so the entry has to go or the request would stay
  // invisible until the pilot registers again. Erase only once the write succeeded, so that a failed write leaves the
  // cache matching the database. A claim racing this write can still be answered from the stale entry, which is
  // harmless: the request is served at the next claim anyway
  m_activePilots.erase(std::string{pilotUuid});
  m_logger->info("Pilot {} enlisted to stop", pilotUuid);

  co_return std::size_t{1};
}

Async<ErrorOr<std::size_t>> Director::StopTaskPilots(std::string_view taskName) {
  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);

  // NOTE(vformato): named local rather than an inline temporary, matching the other IN matches: building the vector
  // in place inside the coroutine frame trips an internal compiler error in GCC 14.2
  const std::vector<std::string_view> wanted{taskName};

  auto result = co_await (m_frontDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                              DB::Queries::Update{
                                                  .collection = "pilots",
                                                  .match = {{"tasks", wanted, DB::Queries::ComparisonOp::IN}},
                                                  .update = {{"stopRequested", true}},
                                              }) |
                          stdexec::continues_on(scheduler));
  auto query_result = CO_TRY(result);

  // NOTE(vformato): drop the cached copies of these pilots, as StopPilot does. Collect first, erasing while iterating
  // would invalidate the iterators
  std::vector<std::string> stale;
  for (const auto &[uuid, info] : m_activePilots)
    if (std::ranges::find(info.tasks, taskName) != info.tasks.end())
      stale.push_back(uuid);
  for (const auto &uuid : stale)
    m_activePilots.erase(uuid);

  const auto matched = query_result.value("matched_count", 0u);
  m_logger->info("Enlisted {} pilot(s) of task {} to stop", matched, taskName);

  co_return static_cast<std::size_t>(matched);
}

Async<ErrorOr<void>> Director::RecordAdminAction(const AdminAction &action) {
  m_logger->info("Admin action by {}: {} {} -> {}", action.user, action.action, action.target, action.result);

  auto scheduler = co_await stdexec::read_env(stdexec::get_scheduler);
  auto r = co_await (m_backDB->RunQuery(m_io_thread_pool.get_scheduler(),
                                        DB::Queries::Insert{
                                            .collection = "adminActions",
                                            .documents = {json{
                                                {"time", Utils::CurrentTimeToMillisSinceEpoch()},
                                                {"user", action.user},
                                                {"action", action.action},
                                                {"target", action.target},
                                                {"succeeded", action.succeeded},
                                                {"result", action.result},
                                            }},
                                        }) |
                     stdexec::continues_on(scheduler));
  CO_TRY(r);
  co_return ErrorOr<void>{};
}

} // namespace PMS::Orchestrator
