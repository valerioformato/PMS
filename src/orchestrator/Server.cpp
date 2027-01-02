// c++ headers
#include <chrono>
#include <ranges>
#include <thread>
#include <vector>

// external dependencies
#include <nlohmann/json.hpp>
#include <spdlog/fmt/bundled/format.h>
#include <spdlog/fmt/bundled/ostream.h>
#include <spdlog/fmt/bundled/ranges.h>
#include <spdlog/spdlog.h>

// our headers
#include "common/JsonUtils.h"
#include "common/Utils.h"
#include "orchestrator/CommandParser.h"
#include "orchestrator/Server.h"

// from https://github.com/okdshin/PicoSHA2
#include "orchestrator/picosha2.h"

using json = nlohmann::json;
using namespace std::string_view_literals;
using namespace PMS::JsonUtils;

namespace PMS::Orchestrator {
Server::~Server() {
  if (m_isRunning) {
    Stop();
  }
}

std::pair<bool, std::string> Server::ValidateTaskToken(std::string_view task, std::string_view token) const {
  auto queryResult = m_director->ValidateTaskToken(task, token);

  switch (queryResult) {
  case IDirector::OperationResult::Success:
    return {true, {}};
  case IDirector::OperationResult::ProcessError:
    return {false, fmt::format("Invalid token for task {}", task)};
  case IDirector::OperationResult::DatabaseError:
    return {false, fmt::format("Task {} does not exist", task)};
  }

  // dummy return
  return {false, {}};
}

PMS::Async<std::string> Server::HandleCommand(UserCommand &&command) const {
  co_return co_await std::visit(
      PMS::Utils::overloaded{
          // Liveness probe
          [this](const OrchCommand<LivenessProbe> &) -> PMS::Async<std::string> {
            m_logger->trace("Received liveness probe. Sending back OK...");
            co_return std::string{"OK"};
          },
          // Create a new task
          [this](const OrchCommand<CreateTask> &ucmd) -> PMS::Async<std::string> {
            auto result = co_await m_director->CreateTask(ucmd.cmd.task);
            co_return result ? fmt::format("Task {} created. Token: {}", ucmd.cmd.task, result.value())
                             : fmt::format("Failed to create task \"{}\"", ucmd.cmd.task);
          },
          // Remove an existing task
          [this](const OrchCommand<ClearTask> &ucmd) -> PMS::Async<std::string> {
            auto [valid, serverReply] = ValidateTaskToken(ucmd.cmd.task, ucmd.cmd.token);
            if (!valid) {
              co_return serverReply;
            }
            auto result = co_await m_director->ClearTask(ucmd.cmd.task);
            co_return result ? fmt::format("Task \"{}\" cleared", ucmd.cmd.task)
                             : fmt::format("Failed to clear task \"{}\"", ucmd.cmd.task);
          },
          // Remove jobs from an existing task
          [this](const OrchCommand<CleanTask> &ucmd) -> PMS::Async<std::string> {
            auto [valid, serverReply] = ValidateTaskToken(ucmd.cmd.task, ucmd.cmd.token);
            if (!valid) {
              co_return serverReply;
            }
            auto result = co_await m_director->ClearTask(ucmd.cmd.task, false);
            co_return result ? fmt::format("Task \"{}\" cleaned", ucmd.cmd.task)
                             : fmt::format("Failed to clean task \"{}\"", ucmd.cmd.task);
          },
          // Declare a dependency between tasks
          [this](const OrchCommand<DeclareTaskDependency> &ucmd) -> PMS::Async<std::string> {
            auto [valid, serverReply] = ValidateTaskToken(ucmd.cmd.task, ucmd.cmd.token);
            if (!valid) {
              co_return serverReply;
            }
            auto result = co_await m_director->AddTaskDependency(ucmd.cmd.task, ucmd.cmd.dependsOn);
            co_return result ? fmt::format(R"(Task "{}" now depends on task "{}")", ucmd.cmd.task, ucmd.cmd.dependsOn)
                             : fmt::format("Failed to add task dependency");
          },
          // Check if a task/token pair is valid
          [this](const OrchCommand<CheckTaskToken> &ucmd) -> PMS::Async<std::string> {
            auto [valid, serverReply] = ValidateTaskToken(ucmd.cmd.task, ucmd.cmd.token);
            if (!valid) {
              co_return serverReply;
            }
            co_return fmt::format("Task/token pair is valid.");
          },
          // Submit a new job
          [this](OrchCommand<SubmitJob> &ucmd) -> PMS::Async<std::string> {
            auto [valid, serverReply] = ValidateTaskToken(ucmd.cmd.task, ucmd.cmd.token);
            if (!valid) {
              co_return serverReply;
            }
            std::string job_hash;
            ucmd.cmd.job["task"] = ucmd.cmd.task;
            picosha2::hash256_hex_string(ucmd.cmd.job.dump(), job_hash);
            ucmd.cmd.job["hash"] = job_hash;
            auto result = m_director->AddNewJob(ucmd.cmd.job);
            co_return result == IDirector::OperationResult::Success
                ? fmt::format("Job received, generated hash: {}", job_hash)
                : fmt::format("Job submission failed.");
          },
          // query db for jobs info
          [this](const OrchCommand<FindJobs> &ucmd) -> PMS::Async<std::string> {
            auto result =
                co_await m_director->QueryBackDB(IDirector::QueryOperation::Find, ucmd.cmd.match, ucmd.cmd.filter);
            co_return result ? result.value() : std::string{result.error().Message()};
          },
          // reset jobs of a task to pending status and 0 retries
          [this](const OrchCommand<ResetJobs> &ucmd) -> PMS::Async<std::string> {
            auto [valid, serverReply] = ValidateTaskToken(ucmd.cmd.task, ucmd.cmd.token);
            if (!valid) {
              co_return serverReply;
            }
            // the token is only good for the jobs of its own task, whatever "match" says
            json match = ucmd.cmd.match;
            match["task"] = ucmd.cmd.task;

            json updateAction;
            updateAction["$set"]["status"] = magic_enum::enum_name(JobStatus::Pending);
            updateAction["$set"]["retries"] = 0;
            auto result = co_await m_director->QueryBackDB(IDirector::QueryOperation::UpdateMany, match, updateAction);
            co_return result ? result.value() : std::string{result.error().Message()};
          },
          // query db for pilot info
          [this](const OrchCommand<FindPilots> &ucmd) -> PMS::Async<std::string> {
            auto result =
                co_await m_director->QueryFrontDB(IDirector::DBCollection::Pilots, ucmd.cmd.match, ucmd.cmd.filter);
            co_return result ? result.value() : std::string{result.error().Message()};
          },
          // Get user summary
          [this](const OrchCommand<Summary> &ucmd) -> PMS::Async<std::string> {
            auto result = co_await m_director->Summary(ucmd.cmd.user);
            co_return result ? result.value() : std::string{result.error().Message()};
          },
          // Reset jobs in a given task that have status Failed
          [this](const OrchCommand<ResetFailedJobs> &ucmd) -> PMS::Async<std::string> {
            auto [valid, serverReply] = ValidateTaskToken(ucmd.cmd.task, ucmd.cmd.token);
            if (!valid) {
              co_return serverReply;
            }
            auto result = co_await m_director->ResetFailedJobs(ucmd.cmd.task);
            co_return result ? fmt::format("Jobs reset") : result.error().Message().data();
          },
          // Handle errors
          [this](const OrchCommand<InvalidCommand> &ucmd) -> PMS::Async<std::string> {
            m_logger->debug("Replying to invalid pilot command with {}", ucmd.cmd.errorMessage);
            co_return ucmd.cmd.errorMessage;
          },
      },
      command);
}

PMS::Async<std::string> Server::HandleCommand(PilotCommand &&command) const {
  co_return co_await std::visit(
      PMS::Utils::overloaded{// request a new job
                             [this](const OrchCommand<ClaimJob> &pcmd) -> PMS::Async<std::string> {
                               auto result = co_await m_director->PilotClaimJob(pcmd.cmd.uuid);
                               if (!result) {
                                 m_logger->error("{}", result.error().Message());
                               }
                               co_return result ? result.value().dump() : std::string{result.error().Message()};
                             },
                             // update job status
                             [this](const OrchCommand<UpdateJobStatus> &pcmd) -> PMS::Async<std::string> {
                               auto result = co_await m_director->UpdateJobStatus(pcmd.cmd.uuid, pcmd.cmd.hash,
                                                                                  pcmd.cmd.task, pcmd.cmd.status);
                               co_return result ? fmt::format("Ok") : std::string{result.error().Message()};
                             },
                             // register a new pilot
                             [this](const OrchCommand<RegisterNewPilot> &pcmd) -> PMS::Async<std::string> {
                               m_logger->trace("Registering new pilot: {}", pcmd.cmd.uuid);
                               const auto result = co_await m_director->RegisterNewPilot(
                                   pcmd.cmd.uuid, pcmd.cmd.user, pcmd.cmd.tasks, pcmd.cmd.tags, pcmd.cmd.host_info);
                               if (!result)
                                 co_return fmt::format("Could not register pilot {}", pcmd.cmd.uuid);

                               json replyDoc;
                               replyDoc["validTasks"] = json::array({});
                               for (const auto &task : result.value().validTasks) {
                                 replyDoc["validTasks"].push_back(task);
                               }

                               co_return replyDoc.dump();
                             },
                             // update pilot heartbeat
                             [this](const OrchCommand<UpdateHeartBeat> &pcmd) -> PMS::Async<std::string> {
                               auto result = m_director->UpdateHeartBeat(pcmd.cmd.uuid);
                               co_return result ? fmt::format("Ok") : fmt::format("Failed to update heartbeat");
                             },
                             // delete pilot
                             [this](const OrchCommand<DeleteHeartBeat> &pcmd) -> PMS::Async<std::string> {
                               auto result = co_await m_director->DeleteHeartBeat(pcmd.cmd.uuid);
                               co_return result ? fmt::format("Ok") : fmt::format("Failed to update heartbeat");
                             },
                             // Handle errors
                             [this](const OrchCommand<InvalidCommand> &pcmd) -> PMS::Async<std::string> {
                               m_logger->debug("Replying to invalid pilot command with {}", pcmd.cmd.errorMessage);
                               co_return pcmd.cmd.errorMessage;
                             },
                             // Stress tests
                             [this]([[maybe_unused]] const OrchCommand<Test> &pcmd) -> PMS::Async<std::string> {
                               co_return std::string{"ok"};
                             }},
      command);
}

PMS::Async<Server::AdminReply> Server::HandleCommand(AdminCommand &&command) const {
  auto record = [this](IDirector::AdminAction action) -> PMS::Async<AdminReply> {
    // NOTE: the action already happened, so failing to record it doesn't change the reply
    if (auto recorded = co_await m_director->RecordAdminAction(action); !recorded)
      m_logger->error("Failed to record admin action: {}", recorded.error().Message());
    co_return AdminReply{action.succeeded, action.result};
  };

  co_return co_await std::visit(PMS::Utils::overloaded{
                                    // Put failed jobs back in the queue
                                    [this, &record](const OrchCommand<RetryJobs> &acmd) -> PMS::Async<AdminReply> {
                                      auto result = co_await m_director->RetryJobs(acmd.cmd.task);
                                      // NOTE: build the action before co_await. GCC evaluates both sides of "?:" inside
                                      // a co_await expression
                                      IDirector::AdminAction action{.user = acmd.cmd.user,
                                                                    .action = "retryJobs",
                                                                    .target = acmd.cmd.task,
                                                                    .succeeded = result.has_value(),
                                                                    .result = {}};
                                      if (result)
                                        action.result = fmt::format("{} jobs back in the queue", result.value());
                                      else
                                        action.result = result.error().Message();
                                      co_return co_await record(std::move(action));
                                    },
                                    // Remove a pilot that doesn't answer anymore
                                    [this, &record](const OrchCommand<RemovePilot> &acmd) -> PMS::Async<AdminReply> {
                                      auto result = co_await m_director->RemoveSilentPilot(acmd.cmd.uuid);
                                      IDirector::AdminAction action{
                                          .user = acmd.cmd.user,
                                          .action = "removePilot",
                                          // whoever knows the full uuid can act as the pilot, so don't keep it
                                          .target = acmd.cmd.uuid.substr(0, 8),
                                          .succeeded = result.has_value(),
                                          .result = "Pilot removed",
                                      };
                                      if (!result)
                                        action.result = result.error().Message();
                                      co_return co_await record(std::move(action));
                                    },
                                    // Ask a pilot that is alive to stop at its next job claim
                                    [this, &record](const OrchCommand<StopPilot> &acmd) -> PMS::Async<AdminReply> {
                                      auto result = co_await m_director->StopPilot(acmd.cmd.uuid);
                                      IDirector::AdminAction action{
                                          .user = acmd.cmd.user,
                                          .action = "stopPilot",
                                          // whoever knows the full uuid can act as the pilot, so don't keep it
                                          .target = acmd.cmd.uuid.substr(0, 8),
                                          .succeeded = result.has_value(),
                                          .result = "Pilot will stop at its next job claim",
                                      };
                                      if (!result)
                                        action.result = result.error().Message();
                                      co_return co_await record(std::move(action));
                                    },
                                    // Same, for every pilot subscribed to a task
                                    [this, &record](const OrchCommand<StopTaskPilots> &acmd) -> PMS::Async<AdminReply> {
                                      auto result = co_await m_director->StopTaskPilots(acmd.cmd.task);
                                      IDirector::AdminAction action{
                                          .user = acmd.cmd.user,
                                          .action = "stopTaskPilots",
                                          .target = acmd.cmd.task,
                                          .succeeded = result.has_value(),
                                          .result = {},
                                      };
                                      if (result)
                                        action.result = fmt::format("{} pilot(s) will stop at their next job claim",
                                                                    result.value());
                                      else
                                        action.result = result.error().Message();
                                      co_return co_await record(std::move(action));
                                    },
                                    // Handle errors
                                    [](const OrchCommand<InvalidCommand> &acmd) -> PMS::Async<AdminReply> {
                                      co_return AdminReply{false, acmd.cmd.errorMessage};
                                    },
                                },
                                command);
}

PMS::Async<std::string> Server::MakeUserReplySender(std::string payload) {
  m_logger->trace("[{:X}] Received message {}", std::hash<std::thread::id>{}(std::this_thread::get_id()), payload);
  try {
    auto parsed = json::parse(payload, nullptr, false);
    if (parsed.is_discarded())
      throw std::runtime_error("JSON parse error");
    co_return co_await HandleCommand(CommandParser::toUserCommand(parsed));
  } catch (const std::exception &e) {
    m_logger->error("Error handling message: {}", e.what());
    co_return fmt::format("Invalid message, please check... :|\n  Error: {}", e.what());
  } catch (...) {
    m_logger->error("Unknown error handling message");
    co_return std::string{"Invalid message, please check... :|"};
  }
}

PMS::Async<std::string> Server::MakePilotReplySender(std::string payload) {
  m_logger->trace("[{:X}] Received pilot message {}", std::hash<std::thread::id>{}(std::this_thread::get_id()),
                  payload);
  try {
    auto parsed = json::parse(payload, nullptr, false);
    if (parsed.is_discarded())
      throw std::runtime_error("JSON parse error");
    co_return co_await HandleCommand(CommandParser::toPilotCommand(parsed));
  } catch (const std::exception &e) {
    m_logger->error("Error handling pilot message: {}", e.what());
    co_return fmt::format("Invalid message, please check... :|\n  Error: {}", e.what());
  } catch (...) {
    m_logger->error("Unknown error handling pilot message");
    co_return std::string{"Invalid message, please check... :|"};
  }
}

PMS::Async<Server::AdminReply> Server::MakeAdminReplySender(std::string payload) {
  try {
    auto parsed = json::parse(payload, nullptr, false);
    if (parsed.is_discarded())
      throw std::runtime_error("JSON parse error");
    co_return co_await HandleCommand(CommandParser::toAdminCommand(parsed));
  } catch (const std::exception &e) {
    m_logger->error("Error handling admin message: {}", e.what());
    co_return AdminReply{false, fmt::format("Invalid message: {}", e.what())};
  }
}

void Server::message_handler(websocketpp::connection_hdl hdl, WSserver::message_ptr msg) {
  auto payload = std::string{msg->get_payload()};

  exec::start_detached(
      stdexec::on(m_compute_pool.get_scheduler(),
                  MakeUserReplySender(std::move(payload)) | stdexec::then([this, hdl](std::string reply) {
                    websocketpp::lib::error_code ec;
                    m_endpoint.send(hdl, reply, websocketpp::frame::opcode::text, ec);
                    if (ec)
                      m_logger->error("Error sending reply: {}", ec.message());
                  })));
}

void Server::pilot_handler(websocketpp::connection_hdl hdl, WSserver::message_ptr msg) {
  auto payload = std::string{msg->get_payload()};

  exec::start_detached(
      stdexec::on(m_compute_pool.get_scheduler(),
                  MakePilotReplySender(std::move(payload)) | stdexec::then([this, hdl](std::string reply) {
                    websocketpp::lib::error_code ec;
                    m_pilot_endpoint.send(hdl, reply, websocketpp::frame::opcode::text, ec);
                    if (ec)
                      m_logger->error("Error sending pilot reply: {}", ec.message());
                  })));
}

void Server::health_handler(WSserver &endpoint, websocketpp::connection_hdl hdl) {
  try {
    auto connection = endpoint.get_con_from_hdl(hdl);
    if (connection->get_resource() == "/healthz") {
      connection->set_status(websocketpp::http::status_code::ok);
      connection->set_body("OK");
      return;
    }

    connection->set_status(websocketpp::http::status_code::not_found);
  } catch (const std::exception &error) {
    m_logger->error("Error handling HTTP request: {}", error.what());
  }
}

void Server::admin_handler(websocketpp::connection_hdl hdl) {
  auto connection = m_admin_endpoint.get_con_from_hdl(hdl);
  if (connection->get_resource() != "/admin" || connection->get_request().get_method() != "POST") {
    connection->set_status(websocketpp::http::status_code::not_found);
    return;
  }

  // The reply is sent once the command is done
  connection->defer_http_response();
  exec::start_detached(stdexec::on(
      m_compute_pool.get_scheduler(),
      MakeAdminReplySender(connection->get_request_body()) | stdexec::then([this, connection](AdminReply reply) {
        // NOTE: only the thread of the endpoint touches the connection
        boost::asio::post(m_admin_endpoint.get_io_context(), [this, connection, reply = std::move(reply)] {
          try {
            connection->set_status(reply.succeeded ? websocketpp::http::status_code::ok
                                                   : websocketpp::http::status_code::bad_request);
            connection->append_header("Content-Type", "application/json");
            connection->set_body(json{{"succeeded", reply.succeeded}, {"message", reply.message}}.dump());
            connection->send_http_response();
          } catch (const std::exception &e) {
            // e.g. the client is gone. Must not reach the endpoint, or it stops
            m_logger->error("Error sending admin reply: {}", e.what());
          }
        });
      })));
}

void Server::SetupEndpoint(WSserver &endpoint, unsigned int port, websocketpp::http_handler http_handler) {

#ifdef DEBUG_WEBSOCKETS
  endpoint.set_error_channels(websocketpp::log::alevel::all);
  endpoint.set_access_channels(websocketpp::log::alevel::all);
  endpoint.clear_access_channels(websocketpp::log::alevel::frame_payload);
#else
  endpoint.set_error_channels(websocketpp::log::alevel::all);
  endpoint.set_access_channels(websocketpp::log::alevel::none);
#endif

  // NOTE: a connection copies the handlers when it's created, and start_accept() below creates the first one. So all
  // handlers and limits must be set by then
  endpoint.set_http_handler(std::move(http_handler));

  // Initialize Asio
  endpoint.init_asio();

  // Without this a restarted orchestrator can't listen again until the connections left over from before the restart
  // expire, which takes about a minute
  endpoint.set_reuse_addr(true);

  constexpr unsigned int maxTries = 10;

  for (unsigned int iTry = 0; iTry < maxTries; iTry++) {
    try {
      // Listen on designated port
      endpoint.listen(port);
      m_logger->debug("Port {} acquired.", port);

      // Queues a connection accept operation
      endpoint.start_accept();
      return;
    } catch (const std::exception &e) {
      m_logger->error("Error in acquiring port {}... retrying... {} / {}", port, iTry, maxTries);
      std::this_thread::sleep_for(std::chrono::seconds{10});
    }
  }

  m_logger->error("Impossible to acquire port {}.", m_port);
}

void Server::Start() {
  m_logger->info("Starting Websocket server");

  // Set the default message handler to our own handler
  m_endpoint.set_message_handler([this](auto &&PH1, auto &&PH2) {
    message_handler(std::forward<decltype(PH1)>(PH1), std::forward<decltype(PH2)>(PH2));
  });
  m_pilot_endpoint.set_message_handler([this](auto &&PH1, auto &&PH2) {
    pilot_handler(std::forward<decltype(PH1)>(PH1), std::forward<decltype(PH2)>(PH2));
  });

  SetupEndpoint(m_endpoint, m_port, [this](websocketpp::connection_hdl hdl) { health_handler(m_endpoint, hdl); });
  SetupEndpoint(m_pilot_endpoint, m_port + 1,
                [this](websocketpp::connection_hdl hdl) { health_handler(m_pilot_endpoint, hdl); });
  if (m_adminPort != 0) {
    static constexpr std::size_t maxBodySize = 64 * 1024;
    m_admin_endpoint.set_max_http_body_size(maxBodySize);
    // plain HTTP only
    m_admin_endpoint.set_validate_handler([](websocketpp::connection_hdl) { return false; });
    SetupEndpoint(m_admin_endpoint, m_adminPort, [this](websocketpp::connection_hdl hdl) { admin_handler(hdl); });
  }

  m_isRunning = true;

  // Start the Asio io_service run loops
  std::thread t_endpoint{[this]() { m_endpoint.run(); }};
  std::thread t_pilot_endpoint{[this]() { m_pilot_endpoint.run(); }};

  std::thread t_admin_endpoint;
  if (m_adminPort != 0)
    t_admin_endpoint = std::thread{[this]() { m_admin_endpoint.run(); }};

  t_endpoint.join();
  t_pilot_endpoint.join();
  if (t_admin_endpoint.joinable())
    t_admin_endpoint.join();
}

void Server::Stop() {
  m_logger->info("Stopping Websocket server");
  m_endpoint.stop();
  m_endpoint.stop_listening();
  m_pilot_endpoint.stop();
  m_pilot_endpoint.stop_listening();
  if (m_adminPort != 0) {
    m_admin_endpoint.stop();
    m_admin_endpoint.stop_listening();
  }
  m_isRunning = false;
}

} // namespace PMS::Orchestrator
