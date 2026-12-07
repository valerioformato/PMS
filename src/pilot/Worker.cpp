// c++ headers
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <ranges>
#include <stop_token>
#include <thread>

// external headers
#include <boost/uuid/uuid_io.hpp>
#include <magic_enum/magic_enum.hpp>
#include <nlohmann/json.hpp>
#include <spdlog/fmt/bundled/chrono.h>
#include <spdlog/fmt/bundled/format.h>
#include <spdlog/fmt/bundled/ranges.h>
#include <spdlog/spdlog.h>

// our headers
#include "PMSVersion.h"
#include "common/Job.h"
#include "common/JsonUtils.h"
#include "pilot/HeartBeat.h"
#include "pilot/PilotInfo.h"
#include "pilot/Worker.h"

using json = nlohmann::json;
namespace fs = std::filesystem;

using namespace PMS::JsonUtils;

namespace PMS::Pilot {

ErrorOr<void> Worker::Register(const Info &info) {
  json req;

  m_uuid = info.uuid;

  // get host info
  req["host"]["hostname"] = info.hostname;
  req["host"]["ip"] = info.ip;
  req["host"]["os_version"] = info.os_version;

  // prepare command
  req["command"] = "p_registerNewPilot";
  req["pilotUuid"] = boost::uuids::to_string(info.uuid);
  req["user"] = m_config.user;
  req["tasks"] = json::array({});
  for (const auto &task : m_config.tasks) {
    req["tasks"].emplace_back(json::object({{"name", task.first}, {"token", task.second}}));
  }
  if (!m_config.tags.empty())
    req["tags"] = m_config.tags;

  std::string response = TRY(m_wsConnection->SyncSend(req.dump()));

  json reply;
  try {
    reply = json::parse(response);
  } catch (const std::exception &e) {
    return make_error(std::errc::io_error, e.what());
  }

  return reply["validTasks"].size() > 0 ? ErrorOr<void>{}
                                        : make_error(std::errc::permission_denied, "No valid tasks for this pilot");
}

void Worker::Start() {
  HeartBeat heartbeat{m_uuid, m_wsClient->PersistentConnection()};
  m_workerThread = std::thread{&Worker::MainLoop, this, m_stop_token, std::ref(heartbeat)};
  m_jobUpdateThread = std::thread{&Worker::SendJobUpdates, this, m_stop_token};
  m_threadsReady.wait();
  m_workerThread.join();
  m_stop_source.request_stop();
  m_jobUpdateThread.join();
}

void Worker::Kill() {
  m_stop_source.request_stop();
  m_workerThread.join();
  m_jobUpdateThread.join();
  m_jobProcess.terminate();
}

void Worker::UpdateJobStatus(const std::string &hash, const std::string &task, JobStatus status) {
  if (status == JobStatus::Error) {
    m_jobFailures[std::chrono::system_clock::now()] = hash;
  }

  json request;
  request["command"] = "p_updateJobStatus";
  request["pilotUuid"] = boost::uuids::to_string(m_uuid);
  request["hash"] = hash;
  request["task"] = task;
  request["status"] = magic_enum::enum_name(status);

  spdlog::trace("UpdateJobStatus: {}", request.dump(2));

  m_queuedJobUpdates.push(request);
}

void Worker::SendJobUpdates(std::stop_token stoken) {
  m_threadsReady.count_down();
  while (true) {
    if (m_queuedJobUpdates.empty()) {
      if (stoken.stop_requested()) {
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      continue;
    }

    json request = m_queuedJobUpdates.pop();

    spdlog::trace("SendJobUpdates: {}", request.dump(2));
    spdlog::debug("Sending status update for job {}: {}", to_string(request["hash"]), to_string(request["status"]));

    auto maybe_reply = m_wsConnection->SyncSend(request.dump());
    if (!maybe_reply) {
      spdlog::error("{}", maybe_reply.error().Message());
    } else if (maybe_reply.value() == "Ok"sv) {
      spdlog::trace("Job update received by server");
    } else if (auto &reply = maybe_reply.value(); reply.find_first_of("not allowed") != std::string::npos) {
      spdlog::error("Server replied: {}", reply);
      m_stop_source.request_stop();
    } else {
      spdlog::error("Unexpected server reply: {}", maybe_reply.value());
    }
  }

  // drain remaining items
  while (!m_queuedJobUpdates.empty()) {
    json request = m_queuedJobUpdates.pop();

    spdlog::trace("SendJobUpdates (drain): {}", request.dump(2));
    spdlog::debug("Sending status update for job {}: {}", to_string(request["hash"]), to_string(request["status"]));

    auto maybe_reply = m_wsConnection->SyncSend(request.dump());
    if (!maybe_reply) {
      spdlog::error("{}", maybe_reply.error().Message());
    } else if (maybe_reply.value() == "Ok"sv) {
      spdlog::trace("Job update received by server");
    } else {
      spdlog::error("Unexpected server reply: {}", maybe_reply.value());
    }
  }
}

void Worker::MainLoop(std::stop_token stoken, HeartBeat &heartbeat) {
  m_threadsReady.count_down();
  if (m_maxJobs < std::numeric_limits<decltype(m_maxJobs)>::max()) {
    spdlog::debug("Starting worker for {} jobs...", m_maxJobs);
  }

  constexpr auto maxWaitTime = std::chrono::minutes(10);
  auto sleepTime = std::chrono::seconds(1);

  unsigned long int doneJobs = 0;

  auto startTime = std::chrono::system_clock::now();
  auto lastJobFinished = std::chrono::system_clock::now();

  // main loop
  while (!stoken.stop_requested()) {

    // count how many failures we had in the last 30 seconds
    auto now = std::chrono::system_clock::now();
    auto thirtySecondsAgo = now - std::chrono::seconds(30);
    auto failuresInLast30Seconds =
        std::ranges::count_if(m_jobFailures, [thirtySecondsAgo](const auto &p) { return p.first > thirtySecondsAgo; });

    if (failuresInLast30Seconds > 10) {
      spdlog::error("Too many failures in the last 30 seconds. Exiting...");

      // dump all failures in the last 30 seconds
      for (const auto &[time, hash] : m_jobFailures) {
        spdlog::error("Job {} failed at {}", hash, time);
      }

      m_stop_source.request_stop();
    }

    json request;
    request["command"] = "p_claimJob";
    request["pilotUuid"] = boost::uuids::to_string(m_uuid);
    spdlog::trace("{}", request.dump(2));

    auto response = m_wsConnection->SyncSend(request.dump());
    if (!response) {
      spdlog::error("{}", response.error().Message());
      if (!heartbeat.IsAlive()) {
        spdlog::warn("No connection to server and heartbeat is not alive. Exiting...");
        m_stop_source.request_stop();
        continue;
      } else {
        spdlog::warn("No connection to server. Waiting...");
        m_workerState = State::WAIT;
        std::this_thread::sleep_for(std::chrono::seconds(10));
        continue;
      }
    }

    json job;
    try {
      job = json::parse(response.value());
      m_workerState = State::JOB_ACQUIRED;
    } catch (const std::exception &e) {
      spdlog::error("{}", e.what());
      continue;
    }

    if (job.contains("finished")) {
      spdlog::info("Worker: no jobs available. Exiting...");
      m_stop_source.request_stop();
      continue;
    } else if (job.contains("sleep")) {
      sleepTime = std::chrono::minutes(1);
      spdlog::info("Worker: sleeping for {} seconds", sleepTime);
      m_workerState = State::SLEEP;
    } else if (job.contains("error")) {
      // server error reply (e.g. {"error": "unknown pilot"} for a pilot that
      // was reaped while its connection was down): carries no job payload and
      // dereferencing the missing fields below would throw out of this thread,
      // so stop the pilot instead
      spdlog::error("Worker: server rejected the job claim: {}", job.dump());
      m_stop_source.request_stop();
      continue;
    }

    if (!job.empty() && m_workerState == State::JOB_ACQUIRED) {
      spdlog::info("Worker: got a new job");
      spdlog::trace("Job: {}", job.dump(2));

      // prepare a sandbox directory for the job; a malformed payload (e.g. a
      // missing or non-string "hash") or a filesystem error must not throw out
      // of this thread, so the whole preparation is guarded
      fs::path wdPath;
      fs::path shellScriptPath;
      std::ofstream shellScript;
      std::string executable;
      std::vector<std::string> arguments;
      try {
        wdPath = fs::absolute(fs::path{fmt::format("job_{}", std::string(job["hash"]))});
        fs::create_directory(wdPath);

        // make the shell script executable
        shellScriptPath = wdPath / "pilot_task.sh";
        shellScript.open(shellScriptPath.string());
        fs::permissions(shellScriptPath, fs::perms::owner_all | fs::perms::group_read);

        shellScript << "#! /bin/bash\n";

        executable = job["executable"].get<std::string>();
        auto exeArgs = job["exe_args"];

        std::ranges::transform(exeArgs, std::back_inserter(arguments), [](const auto &arg) { return to_string(arg); });
      } catch (const std::exception &e) {
        spdlog::error("Worker: Error preparing the job sandbox: {}", e.what());
        break;
      } catch (...) {
        spdlog::error("Worker: Error preparing the job sandbox");
        break;
      }

      jobSTDIO jobIO;
      if (job.contains("stdout") && job["stdout"] != "")
        jobIO.stdout = fmt::format("{}/{}", wdPath.string(), to_string_view(job["stdout"]));
      if (job.contains("stderr") && job["stderr"] != "")
        jobIO.stderr = fmt::format("{}/{}", wdPath.string(), to_string_view(job["stderr"]));
      if (job.contains("stdin") && job["stdin"] != "")
        jobIO.stdin = fmt::format("{}/{}", wdPath.string(), to_string_view(job["stdin"]));

      // TODO: factorize env preparation in helper function
      if (!job["env"].empty()) {
        EnvInfoType envType = GetEnvType(to_string(job["env"]["type"]));
        switch (envType) {
        case EnvInfoType::Script:
          try {
            if (!job["env"].contains("args")) {
              shellScript << fmt::format(". {}\n", fs::canonical(to_string(job["env"]["file"])).string());
            } else {
              std::vector<std::string> dummy;
              auto scriptArgs = job["env"]["args"];
              std::ranges::transform(scriptArgs, std::back_inserter(dummy),
                                     [](const auto &arg) { return to_string(arg); });
              std::string scriptWithArgs =
                  fmt::format("{} {}\n", fs::canonical(to_string(job["env"]["file"])).string(), fmt::join(dummy, " "));
              shellScript << fmt::format(". {}", scriptWithArgs);
            }
          } catch (const fs::filesystem_error &e) {
            spdlog::error("{}", e.what());
            continue;
          }
          break;
        case EnvInfoType::NONE:
          spdlog::error("Invalid env type {} is not supported", to_string_view(job["env"]["type"]));
        default:
          break;
        }
      }

      // check for inbound file transfers
      if (job.contains("input")) {
        FileTransferQueue ftQueue;
        auto fts = ParseFileTransferRequest(FileTransferType::Inbound, job["input"], wdPath.string());
        for (const auto &ftJob : fts) {
          ftQueue.Add(ftJob);
        }

        UpdateJobStatus(to_string(job["hash"]), to_string(job["task"]), JobStatus::InboundTransfer);

        auto result = ftQueue.Process();
        if (!result) {
          spdlog::error("File transfer process failed: {}", result.error().Message());
          UpdateJobStatus(to_string(job["hash"]), to_string(job["task"]), JobStatus::InboundTransferError);
          m_workerState = State::WAIT;

          // remove temporary sandbox directory
          fs::remove_all(wdPath);

          continue;
        }
        spdlog::trace("Inbound transfers completed");
      }

      spdlog::trace("{} ({}, {}, {})", executable, jobIO.stdin, jobIO.stdout, jobIO.stderr);

      spdlog::info("Worker: Spawning process");
      std::string executableWithArgs;
      if (arguments.empty()) {
        executableWithArgs = fmt::format("{}", executable);
      } else {
        executableWithArgs = fmt::format("{} {}", executable, fmt::join(arguments, " "));
      }
      spdlog::info("Worker:  - {}", executableWithArgs);

      // set the shell to exit as soon as a command fails
      shellScript << "set -e\n";

      // run the executable
      shellScript << fmt::format("{}\n", executableWithArgs);

      // close the script file before execution, or the child will silently fail
      shellScript.close();

      m_workerState = State::RUN;

      std::error_code procError;
      m_jobProcess = bp::child(bp::search_path("sh"), shellScriptPath.filename().string(), bp::std_out > jobIO.stdout,
                               bp::std_err > jobIO.stderr, bp::std_in < jobIO.stdin, bp::start_dir(wdPath.string()),
                               bp::shell, procError);

      // set status to "Running"
      UpdateJobStatus(to_string(job["hash"]), to_string(job["task"]), JobStatus::Running);

      m_jobProcess.wait();

      spdlog::debug("Process exited with code {}", m_jobProcess.exit_code());

      auto dump_file = [](const std::string_view filePath) {
        std::ifstream file(filePath.data());
        if (file.is_open()) {
          std::string line;
          while (std::getline(file, line)) {
            std::cout << line << std::endl;
          }
          file.close();
        }
      };

      JobStatus nextJobStatus;
      if (procError || m_jobProcess.exit_code()) {
        spdlog::error("Worker: Job exited with an error. Dumping stderr:");
        dump_file(jobIO.stderr);
        nextJobStatus = JobStatus::Error;
      } else if (stoken.stop_requested()) {
        spdlog::warn("Worker: Requested termination. Marking job as failed...");
        nextJobStatus = JobStatus::Error;
      } else {
        spdlog::info("Worker: Job done");
        nextJobStatus = JobStatus::Done;
      }

      // check for outbound file transfers
      if (job.contains("output")) {
        FileTransferQueue ftQueue;
        auto fts = ParseFileTransferRequest(FileTransferType::Outbound, job["output"], wdPath.string());
        for (const auto &ftJob : fts) {
          ftQueue.Add(ftJob);
        }

        UpdateJobStatus(to_string(job["hash"]), to_string(job["task"]), JobStatus::OutboundTransfer);

        // Call the Process method and check the return value
        auto result = ftQueue.Process();
        if (!result) {
          spdlog::error("File transfer process failed: {}", result.error().Message());
          nextJobStatus = JobStatus::OutboundTransferError;
        } else {
          spdlog::trace("Outbound transfers completed");
        }
      }

      UpdateJobStatus(to_string(job["hash"]), to_string(job["task"]), nextJobStatus);

      // remove temporary sandbox directory
      fs::remove_all(wdPath);

      lastJobFinished = std::chrono::system_clock::now();
      auto delta = lastJobFinished - startTime;

      if (++doneJobs == m_maxJobs || std::chrono::duration_cast<decltype(m_maxTime)>(delta) > m_maxTime) {
        spdlog::info("Worker: done with {} jobs or {} elapsed time. Exiting...", doneJobs, m_maxTime);
        m_stop_source.request_stop();
      }

    } else if (!stoken.stop_requested()) {
      std::this_thread::sleep_for(sleepTime);

      auto delta = std::chrono::system_clock::now() - lastJobFinished;
      if (delta > maxWaitTime) {
        spdlog::trace("Worker: no jobs for {:%M:%S}... Exiting now.",
                      std::chrono::duration_cast<std::chrono::seconds>(maxWaitTime));
        m_stop_source.request_stop();
      } else {
        spdlog::trace("Worker: no jobs, been waiting for {:%M:%S}...",
                      std::chrono::duration_cast<std::chrono::seconds>(delta));
        continue;
      }
    }
  }
}

Worker::EnvInfoType Worker::GetEnvType(const std::string &envName) {
  auto it = std::find_if(begin(m_envInfoNames), end(m_envInfoNames),
                         [&envName](const auto &_pair) { return _pair.second == envName; });

  if (it == end(m_envInfoNames))
    return EnvInfoType::NONE;

  return it->first;
}

std::vector<FileTransferInfo> Worker::ParseFileTransferRequest(FileTransferType type, json request,
                                                               std::string_view currentPath) {
  std::vector<FileTransferInfo> result;

  if (request.is_array()) {
    // We have an array: this means output depends on the pilot tag
    auto tmpIt = std::find_if(request.begin(), request.end(), [this](const json &element) {
      return std::any_of(begin(m_config.tags), end(m_config.tags),
                         [&element](const auto &tag) { return tag == element["tag"].get<std::string>(); });
    });

    // if there is a tag matching this pilot we parse the associated request
    if (tmpIt != request.end()) {
      request = *tmpIt;
    } else {
      throw std::runtime_error(fmt::format("No output tag matches this pilot tags ({})", m_config.tags));
    }
  }

  if (!request.contains("files")) {
    throw std::domain_error(R"(No "files" field present in file transfer request.)");
  }

  constexpr static std::array requiredFields{"file"sv, "protocol"sv};
  std::vector<std::string_view> additionalFields;
  switch (type) {
  case FileTransferType::Inbound:
    additionalFields = {"source"};
    break;
  case FileTransferType::Outbound:
    additionalFields = {"destination"};
    break;
  }

  for (const auto &doc : request["files"]) {
    for (const auto field : requiredFields) {
      if (!doc.contains(field)) {
        spdlog::error("Missing file transfer field: \"{}\"", field);
        continue;
      }
    }

    for (const auto &field : additionalFields) {
      if (!doc.contains(field)) {
        spdlog::error("Missing file transfer field: \"{}\"", field);
        continue;
      }
    }

    std::string fileName = to_string(doc["file"]);
    bool hasWildcard = fileName.find("*") != std::string::npos;
    if (hasWildcard)
      FileTransferQueue::ProcessWildcards(fileName);

    auto protocol = magic_enum::enum_cast<FileTransferProtocol>(doc["protocol"].get<std::string_view>());
    if (!protocol.has_value()) {
      spdlog::error("Invalid file transfer protocol: {}", to_string_view(doc["protocol"]));
    }

    std::string remotePath =
        type == FileTransferType::Inbound ? to_string(doc["source"]) : to_string(doc["destination"]);

    FileTransferInfo ftInfo{type, protocol.value(), fileName, remotePath, std::string{currentPath}};
    if (hasWildcard) {
      for (const auto &expFile : FileTransferQueue::ExpandWildcard(ftInfo)) {
        result.push_back(FileTransferInfo{type, protocol.value(), expFile, remotePath, std::string{currentPath}});
      }
    } else {
      result.push_back(ftInfo);
    }
  }

  return result;
}

} // namespace PMS::Pilot
