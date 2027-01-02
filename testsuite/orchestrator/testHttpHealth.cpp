// c++ headers
#include <array>
#include <chrono>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

// external dependencies
#include <boost/asio.hpp>
#include <catch2/catch_test_macros.hpp>
#include <nlohmann/json.hpp>

// our headers
#include "common/Job.h"
#include "orchestrator/IDirector.h"
#include "orchestrator/Server.h"

using json = nlohmann::json;
using namespace PMS;
using namespace PMS::Orchestrator;
using namespace std::chrono_literals;

namespace {

class NoopDirector : public IDirector {
public:
  OperationResult ValidateTaskToken(std::string_view, std::string_view) const override {
    return OperationResult::Success;
  }

  OperationResult AddNewJob(const json &) override { return OperationResult::Success; }
  OperationResult AddNewJob(json &&) override { return OperationResult::Success; }

  Async<ErrorOr<json>> PilotClaimJob(std::string_view) override { co_return ErrorOr<json>{json::object()}; }
  Async<ErrorOr<void>> UpdateJobStatus(std::string_view, std::string_view, std::string_view, JobStatus) override {
    co_return ErrorOr<void>{};
  }
  Async<ErrorOr<NewPilotResult>> RegisterNewPilot(std::string_view, std::string_view,
                                                  const std::vector<std::pair<std::string, std::string>> &,
                                                  const std::vector<std::string> &, const json &) override {
    co_return ErrorOr<NewPilotResult>{NewPilotResult{OperationResult::Success, {}, {}}};
  }
  ErrorOr<void> UpdateHeartBeat(std::string_view) override { return ErrorOr<void>{}; }
  Async<ErrorOr<void>> DeleteHeartBeat(std::string_view) override { co_return ErrorOr<void>{}; }
  Async<ErrorOr<void>> AddTaskDependency(const std::string &, const std::string &) override {
    co_return ErrorOr<void>{};
  }
  Async<ErrorOr<std::string>> CreateTask(const std::string &) override {
    co_return ErrorOr<std::string>{std::string{"mock-token"}};
  }
  Async<ErrorOr<void>> ClearTask(const std::string &, bool) override { co_return ErrorOr<void>{}; }
  Async<ErrorOr<std::string>> Summary(const std::string &) override {
    co_return ErrorOr<std::string>{std::string{"[]"}};
  }
  Async<ErrorOr<std::string>> QueryBackDB(QueryOperation, const json &, const json &) override {
    co_return ErrorOr<std::string>{std::string{R"({"result":[]})"}};
  }
  Async<ErrorOr<std::string>> QueryFrontDB(DBCollection, const json &, const json &) override {
    co_return ErrorOr<std::string>{std::string{R"({"result":[]})"}};
  }
  Async<ErrorOr<void>> ResetFailedJobs(std::string_view) override { co_return ErrorOr<void>{}; }
  Async<ErrorOr<std::size_t>> RetryJobs(std::string_view task) override {
    if (task != "t1")
      co_return make_error(std::errc::invalid_argument, "no such task");
    co_return std::size_t{7};
  }
  Async<ErrorOr<void>> RemoveSilentPilot(std::string_view) override { co_return ErrorOr<void>{}; }
  Async<ErrorOr<std::size_t>> StopPilot(std::string_view) override { co_return std::size_t{0}; }
  Async<ErrorOr<std::size_t>> StopTaskPilots(std::string_view) override { co_return std::size_t{0}; }
  Async<ErrorOr<void>> RecordAdminAction(const AdminAction &) override { co_return ErrorOr<void>{}; }
};

struct HttpResponse {
  unsigned int status;
  std::string body;
};

bool port_is_available(unsigned short port) {
  boost::asio::io_context context;
  boost::asio::ip::tcp::acceptor acceptor{context};
  boost::system::error_code error;
  acceptor.open(boost::asio::ip::tcp::v4(), error);
  if (error)
    return false;
  acceptor.bind({boost::asio::ip::tcp::v4(), port}, error);
  return !error;
}

// two for users and pilots, one for admin commands
unsigned short find_adjacent_ports() {
  for (unsigned int port = 30000; port < 60000; port += 3) {
    if (port_is_available(static_cast<unsigned short>(port)) &&
        port_is_available(static_cast<unsigned short>(port + 1)) &&
        port_is_available(static_cast<unsigned short>(port + 2))) {
      return static_cast<unsigned short>(port);
    }
  }
  throw std::runtime_error{"Could not find three adjacent ports for Server test"};
}

HttpResponse request(unsigned short port, std::string_view method, std::string_view resource,
                     std::string_view body = {}) {
  boost::asio::io_context context;
  boost::asio::ip::tcp::socket socket{context};
  socket.connect({boost::asio::ip::make_address("127.0.0.1"), port});

  auto request =
      std::string{method} + " " + std::string{resource} + " HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n";
  if (!body.empty())
    request += "Content-Length: " + std::to_string(body.size()) + "\r\n";
  request += "\r\n" + std::string{body};
  boost::asio::write(socket, boost::asio::buffer(request));

  boost::system::error_code error;
  std::string raw;
  for (std::array<char, 1024> buffer{};;) {
    const auto bytes = socket.read_some(boost::asio::buffer(buffer), error);
    raw.append(buffer.data(), bytes);
    if (error == boost::asio::error::eof)
      break;
    if (error)
      throw boost::system::system_error{error};
  }

  const auto status_start = raw.find(' ') + 1;
  const auto status_end = raw.find(' ', status_start);
  const auto body_start = raw.find("\r\n\r\n");
  if (status_start == std::string::npos || status_end == std::string::npos || body_start == std::string::npos)
    throw std::runtime_error{"Malformed HTTP response"};

  return {
      .status = static_cast<unsigned int>(std::stoul(raw.substr(status_start, status_end - status_start))),
      .body = raw.substr(body_start + 4),
  };
}

HttpResponse get(unsigned short port, std::string_view resource) { return request(port, "GET", resource); }

class RunningServer {
public:
  explicit RunningServer(bool withAdmin = false)
      : m_port{find_adjacent_ports()}, m_adminPort{static_cast<unsigned short>(m_port + 2)},
        m_server{m_port, std::make_shared<NoopDirector>(), 1, withAdmin ? m_adminPort : 0u}, m_thread{[this] {
          m_server.Start();
        }} {
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (std::chrono::steady_clock::now() < deadline) {
      try {
        static_cast<void>(::get(m_port, "/startup-check"));
        return;
      } catch (const boost::system::system_error &) {
        std::this_thread::sleep_for(10ms);
      }
    }

    m_server.Stop();
    m_thread.join();
    throw std::runtime_error{"Server did not start before test timeout"};
  }

  ~RunningServer() {
    m_server.Stop();
    if (m_thread.joinable())
      m_thread.join();
  }

  RunningServer(const RunningServer &) = delete;
  RunningServer &operator=(const RunningServer &) = delete;

  HttpResponse get(std::string_view resource) const { return ::get(m_port, resource); }
  HttpResponse post(unsigned int offset, std::string_view resource, std::string_view body) const {
    return ::request(static_cast<unsigned short>(m_port + offset), "POST", resource, body);
  }
  unsigned short admin_port() const { return m_adminPort; }

private:
  unsigned short m_port;
  unsigned short m_adminPort;
  Server m_server;
  std::thread m_thread;
};

} // namespace

SCENARIO("Server exposes an HTTP liveness endpoint", "[Server][HttpHealth]") {
  RunningServer server;

  WHEN("Kubernetes sends a plain HTTP request to /healthz") {
    const auto response = server.get("/healthz");

    THEN("the server reports that it is alive") {
      REQUIRE(response.status == 200);
      REQUIRE(response.body == "OK");
    }
  }
}

SCENARIO("Server rejects unknown plain HTTP resources", "[Server][HttpHealth]") {
  RunningServer server;

  WHEN("a plain HTTP request targets an unrelated resource") {
    const auto response = server.get("/not-a-health-endpoint");

    THEN("the resource is not reported as healthy") { REQUIRE(response.status == 404); }
  }
}

SCENARIO("Server accepts admin commands on the admin port only", "[Server][Admin]") {
  static constexpr auto retry = R"({"command": "retryJobs", "task": "t1", "user": "anna"})";
  static constexpr auto stop = R"({"command": "stopPilot", "pilotUuid": "uuid-1", "user": "anna"})";

  GIVEN("a server with an admin port") {
    RunningServer server{true};

    THEN("a command is run and answered") {
      const auto response = server.post(2, "/admin", retry);
      REQUIRE(response.status == 200);
      REQUIRE(json::parse(response.body) == json{{"succeeded", true}, {"message", "7 jobs back in the queue"}});
    }

    THEN("a command that fails says so") {
      const auto response = server.post(2, "/admin", R"({"command": "retryJobs", "task": "t2", "user": "anna"})");
      REQUIRE(response.status == 400);
      REQUIRE(json::parse(response.body)["succeeded"] == false);
    }

    THEN("anything else is refused") {
      REQUIRE(server.post(2, "/admin", "not json").status == 400);
      REQUIRE(server.post(2, "/admin", R"({"command": "retryJobs", "task": "t1"})").status == 400);
      REQUIRE(server.post(2, "/admin", R"({"command": "retryJobs", "task": {"$ne": ""}, "user": "anna"})").status ==
              400);
      REQUIRE(server.post(2, "/other", retry).status == 404);
      REQUIRE(get(server.admin_port(), "/admin").status == 404);
    }

    THEN("the public ports do not know the command") {
      REQUIRE(server.post(0, "/admin", retry).status == 404);
      REQUIRE(server.post(1, "/admin", retry).status == 404);
      // stopping a pilot must not be reachable by anyone who can talk to the user or pilot ports
      REQUIRE(server.post(0, "/admin", stop).status == 404);
      REQUIRE(server.post(1, "/admin", stop).status == 404);
    }

    THEN("a pilot can be stopped on the admin port") {
      const auto response = server.post(2, "/admin", stop);
      REQUIRE(response.status == 200);
      REQUIRE(json::parse(response.body)["succeeded"] == true);
    }

    THEN("a client that leaves early does no harm") {
      for (int i = 0; i < 20; ++i) {
        boost::asio::io_context context;
        boost::asio::ip::tcp::socket socket{context};
        socket.connect({boost::asio::ip::make_address("127.0.0.1"), server.admin_port()});
        const auto message =
            "POST /admin HTTP/1.1\r\nHost: x\r\nContent-Length: " + std::to_string(std::string_view{retry}.size()) +
            "\r\n\r\n" + retry;
        boost::asio::write(socket, boost::asio::buffer(message));
        socket.set_option(boost::asio::socket_base::linger{true, 0});
      }
      REQUIRE(server.post(2, "/admin", retry).status == 200);
    }
  }

  GIVEN("a server without an admin port") {
    RunningServer server;
    THEN("nothing listens there") {
      REQUIRE_THROWS_AS(get(server.admin_port(), "/admin"), boost::system::system_error);
    }
  }
}
