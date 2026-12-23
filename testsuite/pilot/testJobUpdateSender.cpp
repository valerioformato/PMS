#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "pilot/JobUpdateSender.h"

using namespace PMS;
using namespace PMS::Pilot;
using namespace std::chrono_literals;

namespace {

// Stands in for the orchestrator: can be down, and remembers what it received.
struct FakeOrchestrator {
  std::atomic_bool up{true};
  std::atomic_uint attempts{0};
  std::string reply{"Ok"};

  ErrorOr<std::string> Send(std::string_view message) {
    ++attempts;
    if (!up)
      return make_error(std::errc::not_connected, "connection failed");
    std::lock_guard lock{m_mutex};
    const auto update = json::parse(message);
    m_received.push_back(update["hash"].get<std::string>() + " " + update["status"].get<std::string>());
    return reply;
  }

  std::vector<std::string> Received() {
    std::lock_guard lock{m_mutex};
    return m_received;
  }

private:
  std::mutex m_mutex;
  std::vector<std::string> m_received;
};

json MakeUpdate(std::string_view hash, std::string_view status) { return {{"hash", hash}, {"status", status}}; }

template <typename Condition> bool WaitFor(Condition condition) {
  for (int i = 0; i < 1000 && !condition(); ++i)
    std::this_thread::sleep_for(5ms);
  return condition();
}

constexpr JobUpdateSender::Options fastOptions{.pollInterval = 1ms, .retryDelay = 5ms, .stopGracePeriod = 10s};

} // namespace

SCENARIO("JobUpdateSender: updates survive an orchestrator outage", "[pilot][JobUpdateSender]") {
  FakeOrchestrator orchestrator;
  std::atomic_uint refused{0};
  JobUpdateSender sender{[&](std::string_view message) { return orchestrator.Send(message); }, [&]() { ++refused; },
                         fastOptions};
  const std::vector<std::string> expected{"job-1 Done", "job-2 Running", "job-2 Done"};

  GIVEN("updates queued while the orchestrator is down") {
    orchestrator.up = false;
    std::jthread thread{[&](std::stop_token stoken) { sender.Run(stoken); }};
    sender.Push(MakeUpdate("job-1", "Done"));
    sender.Push(MakeUpdate("job-2", "Running"));
    sender.Push(MakeUpdate("job-2", "Done"));
    REQUIRE(WaitFor([&]() { return orchestrator.attempts >= 3; }));
    REQUIRE(orchestrator.Received().empty());

    WHEN("the orchestrator comes back") {
      orchestrator.up = true;

      THEN("every update arrives once and in order") {
        REQUIRE(WaitFor([&]() { return orchestrator.Received().size() == 3; }));
        thread.request_stop();
        thread.join();
        REQUIRE(orchestrator.Received() == expected);
        REQUIRE(refused == 0);
      }
    }

    WHEN("the pilot is asked to stop before the orchestrator comes back") {
      thread.request_stop();
      const auto attempts = orchestrator.attempts.load();
      REQUIRE(WaitFor([&]() { return orchestrator.attempts > attempts + 1; }));
      orchestrator.up = true;

      THEN("the updates are still delivered before the sender returns") {
        thread.join();
        REQUIRE(orchestrator.Received() == expected);
      }
    }
  }
}

SCENARIO("JobUpdateSender: a stopping pilot does not wait forever", "[pilot][JobUpdateSender]") {
  FakeOrchestrator orchestrator;
  auto options = fastOptions;
  options.stopGracePeriod = 50ms;
  JobUpdateSender sender{[&](std::string_view message) { return orchestrator.Send(message); }, []() {}, options};

  GIVEN("an orchestrator that never comes back") {
    orchestrator.up = false;
    sender.Push(MakeUpdate("job-1", "Done"));
    sender.Push(MakeUpdate("job-2", "Done"));
    std::stop_source stop;
    stop.request_stop();

    WHEN("the sender runs after a stop request") {
      const auto start = std::chrono::steady_clock::now();
      sender.Run(stop.get_token());

      THEN("it returns after the grace period, not before") {
        const auto elapsed = std::chrono::steady_clock::now() - start;
        REQUIRE(elapsed >= 50ms);
        REQUIRE(elapsed < 5s);
        REQUIRE(orchestrator.attempts > 1);
        REQUIRE(orchestrator.Received().empty());
      }
    }
  }
}

SCENARIO("JobUpdateSender: a refused update is not sent again", "[pilot][JobUpdateSender]") {
  FakeOrchestrator orchestrator;
  orchestrator.reply = "Pilot p is not allowed to work on task t";
  std::stop_source stop;
  unsigned int refused = 0;
  JobUpdateSender sender{[&](std::string_view message) { return orchestrator.Send(message); },
                         [&]() {
                           ++refused;
                           stop.request_stop();
                         },
                         fastOptions};

  GIVEN("an orchestrator that refuses the update") {
    sender.Push(MakeUpdate("job-1", "Done"));

    WHEN("the sender runs") {
      sender.Run(stop.get_token());

      THEN("it is sent once and the pilot is told") {
        REQUIRE(orchestrator.attempts == 1);
        REQUIRE(refused == 1);
      }
    }
  }
}
