#include <chrono>
#include <mutex>
#include <utility>

#include <spdlog/fmt/bundled/format.h>
#include <spdlog/spdlog.h>

#include "pilot/client/Connection.h"

namespace PMS::Pilot {

Connection::Connection(std::shared_ptr<WSclient> endpoint, std::string_view uri, std::stop_token token)
    : Connection{no_connect, std::move(endpoint), uri, token} {
  Connect();
}

Connection::Connection(no_connect_t, std::shared_ptr<WSclient> endpoint, std::string_view uri, std::stop_token token)
    : m_uri{uri}, m_endpoint{std::move(endpoint)}, m_connection{nullptr}, m_stop_token{token} {}

Connection::~Connection() {
  if (m_has_real_connection) {
    Close();
  }
}

ErrorOr<void> Connection::Connect() {

  // A failed connection is recoverable: reset to Idle so we can retry.
  // Without this, State::Failed is terminal and the pilot never reconnects.
  if (state() == State::Failed) {
    set_state(State::Idle);
    m_connection.reset();
  }

  if (state() != State::Idle && state() != State::Closed) {
    return {};
  }

  set_state(State::Connecting);

  std::error_code ec;
  m_connection = m_endpoint->get_connection(std::string{m_uri}, ec);

  m_connection->set_open_handler([this](auto &&PH1) { on_open(m_endpoint.get(), std::forward<decltype(PH1)>(PH1)); });
  m_connection->set_fail_handler([this](auto &&PH1) { on_fail(m_endpoint.get(), std::forward<decltype(PH1)>(PH1)); });
  m_connection->set_close_handler([this](auto &&PH1) { on_close(m_endpoint.get(), std::forward<decltype(PH1)>(PH1)); });
  m_connection->set_message_handler([this](auto &&PH1, auto &&PH2) {
    on_message(std::forward<decltype(PH1)>(PH1), std::forward<decltype(PH2)>(PH2));
  });

#ifdef DEBUG_WEBSOCKETS
  m_endpoint->set_access_channels(websocketpp::log::alevel::all);
  m_endpoint->clear_access_channels(websocketpp::log::alevel::frame_payload);
  m_endpoint->set_error_channels(websocketpp::log::alevel::all);
#endif

  // manually increase open and close timeout
  m_endpoint->set_open_handshake_timeout(60000l);
  m_endpoint->set_close_handshake_timeout(60000l);

  spdlog::debug("Connecting...");
  m_connection_result = Result::Pending;
  m_endpoint->connect(m_connection);
  std::unique_lock<std::mutex> lk(cv_m);
  bool connected = cv.wait_for(lk, std::chrono::seconds(60), [this]() {
    return m_connection_result != Result::Pending || m_stop_token.stop_requested();
  });

  if (m_stop_token.stop_requested()) {
    return make_error(std::errc::operation_canceled, "connection interrupted by shutdown");
  }
  // The wait predicate wakes on any non-Pending result, including Failed.
  // Check explicitly that the connection actually opened.
  if (!connected || m_connection_result != Result::Open) {
    set_state(State::Failed);
    return make_error(std::errc::not_connected, "connection failed");
  }

  return {};
}

void Connection::Close() {
  if (state() != State::Open) {
    return;
  }

  set_state(State::Closing);

  std::error_code ec;
  m_message_reply.TryCompleteError();
  m_endpoint->close(get_hdl(), websocketpp::close::status::normal, "", ec);
  if (ec) {
    spdlog::error("{}", ec.message());
    return;
  }
  std::unique_lock<std::mutex> lk(cv_m);
  bool disconnected = cv.wait_for(lk, std::chrono::seconds(60), [this]() {
    return m_connection_result == Result::Close || m_connection_result == Result::Failed ||
           m_stop_token.stop_requested();
  });
  if (!disconnected) {
    spdlog::error("timed out waiting for connection close");
  }

  set_state(State::Closed);
}

void Connection::on_open([[maybe_unused]] WSclient *c, [[maybe_unused]] websocketpp::connection_hdl hdl) {
  spdlog::info("Connection established");

  m_has_real_connection = true;
  set_state(State::Open);

  std::lock_guard<std::mutex> lk(cv_m);
  m_connection_result = Result::Open;
  cv.notify_all();
}

void Connection::on_fail(WSclient *c, websocketpp::connection_hdl hdl) {
  spdlog::error("Connection failed: {}", m_error_reason);

  m_message_reply.TryCompleteError();

  {
    std::lock_guard<std::mutex> lk(cv_m);
    m_connection_result = Result::Failed;
    cv.notify_all();
  }

  WSclient::connection_ptr con = c->get_con_from_hdl(std::move(hdl));
  m_error_reason = con->get_ec().message();

  set_state(State::Failed);
}

void Connection::on_close(WSclient *c, websocketpp::connection_hdl hdl) {
  spdlog::warn("Connection closed");

  m_message_reply.TryCompleteError();

  {
    std::lock_guard<std::mutex> lk(cv_m);
    m_connection_result = Result::Close;
    cv.notify_all();
  }

  WSclient::connection_ptr con = c->get_con_from_hdl(std::move(hdl));
  spdlog::trace("close code: {} ({}), close reason: {}", con->get_remote_close_code(),
                websocketpp::close::status::get_string(con->get_remote_close_code()), con->get_remote_close_reason());

  set_state(State::Closed);
}

void Connection::on_message(websocketpp::connection_hdl, WSclient::message_ptr msg) {
  if (m_message_reply.State() != RequestState::InFlight) {
    spdlog::trace("Received unsolicited message: {}", msg->get_payload());
    return;
  }

  m_message_reply.TryCompleteSuccess(std::string{msg->get_payload()});
}

stdexec::sender auto Connection::SenderSend(std::string_view message) {
  return stdexec::on(m_thread_pool.get_scheduler(),
                     stdexec::just(message) | stdexec::then([this](std::string_view msg) -> ErrorOr<std::string> {
                       std::lock_guard<std::mutex> slk(m_sendMutex);

                       m_message_reply.Activate();
                       auto message_future = m_message_reply.Future();

                       // Reconnect if the connection is closed, closing, or failed.
                       // State::Failed was previously terminal, causing the pilot to
                       // zombie-loop on "invalid state" instead of retrying.
                       if (state() == State::Closed || state() == State::Closing || state() == State::Failed) {
                         TRY(Connect());
                       }

                       if (!m_connection) {
                         return make_error(std::errc::not_connected, "Connection is not established");
                       }

                       std::error_code ec;
                       m_endpoint->send(get_hdl(), std::string{msg}, websocketpp::frame::opcode::text, ec);
                       if (ec) {
                         return make_error(ec, ec.message());
                       }

                       if (m_stop_token.stop_requested()) {
                         spdlog::warn("Stop requested while sending a message, we bail out");
                         return make_error(std::errc::operation_canceled, "shutdown while sending message");
                       }

                       try {
                         while (!m_stop_token.stop_requested()) {
                           std::future_status status = message_future.wait_for(std::chrono::seconds(5));
                           if (status == std::future_status::ready) {
                             return message_future.get();
                           }
                           if (status == std::future_status::timeout) {
                             continue;
                           }
                         }
                         spdlog::warn("Stop requested while waiting for reply, bailing out");
                         return make_error(std::errc::operation_canceled, "shutdown while waiting for reply");
                       } catch (const FailedConnectionException &e) {
                         return make_error(std::make_error_code(std::errc::connection_reset), e.what());
                       } catch (const std::future_error &e) {
                         return make_error(std::make_error_code(std::errc::device_or_resource_busy), e.what());
                       } catch (const std::exception &e) {
                         return make_error(std::make_error_code(std::errc::io_error), e.what());
                       }
                     }));
}

ErrorOr<std::string> Connection::SyncSend(std::string_view message) {
  if (m_stop_token.stop_requested()) {
    spdlog::warn("Stop requested while sending a message, we bail out");
    return make_error(std::errc::operation_canceled, "shutdown while sending message");
  }

  auto result = stdexec::sync_wait(SenderSend(message));
  if (!result || !std::get<0>(*result).has_value()) {
    return std::unexpected(std::get<0>(*result).error());
  }
  return std::get<0>(*result).value();
}

Async<ErrorOr<std::string>> Connection::AsyncSend(std::string_view message) { co_return co_await SenderSend(message); }

void Connection::MessageReply::Activate() {
  std::lock_guard lock(m_promise_mutex);

  m_request_state = RequestState::InFlight;
  std::promise<std::string>{}.swap(m_promise);
}

void Connection::MessageReply::TryCompleteSuccess(std::string_view message) {
  std::lock_guard lock(m_promise_mutex);

  if (m_request_state != RequestState::InFlight) {
    return;
  }

  m_request_state = RequestState::Completed;
  m_promise.set_value(std::string{message});
}

void Connection::MessageReply::TryCompleteError() {
  std::lock_guard lock(m_promise_mutex);

  if (m_request_state != RequestState::InFlight) {
    return;
  }

  m_request_state = RequestState::Error;
  m_promise.set_exception(
      std::make_exception_ptr(FailedConnectionException(fmt::format("Connection close while sending a message"))));
}

void Connection::MessageReply::Complete() {
  std::lock_guard lock(m_promise_mutex);

  if (m_request_state != RequestState::InFlight) {
    return;
  }

  m_request_state = RequestState::Completed;
}

Connection::RequestState Connection::MessageReply::State() {
  std::lock_guard lock(m_promise_mutex);

  return m_request_state;
}

Connection::State Connection::state() const {
  std::lock_guard lock{m_state_mutex};
  return m_state;
}

void Connection::set_state(State new_state) {
  std::lock_guard lock{m_state_mutex};
  m_state = new_state;
}
} // namespace PMS::Pilot
