//
// Created by Valerio Formato on 15/12/21.
//

#ifndef PMS_UTILS_H
#define PMS_UTILS_H

#include <charconv>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <stop_token>
#include <string_view>
#include <type_traits>

#include <spdlog/fmt/bundled/format.h>

#include "Types/Error.h"

namespace std {
#ifndef __cpp_lib_remove_cvref
template <class T> struct remove_cvref { using type = std::remove_cv_t<std::remove_reference_t<T>>; };
template <class T> using remove_cvref_t = typename remove_cvref<T>::type;
#endif

#ifndef __cpp_lib_to_underlying
template <class Enum> constexpr std::underlying_type_t<Enum> to_underlying(Enum e) noexcept {
  return static_cast<std::underlying_type_t<Enum>>(e);
}
#endif

} // namespace std

#define TODO(message)                                                                                                  \
  {                                                                                                                    \
    const auto loc = std::source_location::current();                                                                  \
    spdlog::error("TODO reached in {}:{} ({}): {}", loc.file_name(), loc.line(), loc.function_name(), message);        \
    assert(false);                                                                                                     \
  };

// adapted from https://github.com/SerenityOS/serenity/blob/master/AK/Try.h
// FIXME: At some point we should use the AK implementation or at least make this one more robust
#define TRY(expression)                                                                                                \
  ({                                                                                                                   \
    auto &&_temporary_result = (expression);                                                                           \
    static_assert(!std::is_lvalue_reference_v<std::remove_cvref_t<decltype(_temporary_result)>::value_type>,           \
                  "Do not return a reference from a fallible expression");                                             \
    if (!_temporary_result.has_value()) [[unlikely]]                                                                   \
      return std::unexpected(_temporary_result.error());                                                               \
    std::forward<decltype(_temporary_result)>(_temporary_result).value();                                              \
  })

// CO_TRY is identical to TRY but uses co_return for use inside coroutines.
// NOTE: co_await cannot appear inside a GNU statement expression, so co_await must be on a separate
// line before CO_TRY: `auto r = co_await expr; auto val = CO_TRY(r);`
#define CO_TRY(expression)                                                                                             \
  ({                                                                                                                   \
    auto &&_temporary_result = (expression);                                                                           \
    static_assert(!std::is_lvalue_reference_v<std::remove_cvref_t<decltype(_temporary_result)>::value_type>,           \
                  "Do not return a reference from a fallible expression");                                             \
    if (!_temporary_result.has_value()) [[unlikely]]                                                                   \
      co_return std::unexpected(_temporary_result.error());                                                            \
    std::forward<decltype(_temporary_result)>(_temporary_result).value();                                              \
  })

#define TRY_MOVE(expression)                                                                                           \
  ({                                                                                                                   \
    auto &&_temporary_result = (expression);                                                                           \
    static_assert(!std::is_lvalue_reference_v<std::remove_cvref_t<decltype(_temporary_result)>::value_type>,           \
                  "Do not return a reference from a fallible expression");                                             \
    if (!_temporary_result.has_value()) [[unlikely]]                                                                   \
      return std::unexpected(_temporary_result.error());                                                               \
    std::move(_temporary_result.value());                                                                              \
  })

#define TRY_REPEATED(expression, max_tries)                                                                            \
  ({                                                                                                                   \
    std::remove_cvref_t<decltype(max_tries)> tries{0};                                                                 \
    auto &&_temporary_result = (expression);                                                                           \
    static_assert(!std::is_lvalue_reference_v<std::remove_cvref_t<decltype(_temporary_result)>::value_type>,           \
                  "Do not return a reference from a fallible expression");                                             \
    while (!_temporary_result.has_value() && tries < max_tries) {                                                      \
      _temporary_result = (expression);                                                                                \
      ++tries;                                                                                                         \
    }                                                                                                                  \
    if (!_temporary_result.has_value()) [[unlikely]]                                                                   \
      return _temporary_result;                                                                                        \
    _temporary_result.value();                                                                                         \
  })

namespace PMS::Utils {
template <class... Ts> struct overloaded : Ts... { using Ts::operator()...; };
template <class... Ts> overloaded(Ts...) -> overloaded<Ts...>;

// Like std::this_thread::sleep_for, but returns at once on a stop request
template <class Rep, class Period>
void InterruptibleSleepFor(std::chrono::duration<Rep, Period> duration, const std::stop_token &stoken) {
  std::mutex mutex;
  std::unique_lock lock{mutex};
  std::condition_variable_any{}.wait_for(lock, stoken, duration, [] { return false; });
}

// NOTE: the DBs store times as milliseconds since epoch. Use these two only when reading from or writing to a DB
inline uint64_t ToMillisSinceEpoch(std::chrono::system_clock::time_point time) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(time.time_since_epoch()).count();
}

inline std::chrono::system_clock::time_point FromMillisSinceEpoch(uint64_t millis) {
  return std::chrono::system_clock::time_point{std::chrono::milliseconds{millis}};
}

inline uint64_t CurrentTimeToMillisSinceEpoch() { return ToMillisSinceEpoch(std::chrono::system_clock::now()); }

inline std::vector<std::string_view> TokenizeString(const std::string_view str, const char delimiter) {
  std::vector<std::string_view> tokens;
  size_t start = 0;
  size_t end = str.find(delimiter);

  while (end != std::string_view::npos) {
    tokens.emplace_back(str.substr(start, end - start));
    start = end + 1;
    end = str.find(delimiter, start);
  }

  tokens.emplace_back(str.substr(start));
  return tokens;
}

inline std::vector<std::string> TokenizeString(const std::string str, const char delimiter) {
  std::vector<std::string> tokens;
  size_t start = 0;
  size_t end = str.find(delimiter);

  while (end != std::string::npos) {
    tokens.emplace_back(str.substr(start, end - start));
    start = end + 1;
    end = str.find(delimiter, start);
  }

  tokens.emplace_back(str.substr(start));
  return tokens;
}

inline std::chrono::seconds ParseTimeString(const std::string_view tString) {
  static constexpr std::string_view digits = "0123456789";
  std::chrono::seconds result{};

  size_t startPos = 0;
  auto tokenPos = tString.find_first_not_of(digits, startPos);
  if (tokenPos == std::string_view::npos) {
    throw(std::runtime_error(fmt::format("{} is not a valid time string", tString)));
  }

  while (tokenPos != std::string_view::npos) {
    unsigned int timeVal = 0;
    auto [ptr, ec] = std::from_chars(std::next(begin(tString), startPos), std::next(begin(tString), tokenPos), timeVal);

    if (ptr == std::next(begin(tString), startPos)) {
      throw(std::runtime_error(fmt::format("{} is not a valid time string", ptr)));
    }

    switch (tString[tokenPos]) {
    case 's':
      result += std::chrono::seconds{timeVal};
      break;
    case 'm':
      result += std::chrono::minutes{timeVal};
      break;
    case 'h':
      result += std::chrono::hours{timeVal};
      break;
    case 'd':
      result += std::chrono::hours{24 * timeVal};
      break;
    default:
      throw(std::runtime_error(fmt::format("Invalid time duration: {}", tString[tokenPos])));
    }

    startPos = tokenPos + 1;
    tokenPos = tString.find_first_not_of(digits, startPos);
  }

  return result;
}
} // namespace PMS::Utils

#endif // PMS_UTILS_H
