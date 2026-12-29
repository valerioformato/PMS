#ifndef PMS_PILOT_JOBPROCESS_H
#define PMS_PILOT_JOBPROCESS_H

// c++ headers
#include <chrono>
#include <stop_token>

// external headers
#include <boost/version.hpp>
#include <unistd.h>
#if BOOST_VERSION < 108800
#include <boost/process.hpp>
#include <boost/process/extend.hpp>
namespace bp = boost::process;
#else
#include <boost/process/v1/child.hpp>
#include <boost/process/v1/extend.hpp>
#include <boost/process/v1/io.hpp>
#include <boost/process/v1/pipe.hpp>
#include <boost/process/v1/search_path.hpp>
#include <boost/process/v1/start_dir.hpp>
namespace bp = boost::process::v1;
#endif

namespace PMS::Pilot {

// Launch option: puts the job in a process group of its own, so that it can be stopped together with all the programs
// it has started.
struct OwnProcessGroup : bp::extend::handler {
  template <class Executor> void on_exec_setup(Executor &) const { ::setpgid(0, 0); }
};

enum class JobOutcome { Finished, Interrupted };

// Waits until the job ends. On a stop request the whole process group of the job is asked to terminate, and killed if
// it is still there after killDelay. The job must have been launched with OwnProcessGroup.
JobOutcome WaitForJob(bp::child &job, const std::stop_token &stoken,
                      std::chrono::milliseconds killDelay = std::chrono::seconds{5});

} // namespace PMS::Pilot

#endif
