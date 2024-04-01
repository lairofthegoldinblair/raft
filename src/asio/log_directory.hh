#ifndef RAFT_ASIO_LOG_DIRECTORY_HH
#define RAFT_ASIO_LOG_DIRECTORY_HH

#include <fcntl.h>
#include <unistd.h>
#include <boost/filesystem.hpp>
#include <boost/scope_exit.hpp>
#include <boost/system/system_error.hpp>

#include "asio/basic_file_object.hh"
#include "asio/disk_io_service.hh"

namespace raft {
  namespace asio {

    class log_directory
    {
      basic_file_object<disk_io_service> file_;
    public:
      log_directory(boost::asio::io_service & ios, const boost::filesystem::path & path)
        : file_(ios)
      {
        int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (fd == -1) {
          throw boost::system::system_error({errno, boost::system::generic_category()}, "open log directory");
        }
        bool adopted = false;
        BOOST_SCOPE_EXIT(&adopted, &fd) {
          if (!adopted) {
            ::close(fd);
          }
        } BOOST_SCOPE_EXIT_END
        file_ = basic_file_object<disk_io_service>(ios, fd);
        adopted = true;
      }

      void sync_directory(boost::system::error_code & ec)
      {
        file_.sync(ec);
      }

      static void rename(const boost::filesystem::path & source, const boost::filesystem::path & destination,
                         boost::system::error_code & ec)
      {
        boost::filesystem::rename(source, destination, ec);
      }
    };
  }
}

#endif
