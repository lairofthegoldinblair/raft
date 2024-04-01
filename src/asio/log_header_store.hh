#ifndef RAFT_ASIO_LOG_HEADER_STORE_HH
#define RAFT_ASIO_LOG_HEADER_STORE_HH

#include <stdexcept>
#include "asio/log_directory.hh"
#include "log/header_store.hh"

namespace raft {
  namespace asio {

    using log_header_store = raft::log::header_store<basic_file_object<disk_io_service>>;

    // Startup metadata I/O is synchronous, like extent discovery and repair.
    // Missing headers initialize only an empty directory; interrupted initial
    // creation with no valid slot requires intervention, never a silent reset.
    // Highest-valid-generation selection handles interrupted writes, not loss or
    // corruption of already-synced media (which can also lose durable term/vote).
    template<typename Directory>
    inline std::unique_ptr<log_header_store> open_log_header_store(
      boost::asio::io_service & ios, const boost::filesystem::path & directory, Directory & directory_file)
    {
      using file_type = basic_file_object<disk_io_service>;
      using record_type = raft::log::header_record;
      std::array<boost::filesystem::path, 2> paths {{
        directory / "log_header_0.bin", directory / "log_header_1.bin"
      }};
      const bool initialize = !boost::filesystem::exists(paths[0]) && !boost::filesystem::exists(paths[1]);
      if (initialize && boost::filesystem::directory_iterator(directory) != boost::filesystem::directory_iterator()) {
        throw std::runtime_error("Missing log headers in nonempty log directory");
      }

      std::array<std::unique_ptr<file_type>, 2> files;
      std::array<std::optional<record_type>, 2> records;
      for (unsigned slot = 0; slot != 2; ++slot) {
        int fd = ::open(paths[slot].c_str(), O_RDWR | O_CLOEXEC);
        if (fd == -1 && errno == ENOENT) {
          continue;
        }
        if (fd == -1) {
          throw boost::system::system_error({errno, boost::system::generic_category()}, "open log header slot");
        }
        files[slot] = std::make_unique<file_type>(ios, fd);
        boost::system::error_code ec;
        const auto size = boost::filesystem::file_size(paths[slot]);
        if (size != record_type::size) {
          continue;
        }
        record_type::bytes_type bytes {};
        std::size_t offset = 0;
        while (offset != bytes.size()) {
          auto count = files[slot]->read_at(boost::asio::buffer(bytes.data() + offset, bytes.size() - offset),
                                             offset, ec);
          if (ec == boost::system::errc::interrupted) {
            continue;
          }
          if (ec) {
            throw boost::system::system_error(ec, "read log header slot");
          }
          if (count == 0) {
            break;
          }
          offset += count;
        }
        if (offset == bytes.size()) {
          records[slot] = record_type::decode(bytes);
        }
      }
      if (!initialize && !records[0] && !records[1]) {
        throw std::runtime_error("No valid log header generation");
      }
      unsigned active = records[1] && (!records[0] || records[1]->generation > records[0]->generation) ? 1 : 0;
      if (records[0] && records[1] && records[0]->generation == records[1]->generation &&
          records[0]->encode() != records[1]->encode()) {
        throw std::runtime_error("Conflicting log headers with equal generations");
      }
      const record_type selected = initialize ? record_type {raft::log::header {}, 1} : *records[active];
      if (!initialize) {
        // A process crash can leave a valid but unsynced generation in cache.
        // Make it durable before the older slot can be reused.
        boost::system::error_code ec;
        files[active]->sync(ec);
        if (ec) {
          throw boost::system::system_error(ec, "sync recovered log header");
        }
      }
      for (unsigned slot = 0; slot != 2; ++slot) {
        if (!files[slot]) {
          int fd = ::open(paths[slot].c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, S_IRUSR | S_IWUSR);
          if (fd == -1) {
            throw boost::system::system_error({errno, boost::system::generic_category()}, "create log header slot");
          }
          files[slot] = std::make_unique<file_type>(ios, fd);
        }
        if (initialize) {
          auto bytes = selected.encode();
          std::size_t offset = 0;
          boost::system::error_code ec;
          while (offset != bytes.size()) {
            auto count = files[slot]->write(boost::asio::buffer(bytes.data() + offset, bytes.size() - offset), ec);
            if (ec == boost::system::errc::interrupted) {
              continue;
            }
            if (ec || count == 0) {
              throw boost::system::system_error(ec ? ec : boost::system::error_code(EIO, boost::system::generic_category()),
                                                "initialize log header slot");
            }
            offset += count;
          }
          files[slot]->sync(ec);
          if (ec) {
            throw boost::system::system_error(ec, "sync initial log header");
          }
        } else if (!records[slot]) {
          BOOST_LOG_TRIVIAL(warning) << "[open_log_header_store] Recovering generation " << selected.generation
                                    << "; resetting incomplete or invalid slot " << paths[slot];
          if (::ftruncate(files[slot]->native_handle(), 0) == -1) {
            throw boost::system::system_error({errno, boost::system::generic_category()}, "reset invalid log header slot");
          }
        }
      }
      boost::system::error_code ec;
      directory_file.sync_directory(ec);
      if (ec) {
        throw boost::system::system_error(ec, "publish log header slots");
      }
      return std::make_unique<log_header_store>(std::move(files), selected.value, selected.generation, active);
    }
  }
}

#endif
