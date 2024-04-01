#ifndef RAFT_LOG_LOG_EXTENT_HH
#define RAFT_LOG_LOG_EXTENT_HH

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <utility>

#include <boost/filesystem.hpp>
#include <boost/format.hpp>
#include <boost/log/trivial.hpp>
#include <boost/system/system_error.hpp>

namespace raft {
  namespace log {

    // Filename publication protects extent metadata, not the separate Raft
    // header/checkpoint protocol. Prefix reclamation and clear still require the
    // caller to publish a crash-safe checkpoint boundary before deleting history.
    // Directory supplies rename(source, destination, ec) and synchronous
    // sync_directory(ec); neither operation requires an async I/O framework.
    template<typename Directory>
    class log_extent_metadata
    {
      // The manager owns the directory at a stable address, including across
      // recovery-to-runtime handoff, and destroys it after all extent metadata.
      Directory & directory_;
      boost::filesystem::path path_;
      uint64_t extent_id_;
      uint64_t log_index_start_;
      // Inclusive last record index, unlike record_tracking's exclusive index_end().
      uint64_t log_index_end_;
      int fd_;
      // INACTIVE means rollover has stopped new appends, but writes or durability
      // barriers may still be pending. SEALED means file data and the sealed
      // filename have been synced; it must be durably unsealed before mutation.
      enum class state { ACTIVE, INACTIVE, SEALED };
      state state_;
      boost::system::error_code error_;
      std::size_t pending_writes_ {0};
      // Accepted metadata changes and physical write submissions invalidate older
      // sync snapshots, even if the extent rolls over again before completion.
      uint64_t generation_ {0};

    public:
      log_extent_metadata(Directory & directory, int fd, const boost::filesystem::path & path, uint64_t extent_id,
                           uint64_t log_index_start, uint64_t log_index_end = unsealed_marker())
        : directory_(directory), path_(path), extent_id_(extent_id), log_index_start_(log_index_start),
          log_index_end_(log_index_end != unsealed_marker() ? log_index_end : log_index_start),
          fd_(fd), state_(log_index_end != unsealed_marker() ? state::SEALED : state::ACTIVE)
      {
      }

      static uint64_t unsealed_marker()
      {
        return std::numeric_limits<uint64_t>::max();
      }

      static boost::filesystem::path unsealed_path(uint64_t extent_id, uint64_t start)
      {
        return (boost::format("log_%1%_%2%_%3%.bin") % extent_id % start % unsealed_marker()).str();
      }

      boost::filesystem::path unsealed_path() const
      {
        return unsealed_path(extent_id_, log_index_start_);
      }

      boost::filesystem::path sealed_path() const
      {
        return (boost::format("log_%1%_%2%_%3%.bin") % extent_id_ % log_index_start_ % log_index_end_).str();
      }

      const boost::filesystem::path & path() const { return path_; }
      uint64_t extent_id() const { return extent_id_; }
      uint64_t log_index_start() const { return log_index_start_; }
      uint64_t log_index_end() const { return log_index_end_; }
      void log_index_end(uint64_t value) { log_index_end_ = value; }
      int fd() const { return fd_; }
      bool is_sealed() const { return state_ == state::SEALED; }
      bool active() const { return state_ == state::ACTIVE; }
      void deactivate()
      {
        if (active()) {
          state_ = state::INACTIVE;
        }
      }

      boost::system::error_code activate()
      {
        auto ec = make_mutable();
        if (!ec) {
          state_ = state::ACTIVE;
        }
        return ec;
      }
      std::size_t pending_writes() const { return pending_writes_; }
      void pending_writes(std::size_t value) { pending_writes_ = value; }
      uint64_t generation() const { return generation_; }

      static bool is_sealed(const boost::filesystem::path & path)
      {
        const auto suffix = "_" + std::to_string(unsealed_marker()) + ".bin";
        const auto name = path.filename().string();
        return name.size() < suffix.size() ||
          name.compare(name.size() - suffix.size(), suffix.size(), suffix) != 0;
      }

      boost::system::error_code fail(boost::system::error_code ec)
      {
        if (ec && !error_) {
          error_ = ec;
          BOOST_LOG_TRIVIAL(error) << "[log_extent] " << path_ << ": " << ec;
        }
        return error_;
      }

      boost::system::error_code error() const { return error_; }

    private:
      boost::system::error_code publish(bool sealed)
      {
        if (error_ || sealed == is_sealed()) {
          return error_;
        }
        auto destination = path_.parent_path() / (sealed ? sealed_path() : unsealed_path());
        boost::system::error_code ec;
        directory_.rename(path_, destination, ec);
        if (!ec) {
          path_ = std::move(destination);
          directory_.sync_directory(ec);
          if (!ec) {
            state_ = sealed ? state::SEALED : state::INACTIVE;
          }
        }
        return fail(ec);
      }

    public:
      // The caller must have completed file sync for the current generation.
      boost::system::error_code seal()
      {
        if (error_ || is_sealed()) {
          return error_;
        }
        if (active() || pending_writes_ != 0) {
          return fail({EINVAL, boost::system::generic_category()});
        }
        return publish(true);
      }

      boost::system::error_code make_mutable()
      {
        // The unsealed name must survive a crash before any old bytes are changed.
        ++generation_;
        return publish(false);
      }
    };

    // The metadata object has a stable address in the extent manager. The block
    // device drains callbacks before deleting a extent; moving this file does not
    // move its metadata. File/directory publication stays outside the block device.
    template<typename File, typename Directory>
    class log_extent : public File
    {
      log_extent_metadata<Directory> * metadata_;
    public:
      template<typename... Args>
      log_extent(log_extent_metadata<Directory> & metadata, Args && ... args)
        : File(std::forward<Args>(args)...), metadata_(&metadata)
      {
      }
      log_extent(log_extent &&) = default;
      log_extent & operator=(log_extent &&) = default;

      template<typename Buffers, typename Handler>
      void async_write_at(const Buffers & buffers, uint64_t offset, Handler && handler)
      {
        auto ec = metadata_->make_mutable();
        if (ec) {
          handler(ec, 0);
          return;
        }
        metadata_->pending_writes(metadata_->pending_writes() + 1);
        File::async_write_at(buffers, offset,
          [metadata = metadata_, handler = std::move(handler)](boost::system::error_code ec, std::size_t bytes) mutable {
            metadata->pending_writes(metadata->pending_writes() - 1);
            if (ec) {
              metadata->fail(ec);
            }
            handler(ec, bytes);
          });
      }

      // The block device drains writes before rollover. Success includes the
      // sealed filename's directory sync, so a successor can now be published.
      template<typename Handler>
      void async_seal(Handler && handler)
      {
        metadata_->deactivate();
        if (metadata_->pending_writes() != 0) {
          handler(metadata_->fail({EINVAL, boost::system::generic_category()}));
          return;
        }
        async_sync(std::forward<Handler>(handler));
      }

      template<typename Handler>
      void async_sync(Handler && handler)
      {
        if (metadata_->error()) {
          handler(metadata_->error());
          return;
        }
        const bool seal = !metadata_->active() && metadata_->pending_writes() == 0;
        const auto generation = metadata_->generation();
        File::async_sync(
          [metadata = metadata_, seal, generation, handler = std::move(handler)](boost::system::error_code ec) mutable {
            // A sync submitted while active cannot seal writes appended after it,
            // even if rollover has made this extent inactive before completion.
            if (!ec && seal && !metadata->active() && generation == metadata->generation()) {
              ec = metadata->seal();
            }
            if (ec) {
              metadata->fail(ec);
            }
            handler(metadata->error());
          });
      }

      template<typename Handler>
      void async_truncate(uint64_t length, Handler && handler)
      {
        auto ec = metadata_->activate();
        if (ec) {
          handler(ec);
          return;
        }
        File::async_truncate(length,
          [this, handler = std::move(handler)](boost::system::error_code ec) mutable {
            if (ec) {
              handler(metadata_->fail(ec));
              return;
            }
            // Replacement appends must not race a truncate that can reappear
            // after restart. Remain unsealed; a later rollover/sync can seal again.
            File::async_sync(
              [metadata = metadata_, handler = std::move(handler)](boost::system::error_code ec) mutable {
                handler(metadata->fail(ec));
              });
          });
      }
    };
  }
}

#endif
