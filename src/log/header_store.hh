#ifndef RAFT_LOG_HEADER_STORE_HH
#define RAFT_LOG_HEADER_STORE_HH

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <boost/asio/buffer.hpp>
#include <boost/crc.hpp>
#include <boost/log/trivial.hpp>
#include <boost/system/error_code.hpp>
#include "log/sync_callback.hh"

namespace raft {
  namespace log {

    struct header
    {
      uint64_t current_term {0};
      uint64_t voted_for {std::numeric_limits<uint64_t>::max()};
      uint64_t start_index {0};
    };

    // Little-endian: magic[8], version[4], generation/term/vote/start[8 each],
    // then IEEE CRC-32[4] over all preceding bytes. No native layout is persisted.
    struct header_record
    {
      static constexpr std::size_t size = 48;
      using bytes_type = std::array<uint8_t, size>;
      header value;
      uint64_t generation;

      static void put(bytes_type & bytes, std::size_t offset, uint64_t value, unsigned count)
      {
        for (unsigned i = 0; i != count; ++i) {
          bytes[offset + i] = uint8_t(value >> (8*i));
        }
      }

      static uint64_t get(const bytes_type & bytes, std::size_t offset, unsigned count)
      {
        uint64_t value = 0;
        for (unsigned i = 0; i != count; ++i) {
          value |= uint64_t(bytes[offset + i]) << (8*i);
        }
        return value;
      }

      bytes_type encode() const
      {
        bytes_type bytes {};
        const std::array<uint8_t, 8> magic {{'R', 'A', 'F', 'T', 'H', 'D', 'R', 0}};
        std::copy(magic.begin(), magic.end(), bytes.begin());
        put(bytes, 8, 1, 4);
        put(bytes, 12, generation, 8);
        put(bytes, 20, value.current_term, 8);
        put(bytes, 28, value.voted_for, 8);
        put(bytes, 36, value.start_index, 8);
        boost::crc_32_type checksum;
        checksum.process_bytes(bytes.data(), size - 4);
        put(bytes, size - 4, checksum.checksum(), 4);
        return bytes;
      }

      static std::optional<header_record> decode(const bytes_type & bytes)
      {
        const std::array<uint8_t, 8> magic {{'R', 'A', 'F', 'T', 'H', 'D', 'R', 0}};
        boost::crc_32_type checksum;
        checksum.process_bytes(bytes.data(), size - 4);
        if (!std::equal(magic.begin(), magic.end(), bytes.begin()) ||
            get(bytes, 8, 4) != 1 || get(bytes, 12, 8) == 0 ||
            checksum.checksum() != get(bytes, size - 4, 4)) {
          return std::nullopt;
        }
        return header_record {{get(bytes, 20, 8), get(bytes, 28, 8), get(bytes, 36, 8)},
                              get(bytes, 12, 8)};
      }
    };

    // Both slot names must be directory-synced before use. Updates serialize
    // immutable snapshots into the inactive file, then fsync it before publishing
    // the new generation or calling the requester. A failed store cannot be reused.
    // Callers and File completions run on one executor; completions may be inline.
    // Like other storage devices, the store must outlive its outstanding I/O.
    template<typename File>
    class header_store
    {
      struct update_operation_base : sync_callback
      {
        header value;

        update_operation_base(header value, func_type func)
          : sync_callback(func), value(value)
        {
        }
      };

      template<typename Handler>
      struct update_operation : update_operation_base
      {
        Handler handler;

        update_operation(header value, Handler callback)
          : update_operation_base(value, &finish), handler(std::move(callback))
        {
        }

        static void finish(void * owner, sync_callback * base, const boost::system::error_code & ec)
        {
          std::unique_ptr<update_operation> self(static_cast<update_operation *>(base));
          if (owner) {
            self->handler(ec);
          }
        }
      };

      std::array<std::unique_ptr<File>, 2> files_;
      header value_;
      uint64_t generation_;
      unsigned active_slot_;
      sync_callback::queue_type pending_;
      header_record::bytes_type bytes_ {};
      std::size_t offset_ {0};
      enum class phase { START, WRITE, SYNC, COMPLETE };
      phase phase_ {phase::START};
      bool io_pending_ {false};
      bool dispatching_operations_ {false};
      boost::system::error_code error_;

      void record_error(boost::system::error_code ec)
      {
        if (ec && !error_) {
          error_ = ec;
          BOOST_LOG_TRIVIAL(error) << "[header_store] Persistent header update failed: " << ec;
        }
      }

      void dispatch_operations()
      {
        if (dispatching_operations_) {
          return;
        }
        dispatching_operations_ = true;
        struct reset
        {
          bool & flag;
          ~reset() { flag = false; }
        } guard {dispatching_operations_};
        while (!pending_.empty() && !io_pending_) {
          if (error_ || phase_ == phase::COMPLETE) {
            if (!error_) {
              value_ = static_cast<update_operation_base &>(pending_.front()).value;
              ++generation_;
              active_slot_ = 1 - active_slot_;
            }
            auto op = &pending_.front();
            pending_.pop_front();
            phase_ = phase::START;
            op->complete(this, error_);
          } else if (phase_ == phase::START) {
            if (generation_ == std::numeric_limits<uint64_t>::max()) {
              record_error({EOVERFLOW, boost::system::generic_category()});
              continue;
            }
            bytes_ = header_record {static_cast<update_operation_base &>(pending_.front()).value, generation_ + 1}.encode();
            offset_ = 0;
            phase_ = phase::WRITE;
          } else if (phase_ == phase::WRITE) {
            io_pending_ = true;
            files_[1 - active_slot_]->async_write_at(
              boost::asio::buffer(bytes_.data() + offset_, bytes_.size() - offset_), offset_,
              [this](boost::system::error_code ec, std::size_t count) {
                io_pending_ = false;
                if (ec == boost::system::errc::interrupted) {
                  dispatch_operations();
                  return;
                }
                if (!ec && (count == 0 || count > bytes_.size() - offset_)) {
                  ec = {EIO, boost::system::generic_category()};
                }
                record_error(ec);
                if (!ec) {
                  offset_ += count;
                  if (offset_ == bytes_.size()) {
                    phase_ = phase::SYNC;
                  }
                }
                dispatch_operations();
              });
          } else {
            io_pending_ = true;
            files_[1 - active_slot_]->async_sync([this](boost::system::error_code ec) {
              io_pending_ = false;
              record_error(ec);
              phase_ = phase::COMPLETE;
              dispatch_operations();
            });
          }
        }
      }

    public:
      header_store(std::array<std::unique_ptr<File>, 2> files, header value,
                   uint64_t generation, unsigned active_slot)
        : files_(std::move(files)), value_(value), generation_(generation), active_slot_(active_slot)
      {
      }

      header_store(const header_store &) = delete;
      header_store & operator=(const header_store &) = delete;

      ~header_store()
      {
        while (!pending_.empty()) {
          pending_.pop_front_and_dispose([](sync_callback * op) { op->destroy(); });
        }
      }

      const header & value() const { return value_; }
      uint64_t generation() const { return generation_; }

      template<typename Handler>
      void async_update(header value, Handler && handler)
      {
        using op_type = update_operation<std::decay_t<Handler>>;
        pending_.push_back(*new op_type(value, std::forward<Handler>(handler)));
        dispatch_operations();
      }
    };
  }
}

#endif
