#ifndef RAFT_LOG_BLOCK_DEVICE_HH
#define RAFT_LOG_BLOCK_DEVICE_HH

#include <algorithm>
#include <cstring>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>
#include <exception>
#include <boost/system/system_error.hpp>

// Currently depends on ASIO buffers but the plan is
// to migrate to C++20 and see if we can replace with std::span
#include "boost/asio/buffer.hpp"

#include "slice.hh"
#include "log/record_tracking.hh"
#include "log/sync_callback.hh"
#include "util/protocol_operation.hh"

//
// An append only file abstraction.
//
// The first thing to note here is that these classes are not thread safe.   All I/Os that they do are asynchronous and
// thus the methods don't block but it is still assumed that none of the methods are invoked concurrently.   On the other
// hand the methods should in general be reentrant (in case apparently async operations are implemented synchronously).
//
// TODO: A different model is one that doesn't use buffers at all rather accepts iovecs (ConstBufferSequences)
// and always writes immediately to ASIO (then flush is a noop).  I should implement that too and see which performs
// better (will depend on the smallest size of writes I suppose).  Such a model will require more finesse around memory management.
// TODO: Settle on consistent terminology to distinguish writing data to a block and writing a block to the extent manager.
// Rules :
// 1) Blocks are automatically flushed to the extent manager when they are filled.  That flush may be delayed if there are already outstanding
// writes on the block (see Rule 2), or an earlier destructive operation has not completed.
// 2) Only one extent write may be outstanding for a given block (this is because of how we process write callbacks; I think this isn't hard to change).   
// 3) Even though sync's are made at specific device offsets, they are only associated with the block containing that offset.   The block sync is
// issued only when there are no writes outstanding on the block.   The guarantees that all writes preceeding the sync are completed prior to syncing
// (which is the neccessary semantics) but does allow a sync to be delayed if a write is made after the sync is requested but before it is issued (e.g.
// if someone calls flush_and_sync and while the flush is outstanding another flush is requested or the block is completed (auto-flush).
// 4) Suffix truncation and clear defer later writes until their barriers complete.
// Deferred writes borrow caller bytes until completion; size/position describe the
// current history, not queued future writes. There is no separate shadow cache.
// 5) Queued flushes and syncs preserve submission order. Reads snapshot the current
// readable history; reads during an active operation wait until it completes.
// Prefix reclamation can admit appends while waiting for old extent I/O, but never
// lets them bypass suffix, clear, or sync barriers. Reclamation waits for affected
// writes and all submitted disk reads/syncs before removing files.
// Sync covers retained extent contents; crash-safe directory and extent-metadata publication is not implemented here.
namespace raft {
  namespace log {

    template<typename _Extent>
    class block_device
    {
    public:

      struct span_aggregator
      {
        std::pair<std::size_t, std::size_t> value_ { std::numeric_limits<std::size_t>::max(), 0U };
        void add(const std::pair<std::size_t, std::size_t> & span)
        {
          value_.first = (std::min)(value_.first, span.first);
          value_.second = (std::min)(value_.second, span.second);
        }
        const std::pair<std::size_t, std::size_t> & operator()() const
        {
          return value_;
        }
      };
      
      typedef _Extent extent_type;
      typedef span_aggregator span_aggregator_type;
      typedef std::pair<std::size_t, std::size_t> span_type;
      static int BLOCK_SIZE() { return 32768; }

    private:
      // Points where blocks are written
      enum class block_write_reason : uint8_t { WRITE, FLUSH, FLUSH_AND_SYNC };
      const char * to_string(block_write_reason r)
      {
        switch(r) {
        case block_write_reason::WRITE:
          return "WRITE";
        case block_write_reason::FLUSH:
          return "FLUSH";
        case block_write_reason::FLUSH_AND_SYNC:
          return "FLUSH_AND_SYNC";
        default:
          return "UNKNOWN";
        }
      }
      // cursor() marks submitted bytes for the active block and completed bytes
      // for an in-transit block. limit() marks accepted bytes and the flush target respectively.
      // Copies share storage but retain independent cursors and limits.
      class block_buffer
      {
      private:
        std::shared_ptr<uint8_t[]> buffer_;
        uint8_t * begin_ {nullptr};
        uint8_t * cursor_ {nullptr};
        uint8_t * end_ {nullptr};
        uint8_t * limit_ {nullptr};

      public:
        uint8_t * begin() const { return begin_; }
        uint8_t * cursor() const { return cursor_; }
        uint8_t * end() const { return end_; }
        uint8_t * limit() const { return limit_; }
        std::size_t size() const { return begin_ != nullptr ? limit_ - begin_ : 0; }
        std::size_t cursor_offset() const { return begin_ != nullptr ? cursor_ - begin_ : 0; }
        std::size_t remaining() const { return begin_ != nullptr ? end_ - limit_ : BLOCK_SIZE(); }
        bool pending() const { return cursor_ != limit_; }
        bool full() const { return begin_ != nullptr && limit_ == end_; }

        void reset(std::shared_ptr<uint8_t[]> buffer = {})
        {
          buffer_ = std::move(buffer);
          begin_ = cursor_ = limit_ = buffer_.get();
          end_ = begin_ != nullptr ? begin_ + BLOCK_SIZE() : nullptr;
        }

        void allocate()
        {
          reset(std::shared_ptr<uint8_t[]>(new uint8_t[BLOCK_SIZE()]));
        }

        void set_limit(uint8_t * limit)
        {
          BOOST_ASSERT(begin_ != nullptr && cursor_ <= limit && limit <= end_);
          limit_ = limit;
        }

        void advance(std::size_t bytes)
        {
          BOOST_ASSERT(begin_ != nullptr && bytes <= std::size_t(limit_ - cursor_));
          cursor_ += bytes;
        }

        void mark_submitted()
        {
          cursor_ = limit_;
        }

        void rewind()
        {
          cursor_ = limit_ = begin_;
        }

        std::size_t append(const uint8_t * data, std::size_t len)
        {
          BOOST_ASSERT(begin_ != nullptr);
          const auto count = (std::min)(len, remaining());
          if (limit_ != data) {
            std::memcpy(limit_, data, count);
          }
          limit_ += count;
          return count;
        }

        boost::asio::mutable_buffer pending_buffer() const
        {
          return boost::asio::buffer(cursor_, size() - cursor_offset());
        }
      };

      class in_transit_block
      {
      private:
        block_buffer buffer_;
        sync_callback::queue_type sync_callbacks_;
        sync_callback::queue_type in_progress_sync_callbacks_;
        bool delivering_sync_callbacks_ {false};
        block_write_reason reason_;
        bool write_requested_ {true};

      public:
        template<typename _Callback>
        in_transit_block(block_buffer buffer, _Callback && callback)
          :
          buffer_(std::move(buffer)),
          reason_(block_write_reason::FLUSH_AND_SYNC)
        {
            sync_callbacks_.push_back(*new generic_sync_callback(std::move(callback)));
        }

        in_transit_block(block_buffer buffer, bool flush)
          :
          buffer_(std::move(buffer)),
          reason_(flush ? block_write_reason::FLUSH : block_write_reason::WRITE)
        {          
        }

        ~in_transit_block()
        {
          while(!sync_callbacks_.empty()) {
            sync_callbacks_.pop_front_and_dispose([] (sync_callback * cb) { cb->destroy(); });
          }
          while(!in_progress_sync_callbacks_.empty()) {
            in_progress_sync_callbacks_.pop_front_and_dispose([] (sync_callback * cb) { cb->destroy(); });
          }
        }

        uint8_t * block_begin() const { return buffer_.begin(); }
        uint8_t * block_ptr() const { return buffer_.cursor(); }
        uint8_t * block_end() const { return buffer_.end(); }
        uint8_t * flush_end() const { return buffer_.limit(); }
        void request_flush(uint8_t * end)
        {
          BOOST_ASSERT(buffer_.limit() <= end);
          buffer_.set_limit(end);
        }
        bool no_writes_pending() const
        {
          return !buffer_.pending() && !write_in_progress();
        }
        block_write_reason reason() const { return reason_; }
        void write_handler(std::size_t bytes_transferred)
        {
          BOOST_ASSERT(buffer_.begin() != nullptr);
          BOOST_ASSERT(write_in_progress());
          BOOST_LOG_TRIVIAL(trace) << "[in_transit_block::write_handler] { \"in_transit_block\" : { \"block_begin\" : " << (void *) buffer_.begin()
                                   << ", \"block_ptr\" : " << (void *) buffer_.cursor()
                                   << ", \"block_end\" : " << (void *) buffer_.end()
                                   << " }"
                                   << ", \"bytes_transferred\" : " << bytes_transferred
                                   << " }"
            ;
          buffer_.advance(bytes_transferred);
          write_requested_ = false;
        }
        bool write_in_progress() const
        {
          return write_requested_;
        }
        void request_write()
        {
          BOOST_ASSERT(!write_requested_);
          write_requested_ = true;
        }
        bool sync_requested() const
        {
          return !sync_callbacks_.empty();
        }
        bool should_issue_sync() const
        {
          if (sync_requested() && !sync_in_progress()) {
            return true;
          } else {
            return false;
          }
        }
        void issue_sync()
        {
          // Never issue a sync when a write is in progress
          BOOST_ASSERT(!write_requested_);
          BOOST_ASSERT(!sync_in_progress());
          in_progress_sync_callbacks_ = std::move(sync_callbacks_);
          sync_callbacks_.clear();
        }
        void complete_block()
        {
          buffer_.reset();
        }
        bool block_completed() const
        {
          return buffer_.begin() == nullptr;
        }
        struct callback_delivery
        {
          bool & delivering;
          const bool previous;
          sync_callback::queue_type & retained;
          sync_callback::queue_type callbacks;

          callback_delivery(bool & flag, sync_callback::queue_type & queue)
            : delivering(flag), previous(flag), retained(queue)
          {
            delivering = true;
          }

          ~callback_delivery()
          {
            retained.splice(retained.begin(), callbacks);
            delivering = previous;
          }
        };

        void sync_handler(const boost::system::error_code & ec)
        {
          BOOST_ASSERT(!delivering_sync_callbacks_);
          // Reentrant writes must keep this block alive until the batch is delivered.
          callback_delivery delivery(delivering_sync_callbacks_, in_progress_sync_callbacks_);
          delivery.callbacks.swap(in_progress_sync_callbacks_);
          while(!delivery.callbacks.empty()) {
            auto cb = &delivery.callbacks.front();
            delivery.callbacks.pop_front();
            cb->complete(this, ec);
          }
        }
        bool sync_in_progress() const
        {
          return delivering_sync_callbacks_ || !in_progress_sync_callbacks_.empty();
        }
        void fail_sync_callbacks(const boost::system::error_code & ec)
        {
          callback_delivery delivery(delivering_sync_callbacks_, in_progress_sync_callbacks_);
          delivery.callbacks.splice(delivery.callbacks.end(), in_progress_sync_callbacks_);
          delivery.callbacks.splice(delivery.callbacks.end(), sync_callbacks_);
          while (!delivery.callbacks.empty()) {
            auto cb = &delivery.callbacks.front();
            delivery.callbacks.pop_front();
            cb->complete(this, ec);
          }
        }
        template<typename _Callback>
        void request_sync(_Callback && callback)
        {
          sync_callbacks_.push_back(*new generic_sync_callback(std::move(callback)));
        }
      };
      
      typedef std::map<std::size_t, in_transit_block> in_transit_block_map;

      // Map nodes remain stable until their block's writes and syncs have completed.
      struct block_identifier
      {
        in_transit_block_map & blocks;
        typename in_transit_block_map::iterator position;
      };

      // First retained block.
      std::size_t block_number_begin_ {0};
      // Protection model (serialized execution with possibly inline callbacks,
      // not thread synchronization):
      // - An extent used by physical I/O must remain alive; reads/syncs must also
      //   exclude conflicting truncation. These dependencies concern individual
      //   extents, although readiness currently uses device-wide counters.
      // - Lifetime protection is not mutation exclusion: a sync can overlap tail
      //   appends, but not truncation/deletion of the extent being synced.
      // - Write acceptance keeps the append position, partial buffer, and byte
      //   ordering consistent as a unit. Destructive mutations exclude appends;
      //   prefix reclamation may wait while independent retained-tail writes run.
      // - Rollover must drain old I/O and durably seal the predecessor before
      //   publishing a successor, independently of extent lifetime protection.
      // Starting block number -> file
      // Note that all files except the last are required to end in a complete block
      struct extent_entry
      {
        extent_type file;
        struct io_counts
        {
          std::size_t reads {0};
          std::size_t writes {0};
          std::size_t syncs {0};
          std::size_t truncations {0};

          std::size_t total() const
          {
            return reads + writes + syncs + truncations;
          }
        } outstanding;

        explicit extent_entry(extent_type && extent) : file(std::move(extent))
        {
        }

        // Counts activity/lifetime uses, not write ordering or durability targets.
        // Sealing is counted as a sync; its write exclusion is enforced elsewhere.
        // Release before forwarding completion, which may delete this entry.
        template<typename Handler>
        auto track_io(std::size_t & count, Handler && handler)
        {
          auto completion = [&count, handler = std::forward<Handler>(handler)](auto... args) mutable {
            BOOST_ASSERT(count != 0);
            --count;
            handler(args...);
          };
          ++count;
          return completion;
        }

        template<typename Buffers, typename Handler>
        void async_write_at(const Buffers & buffers, uint64_t offset, Handler && handler)
        {
          file.async_write_at(buffers, offset, track_io(outstanding.writes, std::forward<Handler>(handler)));
        }

        template<typename Buffers, typename Handler>
        void async_read_at(const Buffers & buffers, uint64_t offset, Handler && handler)
        {
          file.async_read_at(buffers, offset, track_io(outstanding.reads, std::forward<Handler>(handler)));
        }

        template<typename Handler>
        void async_sync(Handler && handler)
        {
          file.async_sync(track_io(outstanding.syncs, std::forward<Handler>(handler)));
        }

        template<typename Handler>
        void async_seal(Handler && handler)
        {
          file.async_seal(track_io(outstanding.syncs, std::forward<Handler>(handler)));
        }

        template<typename Handler>
        void async_truncate(uint64_t length, Handler && handler)
        {
          file.async_truncate(length, track_io(outstanding.truncations, std::forward<Handler>(handler)));
        }

        extent_type && release_file()
        {
          BOOST_ASSERT(outstanding.total() == 0);
          return std::move(file);
        }
      };
      using extent_map = std::map<std::size_t, extent_entry>;
      extent_map extents_;
      // Logical topology ownership, not a mutex or an I/O lifetime reference.
      // Holds map membership/tail selection stable across multi-step mutations.
      // When both resources are needed, acquire append state before topology.
      // Never retain topology ownership while waiting for append state.
      // Construction populates the unpublished map without acquiring this lock.
      bool extent_topology_locked_ {false};

      class extent_topology_guard
      {
        block_device * device_;

      public:
        explicit extent_topology_guard(block_device & device) : device_(&device)
        {
          BOOST_ASSERT(!device_->extent_topology_locked_);
          device_->extent_topology_locked_ = true;
        }

        extent_topology_guard(const extent_topology_guard &) = delete;
        extent_topology_guard & operator=(const extent_topology_guard &) = delete;
        extent_topology_guard(extent_topology_guard && other) noexcept
          : device_(std::exchange(other.device_, nullptr))
        {
        }

        void release()
        {
          if (device_ != nullptr) {
            BOOST_ASSERT(device_->extent_topology_locked_);
            device_->extent_topology_locked_ = false;
            device_ = nullptr;
          }
        }

        ~extent_topology_guard()
        {
          release();
        }
      };
      // Block number -> owned buffer and write/sync state. Buffers remain valid
      // through physical completion; readiness prevents deleting their extents.
      in_transit_block_map in_transit_blocks_;
      // This is the last block if partial
      block_buffer partial_block_;
      std::size_t num_blocks_;
      // Protects logical append position and readable range as one unit:
      // partial_block_'s contents/limit, num_blocks_, and block_number_begin_.
      // Physical flush cursors and I/O lifetime use their existing bookkeeping.
      // Construction initializes unpublished state without acquiring this lock.
      bool append_state_locked_ {false};

      class append_state_guard
      {
        block_device * device_;

      public:
        explicit append_state_guard(block_device & device) : device_(&device)
        {
          BOOST_ASSERT(!device_->extent_topology_locked_);
          BOOST_ASSERT(!device_->append_state_locked_);
          device_->append_state_locked_ = true;
        }

        append_state_guard(const append_state_guard &) = delete;
        append_state_guard & operator=(const append_state_guard &) = delete;
        append_state_guard(append_state_guard && other) noexcept
          : device_(std::exchange(other.device_, nullptr))
        {
        }

        void release()
        {
          if (device_ != nullptr) {
            BOOST_ASSERT(device_->append_state_locked_);
            device_->append_state_locked_ = false;
            device_ = nullptr;
          }
        }

        ~append_state_guard()
        {
          release();
        }
      };

      class queued_operation : public sync_callback
      {
      public:
        typedef bool (*ready_type)(const queued_operation *, const block_device &);

      private:
        const bool append_compatible_;
        const bool sync_compatible_;
        ready_type ready_func_;

      public:
        queued_operation(func_type func, ready_type ready_func, bool append_compatible = false,
                         bool sync_compatible = false)
          : sync_callback(func), append_compatible_(append_compatible),
            sync_compatible_(sync_compatible), ready_func_(ready_func)
        {
        }

        bool append_compatible() const
        {
          return append_compatible_;
        }

        bool sync_compatible() const
        {
          return sync_compatible_;
        }

        // Read-only availability check; resource acquisition happens at execution.
        // Each operation declares I/O dependencies separately from resource locks.
        // Dispatcher ownership and queue ordering remain separate.
        bool ready(const block_device & device) const
        {
          return ready_func_(this, device);
        }
      };

      struct destructive_operation : queued_operation
      {
        destructive_operation(typename queued_operation::func_type func,
                              typename queued_operation::ready_type ready_func,
                              bool append_compatible = false)
          : queued_operation(func, ready_func, append_compatible)
        {
        }
      };

      static_assert(!std::is_polymorphic<queued_operation>::value &&
                    !std::is_polymorphic<destructive_operation>::value,
                    "Queued operations dispatch through explicit function pointers");

      void enqueue_destructive_operation(destructive_operation * operation)
      {
        pending_operations_.push_back(*operation);
      }

      // Input is borrowed until completion, never copied into a second history.
      template<typename CreateExtent, typename TouchExtent, typename Handler>
      class write_operation : public queued_operation
      {
        const uint8_t * data_;
        std::size_t size_;
        std::size_t blocks_per_extent_;
        CreateExtent create_extent_;
        TouchExtent touch_extent_;
        Handler handler_;

        static void complete_write(void * owner, sync_callback * base,
                                   const boost::system::error_code & ec)
        {
          std::unique_ptr<write_operation> operation(
            static_cast<write_operation *>(base));
          if (owner == nullptr) {
            return;
          }
          auto & device = *static_cast<block_device *>(owner);
          device.accept_write(operation->data_, operation->size_, operation->blocks_per_extent_,
                              std::move(operation->create_extent_), std::move(operation->touch_extent_),
                              std::move(operation->handler_), append_state_guard(device));
        }

      public:
        write_operation(const uint8_t * data, std::size_t size, std::size_t blocks_per_extent,
                        CreateExtent create_extent, TouchExtent touch_extent, Handler handler)
          : queued_operation(&complete_write, &ready_impl, false, true), data_(data), size_(size),
            blocks_per_extent_(blocks_per_extent), create_extent_(std::move(create_extent)),
            touch_extent_(std::move(touch_extent)), handler_(std::move(handler))
        {
        }

        static bool ready_impl(const queued_operation *, const block_device & device)
        {
          return !device.append_state_locked_ && !device.extent_topology_locked_;
        }
      };

      // Continuation of an incompletely accepted write, not a new request.
      // Inherits its remaining input, accumulated span, and append-state guard;
      // ownership stays continuous through sealing and resumed acceptance.
      template<typename CreateExtent, typename TouchExtent, typename Handler>
      class rollover_operation : public queued_operation
      {
        const uint8_t * data_;
        std::size_t size_;
        std::size_t blocks_per_extent_;
        CreateExtent create_extent_;
        TouchExtent touch_extent_;
        Handler handler_;
        span_type span_;
        bool first_;
        append_state_guard append_state_;

        static void complete_rollover(void * owner, sync_callback * base,
                                      const boost::system::error_code & ec)
        {
          std::unique_ptr<rollover_operation> operation(static_cast<rollover_operation *>(base));
          if (owner == nullptr) {
            return;
          }
          auto & device = *static_cast<block_device *>(owner);
          auto resume = [&device, topology = extent_topology_guard(device),
                         append_state = std::move(operation->append_state_),
                         data = operation->data_, size = operation->size_,
                         blocks_per_extent = operation->blocks_per_extent_,
                         create_extent = std::move(operation->create_extent_),
                         touch_extent = std::move(operation->touch_extent_),
                         handler = std::move(operation->handler_),
                         span = operation->span_, first = operation->first_]
                        (boost::system::error_code result) mutable {
            operation_dispatch_guard completion(device);
            device.record_io_error(result);
            if (!device.io_error_) {
              try {
                device.extents_.emplace(device.physical_block_number_end(), create_extent());
              } catch (const boost::system::system_error & error) {
                device.record_io_error(error.code());
              }
            }
            topology.release();
            device.accept_write(data, size, blocks_per_extent, std::move(create_extent),
                                std::move(touch_extent), std::move(handler),
                                std::move(append_state), span, first);
          };
          if (ec) {
            resume(ec);
          } else {
            device.extents_.rbegin()->second.async_seal(std::move(resume));
          }
        }

      public:
        rollover_operation(const uint8_t * data, std::size_t size, std::size_t blocks_per_extent,
                           CreateExtent create_extent, TouchExtent touch_extent, Handler handler,
                           append_state_guard append_state, span_type span, bool first)
          : queued_operation(&complete_rollover, &ready_impl), data_(data), size_(size),
            blocks_per_extent_(blocks_per_extent), create_extent_(std::move(create_extent)),
            touch_extent_(std::move(touch_extent)), handler_(std::move(handler)),
            span_(span), first_(first), append_state_(std::move(append_state))
        {
        }

        static bool ready_impl(const queued_operation *, const block_device & device)
        {
          // This is the continuation owning the append lock, not a competitor.
          BOOST_ASSERT(device.append_state_locked_);
          return !device.extent_topology_locked_ && device.io_drained();
        }
      };

      template<typename DeleteExtent, typename TouchExtent, typename Handler>
      class truncate_suffix_operation : public destructive_operation
      {
        std::size_t length_;
        DeleteExtent delete_extent_;
        TouchExtent touch_extent_;
        Handler handler_;

        static void complete_truncate(void * owner, sync_callback * base,
                                      const boost::system::error_code & ec)
        {
          auto operation = std::unique_ptr<truncate_suffix_operation>(
            static_cast<truncate_suffix_operation *>(base));
          if (owner == nullptr) {
            return;
          }
          auto & device = *static_cast<block_device *>(owner);
          // Unlike prefix reclamation, suffix truncation may suspend for I/O.
          // Keep topology ownership in the completion until that work finishes.
          // Acquire before capture; capture initialization order is unspecified.
          append_state_guard append_state(device);
          extent_topology_guard topology(device);
          auto done = [&device, topology = std::move(topology),
                       append_state = std::move(append_state),
                       handler = std::move(operation->handler_)]
                      (boost::system::error_code result) mutable {
            operation_dispatch_guard completion(device);
            topology.release();
            append_state.release();
            handler(result);
          };
          if (ec) {
            done(ec);
          } else {
            device.execute_truncate_suffix(operation->length_,
              std::move(operation->delete_extent_), std::move(operation->touch_extent_), std::move(done));
          }
        }

      public:
        truncate_suffix_operation(std::size_t length,
                                  DeleteExtent && delete_extent, TouchExtent && touch_extent, Handler && handler)
          : destructive_operation(&complete_truncate, &ready_impl), length_(length),
            delete_extent_(std::move(delete_extent)), touch_extent_(std::move(touch_extent)),
            handler_(std::move(handler))
        {
        }

        static bool ready_impl(const queued_operation *, const block_device & device)
        {
          return !device.append_state_locked_ && !device.extent_topology_locked_ &&
            device.io_drained();
        }
      };

      // Prefix reclamation is synchronous once I/O protecting removed files has
      // drained. Writes in retained extents may still be outstanding.
      template<typename DeleteExtent, typename Handler>
      class truncate_prefix_operation : public destructive_operation
      {
        std::size_t start_block_;
        DeleteExtent delete_extent_;
        Handler handler_;

        static void complete_truncate(void * owner, sync_callback * base,
                                      const boost::system::error_code & ec)
        {
          std::unique_ptr<truncate_prefix_operation> operation(
            static_cast<truncate_prefix_operation *>(base));
          if (owner == nullptr) {
            return;
          }
          auto & device = *static_cast<block_device *>(owner);
          operation_dispatch_guard completion(device);
          auto result = ec;
          if (!ec && (operation->start_block_ < device.block_number_begin() ||
                      operation->start_block_ > device.block_number_end())) {
            result = {EINVAL, boost::system::generic_category()};
          }
          if (!result) {
            try {
              device.execute_truncate_prefix(operation->start_block_, std::move(operation->delete_extent_));
            } catch (const boost::system::system_error & error) {
              result = error.code();
              device.record_io_error(result);
            }
          }
          operation->handler_(result);
        }

      public:
        truncate_prefix_operation(std::size_t start_block,
                                  bool allow_appends, DeleteExtent && delete_extent, Handler && handler)
          : destructive_operation(&complete_truncate, &ready_impl, allow_appends),
            start_block_(start_block),
            delete_extent_(std::move(delete_extent)), handler_(std::move(handler))
        {
        }

        static bool ready_impl(const queued_operation * base, const block_device & device)
        {
          const auto & operation = *static_cast<const truncate_prefix_operation *>(base);
          if (device.extent_topology_locked_ || device.append_state_locked_) {
            return false;
          }
          if (operation.start_block_ < device.block_number_begin() ||
              operation.start_block_ > device.block_number_end()) {
            return true;
          }
          if (!operation.append_compatible()) {
            return device.io_drained();
          }
          // Retained extents, including a partially reclaimed boundary extent,
          // stay alive. Tail writes need not drain before deleting older files.
          if (operation.start_block_ == device.block_number_end()) {
            return device.io_drained();
          }
          const auto retained = device.extent_containing_block(operation.start_block_);
          BOOST_ASSERT(retained != device.extents_.end());
          // Preserve block-level durability requests before deleting history,
          // independently of the extent lifetime checks below.
          for (const auto & block : device.in_transit_blocks_) {
            if (block.second.sync_requested() || block.second.sync_in_progress()) {
              return false;
            }
          }
          for (auto it = device.extents_.begin(); it != retained; ++it) {
            if (it->second.outstanding.total() != 0) {
              return false;
            }
          }
          // Inactive physical I/O does not imply absence of pending block work.
          return device.in_transit_blocks_.empty() ||
            device.in_transit_blocks_.begin()->first >= retained->first;
        }
      };

      // Clear completes synchronously after draining I/O.
      template<typename CreateExtent, typename DeleteExtent, typename Handler>
      class clear_operation : public destructive_operation
      {
        std::size_t begin_;
        CreateExtent create_extent_;
        DeleteExtent delete_extent_;
        Handler handler_;

        static void complete_clear(void * owner, sync_callback * base,
                                   const boost::system::error_code & ec)
        {
          std::unique_ptr<clear_operation> operation(static_cast<clear_operation *>(base));
          if (owner == nullptr) {
            return;
          }
          auto & device = *static_cast<block_device *>(owner);
          operation_dispatch_guard completion(device);
          auto result = ec;
          if (!ec) {
            try {
              append_state_guard append_state(device);
              extent_topology_guard topology(device);
              device.partial_block_.reset();
              for (auto & extent : device.extents_) {
                operation->delete_extent_(extent.second.release_file());
              }
              device.extents_.clear();
              device.block_number_begin_ = operation->begin_;
              device.num_blocks_ = 0;
              device.extents_.emplace(operation->begin_, operation->create_extent_());
            } catch (const boost::system::system_error & error) {
              result = error.code();
              device.record_io_error(result);
            }
          }
          operation->handler_(result);
        }

      public:
        clear_operation(std::size_t begin, CreateExtent && create_extent,
                        DeleteExtent && delete_extent, Handler && handler)
          : destructive_operation(&complete_clear, &ready_impl), begin_(begin),
            create_extent_(std::move(create_extent)), delete_extent_(std::move(delete_extent)),
            handler_(std::move(handler))
        {
        }

        static bool ready_impl(const queued_operation *, const block_device & device)
        {
          return !device.append_state_locked_ && !device.extent_topology_locked_ &&
            device.io_drained();
        }
      };

      class flush_operation : public queued_operation
      {
        static void complete_flush(void * owner, sync_callback * base,
                                   const boost::system::error_code & ec)
        {
          std::unique_ptr<flush_operation> operation(static_cast<flush_operation *>(base));
          if (owner == nullptr) {
            return;
          }
          auto & device = *static_cast<block_device *>(owner);
          if (!ec) {
            // Inline I/O completion may reenter the device during submission.
            append_state_guard append_state(device);
            device.execute_flush();
          }
        }

      public:
        flush_operation() : queued_operation(&complete_flush, &ready_impl)
        {
        }

        static bool ready_impl(const queued_operation *, const block_device & device)
        {
          return !device.append_state_locked_ && !device.extent_topology_locked_;
        }
      };

      template<typename Buffers, typename Handler>
      class read_operation : public queued_operation
      {
        std::size_t block_;
        Buffers buffers_;
        Handler handler_;

        static void complete_read(void * owner, sync_callback * base,
                                  const boost::system::error_code & ec)
        {
          std::unique_ptr<read_operation> operation(static_cast<read_operation *>(base));
          if (owner == nullptr) {
            return;
          }
          auto & device = *static_cast<block_device *>(owner);
          operation_dispatch_guard completion(device);
          if (ec) {
            operation->handler_(ec, 0);
          } else {
            device.execute_read_block(operation->block_, operation->buffers_, std::move(operation->handler_));
          }
        }

      public:
        read_operation(std::size_t block, const Buffers & buffers, Handler handler)
          : queued_operation(&complete_read, &ready_impl, false, true), block_(block), buffers_(buffers),
            handler_(std::move(handler))
        {
        }

        static bool ready_impl(const queued_operation *, const block_device & device)
        {
          return !device.append_state_locked_ && !device.extent_topology_locked_;
        }
      };

      template<typename Handler>
      class position_operation : public queued_operation
      {
        Handler handler_;

        static void complete_position(void * owner, sync_callback * base,
                                      const boost::system::error_code & ec)
        {
          std::unique_ptr<position_operation> operation(static_cast<position_operation *>(base));
          if (owner == nullptr) {
            return;
          }
          auto & device = *static_cast<block_device *>(owner);
          operation_dispatch_guard completion(device);
          operation->handler_(ec, ec ? 0 : device.remaining_in_block());
        }

      public:
        explicit position_operation(Handler handler)
          : queued_operation(&complete_position, &ready_impl), handler_(std::move(handler))
        {
        }

        static bool ready_impl(const queued_operation *, const block_device & device)
        {
          return !device.append_state_locked_;
        }
      };

      template<typename Handler>
      class sync_operation : public queued_operation
      {
        bool flush_;
        Handler handler_;

        static void complete_sync(void * owner, sync_callback * base,
                                  const boost::system::error_code & ec)
        {
          auto operation = std::unique_ptr<sync_operation>(static_cast<sync_operation *>(base));
          if (owner == nullptr) {
            return;
          }
          auto & device = *static_cast<block_device *>(owner);
          BOOST_ASSERT(!device.queued_sync_in_progress_);
          device.queued_sync_in_progress_ = true;
          auto done = [&device, handler = std::move(operation->handler_)]
                      (boost::system::error_code result) mutable {
            operation_dispatch_guard completion(device);
            device.queued_sync_in_progress_ = false;
            handler(result);
          };
          if (ec) {
            done(ec);
          } else if (operation->flush_) {
            device.execute_flush_and_sync(std::move(done));
          } else {
            device.sync_extent(std::move(done));
          }
        }

      public:
        sync_operation(bool flush, Handler && handler)
          : queued_operation(&complete_sync, &ready_impl), flush_(flush), handler_(std::move(handler))
        {
        }

        static bool ready_impl(const queued_operation *, const block_device & device)
        {
          // Retain the queued-sync drain policy, unlike direct sync submission.
          return !device.append_state_locked_ && !device.extent_topology_locked_ &&
            device.io_drained();
        }
      };

      // Request ordering, separate from I/O lifetime protection. Tail appends
      // may bypass only pending append-compatible prefix reclamation.
      sync_callback::queue_type pending_operations_;
      // Conservative completion-ordering barrier for requests other than reads
      // and writes during a dispatched queued sync (including flush-and-sync).
      // Released before its caller's callback. Acceptance is not durability;
      // rollover still drains I/O before sealing and creating a successor.
      // Direct syncs do not acquire it; data protection uses resource guards.
      bool queued_sync_in_progress_ {false};
      // Prevents recursive entry into the queue dispatcher, not direct-path calls.
      bool dispatching_operations_ {false};
      // Nested submission/completion scopes defer queued dispatch until state
      // updates finish. Unlike exclusive ownership, this does not block direct paths.
      std::size_t dispatch_deferral_depth_ {0};
      boost::system::error_code io_error_;

      // Derive lifetime dependencies from their owners, including rollover seals.
      // There are no independent global I/O counts to maintain.
      std::size_t outstanding_syncs() const
      {
        std::size_t count = 0;
        for (const auto & extent : extents_) {
          count += extent.second.outstanding.syncs;
        }
        return count;
      }

      // Physical disk reads only; cache copies do not hold extent references.
      std::size_t outstanding_reads() const
      {
        std::size_t count = 0;
        for (const auto & extent : extents_) {
          count += extent.second.outstanding.reads;
        }
        return count;
      }

      // Conservative device-wide drain, not a resource lock. Include pending
      // block work even when no physical I/O currently holds an extent reference.
      bool io_drained() const
      {
        return in_transit_blocks_.empty() && outstanding_syncs() == 0 &&
          outstanding_reads() == 0;
      }

      // Defer queued operations until the enclosing submission or callback has finished
      // updating state. Nested/reentrant scopes defer together; the outermost destructor
      // attempts dispatch, subject to readiness and queued-sync ordering.
      class operation_dispatch_guard
      {
        block_device & device_;
      public:
        explicit operation_dispatch_guard(block_device & device) : device_(device)
        {
          ++device_.dispatch_deferral_depth_;
        }
        ~operation_dispatch_guard() noexcept(false)
        {
          --device_.dispatch_deferral_depth_;
          if (std::uncaught_exceptions() == 0) {
            device_.dispatch_operations();
          }
        }
      };

      void dispatch_operations()
      {
        if (dispatching_operations_ || dispatch_deferral_depth_ != 0 ||
            extent_topology_locked_) {
          return;
        }
        dispatching_operations_ = true;
        struct reset_dispatch
        {
          bool & dispatching;
          ~reset_dispatch() { dispatching = false; }
        } reset {dispatching_operations_};
        while (!pending_operations_.empty() && !extent_topology_locked_ &&
               (!queued_sync_in_progress_ ||
                static_cast<queued_operation &>(pending_operations_.front()).sync_compatible()) &&
               (io_error_ ||
                static_cast<queued_operation &>(pending_operations_.front()).ready(*this))) {
          // Each operation acquires its own resources or ordering barrier.
          auto operation = &pending_operations_.front();
          pending_operations_.pop_front();
          operation->complete(this, io_error_);
        }
      }

      bool can_append() const
      {
        if (extent_topology_locked_ || append_state_locked_) {
          return false;
        }
        // Even a data-compatible append must respect pending ordering barriers.
        for (const auto & operation : pending_operations_) {
          if (!static_cast<const queued_operation &>(operation).append_compatible()) {
            return false;
          }
        }
        return true;
      }

      void record_io_error(const boost::system::error_code & ec)
      {
        if (ec && !io_error_) {
          io_error_ = ec;
          BOOST_LOG_TRIVIAL(error) << "[block_device] I/O failed: " << ec;
          for (auto & block : in_transit_blocks_) {
            block.second.fail_sync_callbacks(io_error_);
          }
        }
      }

    protected:
      void require_healthy() const
      {
        if (io_error_) {
          throw std::runtime_error("Block device failed: " + io_error_.message());
        }
      }

    private:
      std::size_t physical_block_number_end() const
      {
        return block_number_begin_ + num_blocks_;
      }

      std::size_t active_extent_block_begin() const
      { 
        return extents_.rbegin()->first;
      }

      extent_type & active_extent()
      {
        return extents_.rbegin()->second.file;
      }

      typename extent_map::iterator extent_containing_block(std::size_t block_number)
      {
        return interval_containing_key(extents_, block_number);
        // auto it = extents_.upper_bound(block_number);
        // return it != extents_.begin() ? --it : extents_.end();
      }

      typename extent_map::const_iterator extent_containing_block(std::size_t block_number) const
      {
        return interval_containing_key(extents_, block_number);
      }

      boost::system::error_code initialize_partial_block()
      {
        // See if the last block is partial and if so, load it up
        auto extent_size = active_extent().seek(0, extent_type::seek_end);
        auto begin_last_block = BLOCK_SIZE()*(extent_size/BLOCK_SIZE());
        if (extent_size != begin_last_block) {
          if (partial_block_.begin() != nullptr) {
            partial_block_.rewind();
          } else {
            partial_block_.allocate();
          }
          boost::asio::mutable_buffer buf(partial_block_.begin(), extent_size - begin_last_block);
          boost::system::error_code ec;
          auto bytes_read = active_extent().read_at(buf, begin_last_block, ec);
          if (!ec && bytes_read != extent_size - begin_last_block) {
            ec = boost::system::error_code(EIO, boost::system::generic_category());
          }
          if (ec) {
            record_io_error(ec);
            return ec;
          }
          partial_block_.set_limit(partial_block_.begin() + bytes_read);
          partial_block_.mark_submitted();
        } else if (partial_block_.begin() != nullptr) {
          partial_block_.rewind();
        }
        return {};
      }

      std::size_t device_size()
      {
        if (0 == extents_.size()) {
          return 0;
        }
        auto it = extents_.rbegin();
        return BLOCK_SIZE()*it->first + it->second.file.seek(0, extent_type::seek_end) -
          BLOCK_SIZE()*block_number_begin_;
      }
      
      void async_write_in_transit_block(block_identifier block, uint8_t * to_write)
      {
        auto it = block.position;
        BOOST_ASSERT(!it->second.write_in_progress());
        it->second.request_write();
        auto block_number = it->first;
        auto cb = [this, block] (boost::system::error_code ec, std::size_t bytes_transferred) {
          this->write_block_completion(block, ec, bytes_transferred);
        };
        auto extent_it = extent_containing_block(block_number);
        BOOST_ASSERT(extent_it != extents_.end());
        BOOST_ASSERT(extent_it->first <= block_number);
        uint64_t extent_offset = BLOCK_SIZE()*(block_number - extent_it->first) +
          std::distance(it->second.block_begin(), it->second.block_ptr());
        auto buf = boost::asio::buffer(it->second.block_ptr(), std::distance(it->second.block_ptr(), to_write));
        extent_it->second.async_write_at(buf, extent_offset, std::move(cb));
      }
      
      void write_block_completion(block_identifier block, boost::system::error_code ec, std::size_t bytes_transferred)
      {
        operation_dispatch_guard completion(*this);
        if (ec) {
          record_io_error(ec);
          block.position->second.fail_sync_callbacks(io_error_);
          return;
        }
        if (io_error_) {
          block.position->second.fail_sync_callbacks(io_error_);
          return;
        }
        auto & blocks = block.blocks;
        auto it = block.position;
        auto block_number = it->first;
        // Update in transit block with result of the IO
        it->second.write_handler(bytes_transferred);
        if (!it->second.no_writes_pending()) {
          async_write_in_transit_block(block, it->second.flush_end());
          return;
        }
        if (it->second.block_ptr() == it->second.block_end()) {
          it->second.complete_block();
        }
        // All writes of this block to extent manager have been completed,
        BOOST_ASSERT(it->second.no_writes_pending());
        if (!it->second.sync_requested() && !it->second.sync_in_progress()) {
          BOOST_LOG_TRIVIAL(debug) << "[block_device::write_block_completion] Block number " << block_number
                                   << " with block address " << (void *) it->second.block_begin()
                                   << " completed all writes and no sync pending";
          // All writes are completed and no sync has been requested so we can remove
          blocks.erase(it);
        }
        // Check to see if any syncs can be issued now.
        // Issuing a block sync for block N requires that all blocks M for M <= N are fully written.
        // Also completing this block N may allow syncs for block M with M >= N to be issued.
        auto sync_it = blocks.begin();
        auto sync_end = blocks.end();
        while (sync_it != sync_end && sync_it->second.block_completed()) {
          auto ready = sync_it++;
          // Any completed blocks preceeding block_number must already have sync in progress (otherwise
          // the in_transit_block would have been deleted).
          BOOST_ASSERT(ready->first >= block_number || ready->second.sync_in_progress());
          BOOST_LOG_TRIVIAL(trace) << "[block_device::write_block_completion] Block number " << ready->first
                                   << " is completed"
                                   << " sync_in_progress = " << ready->second.sync_in_progress()
                                   << " should_issue_sync = " << ready->second.should_issue_sync();
          if (ready->second.should_issue_sync()) {
            ready->second.issue_sync();
            BOOST_LOG_TRIVIAL(debug) << "[block_device::write_block_completion] Issuing queued sync request for completed block number " << ready->first;
            auto cb = [this, block = block_identifier{blocks, ready}] (boost::system::error_code ec) {
              this->sync_block_completion(block, ec);
            };
            // TODO: I suppose we could only issue a single sync per extent and chain all the callbacks
            // associated with that extent together into a composite callback
            sync_extent(std::move(cb));
          }
        }
        // First uncompleted block may still be sync-able if it is fully written/flushed to extent manager
        if (sync_it != sync_end) {
          BOOST_LOG_TRIVIAL(trace) << "[block_device::write_block_completion] Block number " << sync_it->first
                                   << " with block address " << (void *) sync_it->second.block_begin()
                                   << " is first uncompleted block"
                                   << " sync_in_progress = " << sync_it->second.sync_in_progress()
                                   << " should_issue_sync = " << sync_it->second.should_issue_sync()
                                   << " block_ptr = " << (void *) sync_it->second.block_ptr()
                                   << " block_end = " << (void *) sync_it->second.block_end()
                                   << " flush_end = " << (void *) sync_it->second.flush_end();
          if (sync_it->second.no_writes_pending() && sync_it->second.should_issue_sync()) {
            sync_it->second.issue_sync();
            BOOST_LOG_TRIVIAL(debug) << "[block_device::write_block_completion] Issuing queued sync request for uncompleted fully flushed block number " << sync_it->first
                                     << " with block address " << (void *) sync_it->second.block_begin();
            auto cb = [this, block = block_identifier{blocks, sync_it}] (boost::system::error_code ec) {
              this->sync_block_completion(block, ec);
            };
            sync_extent(std::move(cb));
          }
        }
      }

      void sync_block_completion(block_identifier block, boost::system::error_code ec)
      {
        operation_dispatch_guard completion(*this);
        if (ec || io_error_) {
          record_io_error(ec);
          block.position->second.fail_sync_callbacks(io_error_);
          return;
        }
        auto & blocks = block.blocks;
        auto it = block.position;
        auto block_number = it->first;
        it->second.sync_handler(ec);
        if (it->second.no_writes_pending()) {
          if (!it->second.sync_requested()) {
            BOOST_LOG_TRIVIAL(debug) << "[block_device::sync_block_completion] Block number " << block_number
                                     << " with block address " << (void *) it->second.block_begin()
                                     << " completed all writes and no sync pending";
            blocks.erase(it);
          } else {
            it->second.issue_sync();
            BOOST_LOG_TRIVIAL(debug) << "[block_device::sync_block_completion] Issuing queued sync request for block number " << it->first
                                     << " with block address " << (void *) it->second.block_begin();
            auto cb = [this, block] (boost::system::error_code ec) {
              this->sync_block_completion(block, ec);
            };
            sync_extent(std::move(cb));
          }
        } else {
          BOOST_LOG_TRIVIAL(debug) << "[block_device::sync_block_completion] Completed sync for block number " << it->first
                                   << " with block address " << (void *) it->second.block_begin()
                                   << " block has writes pending";
        }
      }

    public:
      block_device(extent_type && extent)
        :
        num_blocks_(0)
      {
        extents_.emplace(std::piecewise_construct,
                         std::forward_as_tuple(block_number_end()),
                         std::forward_as_tuple(std::move(extent)));
        auto sz = active_extent().seek(0, extent_type::seek_end);
        if (sz != BLOCK_SIZE()*(sz/BLOCK_SIZE())) {
          num_blocks_ = sz/BLOCK_SIZE() + 1;
          auto ec = initialize_partial_block();
          if (ec) {
            throw std::runtime_error("Failed to load partial log block: " + ec.message());
          }
          BOOST_LOG_TRIVIAL(info) << "[block_device::block_device] Initializing with single extent of size " << sz
                                  << " " << (num_blocks_ - 1) << " full blocks"
                                  << " and one partial block of size " << partial_block_.size();
        } else {
          num_blocks_ = sz/BLOCK_SIZE();
          BOOST_LOG_TRIVIAL(info) << "[block_device::block_device] Initializing with single extent of size " << sz
                                  << " " << num_blocks_ << " full blocks";
        }
      }

      template<typename _Iterator>
      block_device(_Iterator begin,
                   _Iterator end)
        :
        num_blocks_(0)
      {
        std::size_t total_sz = 0;
        for(auto it = begin; it != end; ++it) {
          auto sz = it->seek(0, extent_type::seek_end);
          total_sz += sz;
          auto next = it;
          next++;
          if (next != end && sz != BLOCK_SIZE()*(sz/BLOCK_SIZE())) {
            throw std::runtime_error("Block device being initialized with a non-terminal file that has a partial block");
          }
          extents_.emplace(block_number_end(), std::move(*it));
          num_blocks_ += sz/BLOCK_SIZE();
          if (sz != BLOCK_SIZE()*(sz/BLOCK_SIZE())) {
            num_blocks_ += 1;
          }
        }
        if (!extents_.empty()) {
          auto ec = initialize_partial_block();
          if (ec) {
            throw std::runtime_error("Failed to load partial log block: " + ec.message());
          }
        }
        if (partial_block_.size() != 0) {
          BOOST_LOG_TRIVIAL(info) << "[block_device::block_device] Initializing with " << std::distance(begin, end)
                                  <<" extents of total size " << total_sz
                                  << " " << (num_blocks_ - 1) << " full blocks"
                                  << " and one partial block of size " << partial_block_.size();
        } else {
          BOOST_LOG_TRIVIAL(info) << "[block_device::block_device] Initializing with " << std::distance(begin, end)
                                  <<" extents of total size " << total_sz
                                  << " " << num_blocks_ << " full blocks";
        }
      }
            
      ~block_device()
      {
        while (!pending_operations_.empty()) {
          pending_operations_.pop_front_and_dispose([](sync_callback * operation) {
            operation->destroy();
          });
        }
        // Must flush synchronously because we won't be around to handle a callback!
        if (!io_error_ && partial_block_.pending()) {
          auto buf = partial_block_.pending_buffer();
          boost::system::error_code ec;
          active_extent().write(buf, ec);
        }
        // The device must outlive its I/O callbacks.
        if (!in_transit_blocks_.empty()) {
          BOOST_LOG_TRIVIAL(warning) << "[block_device::~block_device] Deleting block device with " << in_transit_blocks_.size()
                                     << " block I/Os outstanding";
        }
      }

      std::size_t size()
      {
        // Snapshot only, including any partially accepted write. Ordered reads
        // and position queries wait for append/range ownership to be released.
        return physical_size();
      }

    private:
      std::size_t physical_size() const
      {
        if (partial_block_.size() != 0) {
          return BLOCK_SIZE()*(num_blocks_ - 1) + partial_block_.size();
        }
        return BLOCK_SIZE()*num_blocks_;
      }

    protected:
      bool append_state_locked() const
      {
        return append_state_locked_;
      }

      bool extent_topology_locked() const
      {
        return extent_topology_locked_;
      }

      // Testing only: inspect lifetime uses without changing readiness policy.
      auto extent_io_counts(std::size_t block_number)
      {
        auto it = extent_containing_block(block_number);
        BOOST_ASSERT(it != extents_.end());
        return it->second.outstanding;
      }

      std::size_t extent_io_count(std::size_t block_number)
      {
        return extent_io_counts(block_number).total();
      }

      // Testing only: borrowed view of the partial block.
      // Production callers must use read_block().
      boost::asio::const_buffer block() const
      {
        require_healthy();
        if (queued_sync_in_progress_ || extent_topology_locked_ || append_state_locked_ ||
            !pending_operations_.empty()) {
          throw std::logic_error("Block device operation requires queued operations to complete");
        }
        return boost::asio::buffer(partial_block_.begin(), partial_block_.size());
      }

    public:
      std::size_t remaining_in_block() const
      {
        // Snapshot only: callers needing ordering use the callback overload.
        return partial_block_.remaining();
      }

      // Framing must obtain the append position after preceding destructive
      // operations, not predict the position while they are still pending.
      template<typename Handler>
      void remaining_in_block(Handler && handler)
      {
        operation_dispatch_guard submission(*this);
        if (!queued_sync_in_progress_ && can_append()) {
          handler(io_error_, io_error_ ? 0 : remaining_in_block());
        } else {
          pending_operations_.push_back(*new position_operation<std::decay_t<Handler>>(
            std::forward<Handler>(handler)));
        }
      }

      // Completion may run inline. Success consumes the input and makes it
      // readable, but does not imply physical write completion or durability.
      // Acceptance may overlap an earlier sync; that sync does not guarantee
      // durability of this write, even if its completion arrives afterward.
      // Keep input valid until completion; span is only valid on success.
      // Conflicting barriers and extent rollover defer completion without
      // copying the input. Rollover drains I/O and seals the old extent before
      // creating its successor.
      template<typename CreateExtent, typename TouchExtent, typename Handler>
      void write(const uint8_t * data, std::size_t len, std::size_t blocks_per_extent,
                 CreateExtent && create_extent, TouchExtent && touch_extent, Handler && handler)
      {
        operation_dispatch_guard submission(*this);
        if (can_append()) {
          accept_write(data, len, blocks_per_extent, std::forward<CreateExtent>(create_extent),
                       std::forward<TouchExtent>(touch_extent), std::forward<Handler>(handler),
                       append_state_guard(*this));
        } else {
          pending_operations_.push_back(*new write_operation<
            std::decay_t<CreateExtent>, std::decay_t<TouchExtent>, std::decay_t<Handler>>(
              data, len, blocks_per_extent, std::forward<CreateExtent>(create_extent),
              std::forward<TouchExtent>(touch_extent), std::forward<Handler>(handler)));
        }
      }

    private:
      template<typename CreateExtent, typename TouchExtent, typename Handler>
      void accept_write(const uint8_t * data, std::size_t len, std::size_t blocks_per_extent,
                        CreateExtent && create_extent, TouchExtent && touch_extent, Handler && handler,
                        append_state_guard append_state, span_type span = {}, bool first = true)
      {
        BOOST_ASSERT(!extent_topology_locked_);
        BOOST_ASSERT(append_state_locked_);
        operation_dispatch_guard completion(*this);
        if (!io_error_) {
          try {
            execute_write(data, len, blocks_per_extent, std::forward<CreateExtent>(create_extent),
                          std::forward<TouchExtent>(touch_extent), span, first);
          } catch (const boost::system::system_error & error) {
            record_io_error(error.code());
          }
        }
        if (!io_error_ && len != 0) {
          // Transfer append/range ownership to the continuation while waiting
          // for old I/O and sealing. Its ready() must not wait on its own lock.
          // Resume ahead of later requests: they may need the lock it owns.
          pending_operations_.push_front(*new rollover_operation<
            std::decay_t<CreateExtent>, std::decay_t<TouchExtent>, std::decay_t<Handler>>(
              data, len, blocks_per_extent, std::forward<CreateExtent>(create_extent),
              std::forward<TouchExtent>(touch_extent), std::forward<Handler>(handler),
              std::move(append_state), span, first));
          return;
        }
        append_state.release();
        handler(io_error_, span);
      }

      template<typename CreateExtent, typename TouchExtent>
      void execute_write(const uint8_t * & data, std::size_t & len, std::size_t blocks_per_extent,
                         CreateExtent && create_extent, TouchExtent && touch_extent,
                         span_type & ret, bool & first)
      {
        BOOST_ASSERT(!extent_topology_locked_);
        BOOST_ASSERT(append_state_locked_);
        while(len > 0) {
          if (io_error_) {
            break;
          }
          // TODO: Limit amount of memory for outstanding IOs
          if (nullptr == partial_block_.begin()) {
            if (!extents_.empty() &&
                physical_block_number_end() == extents_.rbegin()->first + blocks_per_extent) {
              return;
            }
            if (extents_.empty()) {
              BOOST_ASSERT(extents_.end() == extents_.find(physical_block_number_end()));
              try {
                extent_topology_guard topology(*this);
                extents_.emplace(physical_block_number_end(), create_extent());
              } catch (const boost::system::system_error & error) {
                record_io_error(error.code());
                throw;
              }
            }
            partial_block_.allocate();
            num_blocks_ += 1;
          }
          if (first) {
            ret.first = physical_block_number_end()-1;
            first = false;
          }
          ret.second = physical_block_number_end()-1;
          const auto to_copy = partial_block_.append(data, len);
          data += to_copy;
          len -= to_copy;

          // Let caller know this extent has been written to
          try {
            touch_extent(active_extent());
          } catch (const boost::system::system_error & error) {
            record_io_error(error.code());
            throw;
          }

          if (partial_block_.full()) {
            auto in_transit_it = in_transit_blocks_.find(physical_block_number_end()-1);
            // If block has no writes active then we can issue a write immediately.
            // Note there may be an in_transit_block if there are sync's pending.
            if (in_transit_it == in_transit_blocks_.end() ||
                !in_transit_it->second.write_in_progress()) {
              BOOST_LOG_TRIVIAL(debug) << "[block_device::write] Block number " << (physical_block_number_end() - 1)
                                       << " with block address " << (void *) partial_block_.begin()
                                       << " completed: initiating device write starting at "
                                       << (void *) partial_block_.cursor();
              if (in_transit_it == in_transit_blocks_.end()) {
                // Can this fail?  Right now we are assuming this is atomic(not a composed operation) 
                // and that we can have multiple async_writes outstanding.  In fact this is an atomic operation
                // but it is worth pointing out the assumption
                in_transit_it = in_transit_blocks_.emplace(std::piecewise_construct,
                                           std::forward_as_tuple(physical_block_number_end()-1),
                                           std::forward_as_tuple(partial_block_, false)).first;
              } else {
                in_transit_it->second.request_flush(partial_block_.limit());
                in_transit_it->second.request_write();
              }
              auto buf = partial_block_.pending_buffer();
              uint64_t extent_offset = BLOCK_SIZE()*(physical_block_number_end() - 1  - active_extent_block_begin()) +
                partial_block_.cursor_offset();
              // Must clear these before the write call just in case the write is synchronous (and calls back immediately).
              partial_block_.reset();
              extents_.rbegin()->second.async_write_at(buf, extent_offset,
                                             [this, block = block_identifier{in_transit_blocks_, in_transit_it}] (boost::system::error_code ec, std::size_t bytes_transferred) {
                                               this->write_block_completion(block, ec, bytes_transferred);
                                             });
            } else {
              in_transit_it->second.request_flush(partial_block_.limit());
              BOOST_LOG_TRIVIAL(debug) << "[block_device::write] Block number " << (physical_block_number_end() - 1)
                                       << " with block address " << (void *) partial_block_.begin()
                                       << " being written but already in transit with reason " << to_string(in_transit_it->second.reason())
                                       << " and block address " << (void *) in_transit_it->second.block_begin();
              partial_block_.reset();
            }
          }
        }
      }

    public:
      void flush()
      {
        operation_dispatch_guard submission(*this);
        require_healthy();
        if (queued_sync_in_progress_ || !can_append()) {
          pending_operations_.push_back(*new flush_operation());
        } else {
          execute_flush();
        }
      }

    private:
      void execute_flush()
      {
          if (partial_block_.pending()) {
            // TODO: Hmmmm, I don't think we should ever have block_done = true
            BOOST_ASSERT(!partial_block_.full());
            bool block_done = partial_block_.full();
            auto in_transit_it = in_transit_blocks_.find(physical_block_number_end()-1);
            auto update_block = [this, block_done] () {
              if (block_done) {
                partial_block_.reset();
              } else {
                partial_block_.mark_submitted();
              }
            };
            if (in_transit_it == in_transit_blocks_.end() ||
                !in_transit_it->second.write_in_progress()) {
              if (in_transit_it == in_transit_blocks_.end()) {
                in_transit_it = in_transit_blocks_.emplace(std::piecewise_construct,
                                           std::forward_as_tuple(physical_block_number_end()-1),
                                           std::forward_as_tuple(partial_block_, true)).first;
              } else {
                in_transit_it->second.request_flush(partial_block_.limit());
                in_transit_it->second.request_write();
              }
              auto buf = partial_block_.pending_buffer();
              uint64_t extent_offset = BLOCK_SIZE()*(physical_block_number_end() - 1  - active_extent_block_begin()) +
                partial_block_.cursor_offset();
              BOOST_LOG_TRIVIAL(debug) << "[block_device::flush] Block number " << (physical_block_number_end() - 1)
                                       << " with block address " << (void *) partial_block_.begin()
                                       << " flushing " << buf.size() << " bytes starting at offset " << partial_block_.cursor_offset()
                                       << " of current block and offset " << extent_offset
                                       << " of extent beginning at block " << active_extent_block_begin();
              // Must update these before the write call just in case the write is synchronous (and calls back immediately).
              update_block();
              extents_.rbegin()->second.async_write_at(buf, extent_offset,
                                             [this, block = block_identifier{in_transit_blocks_, in_transit_it}] (boost::system::error_code ec, std::size_t bytes_transferred) {
                                               this->write_block_completion(block, ec, bytes_transferred);
                                             });
            } else {
              in_transit_it->second.request_flush(partial_block_.limit());
              BOOST_LOG_TRIVIAL(debug) << "[block_device::flush] Block number " << (physical_block_number_end() - 1)
                                       << " with block address " << (void *) partial_block_.begin()
                                       << " request to offset " << partial_block_.size()
                                       << " of block but already in transit with reason " << to_string(in_transit_it->second.reason())
                                       << " and block address " << (void *) in_transit_it->second.block_begin();
              update_block();
            }
          }
      }

    public:
      template<typename FileOpHandler>
      void sync(FileOpHandler && handler)
      {
        operation_dispatch_guard submission(*this);
        require_healthy();
        if (queued_sync_in_progress_ || extent_topology_locked_ || append_state_locked_ ||
            !pending_operations_.empty()) {
          pending_operations_.push_back(*new sync_operation<std::decay_t<FileOpHandler>>(false, std::move(handler)));
        } else {
          sync_extent(std::move(handler));
        }
      }

    private:
      template<typename FileOpHandler>
      void sync_extent(FileOpHandler && handler)
      {
        // Keep snapshot targets alive until every submission finishes, including
        // targets not yet counted when earlier completions run inline.
        operation_dispatch_guard submission(*this);
        if (extents_.empty()) {
          handler(boost::system::error_code());
          return;
        }
        struct sync_batch
        {
          std::size_t pending;
          boost::system::error_code error;
          std::decay_t<FileOpHandler> callback;
          sync_batch(std::size_t count, FileOpHandler && cb)
            : pending(count), callback(std::move(cb))
          {
          }
        };
        auto batch = std::make_shared<sync_batch>(extents_.size(), std::move(handler));
        // Snapshot the targets, not the map structure. Each entry tracks its own
        // sync from submission until completion.
        std::vector<std::pair<std::size_t, extent_entry *>> extents;
        for (auto & extent : extents_) {
          extents.emplace_back(extent.first, &extent.second);
        }
        for (auto extent : extents) {
          extent.second->async_sync([this, batch, block_number = extent.first]
                                   (boost::system::error_code ec) mutable {
            operation_dispatch_guard completion(*this);
            record_io_error(ec);
            if (ec && !batch->error) {
              batch->error = ec;
            }
            BOOST_LOG_TRIVIAL(debug) << "[block_device::sync] Extent starting at block "
                                    << block_number << " completed with result " << ec;
            if (--batch->pending == 0) {
              batch->callback(batch->error);
            }
          });
        }
      }

    public:
      template<typename FileOpHandler>
      void flush_and_sync(FileOpHandler && handler)
      {
        operation_dispatch_guard submission(*this);
        require_healthy();
        if (queued_sync_in_progress_ || extent_topology_locked_ || append_state_locked_ ||
            !pending_operations_.empty()) {
          pending_operations_.push_back(*new sync_operation<std::decay_t<FileOpHandler>>(true, std::move(handler)));
        } else {
          execute_flush_and_sync(std::move(handler));
        }
      }

    private:
      template<typename FileOpHandler>
      void execute_flush_and_sync(FileOpHandler && handler)
      {
          if (partial_block_.pending()) {
            // TODO: Hmmmm, I don't think we should ever have block_done = true
            BOOST_ASSERT(!partial_block_.full());
            bool block_done = partial_block_.full();
            auto in_transit_it = in_transit_blocks_.find(physical_block_number_end()-1);
            auto update_block = [this, block_done] () {
              if (block_done) {
                partial_block_.reset();
              } else {
                partial_block_.mark_submitted();
              }
            };
            if (in_transit_it == in_transit_blocks_.end() ||
                !in_transit_it->second.write_in_progress()) {
              BOOST_LOG_TRIVIAL(debug) << "[block_device::flush_and_sync] Block number " << (physical_block_number_end() - 1)
                                       << " with block address " << (void *) partial_block_.begin()
                                       << " being flushed to offset " << partial_block_.size()
                                       << " current flushed offset " << partial_block_.cursor_offset();
              if (in_transit_it == in_transit_blocks_.end()) {           
                in_transit_it = in_transit_blocks_.emplace(std::piecewise_construct,
                                           std::forward_as_tuple(physical_block_number_end()-1),
                                           std::forward_as_tuple(partial_block_, std::move(handler))).first;
              } else {
                in_transit_it->second.request_flush(partial_block_.limit());
                in_transit_it->second.request_write();
                in_transit_it->second.request_sync(std::move(handler));
              }
              auto buf = partial_block_.pending_buffer();
              uint64_t extent_offset = BLOCK_SIZE()*(physical_block_number_end() - 1  - active_extent_block_begin()) +
                partial_block_.cursor_offset();
              // Must update these before the write call just in case the write is synchronous (and calls back immediately).
              update_block();
              extents_.rbegin()->second.async_write_at(buf, extent_offset,
                                             [this, block = block_identifier{in_transit_blocks_, in_transit_it}] (boost::system::error_code ec, std::size_t bytes_transferred) {
                                               this->write_block_completion(block, ec, bytes_transferred);
                                             });
            } else {
              in_transit_it->second.request_flush(partial_block_.limit());
              BOOST_LOG_TRIVIAL(debug) << "[block_device::flush_and_sync] Block number " << (physical_block_number_end() - 1)
                                       << " with block address " << (void *) partial_block_.begin()
                                       << " being flushed to offset " << partial_block_.size()
                                       << " but already in transit with reason " << to_string(in_transit_it->second.reason())
                                       << " and block address " << (void *) in_transit_it->second.block_begin();
              update_block();
              in_transit_it->second.request_sync(std::move(handler));
            }
          } else if (!in_transit_blocks_.empty()) {
            BOOST_LOG_TRIVIAL(debug) << "[block_device::flush_and_sync] Block number " << (physical_block_number_end() - 1)
                                     << " with block address " << (void *) partial_block_.begin()
                                     << " already requested flush to offset " << partial_block_.size()
                                     << " and is in transit with reason " << to_string(in_transit_blocks_.rbegin()->second.reason())
                                     << " and final block address " << (void *) in_transit_blocks_.rbegin()->second.block_begin()
                                     << ". Sync will be issued when flush completes";
            // Sync after last in transit block (and predecessors) is written.
            in_transit_blocks_.rbegin()->second.request_sync(std::move(handler));
          } else {
            BOOST_LOG_TRIVIAL(debug) << "[block_device::flush_and_sync] Block number " << (physical_block_number_end() - 1)
                                     << " with block address " << (void *) partial_block_.begin()
                                     << " already completed flush to offset " << partial_block_.size()
                                     << " issuing sync request";
            // Everything written already just sync
            sync_extent(std::move(handler));
          }
      }

    public:
      template<typename CreateExtent, typename DeleteExtent, typename FileOpHandler>
      void clear(std::optional<uint64_t> block_number_begin,
                 CreateExtent && create_extent,
                 DeleteExtent && delete_extent,
                 FileOpHandler && handler)
      {
        operation_dispatch_guard submission(*this);
        require_healthy();
        const auto begin = block_number_begin.value_or(this->block_number_begin());
        enqueue_destructive_operation(new clear_operation<
          std::decay_t<CreateExtent>, std::decay_t<DeleteExtent>, std::decay_t<FileOpHandler>>(
            begin, std::move(create_extent), std::move(delete_extent), std::move(handler)));
      }
      
      template<typename DeleteExtent, typename TouchExtent, typename FileOpHandler>
      void truncate_prefix(uint64_t start_block,
                           DeleteExtent && delete_extent,
                           TouchExtent && touch_extent,
                           FileOpHandler && handler)
      {
        operation_dispatch_guard submission(*this);
        require_healthy();
        if (start_block < block_number_begin() || start_block > block_number_end()) {
          handler(boost::system::error_code(EINVAL, boost::system::generic_category()));
          return;
        }
        if (start_block == block_number_begin()) {
          handler(boost::system::error_code());
          return;
        }
        enqueue_destructive_operation(new truncate_prefix_operation<
          std::decay_t<DeleteExtent>, std::decay_t<FileOpHandler>>(
            start_block, start_block < block_number_end(), std::move(delete_extent), std::move(handler)));
      }

    private:
      template<typename DeleteExtent>
      void execute_truncate_prefix(uint64_t start_block, DeleteExtent && delete_extent)
      {
        // Once ready, prefix reclamation is synchronous; local ownership covers
        // all mutations and releases on return, before notifying the caller.
        append_state_guard append_state(*this);
        extent_topology_guard topology(*this);
        if (start_block == physical_block_number_end()) {
          BOOST_ASSERT(outstanding_reads() == 0 && outstanding_syncs() == 0);
          BOOST_ASSERT(in_transit_blocks_.empty());
          partial_block_.reset();
          for (auto & extent : extents_) {
            delete_extent(extent.second.release_file());
          }
          extents_.clear();
          num_blocks_ = 0;
          block_number_begin_ = start_block;
          return;
        }
        auto end = extent_containing_block(start_block);
        BOOST_ASSERT (end != extents_.end());
        for(auto it = extents_.begin(); it != end; ++it) {
          delete_extent(it->second.release_file());
        }
        extents_.erase(extents_.begin(), end);
        // The extent factory owns durable namespace removal.
        num_blocks_ -= (start_block-block_number_begin_);
        block_number_begin_ = start_block;
      }

    public:
      template<typename DeleteExtent, typename TouchExtent, typename FileOpHandler>
      void truncate_suffix(uint64_t len,
                           DeleteExtent && delete_extent,
                           TouchExtent && touch_extent,
                           FileOpHandler && handler)
      {
        operation_dispatch_guard submission(*this);
        require_healthy();
        enqueue_destructive_operation(new truncate_suffix_operation<
          std::decay_t<DeleteExtent>, std::decay_t<TouchExtent>, std::decay_t<FileOpHandler>>(
            len,
            std::move(delete_extent), std::move(touch_extent), std::move(handler)));
      }

    private:
      template<typename DeleteExtent, typename TouchExtent, typename FileOpHandler>
      void execute_truncate_suffix(uint64_t len,
                                   DeleteExtent && delete_extent,
                                   TouchExtent && touch_extent,
                                   FileOpHandler && handler)
      {
        BOOST_ASSERT(extent_topology_locked_);
        BOOST_ASSERT(append_state_locked_);
        auto sz = device_size();
        if (len > physical_size()) {
          // Do not support extending file
          handler(boost::system::error_code(EINVAL, boost::system::generic_category()));
          return;
        } else if (len >= sz) {
          // This truncate is entirely within the current block so we can handle it
          // with memory operations, but its accepted record-range metadata still
          // needs shortening. A true no-op must not touch the retained extent.
          boost::system::error_code metadata_error;
          if (len < physical_size() && !extents_.empty()) {
            try {
              touch_extent(active_extent());
            } catch (const boost::system::system_error & error) {
              metadata_error = error.code();
              record_io_error(metadata_error);
            }
          }
          if (metadata_error) {
            handler(metadata_error);
            return;
          }
          if (len % BLOCK_SIZE() != 0) {
            partial_block_.set_limit(partial_block_.begin() + len % BLOCK_SIZE());
          }
          num_blocks_ = len/BLOCK_SIZE() + (len % BLOCK_SIZE() != 0);
          if (len % BLOCK_SIZE() == 0) {
            partial_block_.reset();
          }
          handler(boost::system::error_code()); 
        } else {
          num_blocks_ = len/BLOCK_SIZE() + (len % BLOCK_SIZE() != 0);
          boost::system::error_code deletion_error;
          try {
            while (!extents_.empty()) {
              auto it = std::prev(extents_.end());
              if (BLOCK_SIZE()*it->first < BLOCK_SIZE()*block_number_begin_ + len) {
                break;
              }
              delete_extent(it->second.release_file());
              extents_.erase(it);
            }
          } catch (const boost::system::system_error & error) {
            deletion_error = error.code();
            record_io_error(deletion_error);
          }
          if (deletion_error) {
            handler(deletion_error);
            return;
          }
          partial_block_.reset();
          if (extents_.empty()) {
            BOOST_ASSERT(len == 0);
            handler(boost::system::error_code());
            return;
          }
          const auto offset = BLOCK_SIZE()*block_number_begin_ + len - BLOCK_SIZE()*active_extent_block_begin();
          if (offset == active_extent().seek(0, extent_type::seek_end)) {
            handler(boost::system::error_code());
            return;
          }
          extents_.rbegin()->second.async_truncate(offset,
            [this, touch_extent = std::move(touch_extent), handler = std::move(handler)]
            (boost::system::error_code ec) mutable {
              record_io_error(ec);
              if (!ec) {
                try {
                  touch_extent(active_extent());
                  ec = initialize_partial_block();
                } catch (const boost::system::system_error & error) {
                  ec = error.code();
                  record_io_error(ec);
                }
              }
              handler(ec);
            });
        }
      }

    public:
      std::size_t block_number_begin() const
      {
        return block_number_begin_;
      }

      std::size_t block_number_end() const
      {
        return block_number_begin() + num_blocks();
      }

      std::size_t num_blocks() const
      {
        return num_blocks_;
      }

      // Cancel outstanding I/Os on the block device.
      void cancel()
      {
        for(auto & s : extents_) {
          s.second.file.cancel();
        }
      }

      template<typename _MutableBufferSequence, typename _Callback>
      void read_block(std::size_t block_number, const _MutableBufferSequence & buffers, _Callback && cb)
      {
        operation_dispatch_guard submission(*this);
        if (extent_topology_locked_ || append_state_locked_) {
          pending_operations_.push_back(*new read_operation<_MutableBufferSequence, std::decay_t<_Callback>>(
            block_number, buffers, std::forward<_Callback>(cb)));
          return;
        }
        execute_read_block(block_number, buffers, std::forward<_Callback>(cb));
      }

    private:
      template<typename Buffers, typename Callback>
      void execute_read_block(std::size_t block_number, const Buffers & buffers, Callback && cb)
      {
        if (io_error_) {
          cb(io_error_, 0);
          return;
        }
        if (block_number >= block_number_end()) {
          cb(boost::system::error_code(EINVAL, boost::system::generic_category()), 0);
          return;
        }
        if (block_number < block_number_begin()) {
          cb(boost::system::error_code(EINVAL, boost::system::generic_category()), 0);
          return;
        }
        const auto start = block_number*BLOCK_SIZE();
        const auto count = (std::min)(std::size_t(BLOCK_SIZE()),
          block_number_begin()*BLOCK_SIZE() + size() - start);
        auto snapshot = std::shared_ptr<uint8_t[]>(new uint8_t[count]);
        const auto prefix_size = count;
        auto complete = [this, snapshot, count, prefix_size, buffers, cb = std::move(cb)]
                        (boost::system::error_code ec, std::size_t bytes) mutable {
          if (!ec && bytes != prefix_size) {
            ec = boost::system::error_code(EIO, boost::system::generic_category());
            record_io_error(ec);
          }
          if (ec) {
            cb(ec, 0);
            return;
          }
          const auto copied = boost::asio::buffer_copy(buffers, boost::asio::buffer(snapshot.get(), count));
          cb(copied != count ? boost::system::error_code(ENOSPC, boost::system::generic_category()) :
                              boost::system::error_code(), copied);
        };
        if (prefix_size != 0) {
          read_physical_block(block_number, boost::asio::buffer(snapshot.get(), prefix_size),
                              std::move(complete));
        } else {
          complete({}, 0);
        }
      }

    private:
      template<typename Callback>
      void read_physical_block(std::size_t block_number, const boost::asio::mutable_buffer & buffer,
                               Callback && cb)
      {
        boost::asio::const_buffer cached;
        if (block_number + 1 == physical_block_number_end() && partial_block_.size() != 0) {
          cached = boost::asio::buffer(partial_block_.begin(), partial_block_.size());
        }
        auto cache_it = in_transit_blocks_.find(block_number);
        if (cached.size() == 0 && cache_it != in_transit_blocks_.end() &&
            !cache_it->second.block_completed()) {
          cached = boost::asio::buffer(cache_it->second.block_begin(), BLOCK_SIZE());
        }
        if (cached.size() != 0) {
          BOOST_ASSERT(cached.size() >= buffer.size());
          const auto copied = boost::asio::buffer_copy(buffer, cached);
          cb(boost::system::error_code(), copied);
        } else {
          auto it = extent_containing_block(block_number);
          BOOST_ASSERT(it != extents_.end());
          read_extent(it->second, buffer, (block_number-it->first)*BLOCK_SIZE(), std::move(cb));
        }
      }

      template<typename MutableBufferSequence, typename Callback>
      void read_extent(extent_entry & extent, const MutableBufferSequence & buffers,
                       std::size_t offset, Callback && cb)
      {
        extent.async_read_at(buffers, offset,
          [this, cb = std::move(cb)](boost::system::error_code ec, std::size_t bytes) mutable {
            operation_dispatch_guard completion(*this);
            record_io_error(ec);
            cb(ec, bytes);
          });
      }

    public:
      // These are some utility methods for looking up in a std::map that us keys that are contiguous half open intervals
      // [a,b).
      template<typename _Map>
      static typename _Map::iterator interval_containing_key(_Map & m, const typename _Map::key_type & k)
      {
        auto it = m.upper_bound(k);
        return it != m.begin() ? --it : m.end();
      }

      template<typename _Map>
      static typename _Map::const_iterator interval_containing_key(const _Map & m, const typename _Map::key_type & k)
      {
        auto it = m.upper_bound(k);
        return it != m.begin() ? --it : m.end();
      }

      template<typename _Predicate>
      class reverse_scan
      {
      private:
        enum class state { BEGIN, READ_BLOCK, COMPLETE };
        state state_;
        block_device & device_;
        boost::asio::mutable_buffer buffer_;
        std::size_t next_block_;
        std::size_t device_size_;
        _Predicate done_;
        raft::util::protocol_operation * completion_;
      
      public:
        template<typename _Callback>
        reverse_scan(block_device & device, _Predicate done, _Callback && cb)
          :
          state_(state::BEGIN),
          device_(device),
          next_block_(device_.block_number_end()),
          device_size_(device.size()),
          done_(std::move(done)),
          completion_(raft::util::make_nullary_operation(std::move(cb)))
        {
        }

        ~reverse_scan()
        {
          if (nullptr != completion_) {
            completion_->destroy();
          }
        }

        const _Predicate & done() const
        {
          return done_;
        }

        std::size_t offset() const
        {
          // Device size at start of the scan 
          return device_size_;
        }
    
        void start()
        {
          state_ = state::BEGIN;
          on_event(boost::system::error_code(), 0);
        }

        void on_event(boost::system::error_code ec, std::size_t bytes_transferred)
        {
          switch(state_) {
          case state::BEGIN:
            while(next_block_ > device_.block_number_begin()) {
              state_ = state::READ_BLOCK;
              // TODO: To be super precise we could trim the first block we read to make sure it does go beyond
              // device_size_
              buffer_ = boost::asio::buffer(new uint8_t [block_device::BLOCK_SIZE()], block_device::BLOCK_SIZE());
              device_.read_block(--next_block_, buffer_, [this] (boost::system::error_code ec, std::size_t bytes_transferred) {
                this->on_event(ec, bytes_transferred);
              });
              return;
            case state::READ_BLOCK:
              {
                if (ec) {
                  throw std::runtime_error("[raft::log::block_device::reverse_scan::on_event] Failed reading block");
                }
                raft::slice block(reinterpret_cast<const uint8_t *>(buffer_.data()), bytes_transferred);
                BOOST_LOG_TRIVIAL(trace) << "[raft::log::block_device::reverse_scan::on_event] Read block " << next_block_ << " of size " << block.size();
                if (done_(std::move(block))) {
                  if (nullptr != completion_) {
                    completion_->complete(this);
                    completion_ = nullptr;
                  }
                  return;
                }
              }
            }
            while(true) {
              // Send an EOF block, this should happen only once
              BOOST_LOG_TRIVIAL(trace) << "[raft::log::block_device::reverse_scan::on_event] Sending empty EOF block to reverse seeker";
              if (done_(raft::slice())) {
                if (nullptr != completion_) {
                  completion_->complete(this);
                  completion_ = nullptr;
                }
                return;
              }
            }
          }
        }
      };
    };
    
    template<typename _Factory>
    class writable_file : public raft::log::record_tracking<block_device<typename _Factory::extent_type>, _Factory>
    {
    public:

      typedef _Factory factory_type;
      typedef typename factory_type::extent_type extent_type;
      typedef raft::log::record_tracking<block_device<extent_type>, factory_type> base_type;
      typedef typename base_type::block_device_type block_device_type;
      typedef typename block_device_type::span_aggregator_type span_aggregator_type;
      typedef typename block_device_type::span_type span_type;

      writable_file(factory_type & factory,
                    extent_type && extent)
        :
        base_type(factory, 0, boost::circular_buffer<std::size_t>(), std::move(extent))
      {
      }

      template<typename _Iterator>
      writable_file(factory_type & factory,
                    _Iterator begin,
                    _Iterator end)
        :
        base_type(factory, 0, boost::circular_buffer<std::size_t>(), begin, end)
      {
      }
      
      template<typename _Iterator>
      writable_file(factory_type & factory,
                    _Iterator begin,
                    _Iterator end,
                    uint64_t start_index,
                    boost::circular_buffer<std::size_t> && record_to_first_block)
        :
        base_type(factory, start_index, std::move(record_to_first_block), begin, end)
      {
      }
    };      
  }
}

#endif
