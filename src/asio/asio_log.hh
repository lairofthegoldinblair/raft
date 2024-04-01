#ifndef __RAFT_ASIO_LOG_HH__
#define __RAFT_ASIO_LOG_HH__

#include <chrono>
#include <memory>
#include <mutex>
#include <vector>
#include "boost/asio/buffer.hpp"
#include "boost/log/trivial.hpp"
#include <boost/system/system_error.hpp>
#include "asio/asio_messages.hh"
#include "leveldb_log.hh"
#include "util/protocol_operation.hh"

namespace raft {
  namespace asio {

    class reverse_seek_stop_predicate
    {
    private:
      // Count back this many log entries
      struct log_index_count
      {
      private:
        uint64_t num_entries_;
      public:
        log_index_count(uint64_t num_entries)
          :
          num_entries_(num_entries)
        {
        }

        log_index_count(log_index_count &&) = default;
        log_index_count & operator=(log_index_count &&) = default;

        uint64_t num_entries() const
        {
          return num_entries_;
        }
        
        bool operator()(const std::vector<std::pair<raft::slice, raft::slice>> & )
        {
          BOOST_ASSERT(num_entries_ > 0);
          return 0 == --num_entries_;
        }
      };
      
      typedef raft::leveldb::reverse_seek<log_index_count> seeker_type;
      std::unique_ptr<seeker_type> seeker_;
    public:
      reverse_seek_stop_predicate(uint64_t num_entries)
        :
        seeker_(new seeker_type(log_index_count(num_entries)))
      {
        seeker_->start();
      }
      bool operator()(raft::slice && block)
      {        
        BOOST_ASSERT(seeker_->current_state() == seeker_type::state::READ_BLOCK);
        seeker_->on_event(std::move(block));
        while(seeker_->current_state() == seeker_type::state::WRITE_BLOCK ||
              seeker_->current_state() == seeker_type::state::WRITE_BLOCK_EOF) {
          delete [] reinterpret_cast<const uint8_t *>(seeker_->block_to_return().data());
          seeker_->on_event(raft::slice());
        }
        BOOST_ASSERT(seeker_->current_state() == seeker_type::state::READ_BLOCK ||
                     seeker_->current_state() == seeker_type::state::COMPLETE);
        return seeker_->current_state() == seeker_type::state::COMPLETE;
      }
      uint64_t num_entries() const
      {
        return seeker_->predicate().num_entries();
      }
      uint64_t offset() const
      {
        return seeker_->offset();
      }
    };

    template<typename _BlockDevice>
    class log_suffix_truncator
    {
      typedef _BlockDevice block_device_type;
      typedef typename block_device_type::reverse_scan<reverse_seek_stop_predicate> reverse_scan_type;

    private:
      enum class state { BEGIN, SCAN, TRUNCATE_FILE, COMPLETE };
      state state_;
      block_device_type & device_;
      reverse_scan_type reverse_scanner_;
      uint64_t index_end_;
      raft::util::protocol_operation * completion_;
      
    public:
      log_suffix_truncator(uint64_t num_entries,
                           uint64_t index_end,
                           block_device_type & device)
        :
        state_(state::BEGIN),
        device_(device),
        reverse_scanner_(device, reverse_seek_stop_predicate(num_entries), [this] () { this->on_event(boost::system::error_code(), 0); }),
        index_end_(index_end),
        completion_(nullptr)
      {
      }

      template<typename _Callback>
      log_suffix_truncator(uint64_t num_entries,
                           uint64_t index_end,
                           block_device_type & device,
                           _Callback && cb)
        :
        state_(state::BEGIN),
        device_(device),
        reverse_scanner_(device, reverse_seek_stop_predicate(num_entries), [this] () { this->on_event(boost::system::error_code(), 0); }),
        index_end_(index_end),
        completion_(raft::util::make_nullary_operation([cb = std::move(cb)] () mutable {
          cb(std::chrono::steady_clock::now());
        }))
        
      {
      }

      ~log_suffix_truncator()
      {
        if (nullptr != completion_) {
          completion_->destroy();
        }
      }

      bool is_complete() const
      {
        return state_ == state::COMPLETE;
      }

      bool is_started() const
      {
        return state_ != state::BEGIN;
      }

      void start()
      {
        state_ = reverse_scanner_.done().num_entries() > 0 ? state::BEGIN : state::COMPLETE;
        on_event(boost::system::error_code(), 0);
      }

      void on_event(boost::system::error_code ec, std::size_t bytes_transferred)
      {
        if (ec) {
          BOOST_LOG_TRIVIAL(error) << "[log_suffix_truncator] Truncation failed: " << ec;
          throw boost::system::system_error(ec, "truncate log suffix");
        }
        switch(state_) {
        case state::BEGIN:
          state_ = state::SCAN;
          reverse_scanner_.start();
          return;
        case state::SCAN:

          // This check make sure that we don't truncate twice if I/0 happen to be
          // synchronous (in which case this state machine needs to be reentrant).
          if (state_ != state::COMPLETE) {
            state_ = state::TRUNCATE_FILE;
            BOOST_ASSERT(reverse_scanner_.offset() >= reverse_scanner_.done().offset());
            device_.truncate_suffix(index_end_,
                                    reverse_scanner_.offset() - reverse_scanner_.done().offset(),
                                    [this] (boost::system::error_code ec) {
                                      this->on_event(ec, 0);
                                    });
            return;
          case state::TRUNCATE_FILE:
            ;
          }

          state_ = state::COMPLETE;
          if (nullptr != completion_) {
            completion_->complete(this);
            completion_ = nullptr;
          }
          return;
        }
      }
    };

    template<typename T>
    class log_files_single_thread_policy
    {
    private:
      T & base()
      {
        return *static_cast<T *>(this);
      }

    protected:
      log_files_single_thread_policy()
      {
      }

      // TODO: Get rid of this
      log_files_single_thread_policy(std::mutex & ,
                                     raft::util::protocol_operation::queue_type & )
      {
      }
      
      ~log_files_single_thread_policy()
      {
      }

    public:
      template<typename _Callback>
      void sync_header(uint64_t current_term, uint64_t voted_for, uint64_t start_index, _Callback && cb)
      {
        base().process_header(current_term, voted_for, start_index, std::move(cb));
      }

      template<typename _Callback>
      void truncate_prefix(uint64_t idx, _Callback && cb)
      {
        base().process_truncate_prefix(idx, std::move(cb));
      }

      template<typename _Callback>
      void truncate_suffix(uint64_t idx, _Callback && cb)
      {
        base().process_truncate_suffix(idx, std::move(cb));
      }

      template<typename _Callback>
      void clear(uint64_t idx, _Callback && cb)
      {
        base().process_clear(idx, std::move(cb));
      }

      // Owns serialized input until readable acceptance, not durability.
      // Completion may run inline under the single-thread policy.
      template<typename Callback>
      void append_record(std::pair<boost::asio::const_buffer, raft::util::call_on_delete> && buf,
                         uint64_t log_index, Callback && cb)
      {
        base().process_record(std::move(buf), log_index, std::forward<Callback>(cb));
      }
      
      void thread_policy_dispatch()
      {
      }
    };

    struct log_files_single_thread_policy_metafunction
    {
      template<typename T>
      struct apply
      {
        typedef log_files_single_thread_policy<T> type;
      };
    };
    
    template<typename T>
    class log_files_multi_thread_policy
    {
    private:
      typedef typename raft::util::protocol_operation::queue_type protocol_operation_queue_type;        
      std::mutex from_protocol_mutex_;
      protocol_operation_queue_type from_protocol_op_queue_;
      protocol_operation_queue_type dispatch_queue_;
      bool dispatching_ {false};
      std::mutex & to_protocol_mutex_;
      protocol_operation_queue_type & to_protocol_op_queue_;

      T & base()
      {
        return *static_cast<T *>(this);
      }

      log_files_multi_thread_policy(std::mutex & op_queue_mutex,
                                    protocol_operation_queue_type & op_queue)
        :
        to_protocol_mutex_(op_queue_mutex),
        to_protocol_op_queue_(op_queue)
      {
      }

      ~log_files_multi_thread_policy()
      {
        auto destroy = [](raft::util::protocol_operation * operation) { operation->destroy(); };
        dispatch_queue_.clear_and_dispose(destroy);
        from_protocol_op_queue_.clear_and_dispose(destroy);
      }

      friend T;

      template<typename _Callback>
      class sync_completion_operation : public raft::util::protocol_operation
      {
      private:
        std::chrono::steady_clock::time_point now_;
        _Callback cb_;
      public:
        sync_completion_operation(std::chrono::steady_clock::time_point now,  _Callback && cb)
          :
          raft::util::protocol_operation(&do_complete),
          now_(now),
          cb_(std::move(cb))
        {
        }
        static void do_complete(void * owner, raft::util::protocol_operation * base)
        {
          sync_completion_operation * op(static_cast<sync_completion_operation *>(base));
          auto now = op->now_;
          auto cb = std::move(op->cb_);
          delete op;
          if (nullptr != owner) {
            cb(now);
          }
        }
      };

      // Takes a callback and wraps it in new callback that
      // dispatches through the operation queue.
      template <typename _Callback>
      class sync_callback_wrapper
      {
      private:
        log_files_multi_thread_policy * service_;
        _Callback cb_;
      public:
        sync_callback_wrapper(log_files_multi_thread_policy * s,
                              _Callback && cb)
          :
          service_(s),
          cb_(std::move(cb))
        {
          BOOST_ASSERT(nullptr != service_);
        }

        sync_callback_wrapper(sync_callback_wrapper && ) = default;
        sync_callback_wrapper(const sync_callback_wrapper & ) = delete;;
        sync_callback_wrapper & operator=(sync_callback_wrapper && ) = default;
        sync_callback_wrapper & operator=(const sync_callback_wrapper & ) = delete;;

        void operator()(std::chrono::steady_clock::time_point now)
        {
          BOOST_ASSERT(nullptr != service_);
          auto op = new sync_completion_operation<_Callback>(now, std::move(this->cb_));
          {
            std::unique_lock<std::mutex> lk(service_->to_protocol_mutex_);
            service_->to_protocol_op_queue_.push_back(*op);
            service_ = nullptr;
          }
        }
      };

    public:
      template<typename _Callback>
      void sync_header(uint64_t current_term, uint64_t voted_for, uint64_t start_index, _Callback && cb)
      {
        auto cont = [this, current_term, voted_for, start_index, cb = sync_callback_wrapper<_Callback>(this, std::move(cb))] () mutable {
                      this->base().process_header(current_term, voted_for, start_index, std::move(cb));
                    };
        auto op = raft::util::make_nullary_operation(std::move(cont));
        {
          std::lock_guard<std::mutex> lk(from_protocol_mutex_);
          from_protocol_op_queue_.push_back(*op);
        }
      }
      template<typename _Callback>
      void truncate_prefix(uint64_t idx, _Callback && cb)
      {
        auto cont = [this, idx, cb = sync_callback_wrapper<_Callback>(this, std::move(cb))] () mutable {
                      this->base().process_truncate_prefix(idx, std::move(cb));
                    };
        auto op = raft::util::make_nullary_operation(std::move(cont));
        {
          std::lock_guard<std::mutex> lk(from_protocol_mutex_);
          from_protocol_op_queue_.push_back(*op);
        }
      }
      template<typename _Callback>
      void truncate_suffix(uint64_t idx, _Callback && cb)
      {
        auto cont = [this, idx, cb = sync_callback_wrapper<_Callback>(this, std::move(cb))] () mutable {
                      this->base().process_truncate_suffix(idx, std::move(cb));
                    };
        auto op = raft::util::make_nullary_operation(std::move(cont));
        {
          std::lock_guard<std::mutex> lk(from_protocol_mutex_);
          from_protocol_op_queue_.push_back(*op);
        }
      }
      template<typename _Callback>
      void clear(uint64_t idx, _Callback && cb)
      {
        auto cont = [this, idx, cb = sync_callback_wrapper<_Callback>(this, std::move(cb))] () mutable {
                      this->base().process_clear(idx, std::move(cb));
                    };
        auto op = raft::util::make_nullary_operation(std::move(cont));
        {
          std::lock_guard<std::mutex> lk(from_protocol_mutex_);
          from_protocol_op_queue_.push_back(*op);
        }
      }
      // Acceptance runs on the storage thread; completion returns through the
      // protocol queue, just like other cross-thread storage completions.
      template<typename Callback>
      void append_record(std::pair<boost::asio::const_buffer, raft::util::call_on_delete> && buf,
                         uint64_t log_index, Callback && cb)
      {
        auto cont = [this, buf = std::move(buf), log_index, cb = std::move(cb)] () mutable {
                      this->base().process_record(std::move(buf), log_index,
                        [this, cb = std::move(cb)](boost::system::error_code ec) mutable {
                          auto completion = raft::util::make_nullary_operation(
                            [cb = std::move(cb), ec]() mutable { cb(ec); });
                          std::lock_guard<std::mutex> lk(to_protocol_mutex_);
                          to_protocol_op_queue_.push_back(*completion);
                        });
                    };
        auto op = raft::util::make_nullary_operation(std::move(cont));
        {
          std::lock_guard<std::mutex> lk(from_protocol_mutex_);
          from_protocol_op_queue_.push_back(*op);
        }
      }
      void thread_policy_dispatch()
      {
        if (dispatching_) {
          return;
        }
        dispatching_ = true;
        struct reset_dispatch
        {
          bool & dispatching;
          ~reset_dispatch() { dispatching = false; }
        } reset {dispatching_};
        {
          std::lock_guard<std::mutex> lk(from_protocol_mutex_);
          dispatch_queue_.splice(dispatch_queue_.end(), from_protocol_op_queue_);
        }
        // Leave later requests in order while rollover suspends record framing.
        while(!dispatch_queue_.empty() && !base().record_write_in_progress_) {
          raft::util::protocol_operation * op = &dispatch_queue_.front();
          dispatch_queue_.pop_front();
          op->complete(this);
        }
      }
    };

    struct log_files_multi_thread_policy_metafunction
    {
      template<typename T>
      struct apply
      {
        typedef log_files_multi_thread_policy<T> type;
      };
    };
    
    template<typename _ThreadPolicy, typename _HeaderStore, typename _BlockDevice>
    class log_files_base : public _ThreadPolicy::template apply<log_files_base<_ThreadPolicy, _HeaderStore, _BlockDevice>>::type
    {
    public:
      typedef _ThreadPolicy thread_policy_type;
      typedef _HeaderStore header_store_type;
      typedef _BlockDevice block_device_type;
      typedef typename _ThreadPolicy::template apply<log_files_base<_ThreadPolicy, _HeaderStore, _BlockDevice>>::type base_type;
      typedef log_suffix_truncator<block_device_type> suffix_truncator_type;
      typedef log_files_base<thread_policy_type, header_store_type, block_device_type> this_type;
      friend base_type;
    protected:
      // Log Disk Infrastructure
      std::unique_ptr<header_store_type> header_store_;
      log_header header_;
      std::unique_ptr<block_device_type> log_file_;
      std::unique_ptr<raft::leveldb::log_writer<block_device_type>> log_writer_;
      // One past last log index written to the writer
      uint64_t last_log_index_written_;
      // One past last log index synced to disk
      uint64_t last_log_index_synced_;
      uint64_t my_cluster_id_;
      // If not null then there is a suffix truncation underway
      std::unique_ptr<suffix_truncator_type> suffix_truncator_;
      bool log_sync_in_progress_;
      bool record_write_in_progress_ {false};
    public:
      log_files_base(std::mutex & op_queue_mutex,
                     raft::util::protocol_operation::queue_type & op_queue,
                     uint64_t server_id,
                     uint64_t log_end_index,
                     std::unique_ptr<header_store_type> && header_store)
        :
        base_type(op_queue_mutex, op_queue),
        header_store_(std::move(header_store)),
        header_(header_store_->value()),
        last_log_index_written_(log_end_index),
        last_log_index_synced_(log_end_index),
        my_cluster_id_(server_id),
        log_sync_in_progress_(false)
      {
      }

      ~log_files_base()
      {
        if (!!log_file_) {
          log_file_->cancel();
        }
      }

      uint64_t last_log_index_written() const
      {
        return last_log_index_written_;
      }

      template<typename _Callback>
      void handle_timer(_Callback && on_log_sync)
      {
        this->thread_policy_dispatch();

        if (!!suffix_truncator_ && suffix_truncator_->is_complete()) {
          suffix_truncator_.reset();
        }
        
        // Sync to disk and let the protocol know when it's done
        if (!suffix_truncator_ && !log_sync_in_progress_ && last_log_index_synced_ < last_log_index_written_) {
          BOOST_LOG_TRIVIAL(info) << "[raft::asio::log_files_base::handle_timer] Server(" << my_cluster_id_
                                  << ") flushing and syncing block device to disk last_log_index_synced_ = " << last_log_index_synced_
                                  << " last_log_index_written_ = " << last_log_index_written_;
          log_sync_in_progress_ = true;
          uint64_t idx = last_log_index_written_;
          log_file_->flush_and_sync([this, on_log_sync = std::move(on_log_sync), idx](boost::system::error_code ec) {
                                      if (ec) {
                                        this->log_sync_in_progress_ = false;
                                        BOOST_LOG_TRIVIAL(error) << "[log_files_base::handle_timer] Log sync failed: " << ec;
                                        throw boost::system::system_error(ec, "sync log");
                                      }
                                      BOOST_LOG_TRIVIAL(info) << "[raft::asio::log_files_base::handle_timer] Server(" << my_cluster_id_
                                                              << ") block device sync completed up to index " << idx;
                                      on_log_sync(idx);
                                      this->last_log_index_synced_ = idx;
                                      this->log_sync_in_progress_ = false;
                                      if (this->suffix_truncator_) {
                                        BOOST_ASSERT(!this->suffix_truncator_->is_started());
                                        BOOST_LOG_TRIVIAL(info) << "[raft::asio::log_files_base::handle_timer] Server(" << my_cluster_id_
                                                                << ") starting deferred log suffix truncation";
                                        this->suffix_truncator_->start();
                                      }
                                    });
        }
      }

      template<typename _Callback>
      void process_header(uint64_t current_term, uint64_t voted_for, uint64_t start_index, _Callback && cb)
      {
        BOOST_LOG_TRIVIAL(info) << "[raft::asio::log_files_base::process_header] Server(" << my_cluster_id_ <<
          ") request to sync log header current_term=" << current_term <<
          " voted_for=" << voted_for;
        header_.current_term = current_term;
        header_.voted_for = voted_for;
        header_.start_index = start_index;
        header_store_->async_update(header_, [this, cb = std::move(cb)](boost::system::error_code ec) mutable {
          if (ec) {
            throw boost::system::system_error(ec, "persist log header");
          }
          BOOST_LOG_TRIVIAL(info) << "[raft::asio::log_files_base::process_header] Server(" << this->my_cluster_id_
                                  << ") completed log header sync";
          cb(std::chrono::steady_clock::now());
        });
      }

      template<typename _Callback>
      void process_truncate_prefix(uint64_t idx, _Callback && cb)
      {
        // Protocol should not try to truncate while a previous truncate is ongoing
        BOOST_ASSERT(!suffix_truncator_);
        BOOST_LOG_TRIVIAL(info) << "[raft::asio::log_files_base::process_truncate_prefix] Server(" << my_cluster_id_ <<
          ") request to truncate log prefix at index=" << idx << ".  Syncing log header";
        header_.start_index = idx;
        header_store_->async_update(header_, [this, idx, cb = std::move(cb)](boost::system::error_code ec) mutable {
          if (ec) {
            throw boost::system::system_error(ec, "persist log prefix boundary");
          }
          BOOST_LOG_TRIVIAL(info) << "[raft::asio::log_files_base::process_truncate_prefix] Server(" << this->my_cluster_id_
                                  << ") completed log header sync prior to log prefix truncation";
          auto cont = [cb = std::move(cb)](boost::system::error_code ec) mutable {
            if (ec) {
              throw boost::system::system_error(ec, "truncate log prefix");
            }
            cb(std::chrono::steady_clock::now());
          };
          this->log_file_->truncate_prefix(idx, std::move(cont));
        });
      }
          
      template<typename _Callback>
      void process_truncate_suffix(uint64_t idx, _Callback && cb)
      {
        // Protocol should not try to truncate while a previous truncate is ongoing
        BOOST_ASSERT(!suffix_truncator_);
        BOOST_LOG_TRIVIAL(info) << "[raft::asio::log_files_base::process_truncate_suffix] Server(" << my_cluster_id_ <<
          ") request to truncate log suffix at index=" << idx;

        if (idx >= last_log_index_written_) {
          cb(std::chrono::steady_clock::now());
          return;
        }

        // If sync is in progress we need to wait for that to complete before proceeding
        suffix_truncator_ = std::make_unique<suffix_truncator_type>(last_log_index_written_ - idx, idx, *log_file_.get(), std::move(cb));
        if (!log_sync_in_progress_) {
          suffix_truncator_->start();
        } else {
          BOOST_LOG_TRIVIAL(info) << "[raft::asio::log_files_base::process_truncate_suffix] Server(" << my_cluster_id_
                                  << ") deferring log suffix truncation due to in progress log sync";
        }
      }
      template<typename _Callback>
      void process_clear(uint64_t idx, _Callback && cb)
      {
        // TODO:
        // Protocol should not try to truncate while a previous truncate is ongoing
        BOOST_ASSERT(!suffix_truncator_);
        BOOST_LOG_TRIVIAL(info) << "[raft::asio::log_files_base::process_clear] Server(" << my_cluster_id_ <<
          ") request to clear log at index=" << idx;
        last_log_index_synced_ = last_log_index_written_ = idx;
        log_file_->clear(idx, [cb = std::move(cb)](boost::system::error_code ec) mutable {
                                if (ec) {
                                  throw boost::system::system_error(ec, "clear log");
                                }
                                cb(std::chrono::steady_clock::now());
                              });
      }

      template<typename Callback>
      void process_record(std::pair<boost::asio::const_buffer, raft::util::call_on_delete> && serialize_bufs,
                          uint64_t log_index, Callback && cb)
      {
        BOOST_LOG_TRIVIAL(trace) << "[raft::asio::log_files_base::process_record] Server(" << my_cluster_id_
                                 << ") appending record at index " << log_index << " last_log_index_written_ = " << last_log_index_written_;
        // Protocol should not try to append while a truncate is ongoing
        BOOST_ASSERT(!suffix_truncator_);
        BOOST_ASSERT(!record_write_in_progress_);
        const auto buffer = serialize_bufs.first;
        record_write_in_progress_ = true;
        log_writer_->append_record(boost::asio::buffer_cast<const uint8_t *>(buffer),
          boost::asio::buffer_size(buffer), log_index,
          [this, log_index, buffers = std::move(serialize_bufs), cb = std::move(cb)]
          (boost::system::error_code ec, typename block_device_type::span_type) mutable {
            record_write_in_progress_ = false;
            if (!ec) {
              BOOST_ASSERT(log_index >= last_log_index_written_);
              last_log_index_written_ = log_index + 1;
            }
            // Release serialized input before notifying the caller.
            buffers.second = raft::util::call_on_delete();
            cb(ec);
            if (!ec) {
              this->thread_policy_dispatch();
            }
          });
      }
    };
  }
}
#endif
