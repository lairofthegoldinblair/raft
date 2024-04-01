#ifndef RAFT_LOG_RECORD_TRACKING_HH
#define RAFT_LOG_RECORD_TRACKING_HH

#include <boost/circular_buffer.hpp>
#include <boost/system/error_code.hpp>

namespace raft {
  namespace log {

    // Mixin that converts a block device into a record device
    template<typename BlockDevice, typename _Factory>
    class record_tracking : public BlockDevice
    {
    public:
      typedef _Factory factory_type;
      typedef typename factory_type::extent_type extent_type;
      typedef BlockDevice block_device_type;
      typedef typename block_device_type::span_aggregator span_aggregator_type;
      typedef typename block_device_type::span_type span_type;
    private:
      factory_type & factory_;
      // The index of the first record in the block device
      uint64_t start_index_;
      // The number of the block in which record number start_index_+i begins is 
      // placed in record_to_first_block_[i]
      boost::circular_buffer<std::size_t> record_to_first_block_;  
    public:
      template<typename... Args>
      record_tracking(factory_type & factory,
                      uint64_t start_index,
                      const boost::circular_buffer<std::size_t> & record_to_first_block,
                      Args&& ... args)
        :
        block_device_type(std::forward<Args>(args)...),
        factory_(factory),
        start_index_(start_index),
        record_to_first_block_(record_to_first_block)
      {
      }

      const boost::circular_buffer<std::size_t> & record_to_first_block() const
      {
        return record_to_first_block_;
      }
  
      uint64_t index_begin() const
      {
        return start_index_;
      }
      uint64_t index_end() const
      {
        return start_index_ + record_to_first_block_.size();
      }
  
      // Serialize writes; record indexing is updated before notifying completion.
      template<typename Handler>
      void write(const uint8_t * data, std::size_t len, uint64_t log_index, Handler && handler)
      {
        // ASSERT : Either no record (i.e. padding bytes), a new record or appending to last record
        // We only want to touch the extent when we are writing a record
        auto create_extent = [this, log_index] () {
          return this->factory_.create_extent(log_index);
        };
        auto touch_extent = [this, log_index] (extent_type & extent) {
          if (log_index != no_index()) {
            this->factory_.write(extent, log_index);
          }
        };
        static_cast<block_device_type *>(this)->write(data, len, factory_.blocks_per_extent(),
          std::move(create_extent), std::move(touch_extent),
          [this, log_index, handler = std::move(handler)](boost::system::error_code ec, span_type span) mutable {
            BOOST_ASSERT(ec || no_index() == log_index || index_end() == log_index || index_end() == log_index + 1);
            if (!ec && index_end() == log_index) {
              if (record_to_first_block_.full()) {
                record_to_first_block_.set_capacity((std::max)(2U*record_to_first_block_.capacity(), std::size_t(1000)));
              }
              record_to_first_block_.push_back(span.first);
            }
            handler(ec, span);
          });
      }
      
      template<typename FileOpHandler>
      void clear(uint64_t log_index,
                 FileOpHandler && handler)
      {
        BOOST_ASSERT(log_index >= start_index_);
        if (log_index < start_index_) {
          handler(boost::system::error_code(EINVAL, boost::system::generic_category()));
          return;
        }
        this->require_healthy();
        // Figure out the block number that the device should begin at
        std::optional<uint64_t> block_number_begin;
        if (log_index < index_end()) {
          block_number_begin = record_to_first_block_[log_index-start_index_]+1;
        } else if (!record_to_first_block_.empty()) {
          block_number_begin = record_to_first_block_.back()+1;
        }
        auto create_extent = [this, log_index] () { return this->factory_.create_extent(log_index); };
        auto delete_extent = [this] (extent_type && extent) { this->factory_.delete_extent(std::move(extent)); };
        static_cast<block_device_type *>(this)->clear(block_number_begin, std::move(create_extent),
          std::move(delete_extent),
          [this, log_index, handler = std::move(handler)](boost::system::error_code ec) mutable {
            if (!ec) {
              record_to_first_block_.clear();
              start_index_ = log_index;
            }
            handler(ec);
          });
      }

      template<typename FileOpHandler>
      void truncate_prefix(uint64_t start_index,
                           FileOpHandler && handler)
      {
        if (start_index <= index_begin()) {
          handler(boost::system::error_code());
          return;
        }
        if (start_index > index_end()) {
          handler(boost::system::error_code(EINVAL, boost::system::generic_category()));
          return;
        }
        if (start_index == index_end()) {
          clear(start_index, std::move(handler));
          return;
        }
        this->require_healthy();
        auto num_records_to_truncate = start_index - start_index_;
        // Now check which blocks can be deleted
        auto delete_extent = [this] (extent_type && extent) { this->factory_.delete_extent(std::move(extent)); };
        // We should never touch an undeleted extent
        auto touch_extent = [] (extent_type & ) { BOOST_ASSERT(false); };
        static_cast<block_device_type *>(this)->truncate_prefix(record_to_first_block_[num_records_to_truncate],
                                                                std::move(delete_extent),
                                                                std::move(touch_extent),
          [this, start_index, handler = std::move(handler)]
          (boost::system::error_code ec) mutable {
            if (!ec && start_index > start_index_) {
              record_to_first_block_.erase_begin(start_index - start_index_);
              start_index_ = start_index;
            }
            handler(ec);
          });
      }
  
      template<typename FileOpHandler>
      void truncate_suffix(uint64_t index_end,
                           uint64_t len,
                           FileOpHandler && handler)
      {
        BOOST_ASSERT(index_end >= start_index_);
        this->require_healthy();
        if (index_end < start_index_ ||
            index_end > start_index_ + record_to_first_block_.size() ||
            len > this->size()) {
          // Do not support extending file
          handler(boost::system::error_code(EINVAL, boost::system::generic_category()));
          return;
        }
        auto delete_extent = [this] (extent_type && extent) { this->factory_.delete_extent(std::move(extent)); };
        auto touch_extent = [this, index_end] (extent_type & extent) { this->factory_.unwrite(extent, index_end); };
        static_cast<block_device_type *>(this)->truncate_suffix(len, std::move(delete_extent),
          std::move(touch_extent),
          [this, index_end, handler = std::move(handler)](boost::system::error_code ec) mutable {
            if (!ec) {
              record_to_first_block_.resize(index_end - start_index_);
            }
            handler(ec);
          });
      }

      static uint64_t no_index()
      {
        return -1;
      }
    };      

  }
}

#endif
