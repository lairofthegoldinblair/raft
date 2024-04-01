#define BOOST_TEST_MODULE BlockDeviceTests

#include <array>
#include <limits>
#include <vector>

#include <boost/format.hpp>
#include <boost/lexical_cast.hpp>
#include <boost/log/core.hpp>
#include <boost/log/expressions.hpp>
#include <boost/log/trivial.hpp>
#include <boost/log/sinks/text_file_backend.hpp>
#include <boost/mpl/list.hpp>

#include "log/block_device.hh"
#include "write_test_utilities.hh"

#include <boost/test/data/test_case.hpp>
#include <boost/test/data/monomorphic.hpp>
#include <boost/test/unit_test.hpp>

struct log_init
{
  log_init()
  {
    boost::log::core::get()->set_filter(boost::log::trivial::severity >= boost::log::trivial::trace);
  }    
};

static log_init _log_init_;

class in_memory_async_service
{
public:
  virtual ~in_memory_async_service() {}
  virtual void write_requested(std::function<void()> && write) =0;
  virtual void sync_requested(std::function<void()> && sync) =0;
  virtual void truncate_requested(std::function<void()> && truncate) =0;
  virtual void read_requested(std::function<void()> && read) =0;
};

class in_memory_extent_impl
{
private:
  in_memory_async_service * io_service_;
  // This represents the contents in the extent that have been written
  // (i.e. analogous to buffer cache in filesystem)
  std::vector<uint8_t> data_;
  // This represents the endpoint of data_ which has been synced
  // (i.e. analogous to what is on disk)
  std::size_t synced_;

  std::size_t do_write_at(const boost::asio::const_buffer & buffers,
                          uint64_t offset)
  {
    const auto count = (std::min)(buffers.size(), max_write_size_);
    BOOST_REQUIRE(count + offset <= data_.capacity());
    if (data_.size() < offset + count) {
      data_.resize(offset + count);
    }
    ::memcpy(&data_[offset], buffers.data(), count);
    return count;
  }
public:
  boost::system::error_code truncate_error_;
  boost::system::error_code write_error_;
  boost::system::error_code sync_error_;
  boost::system::error_code read_error_;
  bool short_read_ {false};
  std::size_t max_write_size_ {std::numeric_limits<std::size_t>::max()};

  in_memory_extent_impl(in_memory_async_service * io_service,
                        std::vector<uint8_t> && extent_data)
    :
    io_service_(io_service),
    data_(std::move(extent_data)),
    synced_(data_.size())
  {
  }
  
  in_memory_extent_impl(in_memory_extent_impl && extent)
    :
    io_service_(extent.io_service_),
    data_(std::move(extent.data_)),
    synced_(extent.synced_)
  {
    extent.io_service_ = nullptr;
  }

  // For testing
  template<typename OutputIt>
  void copy_synced(OutputIt d_first)
  {
    std::copy(data_.begin(), data_.begin()+synced_, d_first);
  }
  
  uint64_t seek_end(uint64_t offset)
  {
    return data_.size() - offset;
  }

  std::size_t read_at(const boost::asio::mutable_buffer & buffers,
                      uint64_t offset,
                      boost::system::error_code & ec)
  {
    ec = read_error_;
    if (ec) {
      return 0;
    }
    uint64_t to_read = offset + buffers.size() < data_.size() ? buffers.size() : data_.size() - offset;
    if (short_read_ && to_read != 0) {
      --to_read;
    }
    ::memcpy(buffers.data(), data_.data() + offset, to_read);
    return to_read;
  }

  std::size_t write(const boost::asio::mutable_buffer & buffers,
                    boost::system::error_code & ec)
  {
    ec = boost::system::error_code();
    return do_write_at(buffers, data_.size());
  }

  template<typename ReadHandler>
  void async_read_at(const boost::asio::mutable_buffer & buffers,
                     uint64_t offset, ReadHandler && handler)
  {
    auto read = [this, buffers, offset, handler = std::move(handler)]() mutable {
      boost::system::error_code ec;
      auto bytes = read_at(buffers, offset, ec);
      handler(ec, bytes);
    };
    if (nullptr == io_service_) {
      read();
    } else {
      io_service_->read_requested(std::move(read));
    }
  }

  template<typename WriteHandler>
  void  async_write_at(const boost::asio::const_buffer & buffers,
                       uint64_t offset,
                       WriteHandler && handler)
  {
    if (nullptr == io_service_) {
      const auto count = !write_error_ ? do_write_at(buffers, offset) : 0;
      handler(write_error_, count);
    } else {
      io_service_->write_requested([this, buffers, offset, handler = std::move(handler)] () mutable {
        const auto count = !write_error_ ? do_write_at(buffers, offset) : 0;
        handler(write_error_, count);
      });
    }
  }

  template<typename FileOpHandler>
  void async_sync(FileOpHandler && handler)
  {
    if (nullptr == io_service_) {
      if (!sync_error_) {
        synced_ = data_.size();
      }
      handler(sync_error_);
    } else {
      // The service uses std::function; retain move-only completion state behind
      // a copyable owner at this test adapter boundary.
      auto completion = std::make_shared<std::decay_t<FileOpHandler>>(std::move(handler));
      io_service_->sync_requested([this, completion] () mutable {
        if (!sync_error_) {
          synced_ = data_.size();
        }
        (*completion)(sync_error_);
      });
    }
  }  

  template<typename FileOpHandler>
  void async_truncate(uint64_t len,
                      FileOpHandler && handler)
  {
    BOOST_REQUIRE(len <= data_.capacity());
    auto completion = std::make_shared<std::decay_t<FileOpHandler>>(std::move(handler));
    auto truncate = [this, len, completion]() mutable {
      if (!truncate_error_) {
        data_.resize(len);
        synced_ = (std::min)(synced_, data_.size());
      }
      (*completion)(truncate_error_);
    };
    if (nullptr == io_service_) {
      truncate();
    } else {
      io_service_->truncate_requested(std::move(truncate));
    }
  }  
};

class in_memory_extent
{
  friend struct InMemoryBlockDeviceTestFixture;
private:
  std::shared_ptr<in_memory_extent_impl> pimpl_;

  std::shared_ptr<in_memory_extent_impl> pimpl() { return pimpl_; }
public:
  enum seek_type { seek_end };

  in_memory_extent(std::shared_ptr<in_memory_extent_impl> pimpl)
    :
    pimpl_(pimpl)
  {
  }
  
  in_memory_extent(in_memory_extent && extent)
    :
    pimpl_(std::move(extent.pimpl_))
  {
  }
  
  uint64_t seek(uint64_t offset, seek_type )
  {
    return pimpl_->seek_end(offset);
  }

  std::size_t read_at(const boost::asio::mutable_buffer & buffers,
                      uint64_t offset,
                      boost::system::error_code & ec)
  {
    return pimpl_->read_at(buffers, offset, ec);
  }

  std::size_t write(const boost::asio::mutable_buffer & buffers,
                    boost::system::error_code & ec)
  {
    return pimpl_->write(buffers, ec);
  }

  template<typename ReadHandler>
  void async_read_at(const boost::asio::mutable_buffer & buffers,
                     uint64_t offset, ReadHandler && handler)
  {
    pimpl_->async_read_at(buffers, offset, std::move(handler));
  }

  template<typename WriteHandler>
  void  async_write_at(const boost::asio::const_buffer & buffers,
                       uint64_t offset,
                       WriteHandler && handler)
  {
    pimpl_->async_write_at(buffers, offset, std::move(handler));
  }

  template<typename FileOpHandler>
  void async_sync(FileOpHandler && handler)
  {
    pimpl_->async_sync(std::move(handler));
  }  

  template<typename FileOpHandler>
  void async_seal(FileOpHandler && handler)
  {
    async_sync(std::forward<FileOpHandler>(handler));
  }

  template<typename FileOpHandler>
  void async_truncate(uint64_t len,
                      FileOpHandler && handler)
  {
    pimpl_->async_truncate(len, std::move(handler));
  }  
};

struct InMemoryBlockDeviceTestFixture : public in_memory_async_service
{
  typedef in_memory_extent extent_type;
  struct block_device_type : raft::log::block_device<extent_type>
  {
    using base_type = raft::log::block_device<extent_type>;
    using base_type::base_type;
    using base_type::block;
    using base_type::extent_io_count;
    using base_type::extent_io_counts;
    using base_type::extent_topology_locked;
    using base_type::append_state_locked;
  };
  typedef block_device_type::span_type span_type;
  std::unique_ptr<block_device_type> device_;
  std::deque<std::shared_ptr<in_memory_extent_impl>> extent_impls_;
  std::deque<std::function<void()>> pending_writes_;
  std::deque<std::function<void()>> pending_syncs_;
  std::deque<std::function<void()>> pending_truncates_;
  std::deque<std::function<void()>> pending_reads_;
  std::size_t blocks_per_extent_{8*1024};
  bool synchronous_{true};
  bool inline_write_{false};
  bool inline_sync_{false};
  bool inline_truncate_{true};
  std::function<void()> on_write_requested_;

  void write_requested(std::function<void()> && write) override
  {
    auto on_write = std::move(on_write_requested_);
    on_write_requested_ = {};
    if (on_write) {
      on_write();
    }
    if (inline_write_) {
      write();
    } else {
      pending_writes_.push_back(std::move(write));
    }
  }
  
  void sync_requested(std::function<void()> && sync) override
  {
    if (inline_sync_) {
      sync();
    } else {
      pending_syncs_.push_back(std::move(sync));
    }

  }

  void truncate_requested(std::function<void()> && truncate) override
  {
    if (inline_truncate_) {
      truncate();
    } else {
      pending_truncates_.push_back(std::move(truncate));
    }
  }

  void read_requested(std::function<void()> && read) override
  {
    pending_reads_.push_back(std::move(read));
  }

  // Extent Interface
  std::size_t blocks_per_extent()
  {
    return blocks_per_extent_;
  }
  
  extent_type create_extent()
  {
    std::vector<uint8_t> data;
    data.reserve(blocks_per_extent()*block_device_type::BLOCK_SIZE());
    extent_impls_.push_back(std::make_shared<in_memory_extent_impl>(synchronous_ ? nullptr : this,
                                                                    std::move(data)));
    return extent_type(extent_impls_.back());
  }

  void delete_extent(extent_type && e)
  {
    auto it = std::find(extent_impls_.begin(), extent_impls_.end(), e.pimpl());
    BOOST_REQUIRE(it != extent_impls_.end());
    extent_impls_.erase(it);
    extent_type tmp = std::move(e);
  }

  void complete_all()
  {
    std::size_t steps = 0;
    while (!pending_writes_.empty() || !pending_syncs_.empty() ||
           !pending_truncates_.empty() || !pending_reads_.empty()) {
      BOOST_REQUIRE(++steps < 1000U);
      auto & queue = !pending_writes_.empty() ? pending_writes_ :
                    !pending_syncs_.empty() ? pending_syncs_ :
                    !pending_truncates_.empty() ? pending_truncates_ : pending_reads_;
      auto complete = std::move(queue.front());
      queue.pop_front();
      complete();
    }
  }

  void write(const std::string_view & str)
  {
    raft::test::write_result<span_type>([&](auto completion) {
      device_->write(reinterpret_cast<const uint8_t *>(str.data()), str.size(), blocks_per_extent_,
        [this] { return create_extent(); }, [](extent_type &) {}, std::move(completion));
    }, [this] { complete_all(); });
  }

  void flush()
  {
    // Not yet supporting synchronous flush
    BOOST_TEST(!synchronous_);
    // if (synchronous_) {
    //   bool flushed = false;
    //   device_->flush([&flushed](boost::system::error_code ec){ flushed = true; });
    //   BOOST_TEST(flushed);
    // } else {
      device_->flush();
    // }
  }

  void sync()
  {
    if (synchronous_) {
      bool synced = false;
      device_->sync([&synced](boost::system::error_code ec){ synced = true; });
      BOOST_TEST(synced);
    } else {
      auto before = pending_syncs_.size();
      device_->sync([this](boost::system::error_code ){ });
      BOOST_TEST(before+1 == pending_syncs_.size());
    }
  }

  void flush_and_sync()
  {
    if (synchronous_) {
      bool synced = false;
      device_->flush_and_sync([&synced](boost::system::error_code ec){ synced = true; });
      BOOST_TEST(synced);
    } else {
      device_->flush_and_sync([this](boost::system::error_code ){ });
    }
  }

  template<typename Callback>
  void flush_and_sync(Callback && cb)
  {
    device_->flush_and_sync(std::move(cb));
  }

  void truncate_prefix(uint64_t block_number)
  {
    bool truncated = false;
    auto deletor = [this] (extent_type && e) { this->delete_extent(std::move(e)); };
    auto touch = [this] (extent_type & ) { };
    device_->truncate_prefix(block_number, std::move(deletor), std::move(touch), [&truncated](boost::system::error_code ec){ truncated = true; });
    BOOST_TEST(truncated);
  }

  void truncate_suffix(uint64_t len)
  {
    bool truncated = false;
    auto deletor = [this] (extent_type && e) { this->delete_extent(std::move(e)); };
    auto touch = [this] (extent_type & ) { };
    device_->truncate_suffix(len, std::move(deletor), std::move(touch), [&truncated](boost::system::error_code ec){ truncated = true; });
    BOOST_TEST(truncated);
  }

  std::string read_all()
  {
    std::stringstream sstr;
    std::ostreambuf_iterator<char> oit(sstr);
    for(const auto & e : extent_impls_) {
      e->copy_synced(oit);
    }
    return sstr.str();
  }

  void expect_block(std::size_t number, std::string expected, unsigned & completions)
  {
    auto buffer = std::make_shared<std::vector<uint8_t>>(block_device_type::BLOCK_SIZE(), '#');
    device_->read_block(number, boost::asio::buffer(*buffer),
      [buffer, expected = std::move(expected), &completions]
      (boost::system::error_code ec, std::size_t bytes) {
        BOOST_REQUIRE(!ec);
        BOOST_REQUIRE_EQUAL(bytes, expected.size());
        BOOST_TEST(std::string(buffer->begin(), buffer->begin() + bytes) == expected);
        BOOST_CHECK(std::all_of(buffer->begin() + bytes, buffer->end(),
                                [](uint8_t byte) { return byte == '#'; }));
        ++completions;
      });
  }
  
  InMemoryBlockDeviceTestFixture()
  {
    std::vector<extent_type> v;
    device_ = std::make_unique<block_device_type>(v.begin(), v.end());
  }

  ~InMemoryBlockDeviceTestFixture()
  {
  }
};

BOOST_FIXTURE_TEST_CASE(WriteCompletionIsInlineReadableAndReentrant, InMemoryBlockDeviceTestFixture)
{
  const std::string first = "first";
  const std::string second = "second";
  unsigned completions = 0;
  device_->write(reinterpret_cast<const uint8_t *>(first.data()), first.size(), blocks_per_extent_,
    [this]() { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, block_device_type::span_type span) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK_EQUAL(device_->size(), first.size());
      BOOST_CHECK_EQUAL(span.first, 0U);
      BOOST_CHECK_EQUAL(span.second, 0U);
      const auto bytes = device_->block();
      BOOST_CHECK_EQUAL(std::string(static_cast<const char *>(bytes.data()), bytes.size()), first);
      ++completions;
      device_->write(reinterpret_cast<const uint8_t *>(second.data()), second.size(), blocks_per_extent_,
        [this]() { return create_extent(); }, [](extent_type &) {},
        [&](boost::system::error_code next_ec, block_device_type::span_type) {
          BOOST_REQUIRE(!next_ec);
          ++completions;
        });
    });
  BOOST_CHECK_EQUAL(completions, 2U);
  BOOST_CHECK_EQUAL(device_->size(), first.size() + second.size());
}

BOOST_FIXTURE_TEST_CASE(RolloverWaitsForWritesAndSealBeforeCreatingSuccessor, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  const std::string input(2*block + 5, 'a');
  unsigned completions = 0;
  device_->write(reinterpret_cast<const uint8_t *>(input.data()), input.size(), blocks_per_extent_,
    [this] { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, span_type span) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(!device_->extent_topology_locked());
      BOOST_CHECK(!device_->append_state_locked());
      BOOST_CHECK_EQUAL(span.first, 0U);
      BOOST_CHECK_EQUAL(span.second, 2U);
      ++completions;
    });
  for (std::size_t extent = 1; extent != 3; ++extent) {
    BOOST_CHECK(device_->append_state_locked());
    BOOST_CHECK_EQUAL(completions, 0U);
    BOOST_REQUIRE_EQUAL(extent_impls_.size(), extent);
    BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
    BOOST_CHECK_EQUAL(device_->extent_io_count(extent - 1), 1U);
    BOOST_CHECK_EQUAL(device_->extent_io_counts(extent - 1).writes, 1U);
    BOOST_CHECK_EQUAL(device_->extent_io_counts(extent - 1).syncs, 0U);
    BOOST_CHECK(pending_syncs_.empty());
    auto written = std::move(pending_writes_.front());
    pending_writes_.pop_front();
    written();
    BOOST_CHECK(device_->extent_topology_locked());
    BOOST_CHECK(device_->append_state_locked());
    BOOST_CHECK_EQUAL(extent_impls_.size(), extent);
    BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
    BOOST_CHECK_EQUAL(device_->extent_io_count(extent - 1), 1U);
    BOOST_CHECK_EQUAL(device_->extent_io_counts(extent - 1).writes, 0U);
    BOOST_CHECK_EQUAL(device_->extent_io_counts(extent - 1).syncs, 1U);
    BOOST_CHECK(pending_writes_.empty());
    auto sealed = std::move(pending_syncs_.front());
    pending_syncs_.pop_front();
    sealed();
    BOOST_CHECK(!device_->extent_topology_locked());
    BOOST_CHECK_EQUAL(device_->append_state_locked(), extent == 1);
    BOOST_CHECK_EQUAL(extent_impls_.size(), extent + 1);
    BOOST_CHECK_EQUAL(device_->extent_io_count(extent - 1), 0U);
  }
  BOOST_CHECK_EQUAL(completions, 1U);
  BOOST_CHECK_EQUAL(device_->size(), input.size());
  flush_and_sync();
  complete_all();
  BOOST_CHECK_EQUAL(read_all(), input);
}

BOOST_FIXTURE_TEST_CASE(SuspendedAppendReservesRangeUntilRolloverCompletes, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  const std::string input(block + 5, 'a');
  std::vector<unsigned> completions;
  device_->write(reinterpret_cast<const uint8_t *>(input.data()), input.size(), blocks_per_extent_,
    [this] { return create_extent(); }, [this](extent_type &) {
      BOOST_CHECK(device_->append_state_locked());
    }, [&](boost::system::error_code ec, span_type) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(!device_->append_state_locked());
      completions.push_back(1);
    });
  // The write waits for old I/O while retaining append/range ownership through
  // its queued rollover continuation.
  BOOST_CHECK(device_->append_state_locked());
  BOOST_CHECK(!device_->extent_topology_locked());
  device_->remaining_in_block([&](boost::system::error_code ec, std::size_t remaining) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK(!device_->append_state_locked());
    BOOST_CHECK_EQUAL(remaining, block - 5);
    completions.push_back(2);
  });
  std::vector<uint8_t> buffer(block);
  device_->read_block(1, boost::asio::buffer(buffer),
    [&](boost::system::error_code ec, std::size_t bytes) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(!device_->append_state_locked());
      BOOST_CHECK_EQUAL(bytes, 5U);
      completions.push_back(3);
    });
  const std::string tail = "tail";
  device_->write(reinterpret_cast<const uint8_t *>(tail.data()), tail.size(), blocks_per_extent_,
    [this] { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, span_type) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(!device_->append_state_locked());
      completions.push_back(4);
    });
  BOOST_CHECK(completions.empty());
  complete_all();
  BOOST_CHECK(completions == std::vector<unsigned>({1, 2, 3, 4}));
  BOOST_CHECK_EQUAL(std::string(buffer.begin(), buffer.begin() + 5), "aaaaa");
  BOOST_CHECK(!device_->append_state_locked());
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, QueuedFlushAndQueriesProceedBeforeSyncDrain,
                      boost::unit_test::data::make({false, true}), flush_sync)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  const std::string input(block + 5, 'a');
  std::vector<unsigned> completions;
  device_->write(reinterpret_cast<const uint8_t *>(input.data()), input.size(), blocks_per_extent_,
    [this] { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, span_type) {
      BOOST_REQUIRE(!ec);
      completions.push_back(1);
    });
  BOOST_REQUIRE(device_->append_state_locked());
  device_->flush();
  device_->remaining_in_block([&](boost::system::error_code ec, std::size_t remaining) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK_EQUAL(remaining, block - 5);
    BOOST_CHECK_EQUAL(pending_writes_.size(), 1U);
    completions.push_back(2);
  });
  std::vector<uint8_t> buffer(block);
  device_->read_block(1, boost::asio::buffer(buffer),
    [&](boost::system::error_code ec, std::size_t bytes) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK_EQUAL(bytes, 5U);
      BOOST_CHECK_EQUAL(pending_writes_.size(), 1U);
      completions.push_back(3);
    });
  auto synced = [&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    completions.push_back(4);
  };
  if (flush_sync) {
    device_->flush_and_sync(std::move(synced));
  } else {
    device_->sync(std::move(synced));
  }
  BOOST_CHECK(completions.empty());
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_CHECK(completions.empty());
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
  auto sealed = std::move(pending_syncs_.front());
  pending_syncs_.pop_front();
  sealed();
  BOOST_CHECK(completions == std::vector<unsigned>({1, 2, 3}));
  BOOST_CHECK_EQUAL(std::string(buffer.begin(), buffer.begin() + 5), "aaaaa");
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  BOOST_CHECK(pending_syncs_.empty());
  written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_CHECK(completions == std::vector<unsigned>({1, 2, 3}));
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 2U);
  complete_all();
  BOOST_CHECK(completions == std::vector<unsigned>({1, 2, 3, 4}));
  BOOST_CHECK_EQUAL(read_all(), input);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, QueuedSyncRetainsNonReadCompletionOrderingWithoutResourceLocks,
                      boost::unit_test::data::make({false, true}), flush_sync)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  const std::string input(block + 5, 'a');
  std::vector<unsigned> completions;
  device_->write(reinterpret_cast<const uint8_t *>(input.data()), input.size(), blocks_per_extent_,
    [this] { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, span_type) {
      BOOST_REQUIRE(!ec);
      completions.push_back(1);
    });
  auto synced = [&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK(!device_->append_state_locked());
    BOOST_CHECK(!device_->extent_topology_locked());
    completions.push_back(2);
  };
  if (flush_sync) {
    device_->flush_and_sync(std::move(synced));
  } else {
    device_->sync(std::move(synced));
  }
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
  auto sealed = std::move(pending_syncs_.front());
  pending_syncs_.pop_front();
  sealed();
  BOOST_CHECK(completions == std::vector<unsigned>({1}));
  BOOST_CHECK(!device_->append_state_locked());
  BOOST_CHECK(!device_->extent_topology_locked());
  BOOST_CHECK(!pending_syncs_.empty() || !pending_writes_.empty());

  device_->remaining_in_block([&](boost::system::error_code ec, std::size_t remaining) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK_EQUAL(remaining, block - 5);
    completions.push_back(3);
  });
  std::vector<uint8_t> buffer(block);
  device_->read_block(1, boost::asio::buffer(buffer),
    [&](boost::system::error_code ec, std::size_t bytes) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK_EQUAL(bytes, 5U);
      completions.push_back(4);
    });
  const std::string tail = "tail";
  device_->write(reinterpret_cast<const uint8_t *>(tail.data()), tail.size(), blocks_per_extent_,
    [this] { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, span_type) {
      BOOST_REQUIRE(!ec);
      completions.push_back(5);
    });
  BOOST_CHECK(completions == std::vector<unsigned>({1, 4}));
  complete_all();
  BOOST_CHECK(completions == std::vector<unsigned>({1, 4, 2, 3, 5}));
  BOOST_CHECK_EQUAL(std::string(buffer.begin(), buffer.begin() + 5), "aaaaa");
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, WritesAreAcceptedDuringQueuedSync,
                      boost::unit_test::data::make({false, true}) *
                      boost::unit_test::data::make({false, true}) *
                      boost::unit_test::data::make({false, true}) *
                      boost::unit_test::data::make({false, true}),
                      flush_sync, queued, fill_block, sync_first)
{
  synchronous_ = false;
  blocks_per_extent_ = 2;
  const auto block = block_device_type::BLOCK_SIZE();
  const std::string input(block + 5, 'a');
  const std::string tail(fill_block ? block - 5 : 7, 'b');
  bool synced = false;
  bool accepted = false;
  on_write_requested_ = [&] {
    auto done = [&](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      synced = true;
    };
    if (flush_sync) {
      device_->flush_and_sync(std::move(done));
    } else {
      device_->sync(std::move(done));
    }
  };
  write(input);
  const auto append = [&] {
    device_->write(reinterpret_cast<const uint8_t *>(tail.data()), tail.size(), blocks_per_extent_,
      [this] { return create_extent(); }, [](extent_type &) {},
      [&](boost::system::error_code ec, span_type span) {
        BOOST_REQUIRE(!ec);
        BOOST_CHECK(!synced);
        BOOST_CHECK(!device_->append_state_locked());
        BOOST_CHECK_EQUAL(span.first, 1U);
        BOOST_CHECK_EQUAL(span.second, 1U);
        accepted = true;
      });
  };
  if (queued) {
    append();
    BOOST_CHECK(!accepted);
  }
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  if (!queued) {
    if (flush_sync && sync_first) {
      BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
      written = std::move(pending_writes_.front());
      pending_writes_.pop_front();
      written();
      BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
    }
    append();
  }
  BOOST_CHECK(accepted);
  BOOST_CHECK(!synced);
  BOOST_CHECK_EQUAL(device_->size(), input.size() + tail.size());
  if (sync_first) {
    bool included_tail = false;
    if (pending_syncs_.empty()) {
      BOOST_REQUIRE(flush_sync);
      BOOST_REQUIRE(!pending_writes_.empty());
      written = std::move(pending_writes_.front());
      pending_writes_.pop_front();
      written();
    }
    if (pending_syncs_.empty()) {
      // Filling the block extends the pending flush target before sync issues.
      BOOST_REQUIRE(flush_sync && fill_block);
      BOOST_CHECK(!synced);
      BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
      written = std::move(pending_writes_.front());
      pending_writes_.pop_front();
      written();
      included_tail = true;
    }
    BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
    auto synchronized = std::move(pending_syncs_.front());
    pending_syncs_.pop_front();
    synchronized();
    BOOST_CHECK(synced);
    BOOST_CHECK_EQUAL(read_all(), included_tail ? input + tail :
                                 flush_sync ? input : input.substr(0, block));
    if (fill_block && !included_tail) {
      BOOST_CHECK_EQUAL(pending_writes_.size(), 1U);
    }
  }
  complete_all();
  BOOST_CHECK(synced);
  // A later explicit flush-and-sync is still needed for the appended suffix.
  flush_and_sync();
  complete_all();
  BOOST_CHECK_EQUAL(read_all(), input + tail);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, WriteDuringQueuedSyncWaitsForRolloverAndPropagatesFailure,
                      boost::unit_test::data::make({false, true}) *
                      boost::unit_test::data::make({false, true}) *
                      boost::unit_test::data::make({false, true}), flush_sync, fail, queued)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  const std::string input(block, 'a');
  const std::string tail(block + 5, 'b');
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  std::vector<unsigned> completions;
  on_write_requested_ = [&] {
    auto done = [&](boost::system::error_code ec) {
      BOOST_CHECK(ec == (fail ? failure : boost::system::error_code()));
      completions.push_back(1);
    };
    if (flush_sync) {
      device_->flush_and_sync(std::move(done));
    } else {
      device_->sync(std::move(done));
    }
  };
  write(input);
  if (fail) {
    extent_impls_.front()->sync_error_ = failure;
  }
  const auto append = [&] {
    device_->write(reinterpret_cast<const uint8_t *>(tail.data()), tail.size(), blocks_per_extent_,
      [this] { return create_extent(); }, [](extent_type &) {},
      [&](boost::system::error_code ec, span_type span) {
        BOOST_CHECK(ec == (fail ? failure : boost::system::error_code()));
        BOOST_CHECK(!device_->append_state_locked());
        BOOST_CHECK(!device_->extent_topology_locked());
        if (!ec) {
          BOOST_CHECK_EQUAL(span.first, 1U);
          BOOST_CHECK_EQUAL(span.second, 2U);
        }
        completions.push_back(2);
      });
  };
  if (queued) {
    append();
  }
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
  if (!queued) {
    append();
  }
  BOOST_CHECK(device_->append_state_locked());
  BOOST_CHECK(!device_->extent_topology_locked());
  BOOST_CHECK_EQUAL(extent_impls_.size(), 1U);
  BOOST_CHECK(completions.empty());
  complete_all();
  BOOST_CHECK(completions == std::vector<unsigned>({1, 2}));
  BOOST_CHECK_EQUAL(extent_impls_.size(), fail ? 1U : 3U);
  if (!fail) {
    flush_and_sync();
    complete_all();
    BOOST_CHECK_EQUAL(read_all(), input + tail);
  }
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, ReadsCompleteDuringQueuedSync,
                      boost::unit_test::data::make({false, true}) *
                      boost::unit_test::data::make({false, true}) *
                      boost::unit_test::data::make({false, true}), flush_sync, cached, queued)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  const std::string input(block + 5, 'a');
  bool synced = false;
  bool read = false;
  device_->write(reinterpret_cast<const uint8_t *>(input.data()), input.size(), blocks_per_extent_,
    [this] { return create_extent(); }, [](extent_type &) {},
    [](boost::system::error_code ec, span_type) { BOOST_REQUIRE(!ec); });
  auto done = [&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    synced = true;
  };
  if (flush_sync) {
    device_->flush_and_sync(std::move(done));
  } else {
    device_->sync(std::move(done));
  }
  std::vector<uint8_t> buffer(block);
  const auto start_read = [&] {
    device_->read_block(cached ? 1 : 0, boost::asio::buffer(buffer),
      [&](boost::system::error_code ec, std::size_t bytes) {
        BOOST_REQUIRE(!ec);
        BOOST_CHECK(!synced);
        BOOST_CHECK_EQUAL(bytes, cached ? 5U : block);
        BOOST_CHECK_EQUAL(std::string(buffer.begin(), buffer.begin() + bytes),
                          std::string(bytes, 'a'));
        read = true;
      });
  };
  if (queued) {
    start_read();
    BOOST_CHECK(!read);
  }
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
  auto sealed = std::move(pending_syncs_.front());
  pending_syncs_.pop_front();
  sealed();
  if (!queued) {
    start_read();
  }
  if (!cached) {
    BOOST_CHECK(!read);
    BOOST_REQUIRE_EQUAL(pending_reads_.size(), 1U);
    auto physical_read = std::move(pending_reads_.front());
    pending_reads_.pop_front();
    physical_read();
  }
  BOOST_CHECK(read);
  BOOST_CHECK(!synced);
  complete_all();
  BOOST_CHECK(synced);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, PhysicalReadOfUnsyncedExtentOverlapsQueuedSync,
                      boost::unit_test::data::make({false, true}), flush_sync)
{
  synchronous_ = false;
  const auto block = block_device_type::BLOCK_SIZE();
  bool synced = false;
  on_write_requested_ = [&] {
    auto done = [&](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      synced = true;
    };
    if (flush_sync) {
      device_->flush_and_sync(std::move(done));
    } else {
      device_->sync(std::move(done));
    }
  };
  write(std::string(block, 'a'));
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
  unsigned reads = 0;
  expect_block(0, std::string(block, 'a'), reads);
  BOOST_REQUIRE_EQUAL(pending_reads_.size(), 1U);
  auto physical_read = std::move(pending_reads_.front());
  pending_reads_.pop_front();
  physical_read();
  BOOST_CHECK_EQUAL(reads, 1U);
  BOOST_CHECK(!synced);
  complete_all();
  BOOST_CHECK(synced);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, QueuedFlushReservesAppendStateDuringReentrantSubmission,
                      boost::unit_test::data::make({false, true}), inline_write)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  const std::string input(block + 5, 'a');
  const std::string tail = "tail";
  unsigned completions = 0;
  bool submitted = false;
  device_->write(reinterpret_cast<const uint8_t *>(input.data()), input.size(), blocks_per_extent_,
    [this] { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, span_type) {
      BOOST_REQUIRE(!ec);
      inline_write_ = inline_write;
      on_write_requested_ = [&] {
        submitted = true;
        BOOST_CHECK(device_->append_state_locked());
        device_->write(reinterpret_cast<const uint8_t *>(tail.data()), tail.size(), blocks_per_extent_,
          [this] { return create_extent(); }, [](extent_type &) {},
          [&](boost::system::error_code append_ec, span_type) {
            BOOST_REQUIRE(!append_ec);
            BOOST_CHECK(!device_->append_state_locked());
            ++completions;
          });
        BOOST_CHECK_EQUAL(completions, 0U);
      };
    });
  device_->flush();
  complete_all();
  BOOST_CHECK(submitted);
  BOOST_CHECK_EQUAL(completions, 1U);
  BOOST_CHECK_EQUAL(device_->size(), input.size() + tail.size());
  flush_and_sync();
  complete_all();
  BOOST_CHECK_EQUAL(read_all(), input + tail);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, AppendStateReleasedBeforeThrowingSuffixCompletion,
                      boost::unit_test::data::make({true, false}), fail)
{
  synchronous_ = false;
  inline_truncate_ = false;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(block, 'a'));
  complete_all();
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  if (fail) {
    extent_impls_.front()->truncate_error_ = failure;
  }
  device_->truncate_suffix(block/2, [](extent_type &&) {}, [](extent_type &) {},
    [&](boost::system::error_code ec) {
      BOOST_CHECK(ec == (fail ? failure : boost::system::error_code()));
      BOOST_CHECK(!device_->append_state_locked());
      BOOST_CHECK(!device_->extent_topology_locked());
      throw std::runtime_error("completion failure");
    });
  BOOST_CHECK(device_->append_state_locked());
  BOOST_CHECK_THROW(complete_all(), std::runtime_error);
  BOOST_CHECK(!device_->append_state_locked());
  BOOST_CHECK(!device_->extent_topology_locked());
}

BOOST_FIXTURE_TEST_CASE(ExtentReferencesTrackIndependentIoAndReleaseBeforeCallbacks, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  blocks_per_extent_ = 2;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(3*block, 'a'));
  complete_all();
  BOOST_CHECK_EQUAL(device_->extent_io_count(0), 0U);
  BOOST_CHECK_EQUAL(device_->extent_io_count(2), 0U);
  bool synced = false;
  device_->sync([&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK_EQUAL(device_->extent_io_count(0), 0U);
    BOOST_CHECK_EQUAL(device_->extent_io_count(2), 0U);
    synced = true;
  });
  std::vector<uint8_t> buffer(block);
  device_->read_block(0, boost::asio::buffer(buffer),
    [&](boost::system::error_code ec, std::size_t bytes) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK_EQUAL(bytes, block);
      // Only this extent's sync remains after releasing its read reference.
      BOOST_CHECK_EQUAL(device_->extent_io_count(0), 1U);
    });
  write("tail");
  device_->flush();
  BOOST_CHECK_EQUAL(device_->extent_io_count(0), 2U);
  BOOST_CHECK_EQUAL(device_->extent_io_count(2), 2U);
  const auto old_extent = device_->extent_io_counts(0);
  BOOST_CHECK_EQUAL(old_extent.reads, 1U);
  BOOST_CHECK_EQUAL(old_extent.writes, 0U);
  BOOST_CHECK_EQUAL(old_extent.syncs, 1U);
  BOOST_CHECK_EQUAL(old_extent.truncations, 0U);
  const auto tail_extent = device_->extent_io_counts(2);
  BOOST_CHECK_EQUAL(tail_extent.reads, 0U);
  BOOST_CHECK_EQUAL(tail_extent.writes, 1U);
  BOOST_CHECK_EQUAL(tail_extent.syncs, 1U);
  BOOST_CHECK_EQUAL(tail_extent.truncations, 0U);
  auto read = std::move(pending_reads_.front());
  pending_reads_.pop_front();
  read();
  BOOST_CHECK_EQUAL(device_->extent_io_count(0), 1U);
  BOOST_CHECK_EQUAL(device_->extent_io_counts(0).reads, 0U);
  BOOST_CHECK_EQUAL(device_->extent_io_counts(0).syncs, 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_CHECK_EQUAL(device_->extent_io_count(2), 1U);
  BOOST_CHECK_EQUAL(device_->extent_io_counts(2).writes, 0U);
  BOOST_CHECK_EQUAL(device_->extent_io_counts(2).syncs, 1U);
  complete_all();
  BOOST_CHECK(synced);
  inline_truncate_ = false;
  bool truncated = false;
  device_->truncate_suffix(3*block, [](extent_type &&) { BOOST_FAIL("Unexpected deletion"); },
    [](extent_type &) {}, [&](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(!device_->extent_topology_locked());
      BOOST_CHECK(!device_->append_state_locked());
      BOOST_CHECK_EQUAL(device_->extent_io_count(2), 0U);
      truncated = true;
    });
  BOOST_CHECK_EQUAL(device_->extent_io_count(2), 1U);
  BOOST_CHECK_EQUAL(device_->extent_io_counts(2).truncations, 1U);
  BOOST_CHECK(device_->extent_topology_locked());
  BOOST_CHECK(device_->append_state_locked());
  BOOST_CHECK_EQUAL(device_->extent_io_counts(2).syncs, 0U);
  complete_all();
  BOOST_CHECK(truncated);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, FailedExtentIoReleasesReferenceBeforeThrowingCallback,
                      boost::unit_test::data::make({0, 1}), read)
{
  synchronous_ = false;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(block, 'a'));
  complete_all();
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  auto done = [&](boost::system::error_code ec) {
    BOOST_CHECK(ec == failure);
    BOOST_CHECK_EQUAL(device_->extent_io_count(0), 0U);
    throw std::runtime_error("completion failure");
  };
  std::vector<uint8_t> buffer(block);
  if (read) {
    extent_impls_.front()->read_error_ = failure;
    device_->read_block(0, boost::asio::buffer(buffer),
      [&](boost::system::error_code ec, std::size_t) { done(ec); });
  } else {
    extent_impls_.front()->sync_error_ = failure;
    device_->sync(done);
  }
  BOOST_CHECK_EQUAL(device_->extent_io_count(0), 1U);
  BOOST_CHECK_THROW(complete_all(), std::runtime_error);
  BOOST_CHECK_EQUAL(device_->extent_io_count(0), 0U);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, RolloverFailurePreventsSuccessorAndFailsQueuedWork,
                      boost::unit_test::data::make({0, 1, 2}), failure_stage)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  const std::string input(2*block_device_type::BLOCK_SIZE(), 'a');
  unsigned completions = 0;
  auto done = [&](boost::system::error_code ec, span_type) {
    BOOST_CHECK(ec == failure);
    BOOST_CHECK(!device_->extent_topology_locked());
    BOOST_CHECK(!device_->append_state_locked());
    ++completions;
  };
  device_->write(reinterpret_cast<const uint8_t *>(input.data()), input.size(), blocks_per_extent_,
    [this, failure_stage, failure] {
      if (failure_stage == 2 && !extent_impls_.empty()) {
        throw boost::system::system_error(failure);
      }
      return create_extent();
    }, [](extent_type &) {}, done);
  BOOST_REQUIRE_EQUAL(extent_impls_.size(), 1U);
  if (failure_stage == 0) {
    extent_impls_.front()->write_error_ = failure;
  } else if (failure_stage == 1) {
    extent_impls_.front()->sync_error_ = failure;
  }
  device_->write(reinterpret_cast<const uint8_t *>(input.data()), 1, blocks_per_extent_,
    [this] { return create_extent(); }, [](extent_type &) {}, done);
  device_->flush_and_sync([&](boost::system::error_code ec) {
    BOOST_CHECK(ec == failure);
    ++completions;
  });
  complete_all();
  BOOST_CHECK_EQUAL(completions, 3U);
  BOOST_CHECK_EQUAL(extent_impls_.size(), 1U);
  BOOST_CHECK_THROW(write("must reject further mutation"), std::runtime_error);
}

BOOST_FIXTURE_TEST_CASE(ExtentTopologyOwnershipCoversFactoriesAndReleasesBeforeCompletion,
                        InMemoryBlockDeviceTestFixture)
{
  blocks_per_extent_ = 1;
  const std::string bytes(2*block_device_type::BLOCK_SIZE(), 'a');
  raft::test::write_inline(*device_, reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size(),
    blocks_per_extent_, [this] {
      BOOST_CHECK(device_->extent_topology_locked());
      BOOST_CHECK(device_->append_state_locked());
      return create_extent();
    }, [](extent_type &) {});
  BOOST_CHECK(!device_->extent_topology_locked());
  device_->truncate_prefix(1, [this](extent_type && extent) {
    BOOST_CHECK(device_->extent_topology_locked());
    BOOST_CHECK(device_->append_state_locked());
    delete_extent(std::move(extent));
  }, [](extent_type &) {}, [&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK(!device_->extent_topology_locked());
    BOOST_CHECK(!device_->append_state_locked());
  });
  device_->clear(2, [this] {
    BOOST_CHECK(device_->extent_topology_locked());
    BOOST_CHECK(device_->append_state_locked());
    return create_extent();
  }, [this](extent_type && extent) {
    BOOST_CHECK(device_->extent_topology_locked());
    BOOST_CHECK(device_->append_state_locked());
    delete_extent(std::move(extent));
  }, [&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK(!device_->extent_topology_locked());
    BOOST_CHECK(!device_->append_state_locked());
  });
  // Ordinary sync does not hold topology ownership over its I/O.
  device_->sync([&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK(!device_->extent_topology_locked());
    BOOST_CHECK(!device_->append_state_locked());
  });
}

BOOST_FIXTURE_TEST_CASE(WriteMetadataFailureUsesCompletionAndRemainsSticky, InMemoryBlockDeviceTestFixture)
{
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  const uint8_t byte = 42;
  unsigned completions = 0;
  auto completion = [&](boost::system::error_code ec, block_device_type::span_type) {
    BOOST_CHECK(ec == failure);
    ++completions;
  };
  device_->write(&byte, 1, blocks_per_extent_,
    [this]() { return create_extent(); },
    [failure](extent_type &) { throw boost::system::system_error(failure); }, completion);
  device_->write(&byte, 1, blocks_per_extent_,
    [this]() { return create_extent(); }, [](extent_type &) {}, completion);
  BOOST_CHECK_EQUAL(completions, 2U);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, SuffixTruncationsWaitForWritesAndSync,
                      boost::unit_test::data::make({true, false}), inline_truncate)
{
  synchronous_ = false;
  inline_truncate_ = inline_truncate;
  const std::string bytes(block_device_type::BLOCK_SIZE(), 'a');
  write(bytes);
  BOOST_TEST(device_->size() == bytes.size());
  std::vector<unsigned> completions;
  flush_and_sync([&completions](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    completions.push_back(1);
  });
  auto submit = [this, &completions](uint64_t len, unsigned id) {
    device_->truncate_suffix(len, [](extent_type &&) { BOOST_FAIL("Unexpected extent deletion"); },
      [](extent_type &) {}, [&completions, id](boost::system::error_code ec) {
        BOOST_REQUIRE(!ec);
        completions.push_back(id);
      });
  };
  submit(bytes.size()/2, 2);
  submit(bytes.size()/4, 3);
  BOOST_CHECK(completions.empty());
  BOOST_CHECK(pending_truncates_.empty());
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_CHECK(completions.empty());
  BOOST_CHECK(pending_truncates_.empty());
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
  auto synchronized = std::move(pending_syncs_.front());
  pending_syncs_.pop_front();
  synchronized();
  if (!inline_truncate_) {
    BOOST_REQUIRE_EQUAL(completions.size(), 1U);
    BOOST_REQUIRE_EQUAL(pending_truncates_.size(), 1U);
    while (!pending_truncates_.empty()) {
      auto truncate = std::move(pending_truncates_.front());
      pending_truncates_.pop_front();
      truncate();
    }
  }
  BOOST_REQUIRE_EQUAL(completions.size(), 3U);
  for (std::size_t i = 0; i < completions.size(); ++i) {
    BOOST_TEST(completions[i] == i + 1);
  }
  BOOST_TEST(device_->size() == bytes.size()/4);
  BOOST_TEST(device_->block().size() == bytes.size()/4);
  BOOST_TEST(read_all() == bytes.substr(0, bytes.size()/4));
  write(std::string(bytes.size()/4, 'b'));
  flush_and_sync();
  while (!pending_writes_.empty() || !pending_syncs_.empty()) {
    auto & queue = !pending_writes_.empty() ? pending_writes_ : pending_syncs_;
    auto complete = std::move(queue.front());
    queue.pop_front();
    complete();
  }
  BOOST_TEST(read_all() == bytes.substr(0, bytes.size()/4) + std::string(bytes.size()/4, 'b'));
}

BOOST_FIXTURE_TEST_CASE(SuffixTruncateDrainsOutOfOrderWritesAndReloadsBoundary, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  const std::size_t block_size = block_device_type::BLOCK_SIZE();
  write(std::string(block_size, 'a'));
  write(std::string(block_size, 'b'));
  write(std::string(block_size, 'c'));
  BOOST_TEST(device_->size() == 3*block_size);
  bool truncated = false;
  device_->truncate_suffix(block_size + block_size/4,
    [](extent_type &&) { BOOST_FAIL("Unexpected extent deletion"); },
    [](extent_type &) {}, [&truncated](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      truncated = true;
    });
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 3U);
  while (!pending_writes_.empty()) {
    BOOST_CHECK(!truncated);
    auto written = std::move(pending_writes_.back());
    pending_writes_.pop_back();
    written();
  }
  BOOST_CHECK(truncated);
  BOOST_TEST(device_->size() == block_size + block_size/4);
  const auto current = device_->block();
  BOOST_REQUIRE_EQUAL(current.size(), block_size/4);
  BOOST_TEST(std::string(static_cast<const char *>(current.data()), current.size()) ==
             std::string(block_size/4, 'b'));
}

BOOST_FIXTURE_TEST_CASE(InvalidSuffixTruncateDoesNotFailFollowingTruncate, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  const std::size_t block_size = block_device_type::BLOCK_SIZE();
  write(std::string(block_size, 'a'));
  std::vector<boost::system::error_code> results;
  for (std::size_t len : {2*block_size, block_size/2}) {
    device_->truncate_suffix(len,
      [](extent_type &&) { BOOST_FAIL("Unexpected extent deletion"); },
      [](extent_type &) {}, [&results](boost::system::error_code ec) {
        results.push_back(ec);
      });
  }
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_REQUIRE_EQUAL(results.size(), 2U);
  BOOST_TEST(results[0] == boost::system::error_code(EINVAL, boost::system::generic_category()));
  BOOST_CHECK(!results[1]);
  write("accepted after validation error");
}

BOOST_FIXTURE_TEST_CASE(SuffixTruncateWaitsForOutstandingRead, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  const std::string bytes(block_device_type::BLOCK_SIZE(), 'a');
  write(bytes);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  std::vector<uint8_t> buffer(bytes.size());
  bool read = false;
  device_->read_block(0, boost::asio::buffer(buffer),
    [&read, &bytes](boost::system::error_code ec, std::size_t count) {
      BOOST_REQUIRE(!ec);
      BOOST_TEST(count == bytes.size());
      read = true;
    });
  bool truncated = false;
  device_->truncate_suffix(bytes.size()/2,
    [](extent_type &&) { BOOST_FAIL("Unexpected extent deletion"); },
    [](extent_type &) {}, [&read, &truncated](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(read);
      truncated = true;
    });
  BOOST_CHECK(!truncated);
  BOOST_REQUIRE_EQUAL(pending_reads_.size(), 1U);
  auto complete = std::move(pending_reads_.front());
  pending_reads_.pop_front();
  complete();
  BOOST_CHECK(truncated);
  BOOST_TEST(std::string(buffer.begin(), buffer.end()) == bytes);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, SuffixBarrierDefersBorrowedInputAndSync,
                      boost::unit_test::data::make({true, false}) *
                      boost::unit_test::data::make({true, false}), inline_truncate, inline_sync)
{
  synchronous_ = false;
  inline_truncate_ = inline_truncate;
  inline_sync_ = inline_sync;
  blocks_per_extent_ = 2;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(2*block, 'a'));
  std::vector<unsigned> completed;
  device_->truncate_suffix(block/2,
    [this](extent_type && extent) { delete_extent(std::move(extent)); }, [](extent_type &) {},
    [&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); completed.push_back(1); });
  const std::string replacement(2*block, 'b');
  device_->write(reinterpret_cast<const uint8_t *>(replacement.data()), replacement.size(), blocks_per_extent_,
    [this]() { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, block_device_type::span_type span) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK_EQUAL(span.first, 0U);
      BOOST_CHECK_EQUAL(span.second, 2U);
      BOOST_CHECK_EQUAL(device_->size(), block/2 + replacement.size());
      completed.push_back(2);
    });
  BOOST_CHECK(completed.empty());
  BOOST_CHECK_EQUAL(device_->size(), 2*block);
  device_->flush_and_sync([&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    completed.push_back(3);
  });
  complete_all();
  BOOST_CHECK(completed == std::vector<unsigned>({1, 2, 3}));
  BOOST_CHECK_EQUAL(read_all(), std::string(block/2, 'a') + replacement);
}

BOOST_FIXTURE_TEST_CASE(QueuedWritesAndTruncatesUseCompletionOrder, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  inline_truncate_ = false;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(block, 'a'));
  std::vector<unsigned> completed;
  auto truncate = [&](std::size_t length, unsigned id) {
    device_->truncate_suffix(length, [](extent_type &&) { BOOST_FAIL("Unexpected deletion"); },
      [](extent_type &) {}, [&, id](boost::system::error_code ec) {
        BOOST_REQUIRE(!ec);
        completed.push_back(id);
      });
  };
  const std::string first(block, 'b');
  const std::string second(block/4, 'c');
  auto append = [&](const std::string & bytes, unsigned id) {
    device_->write(reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size(), blocks_per_extent_,
      [this]() { return create_extent(); }, [](extent_type &) {},
      [&, id](boost::system::error_code ec, block_device_type::span_type) {
        BOOST_REQUIRE(!ec);
        completed.push_back(id);
      });
  };
  truncate(block/2, 1);
  append(first, 2);
  // This length exceeds the currently visible size, but is valid after first.
  truncate(block + block/4, 3);
  append(second, 4);
  device_->flush_and_sync([&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    completed.push_back(5);
  });
  complete_all();
  BOOST_CHECK(completed == std::vector<unsigned>({1, 2, 3, 4, 5}));
  BOOST_CHECK_EQUAL(read_all(), std::string(block/2, 'a') + std::string(3*block/4, 'b') + second);
}

BOOST_FIXTURE_TEST_CASE(ClearDefersWritesAndPreservesEarlierSync, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(block, 'a'));
  std::vector<unsigned> completed;
  device_->flush_and_sync([&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    completed.push_back(1);
  });
  device_->clear(7, [this]() { return create_extent(); },
    [this](extent_type && extent) { delete_extent(std::move(extent)); },
    [&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); completed.push_back(2); });
  const std::string replacement(block/2, 'b');
  device_->write(reinterpret_cast<const uint8_t *>(replacement.data()), replacement.size(), blocks_per_extent_,
    [this]() { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, block_device_type::span_type span) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK_EQUAL(span.first, 7U);
      completed.push_back(3);
    });
  BOOST_CHECK_EQUAL(device_->block_number_begin(), 0U);
  BOOST_CHECK(completed.empty());
  device_->flush_and_sync([&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    completed.push_back(4);
  });
  complete_all();
  BOOST_CHECK(completed == std::vector<unsigned>({1, 2, 3, 4}));
  BOOST_CHECK_EQUAL(device_->block_number_begin(), 7U);
  BOOST_CHECK_EQUAL(read_all(), replacement);
}

BOOST_FIXTURE_TEST_CASE(PrefixReclamationAllowsTailWritesWhileOldReadIsPending, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  blocks_per_extent_ = 2;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(2*block, 'a'));
  write(std::string(block, 'b'));
  std::vector<uint8_t> buffer(block);
  device_->read_block(0, boost::asio::buffer(buffer),
    [](boost::system::error_code ec, std::size_t) { BOOST_REQUIRE(!ec); });
  bool reclaimed = false;
  device_->truncate_prefix(2, [this](extent_type && extent) { delete_extent(std::move(extent)); },
    [](extent_type &) { BOOST_FAIL("Prefix must not mutate retained data"); },
    [&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); reclaimed = true; });
  write(std::string(block, 'c'));
  BOOST_CHECK(!reclaimed);
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  BOOST_CHECK_EQUAL(device_->size(), 4*block);
  BOOST_REQUIRE_EQUAL(pending_reads_.size(), 1U);
  auto old_read = std::move(pending_reads_.front());
  pending_reads_.pop_front();
  old_read();
  BOOST_CHECK(reclaimed);
  // Tail writes are still pending when the old extent is deleted.
  BOOST_CHECK_EQUAL(pending_writes_.size(), 1U);
  BOOST_CHECK_EQUAL(extent_impls_.size(), 1U);
  complete_all();
  flush_and_sync();
  complete_all();
  BOOST_CHECK_EQUAL(read_all(), std::string(block, 'b') + std::string(block, 'c'));
}

BOOST_FIXTURE_TEST_CASE(PrefixReclamationWaitsForReadButNotRetainedTailWrite, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  blocks_per_extent_ = 2;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(2*block, 'a'));
  write(std::string(block, 'a'));
  complete_all();
  std::vector<uint8_t> buffer(block);
  bool read = false;
  device_->read_block(0, boost::asio::buffer(buffer),
    [&](boost::system::error_code ec, std::size_t bytes) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK_EQUAL(bytes, block);
      read = true;
    });
  bool reclaimed = false;
  device_->truncate_prefix(2, [this](extent_type && extent) { delete_extent(std::move(extent)); },
    [](extent_type &) {}, [&](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(read);
      reclaimed = true;
    });
  write(std::string(block, 'b'));
  BOOST_CHECK(!reclaimed);
  BOOST_REQUIRE_EQUAL(pending_reads_.size(), 1U);
  auto finish_read = std::move(pending_reads_.front());
  pending_reads_.pop_front();
  finish_read();
  BOOST_CHECK(reclaimed);
  BOOST_CHECK_EQUAL(pending_writes_.size(), 1U);
  complete_all();
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, PrefixReclamationDoesNotWaitForRetainedExtentRead,
                      boost::unit_test::data::make({2U, 3U}), start_block)
{
  synchronous_ = false;
  blocks_per_extent_ = 2;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(4*block, 'a'));
  complete_all();
  std::vector<uint8_t> buffer(block);
  bool read = false;
  device_->read_block(2, boost::asio::buffer(buffer),
    [&](boost::system::error_code ec, std::size_t bytes) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK_EQUAL(bytes, block);
      read = true;
    });
  BOOST_CHECK_EQUAL(device_->extent_io_counts(2).reads, 1U);
  bool reclaimed = false;
  device_->truncate_prefix(start_block,
    [this](extent_type && extent) { delete_extent(std::move(extent)); },
    [](extent_type &) { BOOST_FAIL("Retained extent must not be mutated"); },
    [&](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(!read);
      reclaimed = true;
    });
  BOOST_CHECK(reclaimed);
  BOOST_CHECK_EQUAL(extent_impls_.size(), 1U);
  BOOST_CHECK_EQUAL(device_->extent_io_counts(2).reads, 1U);
  complete_all();
  BOOST_CHECK(read);
  BOOST_CHECK_EQUAL(device_->extent_io_count(2), 0U);
  BOOST_CHECK_EQUAL(std::string(buffer.begin(), buffer.end()), std::string(block, 'a'));
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, PrefixReclamationWaitsOnlyForRemovedExtentSync,
                      boost::unit_test::data::make({true, false}), removed_first)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(2*block, 'a'));
  complete_all();
  bool synced = false;
  device_->sync([&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); synced = true; });
  bool reclaimed = false;
  device_->truncate_prefix(1,
    [this](extent_type && extent) { delete_extent(std::move(extent)); },
    [](extent_type &) {}, [&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); reclaimed = true; });
  BOOST_CHECK(!reclaimed);
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 2U);
  auto first = std::move(removed_first ? pending_syncs_.front() : pending_syncs_.back());
  if (removed_first) {
    pending_syncs_.pop_front();
  } else {
    pending_syncs_.pop_back();
  }
  first();
  BOOST_CHECK_EQUAL(reclaimed, removed_first);
  BOOST_CHECK(!synced);
  if (removed_first) {
    BOOST_CHECK_EQUAL(extent_impls_.size(), 1U);
    BOOST_CHECK_EQUAL(device_->extent_io_counts(1).syncs, 1U);
  } else {
    BOOST_CHECK_EQUAL(extent_impls_.size(), 2U);
    BOOST_CHECK_EQUAL(device_->extent_io_counts(0).syncs, 1U);
  }
  complete_all();
  BOOST_CHECK(reclaimed);
  BOOST_CHECK(synced);
  BOOST_CHECK_EQUAL(extent_impls_.size(), 1U);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, PrefixReclamationWaitsOnlyForRemovedExtentFlushSync,
                      boost::unit_test::data::make({true, false}), removed_first)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(2*block, 'a'));
  complete_all();
  bool synced = false;
  device_->flush_and_sync([&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); synced = true; });
  bool reclaimed = false;
  device_->truncate_prefix(1,
    [this](extent_type && extent) { delete_extent(std::move(extent)); },
    [](extent_type &) {}, [&](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      reclaimed = true;
    });
  BOOST_CHECK(!reclaimed);
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 2U);
  auto first = std::move(removed_first ? pending_syncs_.front() : pending_syncs_.back());
  if (removed_first) {
    pending_syncs_.pop_front();
  } else {
    pending_syncs_.pop_back();
  }
  first();
  BOOST_CHECK(!synced);
  BOOST_CHECK_EQUAL(reclaimed, removed_first);
  BOOST_CHECK_EQUAL(extent_impls_.size(), removed_first ? 1U : 2U);
  if (removed_first) {
    BOOST_CHECK_EQUAL(device_->extent_io_counts(1).syncs, 1U);
  } else {
    BOOST_CHECK_EQUAL(device_->extent_io_counts(0).syncs, 1U);
  }
  complete_all();
  BOOST_CHECK(reclaimed);
  BOOST_CHECK(synced);
  BOOST_CHECK_EQUAL(extent_impls_.size(), 1U);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, ExtentSyncCompletionCanQueueClear,
                      boost::unit_test::data::make({true, false}), inline_sync)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(2*block, 'a'));
  complete_all();
  inline_sync_ = inline_sync;
  bool cleared = false;
  device_->sync([&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK_EQUAL(device_->extent_io_counts(0).syncs, 0U);
    BOOST_CHECK_EQUAL(device_->extent_io_counts(1).syncs, 0U);
    device_->clear(2, [this] { return create_extent(); },
      [this](extent_type && extent) { delete_extent(std::move(extent)); },
      [&](boost::system::error_code result) { BOOST_REQUIRE(!result); cleared = true; });
    BOOST_CHECK(!cleared);
  });
  complete_all();
  BOOST_CHECK(cleared);
  BOOST_CHECK_EQUAL(extent_impls_.size(), 1U);
  BOOST_CHECK_EQUAL(device_->block_number_begin(), 2U);
}

BOOST_FIXTURE_TEST_CASE(PrefixThroughPartialTailBlocksReplacementUntilComplete, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(block, 'a'));
  write(std::string(block/2, 'b'));
  device_->flush();
  bool reclaimed = false;
  bool appended = false;
  device_->truncate_prefix(2, [this](extent_type && extent) { delete_extent(std::move(extent)); },
    [](extent_type &) {}, [&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); reclaimed = true; });
  const std::string replacement = "replacement";
  device_->write(reinterpret_cast<const uint8_t *>(replacement.data()), replacement.size(), blocks_per_extent_,
    [this]() { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, block_device_type::span_type span) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(reclaimed);
      BOOST_CHECK_EQUAL(span.first, 2U);
      appended = true;
    });
  BOOST_CHECK(!appended);
  complete_all();
  BOOST_CHECK(appended);
  BOOST_CHECK_EQUAL(device_->size(), replacement.size());
}

BOOST_FIXTURE_TEST_CASE(PrefixAppendsDoNotBypassLaterSuffixBarrier, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(2*block, 'a'));
  device_->sync([](boost::system::error_code ec) { BOOST_REQUIRE(!ec); });
  std::vector<unsigned> completed;
  device_->truncate_prefix(1, [this](extent_type && extent) { delete_extent(std::move(extent)); },
    [](extent_type &) {}, [&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); completed.push_back(1); });
  device_->truncate_suffix(block/2, [](extent_type &&) { BOOST_FAIL("Unexpected deletion"); },
    [](extent_type &) {}, [&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); completed.push_back(2); });
  const std::string bytes = "replacement";
  device_->write(reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size(), blocks_per_extent_,
    [this]() { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, block_device_type::span_type) {
      BOOST_REQUIRE(!ec);
      completed.push_back(3);
    });
  BOOST_CHECK(completed.empty());
  complete_all();
  BOOST_CHECK(completed == std::vector<unsigned>({1, 2, 3}));
  flush_and_sync();
  complete_all();
  BOOST_CHECK_EQUAL(read_all(), std::string(block/2, 'a') + bytes);
}

BOOST_FIXTURE_TEST_CASE(ReadDuringPhysicalTruncateWaitsForCompletion, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  inline_truncate_ = false;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(block, 'a'));
  complete_all();
  bool truncated = false;
  device_->truncate_suffix(block/2, [](extent_type &&) {}, [](extent_type &) {},
    [&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); truncated = true; });
  std::vector<uint8_t> buffer(block);
  bool read = false;
  device_->read_block(0, boost::asio::buffer(buffer),
    [&](boost::system::error_code ec, std::size_t count) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(truncated);
      BOOST_CHECK_EQUAL(count, block/2);
      read = true;
    });
  BOOST_CHECK(!read);
  complete_all();
  BOOST_CHECK(read);
}

BOOST_FIXTURE_TEST_CASE(PrefixBoundaryRetainsUnflushedTail, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  blocks_per_extent_ = 4;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(block, 'a'));
  write("retained");
  bool reclaimed = false;
  device_->truncate_prefix(1, [](extent_type &&) { BOOST_FAIL("Boundary extent must survive"); },
    [](extent_type &) {}, [&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); reclaimed = true; });
  BOOST_CHECK(reclaimed);
  write("appended");
  complete_all();
  flush_and_sync();
  complete_all();
  unsigned reads = 0;
  expect_block(1, "retainedappended", reads);
  complete_all();
  BOOST_CHECK_EQUAL(reads, 1U);
}

BOOST_FIXTURE_TEST_CASE(PrefixReclamationDoesNotLoseEarlierRequestedSync, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  blocks_per_extent_ = 2;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(3*block, 'a'));
  bool synced = false;
  device_->flush_and_sync([&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); synced = true; });
  bool reclaimed = false;
  device_->truncate_prefix(2, [this](extent_type && extent) { delete_extent(std::move(extent)); },
    [](extent_type &) {}, [&](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      reclaimed = true;
    });
  write("tail");
  BOOST_CHECK(!reclaimed);
  complete_all();
  BOOST_CHECK(reclaimed);
  BOOST_CHECK(synced);
}

BOOST_FIXTURE_TEST_CASE(DeferredWriteCompletionCanThrowWithoutDuplicateDelivery, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  inline_truncate_ = false;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(block, 'a'));
  device_->truncate_suffix(block/2, [](extent_type &&) {}, [](extent_type &) {},
    [](boost::system::error_code ec) { BOOST_REQUIRE(!ec); });
  const std::string bytes = "replacement";
  unsigned completions = 0;
  device_->write(reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size(), blocks_per_extent_,
    [this]() { return create_extent(); }, [](extent_type &) {},
    [&](boost::system::error_code ec, block_device_type::span_type) {
      BOOST_REQUIRE(!ec);
      ++completions;
      throw std::runtime_error("completion failure");
    });
  BOOST_CHECK_THROW(complete_all(), std::runtime_error);
  BOOST_CHECK_EQUAL(completions, 1U);
  write("later");
  BOOST_CHECK_EQUAL(completions, 1U);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, ThrowingSyncCallbackRetainsUndeliveredBatch,
                      boost::unit_test::data::make({true, false}), fail_write)
{
  synchronous_ = false;
  write(std::string(block_device_type::BLOCK_SIZE(), 'a'));
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  if (fail_write) {
    extent_impls_.front()->write_error_ = failure;
  }
  unsigned completions = 0;
  device_->flush_and_sync([&](boost::system::error_code ec) {
    BOOST_CHECK(ec == (fail_write ? failure : boost::system::error_code()));
    ++completions;
    throw std::runtime_error("sync completion failure");
  });
  auto lifetime = std::make_shared<int>(42);
  std::weak_ptr<int> retained = lifetime;
  device_->flush_and_sync([&, lifetime = std::move(lifetime)](boost::system::error_code) {
    BOOST_FAIL("Later callback must not run after an exception");
  });
  BOOST_CHECK_THROW(complete_all(), std::runtime_error);
  BOOST_CHECK_EQUAL(completions, 1U);
  BOOST_CHECK(!retained.expired());
  device_.reset();
  BOOST_CHECK(retained.expired());
}

BOOST_FIXTURE_TEST_CASE(ReadCompletedBlockDuringSyncSupportsBufferSequences, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  const auto block = block_device_type::BLOCK_SIZE();
  const std::string bytes(block, 'a');
  write(bytes);
  complete_all();
  device_->sync([](boost::system::error_code ec) { BOOST_REQUIRE(!ec); });
  std::vector<uint8_t> first(block/3);
  std::vector<uint8_t> second(block - first.size());
  std::array<boost::asio::mutable_buffer, 2> buffers {
    boost::asio::buffer(first), boost::asio::buffer(second)};
  bool read = false;
  device_->read_block(0, buffers, [&](boost::system::error_code ec, std::size_t count) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK_EQUAL(count, block);
    read = true;
  });
  complete_all();
  BOOST_CHECK(read);
  BOOST_CHECK_EQUAL(std::string(first.begin(), first.end()) + std::string(second.begin(), second.end()), bytes);
}

BOOST_FIXTURE_TEST_CASE(ExtentSyncBatchWaitsForEveryExtent, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const std::size_t block_size = block_device_type::BLOCK_SIZE();
  write(std::string(2*block_size, 'a'));
  complete_all();
  BOOST_REQUIRE_EQUAL(extent_impls_.size(), 2U);
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  extent_impls_.front()->sync_error_ = failure;
  bool completed = false;
  device_->sync([&completed, failure](boost::system::error_code ec) {
    BOOST_TEST(ec == failure);
    completed = true;
  });
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 2U);
  auto last = std::move(pending_syncs_.back());
  pending_syncs_.pop_back();
  last();
  BOOST_CHECK(!completed);
  complete_all();
  BOOST_CHECK(completed);
}

BOOST_FIXTURE_TEST_CASE(EarlierWriteFailureReleasesLaterSyncAndQueuedWrites, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  const std::size_t block_size = block_device_type::BLOCK_SIZE();
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  write(std::string(2*block_size, 'a'));
  unsigned completions = 0;
  device_->flush_and_sync([&completions, failure](boost::system::error_code ec) {
    BOOST_TEST(ec == failure);
    ++completions;
  });
  device_->truncate_suffix(block_size/2,
    [](extent_type &&) { BOOST_FAIL("Failed device must not delete an extent"); },
    [](extent_type &) { BOOST_FAIL("Failed device must not update metadata"); },
    [&completions, failure](boost::system::error_code ec) {
      BOOST_TEST(ec == failure);
      ++completions;
    });
  const std::string replacement = "replacement";
  device_->write(reinterpret_cast<const uint8_t *>(replacement.data()), replacement.size(), blocks_per_extent_,
    [this]() { return create_extent(); }, [](extent_type &) {},
    [&completions, failure](boost::system::error_code ec, block_device_type::span_type) {
      BOOST_CHECK(ec == failure);
      ++completions;
    });
  device_->flush_and_sync([&completions, failure](boost::system::error_code ec) {
    BOOST_TEST(ec == failure);
    ++completions;
  });
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 2U);
  auto last = std::move(pending_writes_.back());
  pending_writes_.pop_back();
  last();
  BOOST_TEST(completions == 0U);
  extent_impls_.front()->write_error_ = failure;
  complete_all();
  BOOST_TEST(completions == 4U);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, BoundaryReadFailureFailsDeferredWrites,
                      boost::unit_test::data::make({true, false}), short_read)
{
  synchronous_ = false;
  const std::size_t block_size = block_device_type::BLOCK_SIZE();
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  write(std::string(block_size, 'a'));
  if (short_read) {
    extent_impls_.front()->short_read_ = true;
  } else {
    extent_impls_.front()->read_error_ = failure;
  }
  unsigned completions = 0;
  device_->truncate_suffix(block_size/2,
    [](extent_type &&) { BOOST_FAIL("Unexpected extent deletion"); }, [](extent_type &) {},
    [&completions, failure](boost::system::error_code ec) {
      BOOST_TEST(ec == failure);
      ++completions;
    });
  const std::string replacement(block_size, 'b');
  device_->write(reinterpret_cast<const uint8_t *>(replacement.data()), replacement.size(), blocks_per_extent_,
    [this]() { return create_extent(); }, [](extent_type &) {},
    [&completions, failure](boost::system::error_code ec, block_device_type::span_type) {
      BOOST_CHECK(ec == failure);
      ++completions;
    });
  device_->flush_and_sync([&completions, failure](boost::system::error_code ec) {
    BOOST_TEST(ec == failure);
    ++completions;
  });
  complete_all();
  BOOST_TEST(completions == 3U);
  BOOST_CHECK_THROW(write("must reject further mutation"), std::runtime_error);
}

BOOST_FIXTURE_TEST_CASE(ReentrantTruncateWaitsForEntireAppendSubmission, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  const std::size_t block_size = block_device_type::BLOCK_SIZE();
  write(std::string(block_size/2, 'a'));
  device_->flush();
  unsigned chunks_touched = 0;
  bool truncated = false;
  device_->flush_and_sync([this, &chunks_touched, &truncated, block_size](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    device_->truncate_suffix(block_size/4,
      [](extent_type &&) { BOOST_FAIL("Unexpected extent deletion"); }, [](extent_type &) {},
      [&chunks_touched, &truncated](boost::system::error_code result) {
        BOOST_REQUIRE(!result);
        BOOST_TEST(chunks_touched == 3U);
        truncated = true;
      });
    BOOST_CHECK(!truncated);
  });
  inline_write_ = inline_sync_ = true;
  on_write_requested_ = [this]() {
    BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
    auto written = std::move(pending_writes_.front());
    pending_writes_.pop_front();
    written();
  };
  const std::string appended(5*block_size/2, 'b');
  const auto span = raft::test::write_inline(*device_, reinterpret_cast<const uint8_t *>(appended.data()), appended.size(),
    blocks_per_extent_, [this]() { return create_extent(); },
    [&chunks_touched](extent_type &) { ++chunks_touched; });
  BOOST_TEST(span.first == 0U);
  BOOST_TEST(span.second == 2U);
  BOOST_CHECK(truncated);
  BOOST_TEST(device_->size() == block_size/4);
  BOOST_TEST(read_all() == std::string(block_size/4, 'a'));
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, NamespaceDeletionFailureFailsDependentOperations,
                      boost::unit_test::data::make({0, 1, 2}), operation)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block_size = block_device_type::BLOCK_SIZE();
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  write(std::string(2*block_size, 'a'));
  device_->sync([](boost::system::error_code ec) { BOOST_REQUIRE(!ec); });
  unsigned completions = 0;
  auto remove = [failure](extent_type &&) { throw boost::system::system_error(failure); };
  auto done = [&](boost::system::error_code ec) {
    BOOST_TEST(ec == failure);
    ++completions;
  };
  if (operation == 0) {
    device_->truncate_suffix(block_size/2, std::move(remove), [](extent_type &) {}, done);
  } else if (operation == 1) {
    device_->truncate_prefix(1, std::move(remove), [](extent_type &) {}, done);
  } else {
    device_->clear(2, [this] { return create_extent(); }, std::move(remove), done);
  }
  const std::string bytes = "replacement";
  device_->write(reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size(), blocks_per_extent_,
    [this]() { return create_extent(); }, [](extent_type &) {},
    [operation, failure](boost::system::error_code ec, block_device_type::span_type) {
      // Compatible prefix reclamation does not block this accepted append.
      BOOST_CHECK(ec == (operation == 1 ? boost::system::error_code() : failure));
    });
  device_->flush_and_sync(done);
  complete_all();
  BOOST_TEST(completions == 2U);
  BOOST_CHECK_THROW(write("must reject further mutation"), std::runtime_error);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, DeferredWriteMetadataFailureFailsSync,
                      boost::unit_test::data::make({true, false}), fail_creation)
{
  synchronous_ = false;
  blocks_per_extent_ = 1;
  const auto block_size = block_device_type::BLOCK_SIZE();
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  write(std::string(block_size, 'a'));
  device_->truncate_suffix(block_size/2, [](extent_type &&) { BOOST_FAIL("Unexpected deletion"); },
    [](extent_type &) {}, [](boost::system::error_code ec) { BOOST_REQUIRE(!ec); });
  const std::string replacement(2*block_size, 'b');
  bool write_completed = false;
  device_->write(reinterpret_cast<const uint8_t *>(replacement.data()), replacement.size(), blocks_per_extent_,
    [this, fail_creation, failure] {
      if (fail_creation) {
        throw boost::system::system_error(failure);
      }
      return create_extent();
    },
    [fail_creation, failure](extent_type &) {
      if (!fail_creation) {
        throw boost::system::system_error(failure);
      }
    }, [&](boost::system::error_code ec, block_device_type::span_type) {
      BOOST_CHECK(ec == failure);
      write_completed = true;
    });
  bool completed = false;
  device_->flush_and_sync([&](boost::system::error_code ec) {
    BOOST_TEST(ec == failure);
    completed = true;
  });
  complete_all();
  BOOST_CHECK(write_completed);
  BOOST_CHECK(completed);
  BOOST_CHECK_THROW(write("must reject further mutation"), std::runtime_error);
}

BOOST_FIXTURE_TEST_CASE(FailedSuffixTruncateFailsQueuedOperations, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  inline_truncate_ = false;
  write(std::string(block_device_type::BLOCK_SIZE(), 'a'));
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  extent_impls_.front()->truncate_error_ = failure;
  std::size_t completions = 0;
  for (std::size_t divisor : {2U, 4U}) {
    device_->truncate_suffix(block_device_type::BLOCK_SIZE()/divisor,
      [](extent_type &&) { BOOST_FAIL("Unexpected extent deletion"); },
      [](extent_type &) { BOOST_FAIL("Failed truncate must not touch extent metadata"); },
      [&completions, failure](boost::system::error_code ec) {
        BOOST_TEST(ec == failure);
        ++completions;
      });
  }
  BOOST_REQUIRE_EQUAL(pending_truncates_.size(), 1U);
  auto truncate = std::move(pending_truncates_.front());
  pending_truncates_.pop_front();
  truncate();
  BOOST_TEST(completions == 2U);
  BOOST_CHECK(pending_truncates_.empty());
  BOOST_CHECK_THROW(write("must not write after failure"), std::runtime_error);
}

BOOST_FIXTURE_TEST_CASE(SuffixTruncateWaitsForDirectSync, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  write(std::string(block_device_type::BLOCK_SIZE(), 'a'));
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  bool synced = false;
  device_->sync([&synced](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    synced = true;
  });
  bool truncated = false;
  device_->truncate_suffix(block_device_type::BLOCK_SIZE()/2,
    [](extent_type &&) { BOOST_FAIL("Unexpected extent deletion"); },
    [](extent_type &) {}, [&synced, &truncated](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(synced);
      truncated = true;
    });
  BOOST_CHECK(!truncated);
  auto synchronized = std::move(pending_syncs_.front());
  pending_syncs_.pop_front();
  synchronized();
  BOOST_CHECK(truncated);
}

BOOST_FIXTURE_TEST_CASE(SuffixTruncateCallbackCanSubmitAnotherTruncate, InMemoryBlockDeviceTestFixture)
{
  write(std::string(block_device_type::BLOCK_SIZE(), 'a'));
  std::vector<unsigned> completions;
  auto deleter = [](extent_type &&) { BOOST_FAIL("Unexpected extent deletion"); };
  auto touch = [](extent_type &) {};
  device_->truncate_suffix(block_device_type::BLOCK_SIZE()/2, std::move(deleter), std::move(touch),
    [this, &completions](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      completions.push_back(1);
      device_->truncate_suffix(block_device_type::BLOCK_SIZE()/4,
        [](extent_type &&) { BOOST_FAIL("Unexpected extent deletion"); },
        [](extent_type &) {}, [&completions](boost::system::error_code result) {
          BOOST_REQUIRE(!result);
          completions.push_back(2);
        });
      BOOST_REQUIRE_EQUAL(completions.size(), 1U);
    });
  BOOST_REQUIRE_EQUAL(completions.size(), 2U);
  BOOST_TEST(device_->size() == block_device_type::BLOCK_SIZE()/4);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, NoAutoFlushWrite, boost::unit_test::data::make({true, false}), synchronous)
{
  synchronous_ = synchronous;
  BOOST_TEST(0 == device_->num_blocks());
  std::string buf("This is not big enough to auto flush");
  write(buf);
  BOOST_TEST(1 == device_->num_blocks());
  // No write triggered because block isn't full
  BOOST_TEST(pending_writes_.empty());
  sync();
  // Currently block device doesn't track what has been synced or not so it
  // always issues a sync call
  if (!synchronous_) {
    pending_syncs_.front()();
    pending_syncs_.pop_front();
  }
  BOOST_TEST(pending_syncs_.empty());
  BOOST_TEST(read_all().empty());
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, AutoFlushWrite, boost::unit_test::data::make({true, false}), synchronous)
{
  synchronous_ = synchronous;
  BOOST_TEST(0 == device_->num_blocks());
  std::string buf(block_device_type::BLOCK_SIZE(), 'a');
  write(buf);
  if (!synchronous_) {
    BOOST_TEST_REQUIRE(!pending_writes_.empty());
    pending_writes_.front()();
    pending_writes_.pop_front();
  }
  BOOST_TEST(pending_writes_.empty());
  BOOST_TEST(1 == device_->num_blocks());
  sync();
  if (!synchronous_) {
    // Nothing synced yet so read is empty
    BOOST_TEST(read_all().empty());
    pending_syncs_.front()();
    pending_syncs_.pop_front();
  }
  auto written = read_all();
  BOOST_TEST(buf == written);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, AutoFlushMultiWrite, boost::unit_test::data::make({true, false}), synchronous)
{
  synchronous_ = synchronous;
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  write(buf1);
  BOOST_TEST(1 == device_->num_blocks());
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(pending_writes_.empty());
  BOOST_TEST(pending_syncs_.empty());
  sync();
  if (!synchronous_) {
    BOOST_TEST_REQUIRE(!pending_syncs_.empty());
    pending_syncs_.front()();
    pending_syncs_.pop_front();
  }
  BOOST_TEST(read_all().empty());
  write(buf2);
  BOOST_TEST(2 == device_->num_blocks());
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  if (!synchronous_) {
    BOOST_TEST_REQUIRE(!pending_writes_.empty());
    pending_writes_.front()();
    pending_writes_.pop_front();
  }
  BOOST_TEST(pending_writes_.empty());
  sync();
  if (!synchronous_) {
    BOOST_TEST_REQUIRE(!pending_syncs_.empty());
    pending_syncs_.front()();
    pending_syncs_.pop_front();
  }
  auto written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  write(buf1);
  BOOST_TEST(2 == device_->num_blocks());
  BOOST_TEST(0 == device_->block().size());
  if (!synchronous_) {
    BOOST_TEST_REQUIRE(!pending_writes_.empty());
    pending_writes_.front()();
    pending_writes_.pop_front();
  }
  BOOST_TEST(pending_writes_.empty());
  sync();
  if (!synchronous_) {
    BOOST_TEST_REQUIRE(!pending_syncs_.empty());
    pending_syncs_.front()();
    pending_syncs_.pop_front();
  }
  written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), buf2.size(), buf2, 0,  std::string::npos));
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, buf1.size()+buf2.size(), std::string::npos));
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, AutoFlushAndSyncMultiWrite, boost::unit_test::data::make({true, false}), synchronous)
{
  synchronous_ = synchronous;
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(pending_writes_.empty());
  BOOST_TEST(pending_syncs_.empty());
  flush_and_sync();
  if (!synchronous_) {
    BOOST_TEST_REQUIRE(!pending_writes_.empty());
    pending_writes_.front()();
    pending_writes_.pop_front();
    BOOST_TEST_REQUIRE(!pending_syncs_.empty());
    pending_syncs_.front()();
    pending_syncs_.pop_front();
  }
  BOOST_TEST(pending_writes_.empty());
  BOOST_TEST(pending_syncs_.empty());
  auto written = read_all();
  BOOST_TEST(buf1.size() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  write(buf2);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  if (!synchronous_) {
    BOOST_TEST_REQUIRE(!pending_writes_.empty());
    pending_writes_.front()();
    pending_writes_.pop_front();
  }
  BOOST_TEST(pending_writes_.empty());
  BOOST_TEST(pending_syncs_.empty());
  sync();
  if (!synchronous_) {
    BOOST_TEST_REQUIRE(!pending_syncs_.empty());
    pending_syncs_.front()();
    pending_syncs_.pop_front();
  }
  BOOST_TEST(pending_writes_.empty());
  BOOST_TEST(pending_syncs_.empty());
  written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  write(buf1);
  BOOST_TEST(0 == device_->block().size());
  if (!synchronous_) {
    BOOST_TEST_REQUIRE(!pending_writes_.empty());
    pending_writes_.front()();
    pending_writes_.pop_front();
  }
  BOOST_TEST(pending_writes_.empty());
  BOOST_TEST(pending_syncs_.empty());
  sync();
  if (!synchronous_) {
    BOOST_TEST_REQUIRE(!pending_syncs_.empty());
    pending_syncs_.front()();
    pending_syncs_.pop_front();
  }
  BOOST_TEST(pending_writes_.empty());
  BOOST_TEST(pending_syncs_.empty());
  written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), buf2.size(), buf2, 0,  std::string::npos));
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, buf1.size()+buf2.size(), std::string::npos));
}

BOOST_FIXTURE_TEST_CASE(AsyncFlushPartialBlockWriteDuringSync, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(pending_writes_.empty());
  BOOST_TEST(pending_syncs_.empty());
  flush_and_sync();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  auto written = read_all();
  BOOST_TEST(written.empty());
  write(buf2);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST_REQUIRE(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  // Complete the first write to block 1, should issue the second write to block 1.  Sync waits for enqueued write.
  pending_writes_.front()();
  BOOST_TEST_REQUIRE(2 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  pending_writes_.pop_front();
  written = read_all();
  BOOST_TEST(written.empty());
  // Complete second write, since block is complete this will trigger the sync.
  pending_writes_.front()();
  BOOST_TEST_REQUIRE(1 == pending_writes_.size());
  BOOST_TEST_REQUIRE(1 == pending_syncs_.size());
  pending_writes_.pop_front();
  written = read_all();
  BOOST_TEST(written.empty());
  // Now complete the sync
  pending_syncs_.front()();
  pending_syncs_.pop_front();
  written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
}

BOOST_FIXTURE_TEST_CASE(OutOfOrderBlockWriteCompletionAfterSyncRequest, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  std::string buf1(block_device_type::BLOCK_SIZE(), 'a');
  for(std::size_t i=1; i<=3; ++i) {
    write(buf1);
    BOOST_TEST(0 == device_->block().size());
    BOOST_TEST(i == pending_writes_.size());
    BOOST_TEST(pending_syncs_.empty());
  }
  flush_and_sync();
  BOOST_TEST(3 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  auto written = read_all();
  BOOST_TEST(written.empty());
  // Complete writes in LIFO order and make sure that sync isn't pending
  // until all writes complete
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(pending_syncs_.empty());
  written = read_all();
  BOOST_TEST(written.empty());
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(pending_syncs_.empty());
  written = read_all();
  BOOST_TEST(written.empty());
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST_REQUIRE(1 == pending_syncs_.size());
  pending_syncs_.front()();
  pending_syncs_.pop_front();
  written = read_all();
  BOOST_TEST(3*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == written.compare(0, buf1.size(), buf1));
  BOOST_TEST(0 == written.compare(buf1.size(), buf1.size(), buf1));
  BOOST_TEST(0 == written.compare(2*buf1.size(), buf1.size(), buf1));
}

BOOST_FIXTURE_TEST_CASE(BlockIdentitySurvivesLaterInsertionsAndReverseCompletion, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  const std::string first(block_device_type::BLOCK_SIZE()/2, 'a');
  const std::string rest(3*block_device_type::BLOCK_SIZE(), 'b');
  write(first);
  flush();
  write(rest);
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 3U);
  bool synced = false;
  flush_and_sync([&synced](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK(!synced);
    synced = true;
  });
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 4U);

  while (!pending_writes_.empty()) {
    auto complete = std::move(pending_writes_.back());
    pending_writes_.pop_back();
    complete();
    BOOST_CHECK(!synced);
  }
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
  auto complete = std::move(pending_syncs_.front());
  pending_syncs_.pop_front();
  complete();
  BOOST_CHECK(synced);
  BOOST_CHECK(pending_syncs_.empty());
  BOOST_TEST(read_all() == first + rest);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, RepeatedPartialBlockIdentity,
                      boost::unit_test::data::make({true, false}), synchronous)
{
  synchronous_ = synchronous;
  std::string expected;
  for (std::size_t i = 0; i < 4; ++i) {
    std::string bytes(block_device_type::BLOCK_SIZE()/4, static_cast<char>('a' + i));
    expected += bytes;
    write(bytes);
    bool synced = false;
    flush_and_sync([&synced](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(!synced);
      synced = true;
    });
    if (!synchronous_) {
      BOOST_CHECK(!synced);
      BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
      auto written = std::move(pending_writes_.front());
      pending_writes_.pop_front();
      written();
      BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
      auto synchronized = std::move(pending_syncs_.front());
      pending_syncs_.pop_front();
      synchronized();
    }
    BOOST_CHECK(synced);
    BOOST_CHECK(pending_writes_.empty());
    BOOST_CHECK(pending_syncs_.empty());
    BOOST_TEST(read_all() == expected);
  }
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, SharedBufferCursorsSurviveShortWritesAndAppend,
                      boost::unit_test::data::make({true, false}), synchronous)
{
  synchronous_ = synchronous;
  const std::size_t block_size = block_device_type::BLOCK_SIZE();
  const std::string first(block_size/4, 'a');
  const std::string rest(3*block_size/4, 'b');
  write(first);
  extent_impls_.front()->max_write_size_ = block_size/8;
  device_->flush();
  write(rest);
  BOOST_TEST(device_->size() == block_size);
  BOOST_TEST(device_->remaining_in_block() == block_size);
  BOOST_TEST(device_->block().size() == 0U);
  bool synced = false;
  device_->flush_and_sync([&synced](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK(!synced);
    synced = true;
  });
  if (!synchronous_) {
    BOOST_CHECK(!synced);
    BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
    BOOST_CHECK(pending_syncs_.empty());
    complete_all();
  }
  BOOST_CHECK(synced);
  BOOST_TEST(read_all() == first + rest);
  write("next block");
  BOOST_TEST(device_->size() == block_size + 10);
  BOOST_TEST(device_->block().size() == 10U);
  flush_and_sync();
  complete_all();
  BOOST_TEST(read_all() == first + rest + "next block");
}

BOOST_FIXTURE_TEST_CASE(OutOfOrderBlockWriteCompletionAfterPartialBlockSyncRequest, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  std::string buf1(block_device_type::BLOCK_SIZE(), 'a');
  std::string buf2(block_device_type::BLOCK_SIZE()/2, 'b');
  for(std::size_t i=1; i<=2; ++i) {
    write(buf1);
    BOOST_TEST(0 == device_->block().size());
    BOOST_TEST(i == pending_writes_.size());
    BOOST_TEST(pending_syncs_.empty());
  }
  write(buf2);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(2 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  flush_and_sync();
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(3 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  auto written = read_all();
  BOOST_TEST(written.empty());
  // Complete writes in LIFO order and make sure that sync isn't pending
  // until all writes complete
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(pending_syncs_.empty());
  written = read_all();
  BOOST_TEST(written.empty());
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(pending_syncs_.empty());
  written = read_all();
  BOOST_TEST(written.empty());
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST_REQUIRE(1 == pending_syncs_.size());
  pending_syncs_.front()();
  pending_syncs_.pop_front();
  written = read_all();
  BOOST_TEST(5*block_device_type::BLOCK_SIZE()/2 == written.size());
  BOOST_TEST(0 == written.compare(0, buf1.size(), buf1));
  BOOST_TEST(0 == written.compare(buf1.size(), buf1.size(), buf1));
  BOOST_TEST(0 == written.compare(2*buf1.size(), buf2.size(), buf2));
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, PartialBufferSurvivesSyncCallbackAppend,
                      boost::unit_test::data::make({true, false}), synchronous)
{
  synchronous_ = synchronous;
  const std::string first(block_device_type::BLOCK_SIZE()/4, 'a');
  const std::string second(block_device_type::BLOCK_SIZE()/4, 'b');
  write(first);
  bool synced = false;
  flush_and_sync([this, &second, &synced](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    write(second);
    synced = true;
  });
  if (!synchronous_) {
    BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
    auto written = std::move(pending_writes_.front());
    pending_writes_.pop_front();
    written();
    BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
    auto synchronized = std::move(pending_syncs_.front());
    pending_syncs_.pop_front();
    synchronized();
  }
  BOOST_CHECK(synced);
  const auto current = device_->block();
  const std::string expected = first + second;
  BOOST_REQUIRE_EQUAL(current.size(), expected.size());
  BOOST_TEST(std::string(static_cast<const char *>(current.data()), current.size()) == expected);
  flush_and_sync();
  if (!synchronous_) {
    BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
    auto written = std::move(pending_writes_.front());
    pending_writes_.pop_front();
    written();
    BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
    auto synchronized = std::move(pending_syncs_.front());
    pending_syncs_.pop_front();
    synchronized();
  }
  BOOST_TEST(read_all() == expected);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, SyncCallbackCanAppendAndSyncAgain,
                      boost::unit_test::data::make({true, false}) *
                      boost::unit_test::data::make({true, false}),
                      synchronous, fill_block)
{
  synchronous_ = synchronous;
  const std::string first(block_device_type::BLOCK_SIZE()/4, 'a');
  const std::string second(fill_block ? 3*block_device_type::BLOCK_SIZE()/4 :
                                       block_device_type::BLOCK_SIZE()/4, 'b');
  std::vector<unsigned> completions;
  write(first);
  flush_and_sync([this, &second, &completions](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    completions.push_back(1);
    write(second);
    flush_and_sync([&completions](boost::system::error_code next_ec) {
      BOOST_REQUIRE(!next_ec);
      completions.push_back(2);
    });
    BOOST_REQUIRE_EQUAL(completions.size(), 1U);
  });
  while (!pending_writes_.empty() || !pending_syncs_.empty()) {
    if (!pending_writes_.empty()) {
      auto written = std::move(pending_writes_.front());
      pending_writes_.pop_front();
      written();
    } else {
      auto synchronized = std::move(pending_syncs_.front());
      pending_syncs_.pop_front();
      synchronized();
    }
  }
  BOOST_REQUIRE_EQUAL(completions.size(), 2U);
  BOOST_TEST(completions[0] == 1U);
  BOOST_TEST(completions[1] == 2U);
  BOOST_TEST(read_all() == first + second);
}

BOOST_FIXTURE_TEST_CASE(ReentrantSyncDoesNotOvertakeCompletedBatch, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  inline_sync_ = true;
  write(std::string(block_device_type::BLOCK_SIZE()/4, 'a'));
  std::vector<unsigned> completions;
  flush_and_sync([this, &completions](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    completions.push_back(1);
    flush_and_sync([&completions](boost::system::error_code next_ec) {
      BOOST_REQUIRE(!next_ec);
      completions.push_back(3);
    });
    BOOST_REQUIRE_EQUAL(completions.size(), 1U);
  });
  flush_and_sync([&completions](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    completions.push_back(2);
  });
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_REQUIRE_EQUAL(completions.size(), 3U);
  for (std::size_t i = 0; i < completions.size(); ++i) {
    BOOST_TEST(completions[i] == i + 1);
  }
  BOOST_CHECK(pending_syncs_.empty());
}

BOOST_FIXTURE_TEST_CASE(InlineSyncAfterDeferredFullBlockWrite, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  inline_sync_ = true;
  const std::string bytes(block_device_type::BLOCK_SIZE(), 'a');
  write(bytes);
  bool synced = false;
  flush_and_sync([&synced](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK(!synced);
    synced = true;
  });
  BOOST_CHECK(!synced);
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_CHECK(synced);
  BOOST_CHECK(pending_syncs_.empty());
  BOOST_TEST(read_all() == bytes);
}

BOOST_FIXTURE_TEST_CASE(UnflushedAppendDoesNotAdvancePendingFlush, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  const std::string first(block_device_type::BLOCK_SIZE()/4, 'a');
  const std::string second(block_device_type::BLOCK_SIZE()/4, 'b');
  write(first);
  flush();
  write(second);
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_CHECK(pending_writes_.empty());
  sync();
  auto synchronized = std::move(pending_syncs_.front());
  pending_syncs_.pop_front();
  synchronized();
  BOOST_TEST(read_all() == first);

  flush_and_sync();
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);
  synchronized = std::move(pending_syncs_.front());
  pending_syncs_.pop_front();
  synchronized();
  BOOST_TEST(read_all() == first + second);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, FlushDuringOutstandingSyncKeepsBlockAlive,
                      boost::unit_test::data::make({false, true}), fill_block)
{
  synchronous_ = false;
  const std::string first(block_device_type::BLOCK_SIZE()/4, 'a');
  const std::string second(fill_block ? 3*block_device_type::BLOCK_SIZE()/4 :
                                       block_device_type::BLOCK_SIZE()/4, 'b');
  write(first);
  bool synced = false;
  flush_and_sync([&synced](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK(!synced);
    synced = true;
  });
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  auto written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_REQUIRE_EQUAL(pending_syncs_.size(), 1U);

  write(second);
  if (!fill_block) {
    flush();
  }
  BOOST_REQUIRE_EQUAL(pending_writes_.size(), 1U);
  written = std::move(pending_writes_.front());
  pending_writes_.pop_front();
  written();
  BOOST_CHECK(!synced);
  BOOST_CHECK(pending_writes_.empty());
  auto synchronized = std::move(pending_syncs_.front());
  pending_syncs_.pop_front();
  synchronized();
  BOOST_CHECK(synced);
  BOOST_CHECK(pending_syncs_.empty());
  BOOST_TEST(read_all() == first + second);
}

BOOST_FIXTURE_TEST_CASE(PartialBlockSyncRequestDuringActiveFlush, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  flush();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  flush_and_sync();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(0 == pending_syncs_.size());
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(1 == pending_syncs_.size());
  pending_syncs_.front()();
  pending_syncs_.pop_front();
  auto written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == written.size());
  BOOST_TEST(0 == written.compare(0, buf1.size(), buf1));
}

BOOST_FIXTURE_TEST_CASE(WriteAndFlushDuringActiveFlush, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE()/4, 'b');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  flush();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  write(buf2);
  BOOST_TEST(3*block_device_type::BLOCK_SIZE()/4 == device_->block().size());
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  flush();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  // Second flush should trigger a subsequent write
  // upon completion of the first write.
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(0 == pending_syncs_.size());
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(0 == pending_syncs_.size());
}

BOOST_FIXTURE_TEST_CASE(MultipleWriteAndFlushDuringActiveFlush, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(1, 'b');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  flush();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  for(std::size_t i=1; i<=block_device_type::BLOCK_SIZE()/4; ++i) {
    write(buf2);
    BOOST_TEST(block_device_type::BLOCK_SIZE()/2 + i == device_->block().size());
    BOOST_TEST(1 == pending_writes_.size());
    BOOST_TEST(pending_syncs_.empty());
    flush();
    BOOST_TEST(1 == pending_writes_.size());
    BOOST_TEST(pending_syncs_.empty());
  }
  // Subsequent flushes are coalesced and should trigger a single subsequent write
  // upon completion of the first write.
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(0 == pending_syncs_.size());
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(0 == pending_syncs_.size());
}

BOOST_FIXTURE_TEST_CASE(WriteAndCompleteBlockDuringActiveFlush, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  flush();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  write(buf2);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  // Completion of first block should auto flush and trigger a subsequent write
  // upon completion of the first write.
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(0 == pending_syncs_.size());
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(0 == pending_syncs_.size());
}

BOOST_FIXTURE_TEST_CASE(WriteAndCompleteBlockDuringActiveFlushAndSyncOutOfOrderWriteCompletion, InMemoryBlockDeviceTestFixture)
{
  synchronous_ = false;
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  write(buf1);
  write(buf2);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  flush_and_sync();
  BOOST_TEST(2 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  // Out of order completion of the second issued flush (in practice this
  // could be because it's a smaller write).
  pending_writes_.back()();
  pending_writes_.pop_back();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());

  // Now write/complete the second block.   Second block has no outstanding
  // writes so this write will be issued immediately.
  write(buf2);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(2 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  // Completion of first block unblocks the requested sync but we must
  // wait for the second block write to be finished (we only issue syncs
  // when there are no writes to be made).
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(0 == pending_syncs_.size());
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(1 == pending_syncs_.size());
  pending_syncs_.front()();
  pending_syncs_.pop_front();
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, FlushAndSyncDuringActiveFlushAndSyncNoCoalesce, boost::unit_test::data::make({false, true}), write_complete_first)
{
  synchronous_ = false;
  std::string buf1(block_device_type::BLOCK_SIZE()/4, 'a');
  bool sync1 = false;
  bool sync2 = false;
  bool sync3 = false;
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/4 == device_->block().size());
  BOOST_TEST(pending_writes_.empty());
  BOOST_TEST(pending_syncs_.empty());
  flush_and_sync([&sync1](boost::system::error_code ) { sync1 = true; });
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(1 == pending_syncs_.size());
  BOOST_CHECK(!sync1);
  BOOST_CHECK(!sync2);
  BOOST_CHECK(!sync3);
  write(buf1);
  flush_and_sync([&sync2](boost::system::error_code ) { sync2 = true; });
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(1 == pending_syncs_.size());
  BOOST_CHECK(!sync1);
  BOOST_CHECK(!sync2);
  BOOST_CHECK(!sync3);
  pending_syncs_.front()();
  pending_syncs_.pop_front();
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(0 == pending_syncs_.size());
  BOOST_CHECK(sync1);
  BOOST_CHECK(!sync2);
  BOOST_CHECK(!sync3);
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(1 == pending_syncs_.size());
  BOOST_CHECK(sync1);
  BOOST_CHECK(!sync2);
  BOOST_CHECK(!sync3);
  write(buf1);
  flush_and_sync([&sync3](boost::system::error_code ) { sync3 = true; });
  BOOST_TEST(3*block_device_type::BLOCK_SIZE()/4 == device_->block().size());
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(1 == pending_syncs_.size());
  BOOST_CHECK(sync1);
  BOOST_CHECK(!sync2);
  BOOST_CHECK(!sync3);
  // Two options for how to complete this
  if (write_complete_first) {
    pending_writes_.front()();
    pending_writes_.pop_front();
    BOOST_TEST(0 == pending_writes_.size());
    BOOST_TEST(1 == pending_syncs_.size());
    BOOST_CHECK(sync1);
    BOOST_CHECK(!sync2);
    BOOST_CHECK(!sync3);
    pending_syncs_.front()();
    pending_syncs_.pop_front();
  } else {
    pending_syncs_.front()();
    pending_syncs_.pop_front();
    BOOST_TEST(1 == pending_writes_.size());
    BOOST_TEST(0 == pending_syncs_.size());
    BOOST_CHECK(sync1);
    BOOST_CHECK(sync2);
    BOOST_CHECK(!sync3);
    pending_writes_.front()();
    pending_writes_.pop_front();
  }
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(1 == pending_syncs_.size());
  BOOST_CHECK(sync1);
  BOOST_CHECK(sync2);
  BOOST_CHECK(!sync3);
  pending_syncs_.front()();
  pending_syncs_.pop_front();
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(0 == pending_syncs_.size());
  BOOST_CHECK(sync1);
  BOOST_CHECK(sync2);
  BOOST_CHECK(sync3);
}

BOOST_DATA_TEST_CASE_F(InMemoryBlockDeviceTestFixture, FlushAndSyncDuringActiveFlushAndSyncWithCoalesedSync, boost::unit_test::data::xrange(3), completion_options)
{
  synchronous_ = false;
  std::string buf1(block_device_type::BLOCK_SIZE()/4, 'a');
  bool sync1 = false;
  bool sync2 = false;
  bool sync3 = false;
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/4 == device_->block().size());
  BOOST_TEST(pending_writes_.empty());
  BOOST_TEST(pending_syncs_.empty());
  flush_and_sync([&sync1](boost::system::error_code ) { sync1 = true; });
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(pending_syncs_.empty());
  pending_writes_.front()();
  pending_writes_.pop_front();
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(1 == pending_syncs_.size());
  BOOST_CHECK(!sync1);
  BOOST_CHECK(!sync2);
  BOOST_CHECK(!sync3);
  write(buf1);
  flush_and_sync([&sync2](boost::system::error_code ) { sync2 = true; });
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == device_->block().size());
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(1 == pending_syncs_.size());
  BOOST_CHECK(!sync1);
  BOOST_CHECK(!sync2);
  BOOST_CHECK(!sync3);
  write(buf1);
  flush_and_sync([&sync3](boost::system::error_code ) { sync3 = true; });
  BOOST_TEST(3*block_device_type::BLOCK_SIZE()/4 == device_->block().size());
  BOOST_TEST(1 == pending_writes_.size());
  BOOST_TEST(1 == pending_syncs_.size());
  BOOST_CHECK(!sync1);
  BOOST_CHECK(!sync2);
  BOOST_CHECK(!sync3);
  // Since the previous two syncs have been queued prior to completion of
  // the pending sync, they will be merged into a single sync that is issued
  // after the corresponding flushed are complete
  // There are 3 paths from here on out
  if (completion_options > 0) {
    pending_writes_.front()();
    pending_writes_.pop_front();
    BOOST_TEST(1 == pending_writes_.size());
    BOOST_TEST(1 == pending_syncs_.size());
    BOOST_CHECK(!sync1);
    BOOST_CHECK(!sync2);
    BOOST_CHECK(!sync3);
    if (1 ==  completion_options) {
      pending_syncs_.front()();
      pending_syncs_.pop_front();
      BOOST_TEST(1 == pending_writes_.size());
      BOOST_TEST(0 == pending_syncs_.size());
      BOOST_CHECK(sync1);
      BOOST_CHECK(!sync2);
      BOOST_CHECK(!sync3);
      pending_writes_.front()();
      pending_writes_.pop_front();
    } else {
      pending_writes_.front()();
      pending_writes_.pop_front();
      BOOST_TEST(0 == pending_writes_.size());
      BOOST_TEST(1 == pending_syncs_.size());
      BOOST_CHECK(!sync1);
      BOOST_CHECK(!sync2);
      BOOST_CHECK(!sync3);
      pending_syncs_.front()();
      pending_syncs_.pop_front();
    }
  } else {
    pending_syncs_.front()();
    pending_syncs_.pop_front();
    BOOST_TEST(1 == pending_writes_.size());
    BOOST_TEST(0 == pending_syncs_.size());
    BOOST_CHECK(sync1);
    BOOST_CHECK(!sync2);
    BOOST_CHECK(!sync3);  
    pending_writes_.front()();
    pending_writes_.pop_front();
    BOOST_TEST(1 == pending_writes_.size());
    BOOST_TEST(0 == pending_syncs_.size());
    BOOST_CHECK(sync1);
    BOOST_CHECK(!sync2);
    BOOST_CHECK(!sync3);
    pending_writes_.front()();
    pending_writes_.pop_front();
  }
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(1 == pending_syncs_.size());
  BOOST_CHECK(sync1);
  BOOST_CHECK(!sync2);
  BOOST_CHECK(!sync3);
  pending_syncs_.front()();
  pending_syncs_.pop_front();
  BOOST_TEST(0 == pending_writes_.size());
  BOOST_TEST(0 == pending_syncs_.size());
  BOOST_CHECK(sync1);
  BOOST_CHECK(sync2);
  BOOST_CHECK(sync3);
}
