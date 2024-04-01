#define BOOST_TEST_MODULE RaftLogTests
#include <array>
#include <chrono>
#include <functional>
#include <forward_list>
#include <thread>

#include <boost/algorithm/string/predicate.hpp>
#include <boost/asio.hpp>
#include <boost/core/ignore_unused.hpp>
#include <boost/filesystem.hpp>
#include <boost/format.hpp>
#include <boost/log/core.hpp>
#include <boost/log/expressions.hpp>
#include <boost/log/trivial.hpp>
#include <boost/log/sinks/text_file_backend.hpp>
#include <boost/mpl/list.hpp>

#include "test_utilities.hh"
#include "write_test_utilities.hh"

#include "asio/asio_log.hh"
#include "asio/basic_file_object.hh"
#include "asio/disk_io_service.hh"
#include "leveldb_log.hh"
#include "log/block_device.hh"

#include <boost/test/unit_test.hpp>

struct log_init
{
  log_init()
  {
    boost::log::core::get()->set_filter(boost::log::trivial::severity >= boost::log::trivial::trace);
  }    
};

static log_init _log_init_;

template<typename ConstSliceSequence>
static std::size_t total_size(const ConstSliceSequence & slices)
{
  std::size_t total = 0;
  auto it = slices.begin();
  auto end = slices.end();
  for(; it != end; ++it) {
    total += raft::slice::buffer_size(it->fragment());
  }
  return total;
}

struct span_aggregator
{
  typedef std::pair<std::size_t, std::size_t> span_type;
  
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
      
class in_memory_writable_file
{
public:
  typedef span_aggregator span_aggregator_type;
  typedef span_aggregator_type::span_type span_type;
  
private:
  std::vector<uint8_t> data_;
  std::vector<uint8_t> synced_data_;
  raft::util::protocol_operation * completion_;
  raft::util::protocol_operation * write_completion_ {nullptr};
  bool asynchronous_;
public:
  bool defer_writes {false};
  boost::system::error_code write_error;
  unsigned prefix_truncations {0};
  uint64_t prefix_index {0};

  static std::size_t BLOCK_SIZE()
  {
    return raft::leveldb::BLOCK_SIZE;
  }

  static uint64_t no_index()
  {
    return -1;
  }
  
  in_memory_writable_file(bool async=false)
    :
    completion_(nullptr),
    asynchronous_(async)
  {
  }

  ~in_memory_writable_file()
  {
    if (nullptr != completion_) {
      completion_->destroy();
    }
    if (write_completion_ != nullptr) {
      write_completion_->destroy();
    }
  }

  std::size_t size()
  {
    return data_.size();
  }

  void cancel()
  {
  }

  void complete()
  {
    BOOST_TEST_REQUIRE(completion_ != nullptr);
    if (nullptr != completion_) {
      // Null out completion_ first just in case the callback we invoke
      // wants to register another completion
      auto tmp = completion_;
      completion_ = nullptr;
      tmp->complete(this);
    }
  }

  template<typename Handler>
  void write(const uint8_t * data, std::size_t len, uint64_t log_index, Handler && handler)
  {
    auto consume = [this, data, len, handler = std::move(handler)]() mutable {
      span_type span(data_.size()/BLOCK_SIZE(), (data_.size()+len)/BLOCK_SIZE());
      if (!write_error) {
        data_.insert(data_.end(), data, data+len);
      }
      handler(write_error, span);
    };
    if (defer_writes) {
      BOOST_REQUIRE(write_completion_ == nullptr);
      write_completion_ = raft::util::make_nullary_operation(std::move(consume));
    } else {
      consume();
    }
  }

  bool write_pending() const
  {
    return write_completion_ != nullptr;
  }

  void complete_write()
  {
    BOOST_REQUIRE(write_completion_ != nullptr);
    auto operation = write_completion_;
    write_completion_ = nullptr;
    operation->complete(this);
  }

  void flush()
  {
  }

  template<typename _Callback>
  void flush_and_sync(_Callback && cb)
  {
    if (!asynchronous_) {
      synced_data_ = data_;
      cb(boost::system::error_code());
    } else {
      completion_ = raft::util::make_nullary_operation([this, cb = std::move(cb)] () {
        this->synced_data_ = this->data_;
        cb(boost::system::error_code());
      });
    }
  }

  template<typename FileOpHandler>
  void internal_truncate_suffix(uint64_t index_end, uint64_t len, FileOpHandler && handler)
  {
    if (len > data_.size()) {
      handler(boost::system::error_code(EINVAL, boost::system::generic_category()));
    } else {
      data_.resize(len);
      if (len < synced_data_.size()) {
        synced_data_.resize(len);
      }
      handler(boost::system::error_code());
    }
  }

  template<typename FileOpHandler>
  void truncate_prefix(uint64_t index, FileOpHandler && handler)
  {
    ++prefix_truncations;
    prefix_index = index;
    handler(boost::system::error_code());
  }

  template<typename FileOpHandler>
  void truncate_suffix(uint64_t index_end, uint64_t len, FileOpHandler && handler)
  {
    if (!asynchronous_) {
      this->internal_truncate_suffix(index_end, len, std::move(handler));
    } else {
      completion_ = raft::util::make_nullary_operation([this, len, index_end, handler = std::move(handler)] () {
        this->internal_truncate_suffix(index_end, len, std::move(handler));
      });
    }
  }
  
  std::size_t remaining_in_block() const
  {
    auto excess = data_.size() % raft::leveldb::BLOCK_SIZE;
    return raft::leveldb::BLOCK_SIZE - excess;
  }

  template<typename Handler>
  void remaining_in_block(Handler && handler)
  {
    handler(boost::system::error_code(), remaining_in_block());
  }
  
  std::size_t num_blocks() const
  {
    return (data_.size() + raft::leveldb::BLOCK_SIZE - 1)/raft::leveldb::BLOCK_SIZE;
  }

  std::size_t block_number_begin() const
  {
    return 0;
  }

  std::size_t block_number_end() const
  {
    return block_number_begin() + num_blocks();
  }

  template<typename _MutableBufferSequence, typename _Callback>
  void internal_read_block(std::size_t block_number, const _MutableBufferSequence & buffers, _Callback && cb)
  {
    if (block_number >= num_blocks()) {
      cb(boost::system::error_code(EINVAL, boost::system::generic_category()), 0);
    } else {
      auto b = block(block_number);
      boost::asio::const_buffer source(reinterpret_cast<const uint8_t *>(b.data()), b.size());
      auto bytes_transferred = boost::asio::buffer_copy(buffers, source);
      cb(bytes_transferred == b.size() ?
         boost::system::error_code() :
         boost::system::error_code(ENOSPC, boost::system::generic_category()),
         bytes_transferred);
    }
  }
  
  template<typename _MutableBufferSequence, typename _Callback>
  void read_block(std::size_t block_number, const _MutableBufferSequence & buffers, _Callback && cb)
  {
    // Make this work a bit like the ASIO block device; a final partial block is assumed to be in memory
    bool requires_faux_read = block_number + 1 < num_blocks() || raft::leveldb::BLOCK_SIZE == remaining_in_block();
    if (!asynchronous_ || !requires_faux_read) {
      this->internal_read_block(block_number, buffers, std::move(cb));
    } else {
      completion_ = raft::util::make_nullary_operation([this, block_number, buffers, cb = std::move(cb)] () {
        this->internal_read_block(block_number, buffers, std::move(cb));
      });
    }
  }
  
  raft::slice block(std::size_t i)
  {
    BOOST_ASSERT(i < num_blocks());
    
    return raft::slice(&data_[i*raft::leveldb::BLOCK_SIZE], (std::min)(raft::leveldb::BLOCK_SIZE, data_.size() - i*raft::leveldb::BLOCK_SIZE));
  }

  raft::slice data()
  {
    return raft::slice(&data_[0], data_.size());
  }

  raft::slice synced_data()
  {
    return raft::slice(&synced_data_[0], synced_data_.size());
  }
  
  template<typename _Predicate>
  class reverse_scan
  {
  private:
    enum class state { BEGIN, READ_BLOCK, COMPLETE };
    state state_;
    in_memory_writable_file & device_;
    boost::asio::mutable_buffer buffer_;
    std::size_t next_block_;
    std::size_t device_size_;
    _Predicate done_;
    raft::util::protocol_operation * completion_;
      
  public:
    template<typename _Callback>
    reverse_scan(in_memory_writable_file & device, _Predicate done, _Callback && cb)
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
          buffer_ = boost::asio::buffer(new uint8_t [in_memory_writable_file::BLOCK_SIZE()], in_memory_writable_file::BLOCK_SIZE());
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


BOOST_AUTO_TEST_CASE(LevelDBLogWriterTest)
{
  in_memory_writable_file device;
  raft::leveldb::log_writer<in_memory_writable_file> writer(device);
  uint64_t log_index = 1;
  std::vector<uint8_t> entry({ 0, 1, 2, 3, 4 });
  raft::test::append_record_inline(writer, &entry[0], entry.size(), log_index++);
}

void internalLevelDBLogWriterReaderTest(bool padBlock)
{
  in_memory_writable_file device;
  raft::leveldb::log_writer<in_memory_writable_file> writer(device);
  uint64_t log_index = 1;
  std::vector<uint8_t> entry({ 0, 1, 2, 3, 4 });
  raft::test::append_record_inline(writer, &entry[0], entry.size(), log_index++);
  BOOST_TEST(device.data().size() == 5U + raft::leveldb::HEADER_SIZE);
  BOOST_TEST_REQUIRE(1 == device.num_blocks());

  if (padBlock) {
    std::vector<uint8_t> pad(raft::leveldb::BLOCK_SIZE - device.data().size(), 0);
    raft::test::write_inline(device, &pad[0], pad.size(), log_index++);
    BOOST_TEST(device.data().size() == raft::leveldb::BLOCK_SIZE);
    BOOST_TEST_REQUIRE(1 == device.num_blocks());
  }

  raft::leveldb::record_reader reader;
  BOOST_TEST(!reader.can_read_record());
  // Can't produce a record because no blocks yet
  reader.run_all_enabled();
  BOOST_TEST(!reader.can_read_record());
  // Feed a block
  reader.write_block(device.block(0));
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(reader.can_read_record());
  auto rec = reader.read_record();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  BOOST_TEST_REQUIRE(rec.size() == 1);
  BOOST_TEST(5U == rec[0].fragment().size());
  BOOST_TEST(0 == memcmp(rec[0].fragment().data(), &entry[0], 5));
  reader.run_all_enabled();
  BOOST_TEST(!reader.can_read_record());
  // Empty block means EOF, we should be able to read that now
  reader.write_block(raft::slice());
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(reader.can_read_record());
  rec = reader.read_record();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  BOOST_TEST_REQUIRE(rec.size() == 1);
  BOOST_TEST(0U == rec[0].fragment().size());
  BOOST_TEST(0U == rec[0].block().size());
  BOOST_CHECK(raft::leveldb::result_code::eEOF == rec[0].type());
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReaderTest)
{
  internalLevelDBLogWriterReaderTest(false);
}

BOOST_AUTO_TEST_CASE(DeferredRecordWritesPreserveFramingAndSpans)
{
  for (auto size : {std::size_t(0), std::size_t(10), 3*raft::leveldb::BLOCK_SIZE + 37}) {
    in_memory_writable_file reference;
    in_memory_writable_file delayed;
    raft::leveldb::log_writer<in_memory_writable_file> reference_writer(reference);
    raft::leveldb::log_writer<in_memory_writable_file> writer(delayed);
    const std::string prefix(raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE - 3, 'p');
    raft::test::append_record_inline(reference_writer,
      reinterpret_cast<const uint8_t *>(prefix.data()), prefix.size(), 0);
    raft::test::append_record_inline(writer,
      reinterpret_cast<const uint8_t *>(prefix.data()), prefix.size(), 0);
    std::string payload(size, 'r');
    const auto expected_span = raft::test::append_record_inline(reference_writer,
      reinterpret_cast<const uint8_t *>(payload.data()), payload.size(), 1);
    delayed.defer_writes = true;
    unsigned completions = 0;
    {
      // Move the descriptors into the operation before this scope ends.
      std::vector<raft::slice> slices;
      const auto split = (std::min)(size, std::size_t(17));
      slices.emplace_back(reinterpret_cast<const uint8_t *>(payload.data()), split);
      slices.emplace_back(reinterpret_cast<const uint8_t *>(payload.data()) + split, size - split);
      writer.append_record(std::move(slices), 1, [&, token = std::make_unique<int>(42)]
        (boost::system::error_code ec, in_memory_writable_file::span_type span) {
          BOOST_REQUIRE(!ec);
          BOOST_CHECK(span == expected_span);
          BOOST_CHECK_EQUAL(*token, 42);
          ++completions;
          payload.assign(size, 'x');
        });
    }
    BOOST_CHECK_EQUAL(completions, 0U);
    unsigned steps = 0;
    while (delayed.write_pending()) {
      BOOST_REQUIRE(++steps < 100U);
      delayed.complete_write();
    }
    BOOST_CHECK_EQUAL(completions, 1U);
    BOOST_REQUIRE_EQUAL(reference.size(), delayed.size());
    BOOST_CHECK_EQUAL(0, std::memcmp(reference.data().data(), delayed.data().data(), reference.size()));
    BOOST_CHECK_EQUAL(delayed.synced_data().size(), 0U);
  }
}

BOOST_AUTO_TEST_CASE(DeferredRecordWritesBorrowForwardSliceSequences)
{
  for (auto size : {std::size_t(0), std::size_t(10), 3*raft::leveldb::BLOCK_SIZE + 37}) {
    in_memory_writable_file reference;
    in_memory_writable_file delayed;
    raft::leveldb::log_writer<in_memory_writable_file> reference_writer(reference);
    raft::leveldb::log_writer<in_memory_writable_file> writer(delayed);
    const std::string payload(size, 'r');
    const auto expected_span = raft::test::append_record_inline(reference_writer,
      reinterpret_cast<const uint8_t *>(payload.data()), payload.size(), 0);
    std::forward_list<raft::slice> slices;
    if (size != 0) {
      auto it = slices.before_begin();
      it = slices.emplace_after(it);
      it = slices.emplace_after(it, reinterpret_cast<const uint8_t *>(payload.data()), 3);
      it = slices.emplace_after(it);
      it = slices.emplace_after(it, reinterpret_cast<const uint8_t *>(payload.data()) + 3, size - 3);
      slices.emplace_after(it);
    }
    delayed.defer_writes = true;
    unsigned completions = 0;
    const auto & input = slices;
    writer.append_record(input, 0,
      [&](boost::system::error_code ec, in_memory_writable_file::span_type span) {
        BOOST_REQUIRE(!ec);
        BOOST_CHECK(span == expected_span);
        ++completions;
        slices.clear();
      });
    BOOST_CHECK_EQUAL(completions, 0U);
    unsigned steps = 0;
    while (delayed.write_pending()) {
      BOOST_REQUIRE(++steps < 100U);
      delayed.complete_write();
    }
    BOOST_CHECK_EQUAL(completions, 1U);
    BOOST_REQUIRE_EQUAL(reference.size(), delayed.size());
    BOOST_CHECK_EQUAL(0, std::memcmp(reference.data().data(), delayed.data().data(), reference.size()));
  }
}

BOOST_AUTO_TEST_CASE(DeferredRecordWriteErrorsCompleteExactlyOnce)
{
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  for (unsigned fail_after = 0; fail_after != 4; ++fail_after) {
    in_memory_writable_file device;
    raft::leveldb::log_writer<in_memory_writable_file> writer(device);
    const std::string prefix(raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE - 3, 'p');
    raft::test::append_record_inline(writer,
      reinterpret_cast<const uint8_t *>(prefix.data()), prefix.size(), 0);
    device.defer_writes = true;
    const std::string payload(2*raft::leveldb::BLOCK_SIZE, 'r');
    unsigned completions = 0;
    writer.append_record(reinterpret_cast<const uint8_t *>(payload.data()), payload.size(), 1,
      [&](boost::system::error_code ec, in_memory_writable_file::span_type) {
        BOOST_CHECK(ec == failure);
        ++completions;
      });
    for (unsigned step = 0; step != fail_after; ++step) {
      device.complete_write();
      BOOST_CHECK_EQUAL(completions, 0U);
    }
    device.write_error = failure;
    device.complete_write();
    BOOST_CHECK_EQUAL(completions, 1U);
    BOOST_CHECK(!device.write_pending());
  }
}

BOOST_AUTO_TEST_CASE(InlineRecordCompletionCanAppendAgain)
{
  in_memory_writable_file device;
  raft::leveldb::log_writer<in_memory_writable_file> writer(device);
  const std::string payload(20000, 'r');
  std::vector<raft::slice> slices;
  for (std::size_t i = 0; i != payload.size(); ++i) {
    slices.emplace_back(reinterpret_cast<const uint8_t *>(payload.data()) + i, 1);
  }
  unsigned completions = 0;
  writer.append_record(slices, 0,
    [&](boost::system::error_code ec, in_memory_writable_file::span_type) {
      BOOST_REQUIRE(!ec);
      ++completions;
      writer.append_record(reinterpret_cast<const uint8_t *>(payload.data()), payload.size(), 1,
        [&](boost::system::error_code next_ec, in_memory_writable_file::span_type) {
          BOOST_REQUIRE(!next_ec);
          ++completions;
        });
    });
  BOOST_CHECK_EQUAL(completions, 2U);
}

BOOST_AUTO_TEST_CASE(RecordCompletionExceptionsAreNotStorageFailures)
{
  in_memory_writable_file device;
  raft::leveldb::log_writer<in_memory_writable_file> writer(device);
  const uint8_t byte = 42;
  unsigned completions = 0;
  BOOST_CHECK_THROW(writer.append_record(&byte, 1, 0,
    [&](boost::system::error_code ec, in_memory_writable_file::span_type) {
      BOOST_REQUIRE(!ec);
      ++completions;
      throw boost::system::system_error(boost::system::error_code(EIO, boost::system::generic_category()));
    }), boost::system::system_error);
  BOOST_CHECK_EQUAL(completions, 1U);
  raft::test::append_record_inline(writer, &byte, 1, 1);
}

static std::vector<uint8_t> framed_fragment(raft::leveldb::record_type type, const std::string & payload)
{
  using namespace raft::leveldb;
  std::vector<uint8_t> bytes(HEADER_SIZE + payload.size());
  log_writer<in_memory_writable_file>::crc_32_c_type type_checksum;
  type_checksum.process_byte(static_cast<char>(type));
  boost::crc_32_type checksum(type_checksum.checksum());
  checksum.process_bytes(payload.data(), payload.size());
  fragment_header header;
  header.crc = mask_checksum(checksum.checksum());
  header.length = payload.size();
  header.type = type;
  std::memcpy(bytes.data(), &header, HEADER_SIZE);
  std::memcpy(bytes.data() + HEADER_SIZE, payload.data(), payload.size());
  return bytes;
}

BOOST_AUTO_TEST_CASE(FragmentChecksumFailuresAreFatalInBothDirections)
{
  in_memory_writable_file device;
  raft::leveldb::log_writer<in_memory_writable_file> writer(device);
  const std::string payload = "checksum test";
  raft::test::append_record_inline(writer, reinterpret_cast<const uint8_t *>(payload.data()), payload.size(), 0);
  for (auto offset : {std::size_t(0), raft::leveldb::HEADER_SIZE, std::size_t(6)}) {
    auto block = device.block(0);
    const auto begin = raft::slice::buffer_cast<const uint8_t *>(block);
    std::vector<uint8_t> bytes(begin, begin + block.size());
    // Alter CRC, payload, or change FULL to FIRST without updating its CRC.
    bytes[offset] ^= offset == 6 ? 3 : 1;
    raft::leveldb::record_reader reader;
    reader.write_block(raft::slice(bytes.data(), bytes.size()));
    BOOST_CHECK_THROW(reader.run_all_enabled(), raft::leveldb::corruption_error);
    raft::leveldb::reverse_record_reader reverse;
    reverse.write_block(raft::slice(bytes.data(), bytes.size()));
    BOOST_CHECK_THROW(reverse.run_all_enabled(), raft::leveldb::corruption_error);
  }
}

BOOST_AUTO_TEST_CASE(InvalidFragmentSequencesAreFatal)
{
  using namespace raft::leveldb;
  const std::array<std::pair<record_type, record_type>, 5> sequences {{
    {FULL, MIDDLE}, {FULL, LAST}, {FIRST, FIRST}, {FIRST, FULL}, {LAST, LAST}
  }};
  for (const auto & sequence : sequences) {
    auto bytes = framed_fragment(sequence.first, "first");
    const auto second = framed_fragment(sequence.second, "second");
    bytes.insert(bytes.end(), second.begin(), second.end());
    record_reader reader;
    reader.write_block(raft::slice(bytes.data(), bytes.size()));
    bool failed = false;
    try {
      reader.run_all_enabled();
      while (reader.can_read_record()) {
        reader.read_record();
        reader.run_all_enabled();
      }
    } catch (const corruption_error &) {
      failed = true;
    }
    BOOST_CHECK(failed);
    reverse_record_reader reverse;
    reverse.write_block(raft::slice(bytes.data(), bytes.size()));
    failed = false;
    try {
      reverse.run_all_enabled();
      reverse.write_block(raft::slice());
      reverse.run_all_enabled();
      while (reverse.can_read_record()) {
        reverse.read_record();
        reverse.run_all_enabled();
      }
    } catch (const corruption_error &) {
      failed = true;
    }
    BOOST_CHECK(failed);
  }
}

BOOST_AUTO_TEST_CASE(InvalidHeadersAndZeroBlocksAreFatal)
{
  using namespace raft::leveldb;
  for (int kind = 0; kind != 4; ++kind) {
    auto bytes = framed_fragment(FULL, "payload");
    bytes.resize(BLOCK_SIZE, 0);
    if (kind == 0) {
      bytes[6] = 99;
    } else if (kind == 1) {
      bytes[4] = bytes[5] = 255;
    } else if (kind == 2) {
      std::fill(bytes.begin(), bytes.end(), 0);
    } else {
      // Zero header followed by nonzero bytes is not trailing block padding.
      bytes[HEADER_SIZE + 7 + HEADER_SIZE] = 1;
    }
    record_reader reader(true);
    reader.write_block(raft::slice(bytes.data(), bytes.size()));
    BOOST_CHECK_THROW(reader.run_all_enabled(), corruption_error);
  }
}

BOOST_AUTO_TEST_CASE(InitialContinuationStillRequiresValidChecksum)
{
  using namespace raft::leveldb;
  auto bytes = framed_fragment(MIDDLE, "partial");
  bytes.back() ^= 1;
  record_reader reader(true);
  reader.write_block(raft::slice(bytes.data(), bytes.size()));
  BOOST_CHECK_THROW(reader.run_all_enabled(), corruption_error);
}

BOOST_AUTO_TEST_CASE(InitialContinuationMayBeSkippedButInteriorContinuationMayNot)
{
  using namespace raft::leveldb;
  auto bytes = framed_fragment(LAST, "partial");
  const auto full = framed_fragment(FULL, "complete");
  bytes.insert(bytes.end(), full.begin(), full.end());
  bytes.resize(BLOCK_SIZE, 0);
  record_reader reader(true);
  reader.write_block(raft::slice(bytes.data(), bytes.size()));
  reader.run_all_enabled();
  BOOST_REQUIRE(reader.can_read_record());
  auto record = reader.read_record();
  BOOST_REQUIRE_EQUAL(1U, record.size());
  BOOST_CHECK_EQUAL(8U, record.front().fragment().size());
  reader.run_all_enabled();
  // Continue in a new block after initial resynchronization has completed.
  const auto orphan = framed_fragment(MIDDLE, "orphan");
  reader.write_block(raft::slice(orphan.data(), orphan.size()));
  BOOST_CHECK_THROW(reader.run_all_enabled(), corruption_error);
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReaderPaddedBlockTest)
{
  internalLevelDBLogWriterReaderTest(true);
}

void internalLevelDBLogWriterReverseReaderTest(bool padBlock)
{
  in_memory_writable_file device;
  raft::leveldb::log_writer<in_memory_writable_file> writer(device);
  uint64_t log_index = 1;
  std::vector<uint8_t> entry({ 0, 1, 2, 3, 4 });
  raft::test::append_record_inline(writer, &entry[0], entry.size(), log_index++);
  BOOST_TEST(device.data().size() == 5U + raft::leveldb::HEADER_SIZE);
  BOOST_TEST_REQUIRE(1 == device.num_blocks());

  if (padBlock) {
    std::vector<uint8_t> pad(raft::leveldb::BLOCK_SIZE - device.data().size(), 0);
    raft::test::write_inline(device, &pad[0], pad.size(), in_memory_writable_file::no_index());
    BOOST_TEST(device.data().size() == raft::leveldb::BLOCK_SIZE);
    BOOST_TEST_REQUIRE(1 == device.num_blocks());
  }

  raft::leveldb::reverse_record_reader reader;
  BOOST_TEST(!reader.can_read_record());
  // Can't produce a record because no blocks yet
  reader.run_all_enabled();
  BOOST_TEST(!reader.can_read_record());
  // Feed a block, because this is a reverse reader, record isn't produced
  // yet because the reverser doesn't know it has the last fragment of the block
  reader.write_block(device.block(0));
  reader.run_all_enabled();
  BOOST_TEST(!reader.can_read_record());
  // Empty block means EOF, we should be able to read that now
  reader.write_block(raft::slice());
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(reader.can_read_record());
  auto rec = reader.read_record();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  BOOST_TEST_REQUIRE(rec.size() == 1);
  BOOST_TEST(5U == rec[0].first.size());
  BOOST_TEST(0 == memcmp(rec[0].first.data(), &entry[0], 5));
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(reader.can_read_record());
  rec = reader.read_record();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  BOOST_TEST_REQUIRE(rec.size() == 0);
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseReaderTest)
{
  internalLevelDBLogWriterReverseReaderTest(false);
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseReaderPaddedBlockTest)
{
  internalLevelDBLogWriterReverseReaderTest(true);
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReaderMultiBlockRecordTest)
{
  in_memory_writable_file device;
  raft::leveldb::log_writer<in_memory_writable_file> writer(device);
  uint64_t log_index = 1;
  std::vector<uint8_t> entry;
  for(std::size_t i=0; i<70000; ++i) {
    entry.push_back(i);
  }
  raft::test::append_record_inline(writer, &entry[0], entry.size(), log_index++);
  BOOST_TEST(device.data().size() == entry.size() + 3*raft::leveldb::HEADER_SIZE);
  BOOST_TEST_REQUIRE(3 == device.num_blocks());

  raft::leveldb::record_reader reader;
  BOOST_TEST(!reader.can_read_record());
  // Can't produce a record because no blocks yet
  reader.run_all_enabled();
  BOOST_TEST(!reader.can_read_record());
  // Feed the three block
  reader.write_block(device.block(0));
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  reader.write_block(device.block(1));
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  reader.write_block(device.block(2));
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(reader.can_read_record());
  auto rec = reader.read_record();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  BOOST_TEST_REQUIRE(rec.size() == 3);
  BOOST_TEST_REQUIRE(entry.size() == total_size(rec));
  BOOST_TEST(0 == memcmp(rec[0].fragment().data(), &entry[0], rec[0].fragment().size()));
  BOOST_TEST(0 == memcmp(rec[1].fragment().data(), &entry[rec[0].fragment().size()], rec[1].fragment().size()));
  BOOST_TEST(0 == memcmp(rec[2].fragment().data(), &entry[rec[0].fragment().size()+rec[1].fragment().size()], rec[2].fragment().size()));
  reader.run_all_enabled();
  BOOST_TEST(!reader.can_read_record());
  // Empty block means EOF, we should be able to read that now
  reader.write_block(raft::slice());
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(reader.can_read_record());
  rec = reader.read_record();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  BOOST_TEST(0U == rec[0].fragment().size());
  BOOST_TEST(0U == rec[0].block().size());
  BOOST_CHECK(raft::leveldb::result_code::eEOF == rec[0].type());
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseReaderMultiBlockRecordTest)
{
  in_memory_writable_file device;
  raft::leveldb::log_writer<in_memory_writable_file> writer(device);
  uint64_t log_index = 1;
  std::vector<uint8_t> entry;
  for(std::size_t i=0; i<70000; ++i) {
    entry.push_back(i);
  }
  raft::test::append_record_inline(writer, &entry[0], entry.size(), log_index++);
  BOOST_TEST(device.data().size() == entry.size() + 3*raft::leveldb::HEADER_SIZE);
  BOOST_TEST_REQUIRE(3 == device.num_blocks());

  raft::leveldb::reverse_record_reader reader;
  BOOST_TEST(!reader.can_read_record());
  // Can't produce a record because no blocks yet
  reader.run_all_enabled();
  BOOST_TEST(!reader.can_read_record());
  // Feed the three blocks in reverse order
  reader.write_block(device.block(2));
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  reader.write_block(device.block(1));
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  reader.write_block(device.block(0));
  reader.run_all_enabled();
  BOOST_TEST(!reader.can_read_record());
  // Need empty block to release the record
  reader.write_block(raft::slice());
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(reader.can_read_record());
  auto rec = reader.read_record();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  BOOST_TEST_REQUIRE(rec.size() == 3);
  std::size_t total_size = 0;
  for(auto & s : rec) {
    total_size += s.first.size();
  }
  BOOST_TEST_REQUIRE(entry.size() == total_size);
  BOOST_TEST(0 == memcmp(rec[0].first.data(), &entry[0], rec[0].first.size()));
  BOOST_TEST(0 == memcmp(rec[1].first.data(), &entry[rec[0].first.size()], rec[1].first.size()));
  BOOST_TEST(0 == memcmp(rec[2].first.data(), &entry[rec[0].first.size()+rec[1].first.size()], rec[2].first.size()));
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(reader.can_read_record());
  rec = reader.read_record();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  BOOST_TEST_REQUIRE(rec.size() == 0);
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReaderSyncTest)
{
  in_memory_writable_file device;
  raft::leveldb::log_writer<in_memory_writable_file> writer(device);
  uint64_t log_index = 1;
  std::vector<uint8_t> entry;
  for(std::size_t i=0; i<70000; ++i) {
    entry.push_back(i);
  }
  raft::test::append_record_inline(writer, &entry[0], entry.size(), log_index++);
  BOOST_TEST(device.data().size() == entry.size() + 3*raft::leveldb::HEADER_SIZE);
  BOOST_TEST_REQUIRE(3 == device.num_blocks());
  raft::test::append_record_inline(writer, &entry[0], entry.size(), log_index++);
  BOOST_TEST(device.data().size() == 2*entry.size() + 6*raft::leveldb::HEADER_SIZE);
  BOOST_TEST_REQUIRE(5 == device.num_blocks());

  raft::leveldb::record_reader reader(true);
  BOOST_TEST(!reader.can_read_record());
  // Can't produce a record because no blocks yet
  reader.run_all_enabled();
  BOOST_TEST(!reader.can_read_record());
  // Feed a block, skipping the first one
  for(std::size_t i=1; i<4; ++i) {
    reader.write_block(device.block(i));
    reader.run_all_enabled();
    BOOST_TEST_REQUIRE(!reader.can_read_record());
  }
  reader.write_block(device.block(4));
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(reader.can_read_record());
  auto rec = reader.read_record();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  BOOST_TEST_REQUIRE(rec.size() == 3);
  BOOST_TEST_REQUIRE(entry.size() == total_size(rec));
  BOOST_TEST(0 == memcmp(rec[0].fragment().data(), &entry[0], rec[0].fragment().size()));
  BOOST_TEST(0 == memcmp(rec[1].fragment().data(), &entry[rec[0].fragment().size()], rec[1].fragment().size()));
  BOOST_TEST(0 == memcmp(rec[2].fragment().data(), &entry[rec[0].fragment().size()+rec[1].fragment().size()], rec[2].fragment().size()));
  reader.run_all_enabled();
  BOOST_TEST(!reader.can_read_record());
  // Empty block means EOF, we should be able to read that now
  reader.write_block(raft::slice());
  reader.run_all_enabled();
  BOOST_TEST_REQUIRE(reader.can_read_record());
  rec = reader.read_record();
  BOOST_TEST_REQUIRE(!reader.can_read_record());
  BOOST_TEST(0U == rec[0].fragment().size());
  BOOST_TEST(0U == rec[0].block().size());
  BOOST_CHECK(raft::leveldb::result_code::eEOF == rec[0].type());
}

struct MultiRecordBlockTestFixture
{
  in_memory_writable_file device;
  std::size_t expected_device_size=0;
  std::set<std::size_t> multi_fragment_records;
  std::vector<std::size_t> first_record_in_next_block;
  std::vector<std::size_t> last_record_in_block;
  // Offsets of the first fragment for each record added
  std::vector<std::size_t> record_offsets;
  std::size_t num_records;
  std::size_t record_size;

  MultiRecordBlockTestFixture(std::size_t _num_records, std::size_t _record_size)
    :
    num_records(_num_records),
    record_size(_record_size)
  {
    raft::leveldb::log_writer<in_memory_writable_file> writer(device);
    uint64_t log_index = 1;
    for(std::size_t i=0; i<num_records; ++i) {
      std::size_t block_end = raft::leveldb::BLOCK_SIZE*(device.data().size()/raft::leveldb::BLOCK_SIZE + 1);
      if (block_end - device.data().size() >= raft::leveldb::HEADER_SIZE) {
        record_offsets.push_back(device.data().size());
      } else {
        record_offsets.push_back(block_end);
      }
      std::vector<uint8_t> entry(record_size, i);
      raft::test::append_record_inline(writer, &entry[0], entry.size(), log_index++);
      // Round up size to next full block
      auto this_block_size = (expected_device_size/raft::leveldb::BLOCK_SIZE + 1)*raft::leveldb::BLOCK_SIZE;
      // If no room for header then finish the current block
      if (expected_device_size + raft::leveldb::HEADER_SIZE > this_block_size) {
        expected_device_size = this_block_size;
        this_block_size += raft::leveldb::BLOCK_SIZE;
      }
      if (expected_device_size + entry.size() + raft::leveldb::HEADER_SIZE <= this_block_size) {
        if (expected_device_size + entry.size() + 2*raft::leveldb::HEADER_SIZE > this_block_size) {
          // This record will be last in block since no room for another header
          last_record_in_block.push_back(i);
          // Next record will be first in block since no room for another header
          first_record_in_next_block.push_back(i+1);
        }
        expected_device_size += entry.size() + raft::leveldb::HEADER_SIZE;
      } else {
        expected_device_size += entry.size() + 2*raft::leveldb::HEADER_SIZE;
        multi_fragment_records.insert(i);
        // This record will be last in current block
        last_record_in_block.push_back(i);
        // This record will be the first record in the next block
        first_record_in_next_block.push_back(i);
      }
      BOOST_TEST_REQUIRE(device.data().size() == expected_device_size);
    }
    if (0 == first_record_in_next_block.size() || first_record_in_next_block.back() != num_records) {
      first_record_in_next_block.push_back(num_records);
    }
    BOOST_TEST_REQUIRE(device.num_blocks() == first_record_in_next_block.size());
    if (last_record_in_block.size() < device.num_blocks()) {
      last_record_in_block.push_back(num_records-1);
    }
    BOOST_TEST_REQUIRE(device.num_blocks() == last_record_in_block.size());
  }

  ~MultiRecordBlockTestFixture()
  {
  }

  void ReaderTest()
  {
    raft::leveldb::record_reader reader;
    std::size_t previous_id = 0;
    std::size_t block = 0;
    for(auto id : first_record_in_next_block) {
      reader.write_block(device.block(block++));
      for(std::size_t i=previous_id; i != id; ++i) {
        std::vector<uint8_t> expected(record_size, i);
        reader.run_all_enabled();
        BOOST_TEST_REQUIRE(reader.can_read_record());
        auto rec = reader.read_record();
        BOOST_TEST_REQUIRE(!reader.can_read_record());
        BOOST_TEST(record_size == total_size(rec));
        if (0 == multi_fragment_records.count(i)) {
          BOOST_TEST_REQUIRE(rec.size() == 1);
          BOOST_TEST(0 == memcmp(rec[0].fragment().data(), &expected[0], rec[0].fragment().size()));
        } else {
          BOOST_TEST_REQUIRE(rec.size() == 2);
          BOOST_TEST(0 == memcmp(rec[0].fragment().data(), &expected[0], rec[0].fragment().size()));
          BOOST_TEST(0 == memcmp(rec[1].fragment().data(), &expected[rec[0].fragment().size()], rec[1].fragment().size()));
        }
      }
      reader.run_all_enabled();
      BOOST_TEST_REQUIRE(!reader.can_read_record());
      previous_id = id;
    }
  }

  void ReverseReaderTest()
  {
    raft::leveldb::reverse_record_reader reader;
    std::size_t block = device.num_blocks();
    BOOST_TEST(reader.waiting_on_block());
    reader.write_block(device.block(--block));
    for(auto it = last_record_in_block.rbegin(); it != last_record_in_block.rend(); ++it) {
      reader.run_all_enabled();
      BOOST_TEST_REQUIRE(!reader.can_read_record());
      BOOST_TEST(reader.waiting_on_block());
      if(block >= 1) {
        reader.write_block(device.block(--block));
      } else {
        reader.write_block(raft::slice());
      }
      int64_t last_id = (*it);
      auto next = it;
      next++;
      int64_t first_id = next == last_record_in_block.rend() ? 0U : *next+1;
      for(int64_t i=last_id; i>=first_id; --i) {
        std::vector<uint8_t> expected(record_size, i);
        reader.run_all_enabled();
        BOOST_TEST_REQUIRE(reader.can_read_record());
        auto rec = reader.read_record();
        BOOST_TEST_REQUIRE(!reader.can_read_record());
        std::size_t total_size = 0;
        for(auto & s : rec) {
          total_size += s.first.size();
        }
        BOOST_TEST_REQUIRE(expected.size() == total_size);
        if (0 == multi_fragment_records.count(i)) {
          BOOST_TEST_REQUIRE(rec.size() == 1);
          BOOST_TEST(0 == memcmp(rec[0].first.data(), &expected[0], rec[0].first.size()));
        } else {
          BOOST_TEST_REQUIRE(rec.size() == 2);
          BOOST_TEST(0 == memcmp(rec[0].first.data(), &expected[0], rec[0].first.size()));
          BOOST_TEST(0 == memcmp(rec[1].first.data(), &expected[rec[0].first.size()], rec[1].first.size()));
        }
      }
    }
    reader.run_all_enabled();
    BOOST_TEST_REQUIRE(reader.can_read_record());
    auto rec = reader.read_record();
    BOOST_TEST(0U == rec.size());
  }

  void ReverseSeekToTest(int64_t seek_to)
  {
    struct offset_validator_impl
    {
      int64_t index_;
      int64_t seek_to_;
      std::vector<std::size_t> * expected_offsets_;
      in_memory_writable_file * device_;
      std::function<std::size_t()> seeker_offset_;
    };
    struct offset_validator
    {
      offset_validator_impl * impl_;
      bool operator()(const std::vector<std::pair<raft::slice, raft::slice>> & slices)
      {
        BOOST_TEST_REQUIRE(impl_->index_ > 0);
        impl_->index_ -= 1;
        BOOST_TEST(impl_->seek_to_ <= impl_->index_);
        BOOST_TEST(impl_->device_->data().size() - impl_->expected_offsets_->at(impl_->index_) == impl_->seeker_offset_());
        const uint8_t * expected = reinterpret_cast<const uint8_t *>(impl_->device_->data().data()) + impl_->expected_offsets_->at(impl_->index_) + raft::leveldb::HEADER_SIZE;
        const uint8_t * actual = reinterpret_cast<const uint8_t *>(slices[0].first.data());
        BOOST_TEST(expected == actual);
        return impl_->index_ == impl_->seek_to_;
      }
    };
    offset_validator_impl validator_impl;
    validator_impl.seek_to_ = seek_to;
    validator_impl.index_ = num_records;
    validator_impl.expected_offsets_ = &record_offsets;
    validator_impl.device_ = &device;
    offset_validator validator;
    validator.impl_ = &validator_impl;
    raft::leveldb::reverse_seek<offset_validator> seeker(std::move(validator));
    validator_impl.seeker_offset_ = [&seeker] () { return seeker.offset(); };
    BOOST_CHECK(raft::leveldb::reverse_seek<offset_validator>::state::BEGIN == seeker.current_state());
    seeker.start();

    int64_t block_containing_target_record = -1;
    if (seek_to >= 0) {
      for(block_containing_target_record=0; block_containing_target_record!=last_record_in_block.size(); ++block_containing_target_record) {
        if (seek_to <= last_record_in_block[block_containing_target_record]) {
          break;
        }
      }
    }
    // We have to send one additional block to flush things out
    std::size_t num_blocks_to_send = block_containing_target_record == -1 ?
      device.num_blocks() :
      device.num_blocks() - block_containing_target_record;
    // If we send the empty block it doesn't get returned.
    std::size_t num_blocks_returned = num_blocks_to_send < device.num_blocks() ? num_blocks_to_send+1 : device.num_blocks();
    std::size_t returned=device.num_blocks();
    for(std::size_t i=0; i<=num_blocks_to_send; ++i) {
      BOOST_CHECK(raft::leveldb::reverse_seek<offset_validator>::state::READ_BLOCK == seeker.current_state());
      if (i<device.num_blocks()) {
        seeker.on_event(device.block(device.num_blocks()-i-1).share());
      } else {
        seeker.on_event(raft::slice());
      }
      while(raft::leveldb::reverse_seek<offset_validator>::state::WRITE_BLOCK == seeker.current_state() ||
            raft::leveldb::reverse_seek<offset_validator>::state::WRITE_BLOCK_EOF == seeker.current_state()) {
        BOOST_CHECK(device.block(--returned).data() == seeker.block_to_return().data());
        seeker.on_event(raft::slice());
      }
    }
    BOOST_CHECK(raft::leveldb::reverse_seek<offset_validator>::state::COMPLETE == seeker.current_state());
    if (seek_to < 0) {
      BOOST_TEST(device.data().size() == seeker.offset());
      BOOST_TEST(validator_impl.index_ == 0);
    } else {
      BOOST_TEST(device.data().size() - record_offsets[seek_to] == seeker.offset());    
      BOOST_TEST(validator_impl.index_ == seek_to);
    }
    BOOST_TEST(returned == device.num_blocks()-num_blocks_returned);
  }

  void AsioTruncateSuffixTest(uint64_t num_entries_to_truncate, uint64_t index_end)
  {
    BOOST_TEST_REQUIRE(num_entries_to_truncate <= record_offsets.size());
    auto expected = num_entries_to_truncate>0 ? record_offsets[record_offsets.size() - num_entries_to_truncate] : device.size();
    raft::asio::log_suffix_truncator<in_memory_writable_file> truncator(num_entries_to_truncate, index_end, device);
    truncator.start();
    BOOST_TEST(device.data().size() == expected);
  }
};

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReaderMultiRecordBlockTest)
{
  MultiRecordBlockTestFixture t(1000, 80);
  t.ReaderTest();
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReaderMultiRecordBlockEvenlyDividedTest)
{
  // Record size + header evenly divides block size
  MultiRecordBlockTestFixture t(1000, 1024 - raft::leveldb::HEADER_SIZE);
  t.ReaderTest();
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReaderBlockSizedRecordsTest)
{
  // Record size + header equals block size
  MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE);
  t.ReaderTest();
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReaderOneRecordPerBlockTest)
{
  // Record size + header greater than block size - header_size
  MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE - 1);
  t.ReaderTest();
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReaderOneRecordAndOneHeaderPerBlockTest)
{
  // Record size + header equals block size - header_size
  MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - 2*raft::leveldb::HEADER_SIZE);
  t.ReaderTest();
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseReaderMultiRecordBlockTest)
{
  MultiRecordBlockTestFixture t(1000, 80);
  t.ReverseReaderTest();
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseReaderMultiRecordBlockEvenlyDividedTest)
{
  // Record size + header evenly divides block size
  MultiRecordBlockTestFixture t(1000, 1024 - raft::leveldb::HEADER_SIZE);
  t.ReverseReaderTest();
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseReaderBlockSizedRecordsTest)
{
  // Record size + header equals block size
  MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE);
  t.ReverseReaderTest();
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseReaderOneRecordPerBlockTest)
{
  // Record size + header greater than block size - header_size
  MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE - 1);
  t.ReverseReaderTest();
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseReaderOneRecordAndOneHeaderPerBlockTest)
{
  // Record size + header equals block size - header_size
  MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - 2*raft::leveldb::HEADER_SIZE);
  t.ReverseReaderTest();
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseSeekTest)
{
  MultiRecordBlockTestFixture t(1000, 80);
  t.ReverseSeekToTest(-1);
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseSeekToTest)
{
  for (int64_t i=0; i<1000; i += 13) {
    MultiRecordBlockTestFixture t(1000, 80);
    t.ReverseSeekToTest(i);
  }
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseSeekEvenlyDividedTest)
{
  // Record size + header evenly divides block size
  MultiRecordBlockTestFixture t(1000, 1024 - raft::leveldb::HEADER_SIZE);
  t.ReverseSeekToTest(-1);
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseSeekToEvenlyDividedTest)
{
  // Record size + header evenly divides block size
  for (int64_t i=0; i<1000; i += 13) {
    MultiRecordBlockTestFixture t(1000, 1024 - raft::leveldb::HEADER_SIZE);
    t.ReverseSeekToTest(i);
  }
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseSeekBlockSizedRecordsTest)
{
  // Record size + header equals block size
  MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE);
  t.ReverseSeekToTest(-1);
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseSeekToBlockSizedRecordsTest)
{
  // Record size + header equals block size
  for (int64_t i=0; i<10; ++i) {
    MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE);
    t.ReverseSeekToTest(i);
  }
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseSeekOneRecordPerBlockTest)
{
  // Record size + header greater than block size - header_size
  MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE - 1);
  t.ReverseSeekToTest(-1);
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseSeekToOneRecordPerBlockTest)
{
  // Record size + header greater than block size - header_size
  for (int64_t i=0; i<10; ++i) {
    MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE - 1);
    t.ReverseSeekToTest(i);
  }
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseSeekOneRecordAndOneHeaderPerBlockTest)
{
  // Record size + header equals block size - header_size
  MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - 2*raft::leveldb::HEADER_SIZE);
  t.ReverseSeekToTest(-1);
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterReverseSeekToOneRecordAndOneHeaderPerBlockTest)
{
  // Record size + header equals block size - header_size
  for (int64_t i=0; i<10; ++i) {
    MultiRecordBlockTestFixture t(10, raft::leveldb::BLOCK_SIZE - 2*raft::leveldb::HEADER_SIZE);
    t.ReverseSeekToTest(i);
  }
}

BOOST_AUTO_TEST_CASE(LevelDBLogWriterAsioTruncateSuffixTest)
{
  for (int64_t i=0; i<1000; i += 13) {
    MultiRecordBlockTestFixture t(1000, 80);
    t.AsioTruncateSuffixTest(i, 1000-i);
  }
}

struct block_device_file_factory
{
  boost::asio::io_service ios;
  
  typedef raft::test::sync_on_seal_file<basic_file_object<disk_io_service>> extent_type;

  std::size_t blocks_per_extent() const
  {
    return 8*1024;
  }
  
  extent_type create_extent(uint64_t log_index)
  {
    BOOST_TEST_REQUIRE(false);
    int fd = ::open("raft_test_log.bin", O_CREAT | O_RDWR | O_TRUNC, S_IRUSR | S_IWUSR);
    return extent_type(ios, fd); 
  }
  
  void delete_extent(basic_file_object<disk_io_service> && )
  {
    BOOST_TEST_REQUIRE(false);
  }

  void write(const extent_type & f, uint64_t log_index)
  {
  }
};

BOOST_AUTO_TEST_CASE(LevelDBAsioLogWriterTest)
{
  block_device_file_factory factory;
  int fd = ::open("raft_test_log.bin", O_CREAT | O_RDWR | O_TRUNC, S_IRUSR | S_IWUSR);
  raft::log::writable_file<block_device_file_factory> device(factory, block_device_file_factory::extent_type(factory.ios, fd));
  raft::leveldb::log_writer<raft::log::writable_file<block_device_file_factory>> writer(device);
  uint64_t log_index = device.index_end();
  std::vector<uint8_t> entry({ 100, 101, 102, 104, 105 });
  raft::test::append_record_inline(writer, &entry[0], entry.size(), log_index++);
  factory.ios.run();
  ::close(fd);
}

BOOST_AUTO_TEST_CASE(LevelDBAsioSequenceLogWriterTest)
{
  int fd = ::open("raft_test_log.bin", O_CREAT | O_RDWR | O_TRUNC, S_IRUSR | S_IWUSR);
  block_device_file_factory factory;
  raft::log::writable_file<block_device_file_factory> device(factory, block_device_file_factory::extent_type(factory.ios, fd));
  raft::leveldb::log_writer<raft::log::writable_file<block_device_file_factory>> writer(device);
  uint64_t log_index = device.index_end();
  for(int i=0; i<10000; ++i) {
    std::string a((boost::format("This begins log record %1%") % i).str());
    std::string b((boost::format("This continues the log record %1%") % i).str());
    std::string c((boost::format("This finishes log record %1%") % i).str());
    std::array<raft::slice, 3> slices = { raft::slice::create(a), raft::slice::create(b), raft::slice::create(c) };
    raft::test::append_record_inline(writer, slices, log_index++);
  }
  
  factory.ios.run();
  ::close(fd);
}

// TODO: Do some templating in log writer so we don't need to do this

struct vector_adapter
{
  typedef span_aggregator span_aggregator_type;
  typedef std::pair<std::size_t, std::size_t> span_type;
  
  std::vector<uint8_t> & vec_;
  vector_adapter(std::vector<uint8_t> & str) : vec_(str) {}

  static uint64_t no_index()
  {
    return -1;
  }
  
  template<typename Handler>
  void write(const uint8_t * buf, std::size_t len, uint64_t log_index, Handler && handler)
  {
    auto sz = vec_.size();
    span_type ret(sz/raft::leveldb::BLOCK_SIZE, (sz+len)/raft::leveldb::BLOCK_SIZE);
    vec_.insert(vec_.end(), buf, buf+len);
    handler(boost::system::error_code(), ret);
  }

  void flush()
  {
  }

  std::size_t remaining_in_block() const
  {
    auto excess = vec_.size() % raft::leveldb::BLOCK_SIZE;
    return raft::leveldb::BLOCK_SIZE - excess;
  }

  template<typename Handler>
  void remaining_in_block(Handler && handler)
  {
    handler(boost::system::error_code(), remaining_in_block());
  }
};

BOOST_AUTO_TEST_CASE(LevelDBVectorLogReaderTest)
{
  std::vector<uint8_t> log_buffer;
  vector_adapter adapted(log_buffer);
  raft::leveldb::log_writer<vector_adapter> writer(adapted);
  uint64_t log_index = 1;
  for(int i=0; i<10000; ++i) {
    std::string a((boost::format("This begins log record %1%") % i).str());
    std::string b((boost::format("This continues the log record %1%") % i).str());
    std::string c((boost::format("This finishes log record %1%") % i).str());
    std::array<raft::slice, 3> slices = { raft::slice::create(a), raft::slice::create(b), raft::slice::create(c) };
    raft::test::append_record_inline(writer, slices, log_index++);
  }

  {
    // Lets read all of the records
    raft::leveldb::record_reader r;
    int next_record = 0;
    for(std::size_t next_block=0; next_block < log_buffer.size(); next_block += raft::leveldb::BLOCK_SIZE) {
      std::size_t block_size = (std::min)(raft::leveldb::BLOCK_SIZE, log_buffer.size()-next_block);
      r.write_block(raft::slice(reinterpret_cast<const uint8_t *>(&log_buffer[next_block]), block_size));
      r.run_all_enabled();
      while(r.can_read_record()) {
        auto record_buffers = r.read_record();
        if (0 == record_buffers.size()) {
          // EOF on stream
          break;
        }
        std::string expected((boost::format("This begins log record %1%"
                                            "This continues the log record %1%"
                                            "This finishes log record %1%") % next_record).str());
        BOOST_CHECK_EQUAL(expected.size(), total_size(record_buffers));
        std::string actual;
        for(auto & s : record_buffers) {
          actual.append(raft::slice::buffer_cast<const char *>(s.fragment()), raft::slice::buffer_size(s.fragment()));
        }
        BOOST_CHECK(boost::algorithm::equals(actual, expected));
        next_record += 1;
        r.run_all_enabled();
      }
    }
    BOOST_CHECK_EQUAL(10000, next_record);
  }
  {
    // Lets read all of the records starting from the third block for which the
    // first complete record is 701.
    // Set syncing mode to suppress errors
    raft::leveldb::record_reader r(true);
    int next_record = 701;
    for(std::size_t next_block=2*raft::leveldb::BLOCK_SIZE; next_block < log_buffer.size(); next_block += raft::leveldb::BLOCK_SIZE) {
      std::size_t block_size = (std::min)(raft::leveldb::BLOCK_SIZE, log_buffer.size()-next_block);
      r.write_block(raft::slice(reinterpret_cast<const uint8_t *>(&log_buffer[next_block]), block_size));
      r.run_all_enabled();
      while(r.can_read_record()) {
        auto record_buffers = r.read_record();
        if (0 == record_buffers.size()) {
          // EOF on stream
          break;
        }
        std::string expected((boost::format("This begins log record %1%"
                                            "This continues the log record %1%"
                                            "This finishes log record %1%") % next_record).str());
        BOOST_CHECK_EQUAL(expected.size(), total_size(record_buffers));
        std::string actual;
        for(auto & s : record_buffers) {
          actual.append(raft::slice::buffer_cast<const char *>(s.fragment()), raft::slice::buffer_size(s.fragment()));
        }
        BOOST_CHECK(boost::algorithm::equals(actual, expected));
        next_record += 1;
        r.run_all_enabled();
      }
    }
    BOOST_CHECK_EQUAL(10000, next_record);
  }
}

BOOST_AUTO_TEST_CASE(LevelDBMiddleFragmentSingleSliceTest)
{
  std::vector<uint8_t> log_buffer;
  vector_adapter adapted(log_buffer);
  raft::leveldb::log_writer<vector_adapter> writer(adapted);
  std::vector<raft::slice> slices;
  std::stringstream expected;
  expected << "This begins the log record";
  for(int i=0; i<3000; ++i) {
    expected << (boost::format("This continues the log record %1%") % i).str();
  }
  expected << "This finishes the log record";
  std::string rec = expected.str();  
  slices.push_back(raft::slice::create(rec));
  uint64_t log_index = 1;
  raft::test::append_record_inline(writer, slices, log_index++);

  {
    // Lets read all of the records
    raft::leveldb::record_reader r;
    int next_record = 0;
    for(std::size_t next_block=0; next_block < log_buffer.size(); next_block += raft::leveldb::BLOCK_SIZE) {
      std::size_t block_size = (std::min)(raft::leveldb::BLOCK_SIZE, log_buffer.size()-next_block);
      r.write_block(raft::slice(reinterpret_cast<const uint8_t *>(&log_buffer[next_block]), block_size));
      r.run_all_enabled();
      while(r.can_read_record()) {
        auto record_buffers = r.read_record();
        if (0 == record_buffers.size()) {
          // EOF on stream
          break;
        }
        std::stringstream actual;
        for(auto & s : record_buffers) {
          actual.write(raft::slice::buffer_cast<const char *>(s.fragment()), raft::slice::buffer_size(s.fragment()));
        }
        BOOST_CHECK(boost::algorithm::equals(actual.str(), expected.str()));
        next_record += 1;
        r.run_all_enabled();
      }
    }
    BOOST_CHECK_EQUAL(1, next_record);
  }
}

BOOST_AUTO_TEST_CASE(LevelDBMiddleFragmentManySlicesTest)
{
  std::vector<uint8_t> log_buffer;
  vector_adapter adapted(log_buffer);
  raft::leveldb::log_writer<vector_adapter> writer(adapted);
  std::vector<std::string> strings;
  std::vector<raft::slice> slices;
  std::stringstream expected;
  uint64_t log_index = 1;
  strings.push_back("This begins the log record");
  expected << strings.back();
  slices.push_back(raft::slice::create(strings.back()));
  for(int i=0; i<3000; ++i) {
    strings.push_back((boost::format("This continues the log record %1%") % i).str());
    expected << strings.back();
    slices.push_back(raft::slice::create(strings.back()));
  }
  strings.push_back("This finishes the log record");
  expected << strings.back();
  slices.push_back(raft::slice::create(strings.back()));
  raft::test::append_record_inline(writer, slices, log_index++);

  {
    // Lets read all of the records
    raft::leveldb::record_reader r;
    int next_record = 0;
    for(std::size_t next_block=0; next_block < log_buffer.size(); next_block += raft::leveldb::BLOCK_SIZE) {
      std::size_t block_size = (std::min)(raft::leveldb::BLOCK_SIZE, log_buffer.size()-next_block);
      r.write_block(raft::slice(reinterpret_cast<const uint8_t *>(&log_buffer[next_block]), block_size));
      r.run_all_enabled();
      while(r.can_read_record()) {
        auto record_buffers = r.read_record();
        if (0 == record_buffers.size()) {
          // EOF on stream
          break;
        }
        std::stringstream actual;
        for(auto & s : record_buffers) {
          actual.write(raft::slice::buffer_cast<const char *>(s.fragment()), raft::slice::buffer_size(s.fragment()));
        }
        BOOST_CHECK(boost::algorithm::equals(actual.str(), expected.str()));
        next_record += 1;
        r.run_all_enabled();
      }
    }
    BOOST_CHECK_EQUAL(1, next_record);
  }
}

class in_memory_log_header_file
{
public:
  std::vector<uint8_t> data_;
  std::vector<uint8_t> synced_data_;
  raft::util::protocol_operation * completion_;
  bool asynchronous_ = false;
  std::size_t max_write_ = std::numeric_limits<std::size_t>::max();
  boost::system::error_code write_error_;
  boost::system::error_code sync_error_;
  unsigned writes_ = 0;
  unsigned syncs_ = 0;
  
  in_memory_log_header_file(bool async)
    :
    completion_(nullptr),
    asynchronous_(async)
  {
  }

  ~in_memory_log_header_file()
  {
    if (completion_) {
      completion_->destroy();
    }
  }

  void complete()
  {
    BOOST_REQUIRE(completion_);
    auto op = completion_;
    completion_ = nullptr;
    op->complete(this);
  }

  void close(boost::system::error_code & ec)
  {
    boost::ignore_unused(ec);
  }

  template<typename Callback>
  void async_sync(Callback && cb)
  {
    ++syncs_;
    auto finish = [this, cb = std::move(cb)] () {
      if (!sync_error_) {
        synced_data_ = data_;
      }
      cb(sync_error_);
    };
    if (!asynchronous_) {
      finish();
    } else {
      BOOST_REQUIRE(!completion_);
      completion_ = raft::util::make_nullary_operation(std::move(finish));
    }
  }
  
  template<typename _ConstBufferSequence, typename _Callback>
  void async_write_at(const _ConstBufferSequence & buffers, uint64_t offset, _Callback && cb)
  {
    ++writes_;
    auto finish = [this, buffers, offset, cb = std::move(cb)] () mutable {
      auto sz = std::min(max_write_, boost::asio::buffer_size(buffers));
      if (!write_error_ && sz != 0) {
        data_.resize(offset+sz);
        boost::asio::buffer_copy(boost::asio::buffer(data_.data() + offset, sz), buffers);
      }
      cb(write_error_, write_error_ ? 0 : sz);
    };
    if (!asynchronous_) {
      finish();
    } else {
      BOOST_REQUIRE(!completion_);
      completion_ = raft::util::make_nullary_operation(std::move(finish));
    }
  }
};

// TODO: Add some tests that don't start at log index 0
template<typename _ThreadPolicy>
class log_files_test : public raft::asio::log_files_base<_ThreadPolicy, raft::log::header_store<in_memory_log_header_file>, in_memory_writable_file>
{
public:
  using header_store_type = raft::log::header_store<in_memory_log_header_file>;
  typedef raft::asio::log_files_base<_ThreadPolicy, header_store_type, in_memory_writable_file> base_type;
  log_files_test(std::mutex & op_queue_mutex,
                 raft::util::protocol_operation::queue_type & op_queue,
                 uint64_t server_id,
                 bool async,
                 std::unique_ptr<header_store_type> headers = nullptr)
    :
    base_type(op_queue_mutex, op_queue, server_id, 0,
              headers ? std::move(headers) : std::make_unique<header_store_type>(
                std::array<std::unique_ptr<in_memory_log_header_file>, 2> {{
                  std::make_unique<in_memory_log_header_file>(async),
                  std::make_unique<in_memory_log_header_file>(async)
                }}, raft::log::header {}, 1, 0))
  {
    this->log_file_.reset(new in_memory_writable_file(async));
    this->log_writer_.reset(new raft::leveldb::log_writer<in_memory_writable_file>(*this->log_file_.get()));
  }

  in_memory_writable_file & log_file()
  {
    return *this->log_file_;
  }
};

BOOST_AUTO_TEST_CASE(HeaderRecordEncodingAndCorruption)
{
  using record = raft::log::header_record;
  const record expected {{0x0102030405060708, 29, 1000}, 42};
  const auto bytes = expected.encode();
  BOOST_CHECK_EQUAL(bytes[20], 8);
  BOOST_CHECK_EQUAL(bytes[27], 1);
  auto decoded = record::decode(bytes);
  BOOST_REQUIRE(decoded);
  BOOST_CHECK_EQUAL(decoded->generation, 42U);
  BOOST_CHECK_EQUAL(decoded->value.current_term, expected.value.current_term);
  BOOST_CHECK_EQUAL(decoded->value.voted_for, 29U);
  BOOST_CHECK_EQUAL(decoded->value.start_index, 1000U);
  for (std::size_t i = 0; i != bytes.size(); ++i) {
    auto corrupted = bytes;
    corrupted[i] ^= 1;
    BOOST_CHECK(!record::decode(corrupted));
  }
  auto unsupported = bytes;
  record::put(unsupported, 8, 2, 4);
  boost::crc_32_type checksum;
  checksum.process_bytes(unsupported.data(), record::size - 4);
  record::put(unsupported, record::size - 4, checksum.checksum(), 4);
  BOOST_CHECK(!record::decode(unsupported));
  BOOST_CHECK(!record::decode(record {{}, 0}.encode()));
}

struct HeaderStoreTestFixture
{
  using store_type = raft::log::header_store<in_memory_log_header_file>;
  std::array<in_memory_log_header_file *, 2> files;
  std::unique_ptr<store_type> store;

  HeaderStoreTestFixture()
  {
    std::array<std::unique_ptr<in_memory_log_header_file>, 2> owners {{
      std::make_unique<in_memory_log_header_file>(true), std::make_unique<in_memory_log_header_file>(true)
    }};
    files = {{owners[0].get(), owners[1].get()}};
    store = std::make_unique<store_type>(std::move(owners), raft::log::header {7, 9, 0}, 1, 0);
  }

  void drain()
  {
    unsigned steps = 0;
    while (files[0]->completion_ || files[1]->completion_) {
      BOOST_REQUIRE(++steps < 200U);
      (files[0]->completion_ ? files[0] : files[1])->complete();
    }
  }

  raft::log::header_record synced(unsigned slot)
  {
    BOOST_REQUIRE_EQUAL(files[slot]->synced_data_.size(), raft::log::header_record::size);
    raft::log::header_record::bytes_type bytes;
    std::copy(files[slot]->synced_data_.begin(), files[slot]->synced_data_.end(), bytes.begin());
    auto record = raft::log::header_record::decode(bytes);
    BOOST_REQUIRE(record);
    return *record;
  }
};

BOOST_FIXTURE_TEST_CASE(HeaderUpdatesSerializeShortWritesAndReentrantCallbacks, HeaderStoreTestFixture)
{
  files[0]->max_write_ = files[1]->max_write_ = 5;
  std::vector<unsigned> completed;
  auto first = raft::log::header {8, 10, 0};
  store->async_update(first, [&, token = std::make_unique<unsigned>(1)](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK_EQUAL(synced(1).generation, 2U);
    BOOST_CHECK_EQUAL(synced(1).value.current_term, 8U);
    completed.push_back(*token);
    store->async_update({10, 12, 4}, [&](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK_EQUAL(synced(1).generation, 4U);
      completed.push_back(3);
    });
  });
  store->async_update({9, 11, 3}, [&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK_EQUAL(synced(0).generation, 3U);
    BOOST_CHECK_EQUAL(synced(0).value.start_index, 3U);
    completed.push_back(2);
  });
  first.current_term = 900;
  BOOST_CHECK(completed.empty());
  BOOST_CHECK_EQUAL(files[0]->writes_, 0U);
  drain();
  const std::vector<unsigned> expected {1, 2, 3};
  BOOST_CHECK_EQUAL_COLLECTIONS(completed.begin(), completed.end(), expected.begin(), expected.end());
  BOOST_CHECK_EQUAL(store->generation(), 4U);
  BOOST_CHECK_EQUAL(store->value().current_term, 10U);
  BOOST_CHECK_EQUAL(files[0]->writes_ + files[1]->writes_, 30U);
}

BOOST_FIXTURE_TEST_CASE(HeaderUpdateWaitsForSync, HeaderStoreTestFixture)
{
  bool completed = false;
  store->async_update({8, 10, 0}, [&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    completed = true;
  });
  files[1]->complete();
  BOOST_CHECK(!completed);
  BOOST_CHECK_EQUAL(store->generation(), 1U);
  BOOST_CHECK_EQUAL(files[1]->syncs_, 1U);
  files[1]->complete();
  BOOST_CHECK(completed);
  BOOST_CHECK_EQUAL(store->generation(), 2U);
}

BOOST_FIXTURE_TEST_CASE(InterruptedHeaderWritesAreRetried, HeaderStoreTestFixture)
{
  files[1]->write_error_ = {EINTR, boost::system::generic_category()};
  bool completed = false;
  store->async_update({8, 10, 0}, [&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    completed = true;
  });
  files[1]->complete();
  BOOST_CHECK(!completed);
  BOOST_CHECK_EQUAL(files[1]->writes_, 2U);
  files[1]->write_error_.clear();
  drain();
  BOOST_CHECK(completed);
  BOOST_CHECK_EQUAL(store->generation(), 2U);
}

BOOST_AUTO_TEST_CASE(HeaderFailuresPoisonQueuedAndFutureUpdates)
{
  for (unsigned failure = 0; failure != 3; ++failure) {
    HeaderStoreTestFixture fixture;
    auto error = boost::system::error_code(EIO, boost::system::generic_category());
    if (failure == 0) {
      fixture.files[1]->write_error_ = error;
    } else if (failure == 1) {
      fixture.files[1]->max_write_ = 0;
    } else {
      fixture.files[1]->sync_error_ = error;
    }
    unsigned callbacks = 0;
    auto done = [&](boost::system::error_code ec) { BOOST_CHECK(ec == error); ++callbacks; };
    fixture.store->async_update({8, 10, 0}, done);
    fixture.store->async_update({9, 11, 0}, done);
    fixture.drain();
    fixture.store->async_update({10, 12, 0}, done);
    BOOST_CHECK_EQUAL(callbacks, 3U);
    BOOST_CHECK_EQUAL(fixture.store->generation(), 1U);
    BOOST_CHECK_EQUAL(fixture.store->value().current_term, 7U);
    BOOST_CHECK_EQUAL(fixture.files[0]->writes_, 0U);
    BOOST_CHECK_EQUAL(fixture.files[1]->syncs_, failure == 2 ? 1U : 0U);
  }
}

BOOST_FIXTURE_TEST_CASE(HeaderStoreDisposesQueuedUpdatesAfterCallbackThrows, HeaderStoreTestFixture)
{
  files[1]->write_error_ = {EIO, boost::system::generic_category()};
  store->async_update({8, 10, 0}, [](boost::system::error_code) {
    throw std::runtime_error("header callback failed");
  });
  bool called = false;
  auto owned = std::make_shared<int>(42);
  std::weak_ptr<int> retained = owned;
  store->async_update({9, 11, 0}, [owned, &called](boost::system::error_code) {
    called = true;
  });
  owned.reset();
  BOOST_CHECK_THROW(files[1]->complete(), std::runtime_error);
  BOOST_CHECK(!retained.expired());
  store.reset();
  BOOST_CHECK(retained.expired());
  BOOST_CHECK(!called);
}

BOOST_FIXTURE_TEST_CASE(PrefixDeletionWaitsForDurableHeaderAndPreservesTermVote, HeaderStoreTestFixture)
{
  std::mutex mutex;
  raft::util::protocol_operation::queue_type queue;
  log_files_test<raft::asio::log_files_single_thread_policy_metafunction> logs(
    mutex, queue, 0, false, std::move(store));
  const std::string data(10, 'a');
  logs.append_record(std::make_pair(boost::asio::buffer(data), [](){}), 0,
                     [](boost::system::error_code ec) { BOOST_REQUIRE(!ec); });
  bool completed = false;
  logs.truncate_prefix(1, [&](std::chrono::steady_clock::time_point) { completed = true; });
  BOOST_CHECK(!completed);
  BOOST_CHECK_EQUAL(logs.log_file().prefix_truncations, 0U);
  files[1]->complete();
  BOOST_CHECK(!completed);
  BOOST_CHECK_EQUAL(logs.log_file().prefix_truncations, 0U);
  files[1]->complete();
  BOOST_CHECK(completed);
  BOOST_CHECK_EQUAL(logs.log_file().prefix_truncations, 1U);
  BOOST_CHECK_EQUAL(logs.log_file().prefix_index, 1U);
  auto record = synced(1);
  BOOST_CHECK_EQUAL(record.value.current_term, 7U);
  BOOST_CHECK_EQUAL(record.value.voted_for, 9U);
  BOOST_CHECK_EQUAL(record.value.start_index, 1U);
}

BOOST_AUTO_TEST_CASE(HeaderFailuresDoNotAcknowledgeOrDeletePrefix)
{
  for (bool sync_failure : {false, true}) {
    HeaderStoreTestFixture fixture;
    std::mutex mutex;
    raft::util::protocol_operation::queue_type queue;
    log_files_test<raft::asio::log_files_single_thread_policy_metafunction> logs(
      mutex, queue, 0, false, std::move(fixture.store));
    auto error = boost::system::error_code(EIO, boost::system::generic_category());
    if (sync_failure) {
      fixture.files[1]->sync_error_ = error;
    } else {
      fixture.files[1]->write_error_ = error;
    }
    bool completed = false;
    logs.truncate_prefix(1, [&](std::chrono::steady_clock::time_point) { completed = true; });
    if (sync_failure) {
      fixture.files[1]->complete();
    }
    BOOST_CHECK_THROW(fixture.files[1]->complete(), boost::system::system_error);
    BOOST_CHECK(!completed);
    BOOST_CHECK_EQUAL(logs.log_file().prefix_truncations, 0U);
  }
}

BOOST_AUTO_TEST_CASE(InlineHeaderUpdatesAndGenerationOverflow)
{
  using store_type = raft::log::header_store<in_memory_log_header_file>;
  auto make_store = [](uint64_t generation) {
    return std::make_unique<store_type>(
      std::array<std::unique_ptr<in_memory_log_header_file>, 2> {{
        std::make_unique<in_memory_log_header_file>(false), std::make_unique<in_memory_log_header_file>(false)
      }}, raft::log::header {}, generation, 0);
  };
  auto store = make_store(1);
  unsigned completed = 0;
  std::function<void(boost::system::error_code)> next;
  next = [&](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    if (++completed < 1000) {
      store->async_update({completed, 0, 0}, next);
    }
  };
  store->async_update({0, 0, 0}, next);
  BOOST_CHECK_EQUAL(completed, 1000U);
  BOOST_CHECK_EQUAL(store->generation(), 1001U);
  auto exhausted = make_store(std::numeric_limits<uint64_t>::max());
  bool overflow = false;
  exhausted->async_update({}, [&](boost::system::error_code ec) {
    BOOST_CHECK(ec == boost::system::errc::value_too_large);
    overflow = true;
  });
  BOOST_CHECK(overflow);
}

BOOST_FIXTURE_TEST_CASE(HeaderSyncNotifiesProtocolQueueOnlyAfterDurability, HeaderStoreTestFixture)
{
  std::mutex mutex;
  raft::util::protocol_operation::queue_type queue;
  log_files_test<raft::asio::log_files_multi_thread_policy_metafunction> logs(
    mutex, queue, 0, false, std::move(store));
  bool completed = false;
  logs.sync_header(11, 3, 0, [&, token = std::make_unique<int>(42)](std::chrono::steady_clock::time_point) {
    BOOST_CHECK_EQUAL(*token, 42);
    BOOST_CHECK_EQUAL(synced(1).value.current_term, 11U);
    BOOST_CHECK_EQUAL(synced(1).value.voted_for, 3U);
    completed = true;
  });
  BOOST_CHECK(!files[1]->completion_);
  logs.thread_policy_dispatch();
  BOOST_REQUIRE(files[1]->completion_);
  files[1]->complete();
  BOOST_CHECK(queue.empty());
  files[1]->complete();
  BOOST_CHECK(!completed);
  BOOST_REQUIRE(!queue.empty());
  auto operation = &queue.front();
  queue.pop_front();
  operation->complete(this);
  BOOST_CHECK(completed);
  BOOST_CHECK(queue.empty());
}

template<typename _ThreadPolicy>
struct LogFilesTestFixture
{
  std::mutex op_queue_mutex;
  raft::util::protocol_operation::queue_type op_queue;  
  log_files_test<_ThreadPolicy> log_files;
  bool async;

  LogFilesTestFixture(bool _async)
    :
    log_files(op_queue_mutex, op_queue, 0, _async),
    async(_async)
  {
  }

  static bool is_multithread()
  {
    return std::is_same<_ThreadPolicy, raft::asio::log_files_multi_thread_policy_metafunction>::value;
  }

  void complete_protocol_operations()
  {
    while (!op_queue.empty()) {
      auto op = &op_queue.front();
      op_queue.pop_front();
      op->complete(this);
    }
  }

  void SingleRecordSyncTest(std::size_t record_size)
  {
    std::string rec(record_size, 'a');
    bool appended = false;
    log_files.append_record(std::make_pair(boost::asio::buffer(rec.data(), rec.size()), [](){}), 0,
      [&appended](boost::system::error_code ec) { BOOST_REQUIRE(!ec); appended = true; });
    log_files.thread_policy_dispatch();
    BOOST_CHECK(appended == !is_multithread());
    complete_protocol_operations();
    BOOST_CHECK(appended);
    BOOST_TEST(record_size+raft::leveldb::HEADER_SIZE == log_files.log_file().size());
    BOOST_TEST(0 == log_files.log_file().synced_data().size());
    log_files.handle_timer([](uint64_t idx){});
    if (async) {
      log_files.log_file().complete();
    }
    BOOST_TEST(record_size+raft::leveldb::HEADER_SIZE == log_files.log_file().size());
    BOOST_TEST(record_size+raft::leveldb::HEADER_SIZE == log_files.log_file().synced_data().size());
  }

  void DeferredAppendTest(bool fail)
  {
    log_files.log_file().defer_writes = true;
    const boost::system::error_code failure(EIO, boost::system::generic_category());
    bool released = false;
    bool appended = false;
    auto bytes = std::make_unique<std::string>(80, 'a');
    auto buffer = boost::asio::buffer(*bytes);
    raft::util::call_on_delete owner([bytes = std::move(bytes), &released]() { released = true; });
    log_files.append_record(std::make_pair(buffer, std::move(owner)), 0,
      [&, token = std::make_unique<int>(42)](boost::system::error_code ec) {
        BOOST_CHECK(ec == (fail ? failure : boost::system::error_code()));
        BOOST_CHECK(released);
        BOOST_CHECK_EQUAL(*token, 42);
        BOOST_CHECK(!appended);
        appended = true;
      });
    log_files.thread_policy_dispatch();
    BOOST_CHECK(!appended);
    BOOST_CHECK(!released);
    BOOST_CHECK_EQUAL(log_files.last_log_index_written(), 0U);
    bool synced = false;
    log_files.handle_timer([&](uint64_t) { synced = true; });
    BOOST_CHECK(!synced);
    if (fail) {
      log_files.log_file().write_error = failure;
    }
    unsigned steps = 0;
    while (log_files.log_file().write_pending()) {
      BOOST_REQUIRE(++steps < 10U);
      log_files.log_file().complete_write();
    }
    BOOST_CHECK(released);
    BOOST_CHECK(appended == !is_multithread());
    BOOST_CHECK_EQUAL(log_files.last_log_index_written(), fail ? 0U : 1U);
    complete_protocol_operations();
    BOOST_CHECK(appended);
    BOOST_CHECK(!synced);
    log_files.handle_timer([&](uint64_t index) {
      BOOST_CHECK_EQUAL(index, 1U);
      synced = true;
    });
    BOOST_CHECK(synced == !fail);
  }

  void DeferredTruncateSuffixTest(std::size_t record_size, std::size_t num_records)
  {
    // This test only makes sense async
    BOOST_TEST_REQUIRE(async);
    BOOST_TEST_REQUIRE(num_records > 0);
    std::string rec(record_size, 'a');
    for(std::size_t i=0; i<num_records; ++i) {
      log_files.append_record(std::make_pair(boost::asio::buffer(rec.data(), rec.size()), [](){}), i,
        [](boost::system::error_code ec) { BOOST_REQUIRE(!ec); });
      log_files.thread_policy_dispatch();
      complete_protocol_operations();
    }
    // TODO: Refine this check to handle multiple records
    BOOST_TEST(num_records*(record_size+raft::leveldb::HEADER_SIZE) == log_files.log_file().size());
    BOOST_TEST(0 == log_files.log_file().synced_data().size());
    bool synced=false;
    log_files.handle_timer([&synced, num_records](uint64_t idx){ synced = true; BOOST_TEST_REQUIRE(idx == num_records); });
    BOOST_TEST(!synced);
    BOOST_TEST(0 == log_files.log_file().synced_data().size());
    // Issue log truncation that should be queued up behind the sync
    bool truncated=false;
    log_files.truncate_suffix(num_records-1, [&truncated](std::chrono::steady_clock::time_point now) { truncated = true; });
    log_files.thread_policy_dispatch();
    BOOST_TEST(!truncated);
    log_files.log_file().complete();
    BOOST_TEST(synced);
    BOOST_TEST(!truncated);
    BOOST_TEST(num_records*(record_size+raft::leveldb::HEADER_SIZE) == log_files.log_file().size());
    BOOST_TEST(num_records*(record_size+raft::leveldb::HEADER_SIZE) == log_files.log_file().synced_data().size());
    log_files.log_file().complete();
    if (is_multithread()) {
      BOOST_TEST_REQUIRE(1 == op_queue.size());
      raft::util::protocol_operation * op = &op_queue.front();
      op_queue.pop_front();
      op->complete(this);
    } else {
      BOOST_TEST(0 == op_queue.size());
    }
    BOOST_TEST(synced);
    BOOST_TEST(truncated);
    BOOST_TEST((num_records-1)*(record_size+raft::leveldb::HEADER_SIZE) == log_files.log_file().size());
    BOOST_TEST((num_records-1)*(record_size+raft::leveldb::HEADER_SIZE) == log_files.log_file().synced_data().size());
  }
};

typedef boost::mpl::list<raft::asio::log_files_single_thread_policy_metafunction, raft::asio::log_files_multi_thread_policy_metafunction> test_types;

BOOST_AUTO_TEST_CASE(DeferredAppendResumesQueuedRecordsWithoutTimer)
{
  LogFilesTestFixture<raft::asio::log_files_multi_thread_policy_metafunction> t(false);
  t.log_files.log_file().defer_writes = true;
  const std::string payload(80, 'a');
  std::vector<uint64_t> completions;
  auto append = [&](uint64_t index) {
    t.log_files.append_record(
      std::make_pair(boost::asio::buffer(payload), [] {}), index,
      [&, index](boost::system::error_code ec) {
        BOOST_REQUIRE(!ec);
        completions.push_back(index);
      });
  };
  append(0);
  append(1);
  t.log_files.thread_policy_dispatch();
  // This request arrives after dispatch has already suspended.
  append(2);
  unsigned steps = 0;
  while (t.log_files.log_file().write_pending()) {
    BOOST_REQUIRE(++steps < 10U);
    t.log_files.log_file().complete_write();
  }
  BOOST_CHECK_EQUAL(t.log_files.last_log_index_written(), 3U);
  t.complete_protocol_operations();
  BOOST_CHECK(completions == std::vector<uint64_t>({0, 1, 2}));
}

BOOST_AUTO_TEST_CASE(InlineAppendDispatchDoesNotRecurse)
{
  LogFilesTestFixture<raft::asio::log_files_multi_thread_policy_metafunction> t(false);
  const std::string payload = "a";
  unsigned completions = 0;
  for (uint64_t index = 0; index != 20000; ++index) {
    t.log_files.append_record(
      std::make_pair(boost::asio::buffer(payload), [] {}), index,
      [&](boost::system::error_code ec) {
        BOOST_REQUIRE(!ec);
        ++completions;
      });
  }
  t.log_files.thread_policy_dispatch();
  BOOST_CHECK_EQUAL(t.log_files.last_log_index_written(), 20000U);
  t.complete_protocol_operations();
  BOOST_CHECK_EQUAL(completions, 20000U);
}

BOOST_AUTO_TEST_CASE(FailedAppendDoesNotResumeQueuedRecords)
{
  LogFilesTestFixture<raft::asio::log_files_multi_thread_policy_metafunction> t(false);
  t.log_files.log_file().defer_writes = true;
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  const std::string payload = "a";
  unsigned completions = 0;
  t.log_files.append_record(
    std::make_pair(boost::asio::buffer(payload), [] {}), 0,
    [&](boost::system::error_code ec) {
      BOOST_CHECK(ec == failure);
      ++completions;
    });
  t.log_files.append_record(
    std::make_pair(boost::asio::buffer(payload), [] {}), 1,
    [](boost::system::error_code) { BOOST_FAIL("Dispatch resumed after a failed append"); });
  t.log_files.thread_policy_dispatch();
  t.log_files.log_file().write_error = failure;
  t.log_files.log_file().complete_write();
  BOOST_CHECK(!t.log_files.log_file().write_pending());
  BOOST_CHECK_EQUAL(t.log_files.last_log_index_written(), 0U);
  t.complete_protocol_operations();
  BOOST_CHECK_EQUAL(completions, 1U);
}

BOOST_AUTO_TEST_CASE_TEMPLATE(AsioLogFilesSingleRecordSyncTest, _TestType, test_types)
{
  LogFilesTestFixture<_TestType> t(false);
  t.SingleRecordSyncTest(80);
}

BOOST_AUTO_TEST_CASE_TEMPLATE(AsioLogFilesSingleRecordSyncTestAsynchronous, _TestType, test_types)
{
  LogFilesTestFixture<_TestType> t(true);
  t.SingleRecordSyncTest(80);
}

BOOST_AUTO_TEST_CASE_TEMPLATE(AsioLogFilesDeferredAppendTest, _TestType, test_types)
{
  LogFilesTestFixture<_TestType> t(false);
  t.DeferredAppendTest(false);
}

BOOST_AUTO_TEST_CASE_TEMPLATE(AsioLogFilesDeferredAppendFailureTest, _TestType, test_types)
{
  LogFilesTestFixture<_TestType> t(false);
  t.DeferredAppendTest(true);
}

BOOST_AUTO_TEST_CASE_TEMPLATE(AsioLogFilesDeferredTruncateSuffixTest, _TestType, test_types)
{
  LogFilesTestFixture<_TestType> t(true);
  t.DeferredTruncateSuffixTest(80, 100);
}
