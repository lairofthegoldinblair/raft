#define BOOST_TEST_MODULE RaftAsioRecordDeviceTests

#include <fstream>
#include <map>
#include <memory>
#include <regex>
#include <set>
#include <vector>

#include <boost/asio.hpp>
#include <boost/filesystem.hpp>
#include <boost/format.hpp>
#include <boost/lexical_cast.hpp>
#include <boost/log/core.hpp>
#include <boost/log/expressions.hpp>
#include <boost/log/trivial.hpp>
#include <boost/log/sinks/text_file_backend.hpp>
#include <boost/mpl/list.hpp>

#include "asio/basic_file_object.hh"
#include "asio/disk_io_service.hh"
#include "log/block_device.hh"
#include "leveldb_log.hh"
#include "write_test_utilities.hh"

#include <boost/test/unit_test.hpp>

struct log_init
{
  log_init()
  {
    boost::log::core::get()->set_filter(boost::log::trivial::severity >= boost::log::trivial::trace);
  }    
};

static log_init _log_init_;

struct RaftAsioWritableFileTestFixture
{
  typedef raft::test::sync_on_seal_file<basic_file_object<disk_io_service>> extent_type;
  struct block_device_type : raft::log::writable_file<RaftAsioWritableFileTestFixture>
  {
    using base_type = raft::log::writable_file<RaftAsioWritableFileTestFixture>;
    using base_type::base_type;
    using base_type::block;
  };
  boost::asio::io_service io_service_;
  std::unique_ptr<block_device_type> file_;
  boost::filesystem::path dir_;
  std::vector<boost::filesystem::path> path_;
  std::vector<int> fds_;
  std::map<int, std::size_t> fd_to_index_;
  std::map<int, std::pair<uint64_t, uint64_t>> fd_to_index_range_;
  std::size_t next_extent_;
  std::size_t blocks_per_extent_;
  typedef block_device_type::span_type span_type;
  // The index of the first record in the block device
  uint64_t start_index_ = 0;
  // The number of the block in which record number start_index_+i begins is 
  // placed in record_to_first_block_[i]
  boost::circular_buffer<std::size_t> record_to_first_block_;  

  // Extent Interface
  std::size_t blocks_per_extent()
  {
    return blocks_per_extent_;
  }
  
  extent_type create_extent(uint64_t log_index)
  {
    path_.push_back(dir_ / (boost::format("test_file_%1%_%2%") % (next_extent_++) % log_index).str());
    int fd = open_file(path_.back());
    fds_.push_back(fd);
    fd_to_index_[fd] = path_.size()-1;
    fd_to_index_range_[fd] = std::pair<uint64_t, uint64_t>(log_index, log_index);
    return extent_type(io_service_, fd);
  }

  void delete_extent(basic_file_object<disk_io_service> && f)
  {
    int fd = f.native_handle();
    BOOST_REQUIRE(fd_to_index_.end() != fd_to_index_.find(f.native_handle()));
    auto idx = fd_to_index_.find(fd)->second;
    // Should only delete the first or last path
    BOOST_TEST_REQUIRE((path_.size() == idx+1 || 0 == idx));
    ::close(fd);
    boost::filesystem::remove(path_[idx]);
    fd_to_index_.erase(fd);
    fd_to_index_range_.erase(fd);
    if (0 == idx) {
      path_.erase(path_.begin());
      fds_.erase(fds_.begin());
      for(auto & f : fd_to_index_) {
        f.second -= 1;
      }
    } else {
      path_.resize(path_.size()-1);
      fds_.resize(fds_.size()-1);
    }
  }

  void write(basic_file_object<disk_io_service> & f, uint64_t log_index)
  {
    int fd = f.native_handle();
    auto it = fd_to_index_range_.find(fd);
    BOOST_ASSERT(it != fd_to_index_range_.end());
    BOOST_ASSERT(it->second.first <= log_index);
    BOOST_ASSERT(it->second.second <= log_index);
    it->second.second = log_index;
  }
  
  void unwrite(basic_file_object<disk_io_service> & f, uint64_t log_index)
  {
    int fd = f.native_handle();
    auto it = fd_to_index_range_.find(fd);
    BOOST_ASSERT(it != fd_to_index_range_.end());
    BOOST_ASSERT(it->second.first <= log_index);
    BOOST_ASSERT(it->second.second >= log_index);
    it->second.second = log_index;
  }
  
  static void create_test_directory(boost::filesystem::path & dir)
  {
    int ret = ::mkdir(dir.c_str(), S_IRUSR | S_IWUSR | S_IXUSR);
    if (-1 == ret) {
      throw std::runtime_error((boost::format("Failed to create test directory %1%") % dir).str());
    }
  }

  static boost::filesystem::path create_test_directory()
  {
    boost::filesystem::path dir(::getenv("HOME"));
    dir /= "tmp";
    if (!boost::filesystem::exists(dir)) {
      create_test_directory(dir);
    }
    dir /= "raft_asio_writable_file_unit_test";
    if (boost::filesystem::exists(dir)) {
      boost::filesystem::remove_all(dir);
    }
    create_test_directory(dir);
    return dir;
  }
  
  std::string read_all()
  {
    std::stringstream sstr;
    std::ostreambuf_iterator<char> oit(sstr);
    for(const auto & p : path_) {
      std::ifstream f(p.c_str());
      oit = std::copy(std::istreambuf_iterator<char>(f),
                      std::istreambuf_iterator<char>(),
                      oit);
    }
    return sstr.str();
  }

  void write(const std::string_view & str, uint64_t log_index)
  {
    raft::test::write_result<span_type>([&](auto completion) {
      file_->write(reinterpret_cast<const uint8_t *>(str.data()), str.size(), log_index, std::move(completion));
    }, [this] { io_service_.reset(); io_service_.run(); });
  }

  void sync()
  {
    bool synced = false;
    file_->sync([&synced](boost::system::error_code ec){ synced = true; });
    io_service_.reset();
    io_service_.run();
    BOOST_TEST(synced);
  }

  void flush_and_sync()
  {
    bool synced = false;
    file_->flush_and_sync([&synced](boost::system::error_code ec){ synced = true; });
    io_service_.reset();
    io_service_.run();
    BOOST_TEST(synced);
  }

  void truncate_prefix(uint64_t idx)
  {
    bool truncated = false;
    file_->truncate_prefix(idx, [&truncated](boost::system::error_code ec){ truncated = true; });
    io_service_.reset();
    io_service_.run();
    BOOST_TEST(truncated);
  }

  void truncate_suffix(uint64_t idx, uint64_t len)
  {
    bool truncated = false;
    file_->truncate_suffix(idx, len, [&truncated](boost::system::error_code ec){ truncated = true; });
    io_service_.reset();
    io_service_.run();
    BOOST_TEST(truncated);
  }

  int open_file(const boost::filesystem::path & p)
  {
    return ::open(p.c_str(), O_CREAT | O_RDWR, S_IRUSR | S_IWUSR);
  }
  
  void open_file()
  {
    std::regex e("^.*test_file_([0-9]+)_([0-9]+).*$");
    std::vector<basic_file_object<disk_io_service>> v;
    for(std::size_t i=0; i<path_.size(); ++i) {
      std::cmatch m;
      uint64_t log_index=0;
      if (std::regex_match(path_[i].c_str(), m, e) && m.size()>2) {
        log_index = boost::lexical_cast<uint64_t>(std::string(m[2].first, m[2].second));
      }      
      int fd = open_file(path_[i]);
      BOOST_TEST_REQUIRE (-1 != fd);
      fds_.push_back(fd);
      fd_to_index_[fd] = i;
      fd_to_index_range_[fd] = std::make_pair(log_index, log_index);
      v.emplace_back(io_service_, fd);
    }
    file_ = std::make_unique<block_device_type>(*this, v.begin(), v.end(), start_index_, std::move(record_to_first_block_));
    record_to_first_block_.clear();
  }

  void close_file()
  {
    for(auto fd : fd_to_index_) {
      if (-1 != fd.first) {
        ::close(fd.first);
      }
    }
    start_index_ = file_->index_begin();
    record_to_first_block_ = file_->record_to_first_block();
    file_.reset();
    fds_.clear();
    fd_to_index_.clear();
    fd_to_index_range_.clear();
  }

  void close_and_reopen_file()
  {
    close_file();
    open_file();
  }

  RaftAsioWritableFileTestFixture(std::size_t next_extent=1, std::size_t blocks_per_extent=8*1024)
    :
    dir_(create_test_directory()),
    next_extent_(next_extent),
    blocks_per_extent_(blocks_per_extent)
  {
  }

  virtual ~RaftAsioWritableFileTestFixture()
  {
    // Finish any outstanding disk IO
    io_service_.run();
    close_file();
  }
};

struct RaftAsioEmptySingleFileBlockTestFixture : public RaftAsioWritableFileTestFixture
{
  RaftAsioEmptySingleFileBlockTestFixture()
  {
    path_.push_back(dir_ / "test_file_0_0");
    open_file();
  }
};

BOOST_FIXTURE_TEST_CASE(CreateAndDestroy, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(read_all().empty());
}

BOOST_FIXTURE_TEST_CASE(SingleWriteTest, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  uint64_t log_index = file_->index_end();
  std::string buf("This is not big enough to auto flush");
  write(buf, log_index++);
  BOOST_TEST(1 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  sync();
  BOOST_TEST(read_all().empty());
}

BOOST_FIXTURE_TEST_CASE(QueuedRecordReplacementPreservesFramingAndIndex,
                        RaftAsioEmptySingleFileBlockTestFixture)
{
  blocks_per_extent_ = 1;
  const std::size_t block_size = block_device_type::BLOCK_SIZE();
  raft::leveldb::log_writer<block_device_type> writer(*file_);
  const std::string retained(block_size/3, 'a');
  const std::string discarded(2*block_size, 'o');
  raft::test::append_record_inline(writer, reinterpret_cast<const uint8_t *>(retained.data()), retained.size(), 0);
  raft::test::write_result<span_type>([&](auto completion) {
    writer.append_record(reinterpret_cast<const uint8_t *>(discarded.data()), discarded.size(), 1,
                         std::move(completion));
  }, [this] { io_service_.reset(); io_service_.run(); });
  bool truncated = false;
  file_->truncate_suffix(1, retained.size() + raft::leveldb::HEADER_SIZE, [&truncated](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    truncated = true;
  });
  std::string replacement(block_size + 137, 'b');
  bool appended = false;
  writer.append_record(reinterpret_cast<const uint8_t *>(replacement.data()), replacement.size(), 1,
    [&](boost::system::error_code ec, block_device_type::span_type) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK(truncated);
      appended = true;
    });
  BOOST_CHECK(!appended);
  io_service_.reset();
  io_service_.run();
  BOOST_CHECK(appended);
  replacement.assign(replacement.size(), 'x');
  BOOST_TEST(file_->index_end() == 2U);
  BOOST_REQUIRE_EQUAL(file_->record_to_first_block().size(), 2U);
  BOOST_TEST(file_->record_to_first_block()[0] == 0U);
  BOOST_TEST(file_->record_to_first_block()[1] == 0U);
  bool invalid_suffix = false;
  file_->truncate_suffix(1, file_->size() + 1,
    [&invalid_suffix](boost::system::error_code ec) {
      BOOST_TEST(ec == boost::system::error_code(EINVAL, boost::system::generic_category()));
      invalid_suffix = true;
    });
  BOOST_CHECK(invalid_suffix);
  BOOST_TEST(file_->index_begin() == 0U);
  BOOST_TEST(file_->index_end() == 2U);
  std::vector<std::vector<uint8_t>> accepted_blocks(
    file_->num_blocks(), std::vector<uint8_t>(block_size));
  std::vector<std::size_t> accepted_sizes(accepted_blocks.size());
  unsigned reads = 0;
  for (std::size_t i = 0; i < accepted_blocks.size(); ++i) {
    file_->read_block(i, boost::asio::buffer(accepted_blocks[i]),
      [i, &accepted_sizes, &reads](boost::system::error_code ec, std::size_t bytes) {
        BOOST_REQUIRE(!ec);
        accepted_sizes[i] = bytes;
        ++reads;
      });
  }
  bool synced = false;
  file_->flush_and_sync([&truncated, &synced](boost::system::error_code ec) {
    BOOST_REQUIRE(!ec);
    BOOST_CHECK(truncated);
    synced = true;
  });
  io_service_.reset();
  io_service_.run();
  BOOST_CHECK(synced);
  const auto encoded = read_all();
  BOOST_TEST(reads == accepted_blocks.size());
  std::string accepted;
  for (std::size_t i = 0; i < accepted_blocks.size(); ++i) {
    accepted.append(reinterpret_cast<const char *>(accepted_blocks[i].data()), accepted_sizes[i]);
  }
  BOOST_TEST(accepted == encoded);
  raft::leveldb::record_reader reader;
  std::vector<std::string> records;
  for (std::size_t offset = 0; offset < encoded.size(); offset += block_size) {
    reader.write_block(raft::slice(reinterpret_cast<const uint8_t *>(encoded.data()) + offset,
                                  (std::min)(block_size, encoded.size() - offset)));
    reader.run_all_enabled();
    while (reader.can_read_record()) {
      auto record = reader.read_record();
      std::string bytes;
      for (auto & fragment : record) {
        bytes.append(raft::slice::buffer_cast<const char *>(fragment.fragment()),
                     fragment.fragment().size());
      }
      records.push_back(std::move(bytes));
    }
  }
  BOOST_REQUIRE_EQUAL(records.size(), 2U);
  BOOST_TEST(records[0] == retained);
  BOOST_TEST(records[1] == std::string(block_size + 137, 'b'));
  close_and_reopen_file();
  BOOST_TEST(read_all() == encoded);
  BOOST_TEST(file_->record_to_first_block()[1] == 0U);
}

BOOST_FIXTURE_TEST_CASE(QueuedPrefixAndClearPreserveRecordIndexAndReplacementBytes,
                        RaftAsioEmptySingleFileBlockTestFixture)
{
  blocks_per_extent_ = 1;
  const std::size_t block_size = block_device_type::BLOCK_SIZE();
  write(std::string(block_size, 'a'), 0);
  write(std::string(block_size, 'b'), 1);
  write(std::string(block_size, 'c'), 2);
  std::vector<unsigned> completions;
  auto done = [&completions](unsigned id) {
    return [&completions, id](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      completions.push_back(id);
    };
  };
  file_->flush_and_sync(done(1));
  file_->truncate_prefix(1, done(2));
  BOOST_TEST(file_->index_begin() == 0U);
  io_service_.reset();
  io_service_.run();
  BOOST_REQUIRE_EQUAL(completions.size(), 2U);
  BOOST_CHECK((completions == std::vector<unsigned>({1, 2}) ||
               completions == std::vector<unsigned>({2, 1})));
  BOOST_TEST(file_->index_begin() == 1U);
  BOOST_TEST(file_->index_end() == 3U);
  BOOST_TEST(file_->block_number_begin() == 1U);
  BOOST_TEST(file_->size() == 2*block_size);
  file_->truncate_suffix(2, block_size, done(3));
  const std::string tail(block_size/2, 'd');
  bool appended = false;
  file_->write(reinterpret_cast<const uint8_t *>(tail.data()), tail.size(), 2,
    [&](boost::system::error_code ec, block_device_type::span_type) {
      BOOST_REQUIRE(!ec);
      appended = true;
    });
  file_->flush_and_sync(done(4));
  io_service_.reset();
  io_service_.run();
  BOOST_CHECK(appended);
  BOOST_REQUIRE_EQUAL(file_->record_to_first_block().size(), 2U);
  BOOST_TEST(file_->record_to_first_block()[0] == 1U);
  BOOST_TEST(file_->record_to_first_block()[1] == 2U);
  file_->truncate_prefix(3, done(5));
  io_service_.reset();
  io_service_.run();
  BOOST_TEST(file_->index_begin() == 3U);
  BOOST_TEST(file_->index_end() == 3U);
  BOOST_TEST(file_->size() == 0U);
  BOOST_TEST(file_->block_number_begin() == 3U);
  write("replacement", 3);
  BOOST_REQUIRE_EQUAL(file_->record_to_first_block().size(), 1U);
  BOOST_TEST(file_->record_to_first_block()[0] == 3U);
  std::vector<uint8_t> buffer(block_size);
  bool read = false;
  file_->read_block(3, boost::asio::buffer(buffer),
    [&buffer, &read](boost::system::error_code ec, std::size_t bytes) {
      BOOST_REQUIRE(!ec);
      BOOST_TEST(bytes == 11U);
      BOOST_TEST(std::string(buffer.begin(), buffer.begin() + bytes) == "replacement");
      read = true;
    });
  file_->flush_and_sync(done(6));
  io_service_.reset();
  io_service_.run();
  BOOST_CHECK(read);
  BOOST_REQUIRE_EQUAL(completions.size(), 6U);
  for (std::size_t i = 2; i < completions.size(); ++i) {
    BOOST_TEST(completions[i] == i + 1);
  }
  BOOST_TEST(file_->index_begin() == 3U);
  BOOST_TEST(file_->index_end() == 4U);
  BOOST_TEST(read_all() == "replacement");
}

BOOST_FIXTURE_TEST_CASE(PendingPrefixesPreserveIndexesOfConcurrentTailAppends,
                        RaftAsioEmptySingleFileBlockTestFixture)
{
  blocks_per_extent_ = 1;
  const auto block = block_device_type::BLOCK_SIZE();
  write(std::string(block, 'a'), 0);
  write(std::string(block, 'b'), 1);
  write(std::string(block/2, 'c'), 2);
  std::vector<uint8_t> buffer(block);
  file_->read_block(0, boost::asio::buffer(buffer),
    [](boost::system::error_code ec, std::size_t) { BOOST_REQUIRE(!ec); });
  std::vector<unsigned> reclaimed;
  for (uint64_t index : {1U, 2U}) {
    file_->truncate_prefix(index, [&, index](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK_EQUAL(file_->index_begin(), index);
      reclaimed.push_back(index);
    });
  }
  // Both prefix operations wait for disk I/O, but a tail append is accepted.
  BOOST_CHECK(reclaimed.empty());
  write(std::string(block/2, 'd'), 3);
  BOOST_CHECK_EQUAL(file_->index_end(), 4U);
  file_->flush_and_sync([](boost::system::error_code ec) { BOOST_REQUIRE(!ec); });
  io_service_.reset();
  io_service_.run();
  BOOST_CHECK(reclaimed == std::vector<unsigned>({1, 2}));
  BOOST_CHECK_EQUAL(file_->index_begin(), 2U);
  BOOST_CHECK_EQUAL(file_->index_end(), 4U);
  BOOST_REQUIRE_EQUAL(file_->record_to_first_block().size(), 2U);
  BOOST_CHECK_EQUAL(file_->record_to_first_block()[0], 2U);
  BOOST_CHECK_EQUAL(file_->record_to_first_block()[1], 2U);
  BOOST_CHECK_EQUAL(read_all(), std::string(block/2, 'c') + std::string(block/2, 'd'));
}

BOOST_FIXTURE_TEST_CASE(MultiWriteTest, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  uint64_t log_index = file_->index_end();
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  write(buf1, log_index++);
  BOOST_TEST(1 == file_->num_blocks());
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  write(buf2, log_index++);
  BOOST_TEST(2 == file_->num_blocks());
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(file_->index_begin() + 2 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(2 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-2]);
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  write(buf1, log_index++);
  BOOST_TEST(2 == file_->num_blocks());
  BOOST_TEST(0 == file_->block().size());
  BOOST_TEST(file_->index_begin() + 3 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(3 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-3]);
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-2]);
  BOOST_TEST(file_->block_number_begin() + 1 == file_->record_to_first_block()[log_index-1]);
}

BOOST_FIXTURE_TEST_CASE(CloseAndReopenPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_REQUIRE(!!file_);
  uint64_t log_index = file_->index_end();
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  write(buf1, log_index++);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  flush_and_sync();
  auto written = read_all();
  BOOST_TEST(buf1.size() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));

  close_and_reopen_file();
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  written = read_all();
  BOOST_TEST(buf1.size() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  
  write(buf2, log_index++);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  write(buf1, log_index++);
  BOOST_TEST(0 == file_->block().size());
  sync();
  written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), buf2.size(), buf2, 0,  std::string::npos));
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, buf1.size()+buf2.size(), std::string::npos));
}

BOOST_FIXTURE_TEST_CASE(TruncateSingleRecordSuffixSinglePartialInMemoryBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  uint64_t log_index = file_->index_end();
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  write(buf1, log_index++);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());  
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  --log_index;
  truncate_suffix(log_index, 0);
  BOOST_TEST(0 == file_->block().size());    
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  flush_and_sync();
  auto written = read_all();
  BOOST_TEST(written.size() == 0);
}

BOOST_FIXTURE_TEST_CASE(TruncateSingleRecordSuffixSingleOnDiskBlockNoPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  uint64_t log_index = file_->index_end();
  std::string buf(block_device_type::BLOCK_SIZE(), 'a');
  write(buf, log_index++);
  BOOST_TEST(0 == file_->block().size());    
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  sync();
  auto written = read_all();
  BOOST_TEST(buf == written);
  --log_index;
  truncate_suffix(log_index, 0);
  BOOST_TEST(0 == file_->block().size());    
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  written = read_all();
  BOOST_TEST(written.size() == 0);
}

BOOST_FIXTURE_TEST_CASE(TruncateTwoRecordSuffixSingleOnDiskBlockNoPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  uint64_t log_index = file_->index_end();
  std::string buf(block_device_type::BLOCK_SIZE()/2, 'a');
  write(buf, log_index++);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());    
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  write(buf, log_index++);
  BOOST_TEST(0 == file_->block().size());    
  BOOST_TEST(file_->index_begin() + 2 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(2 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-2]);
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  sync();
  --log_index;
  truncate_suffix(log_index, block_device_type::BLOCK_SIZE()/2);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());    
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  auto written = read_all();
  BOOST_TEST(written == buf);
}

BOOST_FIXTURE_TEST_CASE(TruncateSingleOnDiskBlockPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  uint64_t log_index = file_->index_end();
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  std::string buf3(block_device_type::BLOCK_SIZE(), 'c');
  write(buf1, log_index++);
  BOOST_TEST(1 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  BOOST_TEST(read_all().empty());
  write(buf2, log_index++);
  BOOST_TEST(2 == file_->num_blocks());
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(file_->index_begin() + 2 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(2 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-2]);
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  sync();
  auto written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  // Truncate partial block and into on disk block
  log_index--;
  truncate_suffix(log_index, block_device_type::BLOCK_SIZE()/2);
  BOOST_TEST(1 == file_->num_blocks());
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  // Append after truncation
  write(buf3, log_index++);
  BOOST_TEST(2 == file_->num_blocks());
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(file_->index_begin() + 2 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(2 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-2]);
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  sync();
  written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf3, 0,  written.size() - buf1.size()));
}

BOOST_FIXTURE_TEST_CASE(TruncateTwoOnDiskBlockPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  uint64_t log_index = file_->index_end();
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  std::string buf3(block_device_type::BLOCK_SIZE(), 'c');
  write(buf1, log_index++);
  BOOST_TEST(1 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  BOOST_TEST(read_all().empty());
  write(buf2, log_index++);
  write(buf3, log_index++);
  BOOST_TEST(3 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() + 3 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(3 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-3]);
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-2]);
  BOOST_TEST(file_->block_number_begin() + 1 == file_->record_to_first_block()[log_index-1]);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  auto written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), buf2.size(), buf2, 0,  buf2.size()));
  BOOST_TEST(0 == written.compare(buf1.size()+buf2.size(), std::string::npos, buf3, 0,  written.size() - buf1.size() - buf2.size()));

  // Truncate third record
  log_index--;
  truncate_suffix(log_index, 3*(block_device_type::BLOCK_SIZE()/2));
  BOOST_TEST(2 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() + 2 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(2 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-2]);
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  written = read_all();
  BOOST_TEST(3*(block_device_type::BLOCK_SIZE()/2) == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  
  // Truncate second record
  log_index--;
  truncate_suffix(log_index, block_device_type::BLOCK_SIZE()/2);
  BOOST_TEST(1 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));

  // Truncate first record
  log_index--;
  truncate_suffix(log_index, 0);
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  BOOST_TEST(0 == file_->block().size());    
  written = read_all();
  BOOST_TEST(written.size() == 0);
}

BOOST_FIXTURE_TEST_CASE(TruncateSingleRecordPrefixSingleInMemoryBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  uint64_t block_number = file_->block_number_end();
  BOOST_TEST(block_number == file_->block_number_begin());
  uint64_t log_index = file_->index_end();
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  write(buf1, log_index++);
  BOOST_TEST(1 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(block_number+1 == file_->block_number_end());
  // This will clear the block device and delete extents because otherwise
  // record metadata has to be fixed up.
  truncate_prefix(log_index);
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(log_index == file_->index_begin());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  BOOST_TEST(0 == file_->block().size());    
  BOOST_TEST(block_number+1 == file_->block_number_end());
  flush_and_sync();
  auto written = read_all();
  BOOST_TEST(written.size() == 0);
}

BOOST_FIXTURE_TEST_CASE(TruncateSingleRecordPrefixSingleOnDiskBlockNoPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  uint64_t block_number = file_->block_number_end();
  BOOST_TEST(block_number == file_->block_number_begin());
  uint64_t log_index = file_->index_end();
  std::string buf(block_device_type::BLOCK_SIZE(), 'a');
  write(buf, log_index++);
  BOOST_TEST(1 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  BOOST_TEST(0 == file_->block().size());
  BOOST_TEST(block_number+1 == file_->block_number_end());
  sync();
  auto written = read_all();
  BOOST_TEST(buf == written);
  truncate_prefix(log_index);
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(log_index == file_->index_begin());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  BOOST_TEST(0 == file_->block().size());    
  BOOST_TEST(block_number+1 == file_->block_number_end());
  written = read_all();
  BOOST_TEST(written.size() == 0);
}

BOOST_FIXTURE_TEST_CASE(TruncatePrefixSingleOnDiskBlockPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() == file_->index_end());
  BOOST_TEST(0 == file_->record_to_first_block().size());
  uint64_t block_number = file_->block_number_end();
  uint64_t start_log_index = file_->index_end();
  uint64_t log_index = start_log_index;
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  std::string buf3(block_device_type::BLOCK_SIZE(), 'c');
  write(buf1, log_index++);
  BOOST_TEST(1 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[log_index-1]);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(block_number+1 == file_->block_number_end());
  sync();
  BOOST_TEST(read_all().empty());
  write(buf2, log_index++);
  BOOST_TEST(2 == file_->num_blocks());
  BOOST_TEST(file_->index_begin() + 2 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(2 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[0]);
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[1]);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(block_number+2 == file_->block_number_end());
  sync();
  auto written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  // TruncatePrefix partial block and into on disk block
  truncate_prefix(start_log_index+1);
  BOOST_TEST(start_log_index+1 == file_->index_begin());
  BOOST_TEST(file_->index_begin() + 1 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[0]);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(block_number == file_->block_number_begin());
  BOOST_TEST(block_number+2 == file_->block_number_end());

  // Append after truncation
  write(buf3, log_index++);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  BOOST_TEST(start_log_index+1 == file_->index_begin());
  BOOST_TEST(file_->index_begin() + 2 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(2 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[0]);
  BOOST_TEST(file_->block_number_begin() + 1 == file_->record_to_first_block()[1]);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(block_number == file_->block_number_begin());
  BOOST_TEST(block_number+3 == file_->block_number_end());
  written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == buf2.compare(0, std::string::npos, written, buf1.size(), buf2.size()));
  BOOST_TEST(0 == written.compare(buf1.size()+buf2.size(), std::string::npos, buf3, 0,  written.size() - buf1.size() - buf2.size()));
  
  truncate_prefix(start_log_index+2);
  BOOST_TEST(start_log_index+2 == file_->index_begin());
  BOOST_TEST(start_log_index+3 == file_->index_end());
  BOOST_TEST(log_index == file_->index_end());
  BOOST_TEST(1 == file_->record_to_first_block().size());
  BOOST_TEST(file_->block_number_begin() == file_->record_to_first_block()[0]);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(block_number+1 == file_->block_number_begin());
  BOOST_TEST(block_number+3 == file_->block_number_end());
  written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == buf2.compare(0, std::string::npos, written, buf1.size(), buf2.size()));
  BOOST_TEST(0 == written.compare(buf1.size()+buf2.size(), std::string::npos, buf3, 0,  written.size() - buf1.size() - buf2.size()));
}
