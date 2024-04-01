#define BOOST_TEST_MODULE RaftAsioBlockDeviceTests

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

struct RaftAsioBlockDeviceTestFixture
{
  typedef raft::test::sync_on_seal_file<basic_file_object<disk_io_service>> extent_type;
  struct block_device_type : raft::log::block_device<extent_type>
  {
    using base_type = raft::log::block_device<extent_type>;
    using base_type::base_type;
    using base_type::block;
  };
  boost::asio::io_service io_service_;
  std::unique_ptr<block_device_type> file_;
  boost::filesystem::path dir_;
  std::vector<boost::filesystem::path> path_;
  std::vector<int> fds_;
  std::map<int, std::size_t> fd_to_index_;
  std::size_t next_extent_;
  std::size_t blocks_per_extent_;
  typedef block_device_type::span_type span_type;

  // Extent Interface
  std::size_t blocks_per_extent()
  {
    return blocks_per_extent_;
  }
  
  extent_type create_extent()
  {
    path_.push_back(dir_ / (boost::format("test_file_%1%") % (next_extent_++)).str());
    int fd = open_file(path_.back());
    fds_.push_back(fd);
    fd_to_index_[fd] = path_.size()-1;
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

  void write(const std::string_view & str)
  {
    raft::test::write_result<span_type>([&](auto completion) {
      file_->write(reinterpret_cast<const uint8_t *>(str.data()), str.size(), blocks_per_extent_,
        [this] { return create_extent(); }, [](extent_type &) {}, std::move(completion));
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

  void truncate_prefix(uint64_t block_number)
  {
    bool truncated = false;
    auto deletor = [this] (extent_type && e) { this->delete_extent(std::move(e)); };
    auto touch = [this] (extent_type & ) { };
    file_->truncate_prefix(block_number, std::move(deletor), std::move(touch), [&truncated](boost::system::error_code ec){ truncated = true; });
    io_service_.reset();
    io_service_.run();
    BOOST_TEST(truncated);
  }

  void truncate_suffix(uint64_t len)
  {
    bool truncated = false;
    auto deletor = [this] (extent_type && e) { this->delete_extent(std::move(e)); };
    auto touch = [this] (extent_type & ) { };
    file_->truncate_suffix(len, std::move(deletor), std::move(touch), [&truncated](boost::system::error_code ec){ truncated = true; });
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
    std::regex e("^.*test_file_[0-9]+.*$");
    std::vector<basic_file_object<disk_io_service>> v;
    for(std::size_t i=0; i<path_.size(); ++i) {
      std::cmatch m;
      int fd = open_file(path_[i]);
      BOOST_TEST_REQUIRE (-1 != fd);
      fds_.push_back(fd);
      fd_to_index_[fd] = i;
      v.emplace_back(io_service_, fd);
    }
    file_ = std::make_unique<block_device_type>(v.begin(), v.end());
  }

  void close_file()
  {
    for(auto fd : fd_to_index_) {
      if (-1 != fd.first) {
        ::close(fd.first);
      }
    }
    file_.reset();
    fds_.clear();
    fd_to_index_.clear();
  }

  void close_and_reopen_file()
  {
    close_file();
    open_file();
  }

  RaftAsioBlockDeviceTestFixture(std::size_t next_extent=1, std::size_t blocks_per_extent=8*1024)
    :
    dir_(create_test_directory()),
    next_extent_(next_extent),
    blocks_per_extent_(blocks_per_extent)
  {
  }

  virtual ~RaftAsioBlockDeviceTestFixture()
  {
    close_file();
  }
};

struct RaftAsioEmptySingleFileBlockTestFixture : public RaftAsioBlockDeviceTestFixture
{
  RaftAsioEmptySingleFileBlockTestFixture()
  {
    path_.push_back(dir_ / "test_file_0");
    open_file();
  }
};

BOOST_FIXTURE_TEST_CASE(IntervalContainingKey, RaftAsioEmptySingleFileBlockTestFixture)
{
  std::map<uint32_t, uint32_t> tester = { { 1, 0 }, { 5, 1 }, { 10, 2}, { 20, 3 } };
  for(uint32_t i=0; i<= 30; ++i) {
    auto it = block_device_type::interval_containing_key(tester,i);
    auto interval = it != tester.end() ? it->second : std::numeric_limits<uint32_t>::max();
    if (i < 1) {
      BOOST_TEST(interval == std::numeric_limits<uint32_t>::max());
    } else if (i < 5) {
      BOOST_TEST(interval == 0U);
    } else if (i < 10) {
      BOOST_TEST(interval == 1U);
    } else if (i < 20) {
      BOOST_TEST(interval == 2U);
    } else {
      BOOST_TEST(interval == 3U);
    }
  }
}

BOOST_FIXTURE_TEST_CASE(CreateAndDestroy, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(read_all().empty());
}

BOOST_FIXTURE_TEST_CASE(NoAutoFlushWrite, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  std::string buf("This is not big enough to auto flush");
  write(buf);
  BOOST_TEST(1 == file_->num_blocks());
  sync();
  BOOST_TEST(read_all().empty());
}

BOOST_FIXTURE_TEST_CASE(AutoFlushWrite, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_TEST(0 == file_->num_blocks());
  std::string buf(block_device_type::BLOCK_SIZE(), 'a');
  write(buf);
  BOOST_TEST(1 == file_->num_blocks());
  sync();
  auto written = read_all();
  BOOST_TEST(buf == written);
}

BOOST_FIXTURE_TEST_CASE(AutoFlushMultiWrite, RaftAsioEmptySingleFileBlockTestFixture)
{
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  write(buf1);
  BOOST_TEST(1 == file_->num_blocks());
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  BOOST_TEST(read_all().empty());
  write(buf2);
  BOOST_TEST(2 == file_->num_blocks());
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  auto written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  write(buf1);
  BOOST_TEST(2 == file_->num_blocks());
  BOOST_TEST(0 == file_->block().size());
  sync();
  written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), buf2.size(), buf2, 0,  std::string::npos));
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, buf1.size()+buf2.size(), std::string::npos));
}

BOOST_FIXTURE_TEST_CASE(AutoFlushAndSyncMultiWrite, RaftAsioEmptySingleFileBlockTestFixture)
{
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  flush_and_sync();
  auto written = read_all();
  BOOST_TEST(buf1.size() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  write(buf2);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  write(buf1);
  BOOST_TEST(0 == file_->block().size());
  sync();
  written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), buf2.size(), buf2, 0,  std::string::npos));
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, buf1.size()+buf2.size(), std::string::npos));
}

BOOST_FIXTURE_TEST_CASE(CloseAndReopenPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  BOOST_REQUIRE(!!file_);
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  write(buf1);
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
  
  write(buf2);;
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  write(buf1);
  BOOST_TEST(0 == file_->block().size());
  sync();
  written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), buf2.size(), buf2, 0,  std::string::npos));
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, buf1.size()+buf2.size(), std::string::npos));
}

BOOST_FIXTURE_TEST_CASE(TruncateSingleInMemoryBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());  
  truncate_suffix(block_device_type::BLOCK_SIZE()/4);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/4 == file_->block().size());    
  flush_and_sync();
  auto written = read_all();
  BOOST_TEST(written.size() == block_device_type::BLOCK_SIZE()/4);
  BOOST_TEST(0 == written.compare(0, std::string::npos, buf1, 0, written.size()));
}

BOOST_FIXTURE_TEST_CASE(TruncateSingleOnDiskBlockNoPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  std::string buf(block_device_type::BLOCK_SIZE(), 'a');
  write(buf);
  BOOST_TEST(0 == file_->block().size());    
  sync();
  auto written = read_all();
  BOOST_TEST(buf == written);
  truncate_suffix(block_device_type::BLOCK_SIZE()/4);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/4 == file_->block().size());    
  written = read_all();
  BOOST_TEST(written.size() == block_device_type::BLOCK_SIZE()/4);
  BOOST_TEST(0 == written.compare(0, std::string::npos, buf, 0, written.size()));
}

BOOST_FIXTURE_TEST_CASE(TruncateSingleOnDiskBlockPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  std::string buf3(block_device_type::BLOCK_SIZE(), 'c');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  BOOST_TEST(read_all().empty());
  write(buf2);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  auto written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  // Truncate partial block and into on disk block
  truncate_suffix(block_device_type::BLOCK_SIZE()/2);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  // Append after truncation
  write(buf3);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf3, 0,  written.size() - buf1.size()));
  // Now truncate everything
  truncate_suffix(0);
  BOOST_TEST(0 == file_->block().size());
  written = read_all();
  BOOST_TEST(0 == written.size());
}

BOOST_FIXTURE_TEST_CASE(TruncateTwoOnDiskBlockPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  std::string buf3(block_device_type::BLOCK_SIZE(), 'c');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  BOOST_TEST(read_all().empty());
  write(buf2);
  write(buf3);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  auto written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), buf2.size(), buf2, 0,  buf2.size()));
  BOOST_TEST(0 == written.compare(buf1.size()+buf2.size(), std::string::npos, buf3, 0,  written.size() - buf1.size() - buf2.size()));

  // Truncate partial block and into second block
  truncate_suffix(3*(block_device_type::BLOCK_SIZE()/2));
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  written = read_all();
  BOOST_TEST(3*(block_device_type::BLOCK_SIZE()/2) == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  
  // Truncate to block boundary
  truncate_suffix(block_device_type::BLOCK_SIZE());
  BOOST_TEST(0 == file_->block().size());
  written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  
  truncate_suffix(block_device_type::BLOCK_SIZE()/4);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/4 == file_->block().size());    
  written = read_all();
  BOOST_TEST(written.size() == block_device_type::BLOCK_SIZE()/4);
  BOOST_TEST(0 == written.compare(0, std::string::npos, buf1, 0, written.size()));
}

BOOST_FIXTURE_TEST_CASE(TruncatePrefixSingleInMemoryBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  uint64_t block_number = file_->block_number_end();
  BOOST_TEST(block_number == file_->block_number_begin());
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());  
  BOOST_TEST(block_number+1 == file_->block_number_end());
  // Same as clear
  truncate_prefix(file_->block_number_end());
  BOOST_TEST(0 == file_->block().size());    
  BOOST_TEST(block_number+1 == file_->block_number_end());
  flush_and_sync();
  auto written = read_all();
  BOOST_TEST(written.size() == 0);
}

BOOST_FIXTURE_TEST_CASE(TruncatePrefixSingleOnDiskBlockNoPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  uint64_t block_number = file_->block_number_end();
  BOOST_TEST(block_number == file_->block_number_begin());
  std::string buf(block_device_type::BLOCK_SIZE(), 'a');
  write(buf);
  BOOST_TEST(0 == file_->block().size());    
  BOOST_TEST(block_number+1 == file_->block_number_end());
  sync();
  auto written = read_all();
  BOOST_TEST(buf == written);
  truncate_prefix(file_->block_number_end());
  BOOST_TEST(0 == file_->block().size());    
  BOOST_TEST(block_number+1 == file_->block_number_end());
  written = read_all();
  BOOST_TEST(written.size() == 0);
}

BOOST_FIXTURE_TEST_CASE(TruncatePrefixSingleOnDiskBlockPartialBlock, RaftAsioEmptySingleFileBlockTestFixture)
{
  uint64_t block_number = file_->block_number_end();
  std::string buf1(block_device_type::BLOCK_SIZE()/2, 'a');
  std::string buf2(block_device_type::BLOCK_SIZE(), 'b');
  std::string buf3(block_device_type::BLOCK_SIZE(), 'c');
  write(buf1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  BOOST_TEST(read_all().empty());
  write(buf2);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  auto written = read_all();
  BOOST_TEST(block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == written.compare(buf1.size(), std::string::npos, buf2, 0,  written.size() - buf1.size()));
  // TruncatePrefix partial block and into on disk block
  truncate_prefix(block_number);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(block_number == file_->block_number_begin());
  BOOST_TEST(block_number+2 == file_->block_number_end());

  // Append after truncation
  write(buf3);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  sync();
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(block_number == file_->block_number_begin());
  BOOST_TEST(block_number+3 == file_->block_number_end());
  written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == buf2.compare(0, std::string::npos, written, buf1.size(), buf2.size()));
  BOOST_TEST(0 == written.compare(buf1.size()+buf2.size(), std::string::npos, buf3, 0,  written.size() - buf1.size() - buf2.size()));
  
  truncate_prefix(block_number+1);
  BOOST_TEST(block_device_type::BLOCK_SIZE()/2 == file_->block().size());
  BOOST_TEST(block_number+1 == file_->block_number_begin());
  BOOST_TEST(block_number+3 == file_->block_number_end());
  written = read_all();
  BOOST_TEST(2*block_device_type::BLOCK_SIZE() == written.size());
  BOOST_TEST(0 == buf1.compare(0, std::string::npos, written, 0, buf1.size()));
  BOOST_TEST(0 == buf2.compare(0, std::string::npos, written, buf1.size(), buf2.size()));
  BOOST_TEST(0 == written.compare(buf1.size()+buf2.size(), std::string::npos, buf3, 0,  written.size() - buf1.size() - buf2.size()));
}

struct RaftAsioNonEmptyMultiFileBlockTestFixture : public RaftAsioBlockDeviceTestFixture
{
  static uint64_t write(int fd, uint64_t data, std::size_t sz)
  {
    BOOST_TEST_REQUIRE(0 == sz % sizeof(uint64_t));
    auto len = sz/sizeof(uint64_t);
    auto buf = new uint64_t [len];
    for(uint64_t i=0; i<len; ++i) {
      buf[i] = data+i;
    }
    auto written = ::write(fd, buf, sz);
    delete [] buf;
    BOOST_TEST_REQUIRE(written == sz);
    return data + len;
  }

  void check_data(std::size_t sz, uint64_t data=0)
  {
    auto str = read_all();
    BOOST_TEST_REQUIRE(sz <= str.size());
    BOOST_TEST_REQUIRE(0 == sz % sizeof(uint64_t));
    auto len = sz/sizeof(uint64_t);    
    auto buf = reinterpret_cast<const uint64_t *>(str.data());
    for(uint64_t i=0; i<len; ++i) {
      BOOST_TEST(buf[i] == data+i);
    }
  }

  void TruncateTest(uint64_t len)
  {
    BOOST_TEST_REQUIRE(file_->size() == 6*block_device_type::BLOCK_SIZE());
    BOOST_TEST_REQUIRE(file_->num_blocks() == 6);
    truncate_suffix(len);
    BOOST_TEST_REQUIRE(file_->size() == len);
    BOOST_TEST_REQUIRE(file_->num_blocks() == len/block_device_type::BLOCK_SIZE() + (len % block_device_type::BLOCK_SIZE() > 0 ? 1 : 0));
    check_data(len, 0);
  }
  
  RaftAsioNonEmptyMultiFileBlockTestFixture()
    :
    RaftAsioBlockDeviceTestFixture(4)    
  {
    path_.push_back(dir_ / "test_file1");
    path_.push_back(dir_ / "test_file2");
    path_.push_back(dir_ / "test_file3");
    uint64_t data=0;
    for(const auto & p : path_) {
      int fd = open_file(p);
      BOOST_TEST_REQUIRE(-1 != fd);
      data = write(fd, data, 2*block_device_type::BLOCK_SIZE());
      ::close(fd);
    }
    open_file();
  }
};

BOOST_FIXTURE_TEST_CASE(MultiFileNoPartialBlockSizes, RaftAsioNonEmptyMultiFileBlockTestFixture)
{
  BOOST_TEST(file_->size() == 6*block_device_type::BLOCK_SIZE());
  BOOST_TEST(file_->num_blocks() == 6);
  check_data(6*block_device_type::BLOCK_SIZE(), 0);
}

BOOST_FIXTURE_TEST_CASE(MultiFileNoPartialBlockTruncatePartialFinal, RaftAsioNonEmptyMultiFileBlockTestFixture)
{
  uint64_t len = 6*block_device_type::BLOCK_SIZE() - block_device_type::BLOCK_SIZE()/2;
  TruncateTest(len);
}

BOOST_FIXTURE_TEST_CASE(MultiFileNoPartialBlockTruncateFinalBlock, RaftAsioNonEmptyMultiFileBlockTestFixture)
{
  uint64_t len = 5*block_device_type::BLOCK_SIZE();
  TruncateTest(len);
}

BOOST_FIXTURE_TEST_CASE(MultiFileNoPartialBlockTruncatePartialFinalTwoBlocks, RaftAsioNonEmptyMultiFileBlockTestFixture)
{
  uint64_t len = 5*block_device_type::BLOCK_SIZE() - block_device_type::BLOCK_SIZE()/2;
  TruncateTest(len);
}

BOOST_FIXTURE_TEST_CASE(MultiFileNoPartialBlockTruncateFinalFile, RaftAsioNonEmptyMultiFileBlockTestFixture)
{
  uint64_t len = 4*block_device_type::BLOCK_SIZE();
  TruncateTest(len);
}

BOOST_FIXTURE_TEST_CASE(MultiFileNoPartialBlockTruncateFinalFileAndPartialSecondBlock, RaftAsioNonEmptyMultiFileBlockTestFixture)
{
  uint64_t len = 4*block_device_type::BLOCK_SIZE() - sizeof(uint64_t);
  TruncateTest(len);
}

BOOST_FIXTURE_TEST_CASE(MultiFileNoPartialBlockTruncateAlmostEverything, RaftAsioNonEmptyMultiFileBlockTestFixture)
{
  uint64_t len = sizeof(uint64_t);
  TruncateTest(len);
}

BOOST_FIXTURE_TEST_CASE(MultiFileNoPartialBlockTruncateAllFiles, RaftAsioNonEmptyMultiFileBlockTestFixture)
{
  uint64_t len = 0;
  TruncateTest(len);
}


struct RaftAsioAutoCreateFileTestFixture : public RaftAsioBlockDeviceTestFixture
{
  static uint64_t write(int fd, uint64_t data, std::size_t sz)
  {
    BOOST_TEST_REQUIRE(0 == sz % sizeof(uint64_t));
    auto len = sz/sizeof(uint64_t);
    auto buf = new uint64_t [len];
    for(uint64_t i=0; i<len; ++i) {
      buf[i] = data+i;
    }
    auto written = ::write(fd, buf, sz);
    delete [] buf;
    BOOST_TEST_REQUIRE(written == sz);
    return data + len;
  }

  uint64_t write(uint64_t data, std::size_t sz)
  {
    BOOST_TEST_REQUIRE(0 == sz % sizeof(uint64_t));
    auto len = sz/sizeof(uint64_t);
    std::vector<uint64_t> buf(len, 0);
    for(uint64_t i=0; i<len; ++i) {
      buf[i] = data+i;
    }
    raft::test::write_result<span_type>([&](auto completion) {
      file_->write(reinterpret_cast<const uint8_t *>(buf.data()), sz, blocks_per_extent_,
        [this] { return create_extent(); }, [](extent_type &) {}, std::move(completion));
    }, [this] { io_service_.reset(); io_service_.run(); });
    return data + len;
  }

  void check_data(std::size_t sz, uint64_t data=0)
  {
    auto str = read_all();
    BOOST_TEST_REQUIRE(sz <= str.size());
    BOOST_TEST_REQUIRE(0 == sz % sizeof(uint64_t));
    auto len = sz/sizeof(uint64_t);    
    auto buf = reinterpret_cast<const uint64_t *>(str.data());
    for(uint64_t i=0; i<len; ++i) {
      BOOST_TEST(buf[i] == data+i);
    }
  }
  
  RaftAsioAutoCreateFileTestFixture()
    :
    RaftAsioBlockDeviceTestFixture(2, 2)    
  {
    path_.push_back(dir_ / "test_file1");
    open_file();
  }
};

BOOST_FIXTURE_TEST_CASE(AddOneFile, RaftAsioAutoCreateFileTestFixture)
{
  auto before = next_extent_;
  uint64_t data = 0;
  data = this->write(data, 3*block_device_type::BLOCK_SIZE());
  BOOST_TEST(before+1 == next_extent_);
  sync();
  check_data(3*block_device_type::BLOCK_SIZE(), 0);
}

BOOST_FIXTURE_TEST_CASE(AddThreeFilesThenTruncatePrefix, RaftAsioAutoCreateFileTestFixture)
{
  auto block_number = file_->block_number_begin();
  BOOST_TEST_REQUIRE(1U == path_.size());
  BOOST_TEST_REQUIRE(1U == fds_.size());
  BOOST_TEST_REQUIRE(1U == fd_to_index_.size());
  auto before = next_extent_;
  uint64_t data = 0;
  data = this->write(data, 3*block_device_type::BLOCK_SIZE());
  BOOST_TEST(2U == path_.size());
  BOOST_TEST(2U == fds_.size());
  BOOST_TEST(2U == fd_to_index_.size());
  BOOST_TEST(before+1 == next_extent_);
  sync();
  check_data(3*block_device_type::BLOCK_SIZE(), 0);
  data = this->write(data, 2*block_device_type::BLOCK_SIZE());
  BOOST_TEST(3U == path_.size());
  BOOST_TEST(3U == fds_.size());
  BOOST_TEST(3U == fd_to_index_.size());
  BOOST_TEST(before+2 == next_extent_);
  sync();
  check_data(5*block_device_type::BLOCK_SIZE(), 0);
  data = this->write(data, 2*block_device_type::BLOCK_SIZE());
  BOOST_TEST(4U == path_.size());
  BOOST_TEST(4U == fds_.size());
  BOOST_TEST(4U == fd_to_index_.size());
  BOOST_TEST(before+3 == next_extent_);
  sync();
  check_data(7*block_device_type::BLOCK_SIZE(), 0);
  data = this->write(data, block_device_type::BLOCK_SIZE());
  BOOST_TEST(4U == path_.size());
  BOOST_TEST(4U == fds_.size());
  BOOST_TEST(4U == fd_to_index_.size());
  BOOST_TEST(before+3 == next_extent_);
  sync();
  check_data(8*block_device_type::BLOCK_SIZE(), 0);
  // Reset to start after the first write
  std::set<int> fds_to_truncate = { fds_[0] };
  truncate_prefix(block_number+3);
  // Check that first extent was deleted
  BOOST_TEST(3U == path_.size());
  BOOST_TEST(3U == fd_to_index_.size());
  for(auto fd : fds_to_truncate) {
    BOOST_CHECK(fd_to_index_.end() == fd_to_index_.find(fd));
  }
  // Reset to start at the last record
  fds_to_truncate = { fds_[0], fds_[1] };
  truncate_prefix(block_number+7);
  // Check that first two extents were deleted
  BOOST_TEST(1U == path_.size());
  BOOST_TEST(1U == fd_to_index_.size());
  for(auto fd : fds_to_truncate) {
    BOOST_CHECK(fd_to_index_.end() == fd_to_index_.find(fd));
  }
}
