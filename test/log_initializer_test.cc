#define BOOST_TEST_MODULE RaftInitializerLogTests

#include <fstream>

#include "test_utilities.hh"
#include "write_test_utilities.hh"

#include "asio/asio_server.hh"
#include "asio/basic_file_object.hh"
#include "asio/disk_io_service.hh"

#include <boost/log/core.hpp>
#include <boost/log/expressions.hpp>
#include <boost/log/trivial.hpp>
#include <boost/log/sinks/text_file_backend.hpp>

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

template<typename IntType>
bool check_buffer_contents(const raft::slice & s, IntType val)
{
  auto buf = raft::slice::buffer_cast<const uint8_t *>(s);
  for(std::size_t i=0; i<s.size(); ++i) {
    uint8_t cmpVal = static_cast<uint8_t>(val+i);
    if (cmpVal != buf[i]) {
      return false;
    }
  }
  return true;
}

struct RaftLogInitializerTestFixture
{  
  boost::asio::io_service ios;
  boost::asio::deadline_timer timer;
  raft::asio::multi_thread_policy policy;
  std::unique_ptr<raft::asio::log_files> logs;
  boost::filesystem::path log_initializer_test_dir;
  uint64_t total_num_records;
  uint64_t index_synced;
  uint64_t blocks_per_extent;
  std::atomic<bool> shutdown;


  static boost::filesystem::path find_log_file_by_id(std::size_t id)
  {
    std::regex e((boost::format("^.*log_%1%_[0-9]+_[0-9]+\\.bin$") % id).str());
    boost::system::error_code ec;
    boost::filesystem::directory_iterator it ("./log_initializer_tests", ec);
    BOOST_REQUIRE(!ec);
    for( ; it != boost::filesystem::directory_iterator(); ++it) {
      std::cmatch m;
      if (std::regex_match(it->path().c_str(), m, e)) {
        return it->path();
      }
    }
    return boost::filesystem::path();
  }

  void on_timer(boost::system::error_code ec)
  {
    // Kick off log sync
    logs->handle_timer([this](uint64_t idx) { index_synced = idx; });
    if (!ec && !shutdown.load()) {
      timer.async_wait([this](boost::system::error_code ec) {
        this->on_timer(ec);
      });
    }
  }
  
  RaftLogInitializerTestFixture()
    :
    policy(0),
    timer(ios),
    log_initializer_test_dir("./log_initializer_tests"),
    total_num_records(0),
    index_synced(0),
    blocks_per_extent(100),
    shutdown(false)
  {
    boost::system::error_code ec;
    boost::filesystem::remove_all(log_initializer_test_dir, ec);
    boost::filesystem::create_directory(log_initializer_test_dir, ec);
    raft::asio::log_directory directory(ios, log_initializer_test_dir);
    auto header = raft::asio::open_log_header_store(ios, log_initializer_test_dir, directory);
  }

  ~RaftLogInitializerTestFixture()
  {
    boost::system::error_code ec;
    boost::filesystem::remove_all(log_initializer_test_dir, ec);
  }

  void add_log_records(const std::vector<std::pair<std::size_t, std::size_t>> & records)
  {
    raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
    init.start([](const raft::leveldb::record_reader::record_type * , uint64_t ) {});
    ios.run();
    ios.reset();
        
    logs.reset(new raft::asio::log_files(init, policy));
    logs->blocks_per_extent(blocks_per_extent);
    timer.expires_from_now(boost::posix_time::milliseconds(1));
    timer.async_wait([this](boost::system::error_code ec) {
      this->on_timer(ec);
    });
    
    std::thread log_thread([this](){
      boost::system::error_code ec;
      this->ios.run(ec);
    });

    for (const auto & rec : records) {
      for(std::size_t i=0; i<rec.second; ++i) {
        char * buf = new char [rec.first];
        for(std::size_t j=0; j<rec.first; ++j) {
          *(reinterpret_cast<uint8_t *>(buf)+j) = static_cast<uint8_t>(i+j);
        }
        logs->append_record(std::pair<boost::asio::const_buffer, raft::util::call_on_delete>(boost::asio::buffer(buf, rec.first), [buf](){ delete [] buf; }),
                            total_num_records++, [](boost::system::error_code ec) {
                              if (ec) {
                                throw boost::system::system_error(ec, "append test record");
                              }
                            });
      }
    }
    // Wait for all log records to be synced then shutdown
    while(index_synced < total_num_records) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    shutdown.store(true);
    log_thread.join();
    logs.reset();
    ios.reset();
  }

  void set_start_index(uint64_t start_index)
  {
    raft::asio::log_directory directory(ios, log_initializer_test_dir);
    auto store = raft::asio::open_log_header_store(ios, log_initializer_test_dir, directory);
    auto header = store->value();
    header.start_index = start_index;
    bool complete = false;
    store->async_update(header, [&](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      complete = true;
    });
    ios.run();
    ios.reset();
    BOOST_REQUIRE(complete);
  }

  void write_header_slot(unsigned slot, const raft::log::header_record::bytes_type & bytes,
                         std::size_t size = raft::log::header_record::size)
  {
    auto path = log_initializer_test_dir / (slot == 0 ? "log_header_0.bin" : "log_header_1.bin");
    std::ofstream out(path.string(), std::ios::binary | std::ios::trunc);
    BOOST_REQUIRE(out);
    out.write(reinterpret_cast<const char *>(bytes.data()), size);
    out.close();
    BOOST_REQUIRE(out);
  }
};

BOOST_FIXTURE_TEST_CASE(RecoverySelectsNewestValidHeaderAndRejectsTornSuccessor, RaftLogInitializerTestFixture)
{
  const auto previous = raft::log::header_record {{13, 7, 0}, 5}.encode();
  const auto next = raft::log::header_record {{14, 8, 0}, 6}.encode();
  write_header_slot(0, previous);
  for (std::size_t size = 0; size <= next.size(); ++size) {
    write_header_slot(1, next, size);
    raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
    bool complete = false;
    init.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t) {
      BOOST_CHECK(!record);
      complete = true;
    });
    ios.run();
    ios.reset();
    BOOST_REQUIRE(complete);
    BOOST_CHECK_EQUAL(init.header().current_term, size == next.size() ? 14U : 13U);
    BOOST_CHECK_EQUAL(init.header().voted_for, size == next.size() ? 8U : 7U);
  }
  auto corrupt = next;
  corrupt[21] ^= 0x80;
  write_header_slot(1, corrupt);
  raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
  init.start([](const raft::leveldb::record_reader::record_type *, uint64_t) {});
  ios.run();
  BOOST_CHECK_EQUAL(init.header().current_term, 13U);
}

BOOST_FIXTURE_TEST_CASE(HeaderUpdatesAlternateAndSurviveRestart, RaftLogInitializerTestFixture)
{
  for (unsigned update = 0; update != 6; ++update) {
    raft::asio::log_directory directory(ios, log_initializer_test_dir);
    auto store = raft::asio::open_log_header_store(ios, log_initializer_test_dir, directory);
    BOOST_CHECK_EQUAL(store->generation(), update + 1U);
    if (update != 0) {
      BOOST_CHECK_EQUAL(store->value().current_term, update + 10U);
    }
    bool complete = false;
    store->async_update({update + 11U, update, 0}, [&](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      complete = true;
    });
    ios.run();
    ios.reset();
    BOOST_REQUIRE(complete);
    const unsigned slot = (update + 1) % 2;
    std::ifstream in((log_initializer_test_dir / (slot == 0 ? "log_header_0.bin" : "log_header_1.bin")).string(),
                     std::ios::binary);
    raft::log::header_record::bytes_type bytes;
    in.read(reinterpret_cast<char *>(bytes.data()), bytes.size());
    BOOST_REQUIRE(in);
    auto record = raft::log::header_record::decode(bytes);
    BOOST_REQUIRE(record);
    BOOST_CHECK_EQUAL(record->generation, update + 2U);
  }
}

BOOST_FIXTURE_TEST_CASE(RecoverySurvivesEveryInterruptedSlotOverwrite, RaftLogInitializerTestFixture)
{
  const auto current = raft::log::header_record {{13, 7, 0}, 5}.encode();
  const auto stale = raft::log::header_record {{12, 6, 0}, 4}.encode();
  const auto next = raft::log::header_record {{14, 8, 0}, 6}.encode();
  write_header_slot(0, current);
  for (std::size_t written = 0; written <= next.size(); ++written) {
    auto interrupted = stale;
    std::copy(next.begin(), next.begin() + written, interrupted.begin());
    write_header_slot(1, interrupted);
    raft::asio::log_directory directory(ios, log_initializer_test_dir);
    auto store = raft::asio::open_log_header_store(ios, log_initializer_test_dir, directory);
    BOOST_CHECK_EQUAL(store->generation(), written == next.size() ? 6U : 5U);
    BOOST_CHECK_EQUAL(store->value().current_term, written == next.size() ? 14U : 13U);
  }
}

BOOST_FIXTURE_TEST_CASE(HeaderSlotsMustBePublishedBeforeInitializationCompletes, RaftLogInitializerTestFixture)
{
  BOOST_REQUIRE(boost::filesystem::remove(log_initializer_test_dir / "log_header_0.bin"));
  BOOST_REQUIRE(boost::filesystem::remove(log_initializer_test_dir / "log_header_1.bin"));
  struct publication
  {
    boost::filesystem::path path;
    bool called {false};
    void sync_directory(boost::system::error_code & ec)
    {
      for (auto name : {"log_header_0.bin", "log_header_1.bin"}) {
        std::ifstream in((path / name).string(), std::ios::binary);
        raft::log::header_record::bytes_type bytes;
        in.read(reinterpret_cast<char *>(bytes.data()), bytes.size());
        BOOST_REQUIRE(in);
        auto record = raft::log::header_record::decode(bytes);
        BOOST_REQUIRE(record);
        BOOST_CHECK_EQUAL(record->generation, 1U);
      }
      called = true;
      ec = {EIO, boost::system::generic_category()};
    }
  } directory {log_initializer_test_dir};
  BOOST_CHECK_THROW(raft::asio::open_log_header_store(ios, log_initializer_test_dir, directory),
                    boost::system::system_error);
  BOOST_CHECK(directory.called);
}

BOOST_FIXTURE_TEST_CASE(OneValidHeaderCanRecreateMissingSlot, RaftLogInitializerTestFixture)
{
  write_header_slot(1, raft::log::header_record {{12, 4, 0}, 9}.encode());
  BOOST_REQUIRE(boost::filesystem::remove(log_initializer_test_dir / "log_header_0.bin"));
  raft::asio::log_directory directory(ios, log_initializer_test_dir);
  auto store = raft::asio::open_log_header_store(ios, log_initializer_test_dir, directory);
  BOOST_CHECK_EQUAL(store->generation(), 9U);
  BOOST_CHECK(boost::filesystem::exists(log_initializer_test_dir / "log_header_0.bin"));
  store->async_update({13, 5, 0}, [](boost::system::error_code ec) { BOOST_REQUIRE(!ec); });
  ios.run();
  ios.reset();
  store.reset();
  auto reopened = raft::asio::open_log_header_store(ios, log_initializer_test_dir, directory);
  BOOST_CHECK_EQUAL(reopened->generation(), 10U);
  BOOST_CHECK_EQUAL(reopened->value().current_term, 13U);
}

BOOST_FIXTURE_TEST_CASE(ExistingInvalidHeadersOrNonemptyDirectoryNeverInitializeEmptyState, RaftLogInitializerTestFixture)
{
  write_header_slot(0, raft::log::header_record {{}, 1}.encode(), 0);
  write_header_slot(1, raft::log::header_record {{}, 1}.encode(), 3);
  raft::asio::log_directory directory(ios, log_initializer_test_dir);
  BOOST_CHECK_THROW(raft::asio::open_log_header_store(ios, log_initializer_test_dir, directory), std::runtime_error);
  BOOST_REQUIRE(boost::filesystem::remove(log_initializer_test_dir / "log_header_0.bin"));
  BOOST_REQUIRE(boost::filesystem::remove(log_initializer_test_dir / "log_header_1.bin"));
  {
    std::ofstream other((log_initializer_test_dir / "other.bin").string());
    other << "other data";
  }
  BOOST_CHECK_THROW(raft::asio::open_log_header_store(ios, log_initializer_test_dir, directory), std::runtime_error);
  BOOST_CHECK(!boost::filesystem::exists(log_initializer_test_dir / "log_header_0.bin"));
}

BOOST_FIXTURE_TEST_CASE(ExistingHeaderSlotsIgnoreOtherFiles, RaftLogInitializerTestFixture)
{
  {
    std::ofstream other((log_initializer_test_dir / "log_header.bin").string());
    other << "other data";
  }
  raft::asio::log_directory directory(ios, log_initializer_test_dir);
  auto store = raft::asio::open_log_header_store(ios, log_initializer_test_dir, directory);
  BOOST_CHECK_EQUAL(store->generation(), 1U);
}

BOOST_FIXTURE_TEST_CASE(MissingHeadersWithExistingExtentsFailRecovery, RaftLogInitializerTestFixture)
{
  add_log_records({{128, 1}});
  BOOST_REQUIRE(boost::filesystem::remove(log_initializer_test_dir / "log_header_0.bin"));
  BOOST_REQUIRE(boost::filesystem::remove(log_initializer_test_dir / "log_header_1.bin"));
  raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
  bool completed = false;
  init.start([&](const raft::leveldb::record_reader::record_type *, uint64_t) { completed = true; });
  BOOST_CHECK_THROW(ios.run(), std::runtime_error);
  BOOST_CHECK(!completed);
  BOOST_CHECK(!boost::filesystem::exists(log_initializer_test_dir / "log_header_0.bin"));
}

BOOST_FIXTURE_TEST_CASE(ConflictingEqualHeaderGenerationsFailRecovery, RaftLogInitializerTestFixture)
{
  write_header_slot(0, raft::log::header_record {{11, 3, 0}, 2}.encode());
  write_header_slot(1, raft::log::header_record {{11, 4, 0}, 2}.encode());
  raft::asio::log_directory directory(ios, log_initializer_test_dir);
  BOOST_CHECK_THROW(raft::asio::open_log_header_store(ios, log_initializer_test_dir, directory), std::runtime_error);
}

BOOST_FIXTURE_TEST_CASE(HeaderOpenErrorsDoNotFallBackToOtherValidSlot, RaftLogInitializerTestFixture)
{
  BOOST_REQUIRE(boost::filesystem::remove(log_initializer_test_dir / "log_header_0.bin"));
  BOOST_REQUIRE(boost::filesystem::create_directory(log_initializer_test_dir / "log_header_0.bin"));
  raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
  bool completed = false;
  init.start([&](const raft::leveldb::record_reader::record_type *, uint64_t) { completed = true; });
  BOOST_CHECK_THROW(ios.run(), boost::system::system_error);
  BOOST_CHECK(!completed);
}

BOOST_FIXTURE_TEST_CASE(FixtureTest, RaftLogInitializerTestFixture)
{
  add_log_records( { { 1024, 20 } } );
  BOOST_CHECK(boost::filesystem::exists(log_initializer_test_dir / "log_header_0.bin"));
  BOOST_CHECK(boost::filesystem::exists(log_initializer_test_dir / "log_header_1.bin"));
  BOOST_CHECK(boost::filesystem::exists(log_initializer_test_dir / raft::asio::log_files_initializer::extent_metadata::unsealed_path(0,0)));
}

BOOST_FIXTURE_TEST_CASE(EmptyDirectoryTest, RaftLogInitializerTestFixture)
{
  boost::system::error_code ec;
  boost::filesystem::remove(log_initializer_test_dir / "log_header_0.bin", ec);
  BOOST_CHECK(!ec);
  boost::filesystem::remove(log_initializer_test_dir / "log_header_1.bin", ec);
  BOOST_CHECK(!ec);
  raft::asio::log_files_initializer init(ios,
                                         0,
                                         log_initializer_test_dir);

  bool completed = false;
  auto cb = [&](const raft::leveldb::record_reader::record_type * rec, uint64_t ) {
    BOOST_CHECK_EQUAL(nullptr, rec);
    completed = true;
  };
  init.start(std::move(cb));
  BOOST_CHECK(completed);
  ios.run();
  BOOST_CHECK_EQUAL(0U, init.record_to_first_block().size());  
}

BOOST_FIXTURE_TEST_CASE(SynchronousFileAndDirectorySync, RaftLogInitializerTestFixture)
{
  for (const auto & path : {log_initializer_test_dir / "log_header_0.bin", log_initializer_test_dir}) {
    const bool directory = path == log_initializer_test_dir;
    int fd = ::open(path.c_str(), directory ? O_RDONLY | O_DIRECTORY | O_CLOEXEC : O_RDWR | O_CLOEXEC);
    BOOST_REQUIRE(fd != -1);
    basic_file_object<disk_io_service> file(ios, fd);
    boost::system::error_code ec(EIO, boost::system::generic_category());
    file.sync(ec);
    BOOST_CHECK(!ec);
    file.close(ec);
    BOOST_REQUIRE(!ec);
    BOOST_CHECK(!file.is_open());
    file.sync(ec);
    BOOST_CHECK(ec == boost::asio::error::bad_descriptor);
  }
  basic_file_object<disk_io_service> unopened(ios);
  boost::system::error_code ec;
  unopened.sync(ec);
  BOOST_CHECK(ec == boost::asio::error::bad_descriptor);
}

BOOST_FIXTURE_TEST_CASE(DirectorySyncReportsOpenErrors, RaftLogInitializerTestFixture)
{
  raft::asio::log_directory directory(ios, log_initializer_test_dir);
  boost::system::error_code ec;
  directory.sync_directory(ec);
  BOOST_CHECK(!ec);
  auto check_error = [&](const boost::filesystem::path & path, int expected) {
    try {
      raft::asio::log_directory invalid(ios, path);
      BOOST_FAIL("Opening an invalid directory should fail");
    } catch (const boost::system::system_error & error) {
      BOOST_CHECK(error.code() == boost::system::error_code(expected, boost::system::generic_category()));
    }
  };
  check_error(log_initializer_test_dir / "missing", ENOENT);
  check_error(log_initializer_test_dir / "log_header_0.bin", ENOTDIR);
}

BOOST_FIXTURE_TEST_CASE(FileCloseReportsSystemErrorsAndReleasesOwnership, RaftLogInitializerTestFixture)
{
  int fd = ::open(log_initializer_test_dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  BOOST_REQUIRE(fd != -1);
  basic_file_object<disk_io_service> file(ios, fd);
  // Simulate an invalid underlying handle without opening another descriptor
  // between the external close and the wrapper's close.
  BOOST_REQUIRE_EQUAL(0, ::close(fd));
  boost::system::error_code ec;
  file.close(ec);
  BOOST_CHECK(ec == boost::system::error_code(EBADF, boost::system::generic_category()));
  BOOST_CHECK(!file.is_open());
  file.close(ec);
  BOOST_CHECK(!ec);
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, OnePartialFileInitialize, boost::unit_test::data::xrange(2), start_index)
{
  add_log_records( { { 1024, 20 } } );
  set_start_index(start_index);
  raft::asio::log_files_initializer init(ios,
                                         0,
                                         log_initializer_test_dir);

  uint64_t expected_record_num = start_index;
  auto cb = [&expected_record_num](const raft::leveldb::record_reader::record_type * rec, uint64_t record_num) {
    if (nullptr != rec) {
      BOOST_CHECK(1U <= rec->size());
      std::size_t rec_sz=0;
      for(const auto & frag : *rec) {
        BOOST_CHECK(check_buffer_contents(frag.fragment(), record_num+rec_sz));
        rec_sz += frag.fragment().size();
      }
      BOOST_CHECK_EQUAL(1024U, rec_sz);
      BOOST_CHECK_EQUAL(expected_record_num , record_num);
    }
    ++expected_record_num;
  };
  init.start(std::move(cb));
  ios.run();

  BOOST_REQUIRE_EQUAL(20U - start_index, init.record_to_first_block().size());
  for(std::size_t idx=0; idx < init.record_to_first_block().size(); ++idx) {
    BOOST_CHECK_EQUAL(0U, init.record_to_first_block().at(idx));
  }
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, OnePartialFilePartialRecordInitialize, boost::unit_test::data::xrange(2), start_index)
{
  add_log_records( { { 1024, 20 } } );
  set_start_index(start_index);
  raft::asio::log_files_initializer init(ios,
                                         0,
                                         log_initializer_test_dir);

  uint64_t expected_record_num = start_index;
  auto cb = [&expected_record_num](const raft::leveldb::record_reader::record_type * rec, uint64_t record_num) {
    if (nullptr != rec) {
      BOOST_CHECK(1U <= rec->size());
      std::size_t rec_sz=0;
      for(const auto & frag : *rec) {
        rec_sz += frag.fragment().size();
      }
      BOOST_CHECK_EQUAL(1024U, rec_sz);
      BOOST_CHECK_EQUAL(expected_record_num , record_num);
    }
    ++expected_record_num;
  };

  // We are going to truncate the last written record so that there is a bad fragment at the end of
  // the file.   We should ignore that record and load up the file (e.g. this is caused by a crash
  // while writing the log)
  BOOST_REQUIRE(boost::filesystem::exists(log_initializer_test_dir / raft::asio::log_files_initializer::extent_metadata::unsealed_path(0,0)));
  BOOST_REQUIRE_EQUAL(20*(1024 + raft::leveldb::HEADER_SIZE), boost::filesystem::file_size(log_initializer_test_dir / raft::asio::log_files_initializer::extent_metadata::unsealed_path(0,0)));
  boost::filesystem::resize_file(log_initializer_test_dir / raft::asio::log_files_initializer::extent_metadata::unsealed_path(0,0), 20*(1024 + raft::leveldb::HEADER_SIZE) - 500);
  
  init.start(std::move(cb));
  ios.run();

  // File should be truncated to the end of last good record
  BOOST_REQUIRE_EQUAL(19*(1024 + raft::leveldb::HEADER_SIZE), boost::filesystem::file_size(log_initializer_test_dir / raft::asio::log_files_initializer::extent_metadata::unsealed_path(0,0)));

  BOOST_REQUIRE_EQUAL(19U - start_index, init.record_to_first_block().size());
  for(std::size_t idx=0; idx < init.record_to_first_block().size(); ++idx) {
    BOOST_CHECK_EQUAL(0U, init.record_to_first_block().at(idx));
  }
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, OneRecordPerBlockInitialize, boost::unit_test::data::xrange(20)*boost::unit_test::data::make({2, 6, 20}), start_index, blocks)
{
  blocks_per_extent = blocks;
  auto record_size = raft::leveldb::BLOCK_SIZE;
  add_log_records( { { record_size, 20 } } );
  set_start_index(start_index);
  raft::asio::log_files_initializer init(ios,
                                         0,
                                         log_initializer_test_dir);

  uint64_t expected_record_num = start_index;
  auto cb = [record_size, &expected_record_num](const raft::leveldb::record_reader::record_type * rec, uint64_t record_num) {
    if (nullptr != rec) {
      BOOST_CHECK(1U <= rec->size());
      std::size_t rec_sz=0;
      for(const auto & frag : *rec) {
        rec_sz += frag.fragment().size();
      }
      BOOST_CHECK_EQUAL(record_size, rec_sz);
      BOOST_CHECK_EQUAL(expected_record_num , record_num);
    }
    ++expected_record_num;
  };
  init.start(std::move(cb));
  ios.run();

  // If start index >= blocks_per_extent then we delete the leading extents before initializing
  std::size_t deleted_blocks = blocks_per_extent*(start_index/blocks_per_extent);

  BOOST_REQUIRE_EQUAL(20U - start_index, init.record_to_first_block().size());
  for(std::size_t idx=0; idx < init.record_to_first_block().size(); ++idx) {
    BOOST_CHECK_EQUAL(start_index+idx-deleted_blocks, init.record_to_first_block().at(idx));
  }
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, OneRecordPerBlockInitialize2, boost::unit_test::data::xrange(20)*boost::unit_test::data::make({2, 6, 20}), start_index, blocks)
{
  blocks_per_extent = blocks;
  auto record_size = raft::leveldb::BLOCK_SIZE-raft::leveldb::HEADER_SIZE;
  add_log_records( { { record_size, 20 } } );
  set_start_index(start_index);
  raft::asio::log_files_initializer init(ios,
                                         0,
                                         log_initializer_test_dir);

  uint64_t expected_record_num = start_index;
  auto cb = [record_size, &expected_record_num](const raft::leveldb::record_reader::record_type * rec, uint64_t record_num) {
    if (nullptr != rec) {
      BOOST_CHECK(1U <= rec->size());
      std::size_t rec_sz=0;
      for(const auto & frag : *rec) {
        rec_sz += frag.fragment().size();
      }
      BOOST_CHECK_EQUAL(record_size, rec_sz);
      BOOST_CHECK_EQUAL(expected_record_num , record_num);
    }
    ++expected_record_num;
  };
  init.start(std::move(cb));
  ios.run();

  // If start index >= blocks_per_extent then we delete the leading extents before initializing
  std::size_t deleted_blocks = blocks_per_extent*(start_index/blocks_per_extent);

  BOOST_REQUIRE_EQUAL(20U - start_index, init.record_to_first_block().size());
  for(std::size_t idx=0; idx < init.record_to_first_block().size(); ++idx) {
    BOOST_CHECK_EQUAL(start_index+idx-deleted_blocks, init.record_to_first_block().at(idx));
  }
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, MultiBlockRecordTest, boost::unit_test::data::make({2, 6, 20}), blocks)
{
  blocks_per_extent = blocks;
  add_log_records( { { 3*raft::leveldb::BLOCK_SIZE, 3 } } );
  set_start_index(0);
  raft::asio::log_files_initializer init(ios,
                                         0,
                                         log_initializer_test_dir);

  uint64_t expected_record_num = 0;
  auto cb = [&expected_record_num](const raft::leveldb::record_reader::record_type * rec, uint64_t record_num) {
    if (nullptr != rec) {
      BOOST_CHECK(4U <= rec->size());
      std::size_t rec_sz=0;
      for(const auto & frag : *rec) {
        BOOST_CHECK(check_buffer_contents(frag.fragment(), record_num+rec_sz));
        rec_sz += frag.fragment().size();
      }
      BOOST_CHECK_EQUAL(3*raft::leveldb::BLOCK_SIZE, rec_sz);
      BOOST_CHECK_EQUAL(expected_record_num , record_num);
    }
    ++expected_record_num;
  };
  init.start(std::move(cb));
  ios.run();

  BOOST_REQUIRE_EQUAL(3U, init.record_to_first_block().size());
  BOOST_CHECK_EQUAL(0U, init.record_to_first_block().at(0));
  BOOST_CHECK_EQUAL(3U, init.record_to_first_block().at(1));
  BOOST_CHECK_EQUAL(6U, init.record_to_first_block().at(2));
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, MultiBlockRecordWithSyncTest, boost::unit_test::data::make({2, 6, 20}), blocks)
{
  blocks_per_extent = blocks;
  add_log_records( { { 3*raft::leveldb::BLOCK_SIZE, 3 } } );
  set_start_index(1);

  // Remove the first fragment from the first extent.  This
  // will drop the first record and trigger a sync to the second.
  boost::filesystem::path extent = find_log_file_by_id(0);
  BOOST_REQUIRE(boost::filesystem::exists(extent));
  BOOST_REQUIRE(boost::filesystem::is_regular_file(extent));
  auto tmp = extent;
  tmp.replace_extension(".tmp");
  {
    std::ifstream istr(extent);
    std::stringstream ss;
    std::copy(std::istreambuf_iterator<char>(istr),
              std::istreambuf_iterator<char>(),
              std::ostreambuf_iterator<char>(ss));
    auto truncated = ss.str().substr(raft::leveldb::BLOCK_SIZE);
    std::ofstream ostr(tmp);
    ostr << truncated;
  }
  boost::filesystem::rename(tmp, extent);
  
  raft::asio::log_files_initializer init(ios,
                                         0,
                                         log_initializer_test_dir);

  // Because the name of the extent, we know that the partial
  // record is numbered 0 hence the first complete record is numbered 1.
  uint64_t expected_record_num = 1;
  auto cb = [&expected_record_num](const raft::leveldb::record_reader::record_type * rec, uint64_t record_num) {
    if (nullptr != rec) {
      BOOST_CHECK(4U <= rec->size());
      std::size_t rec_sz=0;
      for(const auto & frag : *rec) {
        rec_sz += frag.fragment().size();
      }
      BOOST_CHECK_EQUAL(3*raft::leveldb::BLOCK_SIZE, rec_sz);
      BOOST_CHECK_EQUAL(expected_record_num , record_num);
    }
    ++expected_record_num;
  };
  init.start(std::move(cb));
  ios.run();

  BOOST_REQUIRE_EQUAL(2U, init.record_to_first_block().size());
  const std::size_t deleted_blocks = blocks == 2 ? 1 : 0;
  BOOST_CHECK_EQUAL(2U - deleted_blocks, init.record_to_first_block().at(0));
  BOOST_CHECK_EQUAL(5U - deleted_blocks, init.record_to_first_block().at(1));
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, MultiBlockRecordWithTruncateWithExtentDeleteTest, boost::unit_test::data::make({2,20})*boost::unit_test::data::make({3U,5U})*boost::unit_test::data::make({false, true}), blocks, record_blocks, truncate_fragment)
{
  blocks_per_extent = blocks;
  add_log_records( { { record_blocks*raft::leveldb::BLOCK_SIZE, 3 } } );
  set_start_index(0);
  raft::asio::log_files_initializer init(ios,
                                         0,
                                         log_initializer_test_dir);

  auto record_stored_size = record_blocks*raft::leveldb::BLOCK_SIZE + (record_blocks+1)*raft::leveldb::HEADER_SIZE;
  auto total_stored_size = 3*record_stored_size;
  auto num_extents = (total_stored_size + blocks_per_extent*raft::leveldb::BLOCK_SIZE - 1)/(blocks_per_extent*raft::leveldb::BLOCK_SIZE);
  auto last_file_size = total_stored_size - blocks_per_extent*raft::leveldb::BLOCK_SIZE*(num_extents - 1);
  boost::filesystem::path last(find_log_file_by_id(num_extents-1));
  BOOST_REQUIRE(boost::filesystem::exists(last));
  BOOST_REQUIRE_EQUAL(last_file_size, boost::filesystem::file_size(last));
  // Delete a full fragment or just a portion.
  if (truncate_fragment) {
    std::vector<std::size_t> fragment_sizes;
    // Figure out the size of the final fragment (including header).
    auto block_remaining = raft::leveldb::BLOCK_SIZE;
    for(std::size_t i=0; i<3U; ++i) {
      for(auto record_remaining = record_stored_size; record_remaining > 0; ) {
        if (block_remaining<raft::leveldb::HEADER_SIZE) {
          // "Allocate" a new block
          block_remaining = raft::leveldb::BLOCK_SIZE;
        }
        fragment_sizes.push_back(std::min(block_remaining, record_remaining));
        block_remaining -= fragment_sizes.back();
        record_remaining -= fragment_sizes.back();
      }
    }
    BOOST_REQUIRE(fragment_sizes.back() < last_file_size);
    boost::filesystem::resize_file(last, last_file_size-fragment_sizes.back());
  } else {
    boost::filesystem::resize_file(last, last_file_size-1);
  }

  uint64_t expected_record_num = 0;
  auto cb = [record_blocks, &expected_record_num](const raft::leveldb::record_reader::record_type * rec, uint64_t record_num) {
    if (nullptr != rec) {
      BOOST_CHECK_EQUAL(record_blocks+1, rec->size());
      std::size_t rec_sz=0;
      for(const auto & frag : *rec) {
        BOOST_CHECK(check_buffer_contents(frag.fragment(), record_num+rec_sz));
        rec_sz += frag.fragment().size();
      }
      BOOST_CHECK_EQUAL(record_blocks*raft::leveldb::BLOCK_SIZE, rec_sz);
      BOOST_CHECK_EQUAL(expected_record_num , record_num);
    }
    ++expected_record_num;
  };
  init.start(std::move(cb));
  ios.run();

  auto last_kept_file_size = last_file_size;
  auto deleted_record_stored_size = record_stored_size;
  if (last_file_size <= deleted_record_stored_size) {
    // Extent should be deleted
    BOOST_CHECK(!boost::filesystem::exists(last));
    deleted_record_stored_size -= last_file_size;
    total_stored_size -= last_file_size;
    last_kept_file_size = blocks_per_extent*raft::leveldb::BLOCK_SIZE;
    --num_extents;
  }
  while(blocks_per_extent*raft::leveldb::BLOCK_SIZE <= deleted_record_stored_size) {
    BOOST_CHECK(find_log_file_by_id(num_extents - 1).empty());
    deleted_record_stored_size -= blocks_per_extent*raft::leveldb::BLOCK_SIZE;
    total_stored_size -= blocks_per_extent*raft::leveldb::BLOCK_SIZE;
    --num_extents;
  }

  last = find_log_file_by_id(num_extents-1);
  BOOST_CHECK(!raft::asio::log_files_initializer::extent_metadata::is_sealed(last));
  BOOST_CHECK(boost::filesystem::exists(last));  
  BOOST_CHECK_EQUAL(last_kept_file_size - deleted_record_stored_size, boost::filesystem::file_size(last));

  BOOST_REQUIRE_EQUAL(2U, init.record_to_first_block().size());
  BOOST_CHECK_EQUAL(0U, init.record_to_first_block().at(0));
  BOOST_CHECK_EQUAL(record_blocks, init.record_to_first_block().at(1));
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, MultiBlockRecordFragmentPerBlockTest, boost::unit_test::data::xrange(raft::leveldb::HEADER_SIZE)*boost::unit_test::data::make({2, 6, 20}), pad, blocks)
{
  blocks_per_extent = blocks;
  // Record of this length will require EXACTLY 3 blocks (the last of which is padded when pad>0)
  add_log_records( { { 3*(raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE) - pad, 3 } } );
  set_start_index(0);
  raft::asio::log_files_initializer init(ios,
                                         0,
                                         log_initializer_test_dir);

  uint64_t expected_record_num = 0;
  auto cb = [pad, &expected_record_num](const raft::leveldb::record_reader::record_type * rec, uint64_t record_num) {
    if (nullptr != rec) {
      BOOST_CHECK_EQUAL(3U, rec->size());
      std::size_t rec_sz=0;
      for(const auto & frag : *rec) {
        rec_sz += frag.fragment().size();
      }
      BOOST_CHECK_EQUAL(3*(raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE) - pad, rec_sz);
      BOOST_CHECK_EQUAL(expected_record_num , record_num);
    }
    ++expected_record_num;
  };
  init.start(std::move(cb));
  ios.run();

  BOOST_REQUIRE_EQUAL(3U, init.record_to_first_block().size());
  BOOST_CHECK_EQUAL(0U, init.record_to_first_block().at(0));
  BOOST_CHECK_EQUAL(3U, init.record_to_first_block().at(1));
  BOOST_CHECK_EQUAL(6U, init.record_to_first_block().at(2));
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, MultiBlockExtentLengthRecordWithTruncateWithExtentDeleteTest, boost::unit_test::data::make({2,20})*boost::unit_test::data::make({false, true}), blocks, truncate_fragment)
{
  blocks_per_extent = blocks;
  add_log_records( { { blocks*(raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE), 3 } } );
  set_start_index(0);
  raft::asio::log_files_initializer init(ios,
                                         0,
                                         log_initializer_test_dir);

  auto record_stored_size = blocks*raft::leveldb::BLOCK_SIZE;
  auto total_stored_size = 3*record_stored_size;
  auto num_extents = 3;
  auto last_file_size = record_stored_size;
  boost::filesystem::path last(find_log_file_by_id(num_extents-1));
  BOOST_REQUIRE(boost::filesystem::exists(last));
  BOOST_REQUIRE_EQUAL(last_file_size, boost::filesystem::file_size(last));
  // Delete a full fragment or just a portion.
  if (truncate_fragment) {
    boost::filesystem::resize_file(last, last_file_size-raft::leveldb::BLOCK_SIZE);
  } else {
    boost::filesystem::resize_file(last, last_file_size-1);
  }

  uint64_t expected_record_num = 0;
  auto cb = [blocks, &expected_record_num](const raft::leveldb::record_reader::record_type * rec, uint64_t record_num) {
    if (nullptr != rec) {
      BOOST_CHECK_EQUAL(blocks, rec->size());
      std::size_t rec_sz=0;
      for(const auto & frag : *rec) {
        BOOST_CHECK(check_buffer_contents(frag.fragment(), record_num+rec_sz));
        rec_sz += frag.fragment().size();
      }
      BOOST_CHECK_EQUAL(blocks*(raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE), rec_sz);
      BOOST_CHECK_EQUAL(expected_record_num , record_num);
    }
    ++expected_record_num;
  };
  init.start(std::move(cb));
  ios.run();

  // Last file should have been deleted
  BOOST_CHECK(!boost::filesystem::exists(last));
  --num_extents;

  // Penultimate file exists but should not have been truncated or unsealed
  last = find_log_file_by_id(num_extents-1);
  BOOST_CHECK(raft::asio::log_files_initializer::extent_metadata::is_sealed(last));
  BOOST_CHECK(boost::filesystem::exists(last));  
  BOOST_CHECK_EQUAL(record_stored_size, boost::filesystem::file_size(last));

  BOOST_REQUIRE_EQUAL(2U, init.record_to_first_block().size());
  BOOST_CHECK_EQUAL(0U, init.record_to_first_block().at(0));
  BOOST_CHECK_EQUAL(blocks, init.record_to_first_block().at(1));
}

struct deferred_extent_file
{
  using error_code = boost::system::error_code;
  std::function<void(error_code, std::size_t)> write_completion;
  std::function<void(error_code)> truncate_completion;
  std::deque<std::function<void(error_code)>> sync_completions;
  std::function<void()> before_truncate;

  template<typename Buffers, typename Handler>
  void async_write_at(const Buffers &, uint64_t, Handler && handler)
  {
    write_completion = std::move(handler);
  }

  template<typename Handler>
  void async_sync(Handler && handler)
  {
    sync_completions.emplace_back(std::move(handler));
  }

  template<typename Handler>
  void async_truncate(uint64_t, Handler && handler)
  {
    before_truncate();
    truncate_completion = std::move(handler);
  }

  void complete_sync(error_code ec = {})
  {
    BOOST_REQUIRE(!sync_completions.empty());
    auto callback = std::move(sync_completions.front());
    sync_completions.pop_front();
    callback(ec);
  }
};

struct ExtentMetadataFixture : RaftLogInitializerTestFixture
{
  using metadata_type = raft::asio::log_files_initializer::extent_metadata;
  using file_type = raft::log::log_extent<deferred_extent_file, raft::asio::log_directory>;
  raft::asio::log_directory directory;
  metadata_type metadata;
  file_type file;

  ExtentMetadataFixture()
    : directory(ios, log_initializer_test_dir),
      metadata(directory, -1, log_initializer_test_dir / metadata_type::unsealed_path(0, 0), 0, 0),
      file(metadata)
  {
    std::ofstream output(metadata.path().string());
    output << "original";
    metadata.log_index_end(3);
  }
};

struct in_memory_log_directory
{
  std::vector<std::string> events;
  boost::system::error_code rename_error;
  boost::system::error_code sync_error;

  void rename(const boost::filesystem::path &, const boost::filesystem::path &,
              boost::system::error_code & ec)
  {
    events.push_back("rename");
    ec = rename_error;
  }

  void sync_directory(boost::system::error_code & ec)
  {
    events.push_back("sync");
    ec = sync_error;
  }
};

BOOST_DATA_TEST_CASE(ExplicitSealPublishesOnlyAfterDataSyncAndReportsPublicationErrors,
                    boost::unit_test::data::make({0, 1, 2}), failure_stage)
{
  in_memory_log_directory directory;
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  if (failure_stage == 1) {
    directory.rename_error = failure;
  } else if (failure_stage == 2) {
    directory.sync_error = failure;
  }
  using metadata_type = raft::log::log_extent_metadata<in_memory_log_directory>;
  metadata_type metadata(directory, -1, metadata_type::unsealed_path(0, 0), 0, 0);
  raft::log::log_extent<deferred_extent_file, in_memory_log_directory> file(metadata);
  bool completed = false;
  file.async_seal([&](boost::system::error_code ec) {
    BOOST_CHECK(ec == (failure_stage == 0 ? boost::system::error_code() : failure));
    BOOST_CHECK_EQUAL(metadata.is_sealed(), failure_stage == 0);
    BOOST_REQUIRE(!directory.events.empty());
    BOOST_CHECK_EQUAL(directory.events.front(), "rename");
    if (failure_stage != 1) {
      BOOST_CHECK_EQUAL(directory.events.back(), "sync");
    }
    completed = true;
  });
  BOOST_CHECK(!metadata.active());
  BOOST_CHECK(!metadata.is_sealed());
  BOOST_CHECK(!completed);
  BOOST_CHECK(directory.events.empty());
  file.complete_sync();
  BOOST_CHECK(completed);
}

BOOST_AUTO_TEST_CASE(GenericExtentUsesDirectoryForPublication)
{
  in_memory_log_directory directory;
  raft::log::log_extent_metadata<in_memory_log_directory> metadata(directory, -1, "log_0_0_unsealed.bin", 0, 0);
  raft::log::log_extent<deferred_extent_file, in_memory_log_directory> file(metadata);
  metadata.log_index_end(3);
  metadata.deactivate();
  file.async_sync([](boost::system::error_code ec) { BOOST_CHECK(!ec); });
  BOOST_CHECK(directory.events.empty());
  file.complete_sync();
  BOOST_REQUIRE_EQUAL(2U, directory.events.size());
  BOOST_CHECK_EQUAL("rename", directory.events[0]);
  BOOST_CHECK_EQUAL("sync", directory.events[1]);
  BOOST_CHECK(metadata.is_sealed());
  directory.sync_error = {EIO, boost::system::generic_category()};
  BOOST_CHECK(metadata.make_mutable() == directory.sync_error);
  BOOST_REQUIRE_EQUAL(4U, directory.events.size());
  BOOST_CHECK_EQUAL("rename", directory.events[2]);
  BOOST_CHECK_EQUAL("sync", directory.events[3]);
  BOOST_CHECK(metadata.make_mutable() == directory.sync_error);
  BOOST_CHECK_EQUAL(4U, directory.events.size());
}

BOOST_AUTO_TEST_CASE(GenericExtentDoesNotSyncAfterFailedRename)
{
  in_memory_log_directory directory;
  directory.rename_error = {EACCES, boost::system::generic_category()};
  raft::log::log_extent_metadata<in_memory_log_directory> metadata(directory, -1, "original.bin", 0, 0);
  metadata.deactivate();
  BOOST_CHECK(metadata.seal() == directory.rename_error);
  BOOST_REQUIRE_EQUAL(1U, directory.events.size());
  BOOST_CHECK_EQUAL("rename", directory.events[0]);
  BOOST_CHECK_EQUAL("original.bin", metadata.path().string());
  BOOST_CHECK(!metadata.is_sealed());
}

BOOST_AUTO_TEST_CASE(ExtentActivationDurablyUnsealsAndDeactivationPreservesSealing)
{
  in_memory_log_directory directory;
  using metadata_type = raft::log::log_extent_metadata<in_memory_log_directory>;
  metadata_type metadata(directory, -1, "log_0_0_3.bin", 0, 0, 3);
  BOOST_CHECK(metadata.is_sealed());
  BOOST_CHECK(!metadata.active());
  metadata.deactivate();
  BOOST_CHECK(metadata.is_sealed());
  BOOST_CHECK(directory.events.empty());
  BOOST_REQUIRE(!metadata.activate());
  BOOST_CHECK(metadata.active());
  BOOST_CHECK(!metadata.is_sealed());
  BOOST_REQUIRE_EQUAL(2U, directory.events.size());
  BOOST_CHECK_EQUAL("rename", directory.events[0]);
  BOOST_CHECK_EQUAL("sync", directory.events[1]);
  metadata.deactivate();
  BOOST_CHECK(!metadata.active());
  BOOST_CHECK(!metadata.is_sealed());
  BOOST_CHECK_EQUAL(2U, directory.events.size());
}

BOOST_AUTO_TEST_CASE(FailedUnsealingDoesNotActivateExtent)
{
  in_memory_log_directory directory;
  directory.sync_error = {EIO, boost::system::generic_category()};
  raft::log::log_extent_metadata<in_memory_log_directory> metadata(
    directory, -1, "log_0_0_3.bin", 0, 0, 3);
  BOOST_CHECK(metadata.activate() == directory.sync_error);
  BOOST_CHECK(!metadata.active());
  BOOST_CHECK(metadata.activate() == directory.sync_error);
  BOOST_CHECK_EQUAL(2U, directory.events.size());
}

BOOST_FIXTURE_TEST_CASE(SealingWaitsForWritesAndDataSync, ExtentMetadataFixture)
{
  const uint8_t byte = 0;
  file.async_write_at(boost::asio::buffer(&byte, 1), 0,
                      [](boost::system::error_code ec, std::size_t) { BOOST_CHECK(!ec); });
  metadata.deactivate();
  file.async_sync([](boost::system::error_code ec) { BOOST_CHECK(!ec); });
  file.complete_sync();
  BOOST_CHECK(!metadata.is_sealed());
  file.write_completion({}, 1);
  bool completed = false;
  file.async_sync([&](boost::system::error_code ec) { BOOST_CHECK(!ec); completed = true; });
  BOOST_CHECK(!metadata.is_sealed());
  BOOST_CHECK(!completed);
  file.complete_sync();
  BOOST_CHECK(completed);
  BOOST_CHECK(metadata.is_sealed());
  BOOST_CHECK_EQUAL("log_0_0_3.bin", metadata.path().filename().string());
  BOOST_CHECK(boost::filesystem::exists(metadata.path()));
}

BOOST_FIXTURE_TEST_CASE(SyncStartedBeforeRolloverCannotSealLaterWrites, ExtentMetadataFixture)
{
  file.async_sync([](boost::system::error_code ec) { BOOST_CHECK(!ec); });
  const uint8_t byte = 0;
  file.async_write_at(boost::asio::buffer(&byte, 1), 0,
                      [](boost::system::error_code ec, std::size_t) { BOOST_CHECK(!ec); });
  file.write_completion({}, 1);
  metadata.deactivate();
  file.complete_sync();
  BOOST_CHECK(!metadata.is_sealed());
  file.async_sync([](boost::system::error_code ec) { BOOST_CHECK(!ec); });
  file.complete_sync();
  BOOST_CHECK(metadata.is_sealed());
}

BOOST_FIXTURE_TEST_CASE(TruncateUnsealsBeforeChangingDataAndWaitsForSync, ExtentMetadataFixture)
{
  metadata.deactivate();
  BOOST_REQUIRE(!metadata.seal());
  const auto sealed = metadata.path();
  file.before_truncate = [&] {
    BOOST_CHECK(!metadata.is_sealed());
    BOOST_CHECK(!boost::filesystem::exists(sealed));
    BOOST_CHECK(boost::filesystem::exists(metadata.path()));
  };
  bool completed = false;
  file.async_truncate(2, [&](boost::system::error_code ec) { BOOST_CHECK(!ec); completed = true; });
  BOOST_CHECK(!completed);
  BOOST_CHECK(file.sync_completions.empty());
  file.truncate_completion({});
  BOOST_CHECK(!completed);
  file.complete_sync();
  BOOST_CHECK(completed);
  BOOST_CHECK(!metadata.is_sealed());
}

BOOST_FIXTURE_TEST_CASE(SupersededSyncCannotPublishNewerMetadata, ExtentMetadataFixture)
{
  metadata.deactivate();
  file.async_sync([](boost::system::error_code ec) { BOOST_CHECK(!ec); });
  BOOST_REQUIRE(!metadata.make_mutable());
  metadata.log_index_end(4);
  file.complete_sync();
  BOOST_CHECK(!metadata.is_sealed());
  file.async_sync([](boost::system::error_code ec) { BOOST_CHECK(!ec); });
  file.complete_sync();
  BOOST_CHECK_EQUAL("log_0_0_4.bin", metadata.path().filename().string());
}

BOOST_FIXTURE_TEST_CASE(SealingFailureIsReportedAndSticky, ExtentMetadataFixture)
{
  boost::filesystem::create_directory(log_initializer_test_dir / metadata.sealed_path());
  metadata.deactivate();
  boost::system::error_code result;
  file.async_sync([&](boost::system::error_code ec) { result = ec; });
  file.complete_sync();
  BOOST_REQUIRE(result);
  BOOST_CHECK(!metadata.is_sealed());
  BOOST_CHECK(boost::filesystem::exists(metadata.path()));
  const auto first_error = result;
  result.clear();
  file.async_sync([&](boost::system::error_code ec) { result = ec; });
  BOOST_CHECK(result == first_error);
  BOOST_CHECK(file.sync_completions.empty());
}

BOOST_FIXTURE_TEST_CASE(TruncateSyncFailureDoesNotAcknowledgeSuccess, ExtentMetadataFixture)
{
  metadata.deactivate();
  BOOST_REQUIRE(!metadata.seal());
  file.before_truncate = [] {};
  boost::system::error_code result;
  file.async_truncate(2, [&](boost::system::error_code ec) { result = ec; });
  file.truncate_completion({});
  const boost::system::error_code failure(EIO, boost::system::generic_category());
  file.complete_sync(failure);
  BOOST_CHECK(result == failure);
  BOOST_CHECK(!metadata.is_sealed());
  bool called = false;
  const uint8_t byte = 0;
  file.async_write_at(boost::asio::buffer(&byte, 1), 0,
    [&](boost::system::error_code ec, std::size_t bytes) {
      called = true;
      BOOST_CHECK(ec == failure);
      BOOST_CHECK_EQUAL(0U, bytes);
    });
  BOOST_CHECK(called);
}

BOOST_FIXTURE_TEST_CASE(UnsealingFailurePreventsPhysicalTruncation, ExtentMetadataFixture)
{
  metadata.deactivate();
  BOOST_REQUIRE(!metadata.seal());
  boost::filesystem::remove(metadata.path());
  file.before_truncate = [] { BOOST_FAIL("Unsealing failed; data must not be changed"); };
  boost::system::error_code result;
  file.async_truncate(2, [&](boost::system::error_code ec) { result = ec; });
  BOOST_CHECK(result);
  BOOST_CHECK(!file.truncate_completion);
  BOOST_CHECK(file.sync_completions.empty());
}

BOOST_FIXTURE_TEST_CASE(DuplicateExtentIdsAreRejected, RaftLogInitializerTestFixture)
{
  std::ofstream(log_initializer_test_dir.string() + "/log_0_0_1.bin");
  std::ofstream((log_initializer_test_dir /
                 raft::asio::log_files_initializer::extent_metadata::unsealed_path(0, 0)).string());
  raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
  init.start([](const raft::leveldb::record_reader::record_type *, uint64_t) {});
  BOOST_CHECK_THROW(ios.run(), std::runtime_error);
}

struct inspectable_log_files : raft::asio::log_files
{
  using raft::asio::log_files::log_files;
  using raft::asio::log_files::log_file_;
};

BOOST_FIXTURE_TEST_CASE(RolloverPublishesSealedPredecessorsBeforeSuccessors, RaftLogInitializerTestFixture)
{
  raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
  init.start([](const raft::leveldb::record_reader::record_type *, uint64_t) {});
  ios.run();
  ios.reset();
  inspectable_log_files runtime(init, policy);
  runtime.blocks_per_extent(1);
  const std::vector<uint8_t> data(2*raft::leveldb::BLOCK_SIZE + 1, 17);
  bool completed = false;
  runtime.log_file_->write(data.data(), data.size(), 0,
    [&](boost::system::error_code ec, raft::asio::log_files::block_device_type::span_type) {
      BOOST_REQUIRE(!ec);
      completed = true;
    });
  BOOST_CHECK(!completed);
  BOOST_CHECK(find_log_file_by_id(1).empty());
  unsigned steps = 0;
  while (ios.run_one() != 0) {
    BOOST_REQUIRE(++steps < 100U);
    for (std::size_t id = 1; id != 3; ++id) {
      if (!find_log_file_by_id(id).empty()) {
        BOOST_CHECK(raft::asio::log_files_initializer::extent_metadata::is_sealed(find_log_file_by_id(id - 1)));
      }
    }
  }
  BOOST_CHECK(completed);
  BOOST_CHECK_EQUAL("log_0_0_0.bin", find_log_file_by_id(0).filename().string());
  BOOST_CHECK_EQUAL("log_1_0_0.bin", find_log_file_by_id(1).filename().string());
  BOOST_CHECK(!raft::asio::log_files_initializer::extent_metadata::is_sealed(find_log_file_by_id(2)));
}

BOOST_FIXTURE_TEST_CASE(RecoveredUnsealedEndIsRebuiltBeforeSealing, RaftLogInitializerTestFixture)
{
  add_log_records({{raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE, 20}});
  BOOST_REQUIRE(!raft::asio::log_files_initializer::extent_metadata::is_sealed(find_log_file_by_id(0)));
  std::unique_ptr<inspectable_log_files> runtime;
  {
    raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
    init.start([](const raft::leveldb::record_reader::record_type *, uint64_t) {});
    ios.run();
    ios.reset();
    runtime = std::make_unique<inspectable_log_files>(init, policy);
  }
  // Recovered metadata must still reference a live directory after their original
  // owner is destroyed, including when rollover publishes sealed names.
  BOOST_REQUIRE(!raft::asio::log_files_initializer::extent_metadata::is_sealed(find_log_file_by_id(0)));
  runtime->blocks_per_extent(20);
  const uint8_t byte = 17;
  bool appended = false;
  runtime->log_file_->write(&byte, 1, 20,
    [&](boost::system::error_code ec, raft::asio::log_files::block_device_type::span_type span) {
      BOOST_REQUIRE(!ec);
      BOOST_CHECK_EQUAL(span.first, 20U);
      BOOST_CHECK_EQUAL(span.second, 20U);
      BOOST_CHECK_EQUAL("log_0_0_19.bin", find_log_file_by_id(0).filename().string());
      BOOST_CHECK(!find_log_file_by_id(1).empty());
      appended = true;
    });
  BOOST_CHECK(!appended);
  BOOST_CHECK(find_log_file_by_id(1).empty());
  unsigned steps = 0;
  while (ios.run_one() != 0) {
    BOOST_REQUIRE(++steps < 100U);
    if (!find_log_file_by_id(1).empty()) {
      BOOST_CHECK_EQUAL("log_0_0_19.bin", find_log_file_by_id(0).filename().string());
    }
  }
  BOOST_REQUIRE(appended);
  BOOST_CHECK(!raft::asio::log_files_initializer::extent_metadata::is_sealed(find_log_file_by_id(1)));
  ios.reset();
  bool synced = false;
  runtime->log_file_->flush_and_sync([&](boost::system::error_code ec) { BOOST_CHECK(!ec); synced = true; });
  ios.run();
  BOOST_CHECK(synced);
  BOOST_CHECK_EQUAL("log_0_0_19.bin", find_log_file_by_id(0).filename().string());
}

BOOST_FIXTURE_TEST_CASE(ExtentCreationNeverReusesAnExistingFile, RaftLogInitializerTestFixture)
{
  raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
  init.start([](const raft::leveldb::record_reader::record_type *, uint64_t) {});
  ios.run();
  ios.reset();
  inspectable_log_files runtime(init, policy);
  const auto collision = log_initializer_test_dir / raft::asio::log_files_initializer::extent_metadata::unsealed_path(1, 1);
  {
    std::ofstream output(collision.string());
    output << "do not overwrite";
  }
  runtime.blocks_per_extent(1);
  const std::vector<uint8_t> data(raft::leveldb::BLOCK_SIZE, 17);
  raft::test::write_inline(*runtime.log_file_, data.data(), data.size(), 0);
  BOOST_CHECK_THROW(
    raft::test::write_result<raft::asio::log_files::block_device_type::span_type>([&](auto completion) {
      runtime.log_file_->write(data.data(), 1, 1, std::move(completion));
    }, [&] { ios.run(); ios.reset(); }), boost::system::system_error);
  BOOST_CHECK_EQUAL("log_0_0_0.bin", find_log_file_by_id(0).filename().string());
  BOOST_CHECK_EQUAL(16U, boost::filesystem::file_size(collision));
}

BOOST_FIXTURE_TEST_CASE(TruncatedSealedExtentCanBeReplacedAndRecovered, RaftLogInitializerTestFixture)
{
  blocks_per_extent = 2;
  const auto record_size = raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE;
  add_log_records({{record_size, 6}});
  {
    raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
    init.start([](const raft::leveldb::record_reader::record_type *, uint64_t) {});
    ios.run();
    ios.reset();
    inspectable_log_files runtime(init, policy);
    runtime.blocks_per_extent(2);
    bool truncated = false;
    runtime.log_file_->truncate_suffix(1, raft::leveldb::BLOCK_SIZE,
      [&](boost::system::error_code ec) { BOOST_CHECK(!ec); truncated = true; });
    ios.run();
    ios.reset();
    BOOST_REQUIRE(truncated);
    BOOST_CHECK(!raft::asio::log_files_initializer::extent_metadata::is_sealed(find_log_file_by_id(0)));
    BOOST_CHECK(find_log_file_by_id(1).empty());
    BOOST_CHECK(find_log_file_by_id(2).empty());
    raft::leveldb::log_writer<raft::asio::log_files::block_device_type> writer(*runtime.log_file_);
    std::vector<uint8_t> replacement(record_size, 77);
    raft::test::append_record_inline(writer, replacement.data(), replacement.size(), 1);
    raft::test::write_result<raft::asio::log_files::block_device_type::span_type>([&](auto completion) {
      writer.append_record(replacement.data(), replacement.size(), 2, std::move(completion));
    }, [&] { ios.run(); ios.reset(); });
    runtime.log_file_->flush_and_sync([](boost::system::error_code ec) { BOOST_CHECK(!ec); });
    ios.run();
    ios.reset();
    BOOST_CHECK_EQUAL("log_0_0_1.bin", find_log_file_by_id(0).filename().string());
  }
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  std::size_t count = 0;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t index) {
    if (record) {
      BOOST_CHECK_EQUAL(count++, index);
      if (index != 0) {
        BOOST_REQUIRE(!record->empty());
        BOOST_CHECK_EQUAL(77U, *raft::slice::buffer_cast<const uint8_t *>(record->front().fragment()));
      }
    }
  });
  ios.run();
  BOOST_CHECK_EQUAL(3U, count);
}

BOOST_FIXTURE_TEST_CASE(UnflushedTruncateShortensMetadataBeforeReplacement, RaftLogInitializerTestFixture)
{
  raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
  init.start([](const raft::leveldb::record_reader::record_type *, uint64_t) {});
  ios.run();
  ios.reset();
  inspectable_log_files runtime(init, policy);
  std::vector<uint8_t> data(1024, 17);
  for (uint64_t index = 0; index != 3; ++index) {
    raft::test::write_inline(*runtime.log_file_, data.data(), data.size(), index);
  }
  bool truncated = false;
  runtime.log_file_->truncate_suffix(1, data.size(),
    [&](boost::system::error_code ec) { BOOST_CHECK(!ec); truncated = true; });
  BOOST_REQUIRE(truncated);
  // This append used to assert against the pre-truncation last record index.
  raft::test::write_inline(*runtime.log_file_, data.data(), data.size(), 1);
  runtime.blocks_per_extent(1);
  const std::vector<uint8_t> padding(raft::leveldb::BLOCK_SIZE - 2*data.size(), 0);
  raft::test::write_inline(*runtime.log_file_, padding.data(), padding.size(), 1);
  raft::test::write_result<raft::asio::log_files::block_device_type::span_type>([&](auto completion) {
    runtime.log_file_->write(data.data(), 1, 2, std::move(completion));
  }, [&] { ios.run(); ios.reset(); });
  runtime.log_file_->flush_and_sync([](boost::system::error_code ec) { BOOST_CHECK(!ec); });
  ios.run();
  BOOST_CHECK_EQUAL("log_0_0_1.bin", find_log_file_by_id(0).filename().string());
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, RecoveryRejectsUnsealedNonTailExtents,
                      boost::unit_test::data::make({false, true}), multiple)
{
  blocks_per_extent = 2;
  const auto record_size = raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE;
  add_log_records({{record_size, 6}});
  for (uint64_t id = 0; id != (multiple ? 3U : 1U); ++id) {
    const auto path = find_log_file_by_id(id);
    boost::filesystem::rename(path, log_initializer_test_dir /
                              raft::asio::log_files_initializer::extent_metadata::unsealed_path(id, 2*id));
  }
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  bool notified = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type *, uint64_t) { notified = true; });
  BOOST_CHECK_EXCEPTION(ios.run(), std::runtime_error, [](const std::runtime_error & error) {
    return std::string(error.what()).find("Unsealed non-tail log extent:") == 0;
  });
  BOOST_CHECK(!notified);
  BOOST_CHECK(!raft::asio::log_files_initializer::extent_metadata::is_sealed(find_log_file_by_id(0)));
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, RecoveryPreservesFullTailSealingState,
                      boost::unit_test::data::make({false, true}), sealed_tail)
{
  blocks_per_extent = 2;
  const auto record_size = raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE;
  add_log_records({{record_size, 4}});
  if (sealed_tail) {
    boost::filesystem::rename(find_log_file_by_id(1), log_initializer_test_dir / "log_1_2_3.bin");
  } else {
    boost::filesystem::rename(find_log_file_by_id(1), log_initializer_test_dir /
      raft::asio::log_files_initializer::extent_metadata::unsealed_path(1, 2));
  }
  const auto predecessor = find_log_file_by_id(0);
  const auto tail = find_log_file_by_id(1);
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  bool completed = false;
  std::size_t count = 0;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t index) {
    if (record) {
      BOOST_CHECK_EQUAL(count++, index);
    }
    if (!record) {
      completed = true;
    }
  });
  ios.run();
  BOOST_CHECK(completed);
  BOOST_CHECK_EQUAL(count, 4U);
  BOOST_CHECK(find_log_file_by_id(0) == predecessor);
  BOOST_CHECK(find_log_file_by_id(1) == tail);
  BOOST_CHECK_EQUAL(raft::asio::log_files_initializer::extent_metadata::is_sealed(tail), sealed_tail);
}

BOOST_FIXTURE_TEST_CASE(RecoveryRepairsIncompleteRecordAcrossSealedExtents, RaftLogInitializerTestFixture)
{
  blocks_per_extent = 2;
  add_log_records({{3*raft::leveldb::BLOCK_SIZE, 3}});
  boost::filesystem::rename(find_log_file_by_id(4), log_initializer_test_dir /
    raft::asio::log_files_initializer::extent_metadata::unsealed_path(4, 2));
  const auto tail = find_log_file_by_id(4);
  boost::filesystem::resize_file(tail, boost::filesystem::file_size(tail) - 1);
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  bool completed = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t) {
    if (!record) {
      completed = true;
      BOOST_CHECK(find_log_file_by_id(4).empty());
      BOOST_CHECK_EQUAL("log_0_0_0.bin", find_log_file_by_id(0).filename().string());
      BOOST_CHECK_EQUAL("log_1_0_1.bin", find_log_file_by_id(1).filename().string());
      BOOST_CHECK_EQUAL("log_2_1_1.bin", find_log_file_by_id(2).filename().string());
      BOOST_CHECK(!raft::asio::log_files_initializer::extent_metadata::is_sealed(find_log_file_by_id(3)));
    }
  });
  ios.run();
  BOOST_CHECK(completed);
  BOOST_CHECK_EQUAL(2U, recovered.record_to_first_block().size());
  ios.reset();
  raft::asio::log_files_initializer restarted(ios, 0, log_initializer_test_dir);
  std::size_t records = 0;
  bool restarted_complete = false;
  restarted.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t index) {
    if (record) {
      BOOST_CHECK_EQUAL(records++, index);
    } else {
      restarted_complete = true;
    }
  });
  ios.run();
  BOOST_CHECK(restarted_complete);
  BOOST_CHECK_EQUAL(records, 2U);
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, RecoveryRejectsIncorrectSealedEndpoint,
                      boost::unit_test::data::make({0U, 2U}), endpoint)
{
  blocks_per_extent = 2;
  const auto record_size = raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE;
  add_log_records({{record_size, 4}});
  const auto first = find_log_file_by_id(0);
  const auto renamed = log_initializer_test_dir / (endpoint == 0 ? "log_0_0_0.bin" : "log_0_0_2.bin");
  boost::filesystem::rename(first, renamed);
  const auto size = boost::filesystem::file_size(renamed);
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  bool completed = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t) {
    if (!record) {
      completed = true;
    }
  });
  BOOST_CHECK_EXCEPTION(ios.run(), std::runtime_error, [](const std::runtime_error & error) {
    return std::string(error.what()).find("Sealed log extent endpoint does not match contents:") == 0;
  });
  BOOST_CHECK(!completed);
  BOOST_CHECK(boost::filesystem::exists(renamed));
  BOOST_CHECK_EQUAL(boost::filesystem::file_size(renamed), size);
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, RecoveryRejectsShortenedSealedTail,
                      boost::unit_test::data::make({0U, 1U, 2U}), damage)
{
  blocks_per_extent = 2;
  const auto record_size = raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE;
  add_log_records({{record_size, 4}});
  const auto tail = log_initializer_test_dir / "log_1_2_3.bin";
  boost::filesystem::rename(find_log_file_by_id(1), tail);
  const auto size = damage == 0 ? 0 : damage == 1 ? raft::leveldb::BLOCK_SIZE : 2*raft::leveldb::BLOCK_SIZE - 1;
  boost::filesystem::resize_file(tail, size);
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  bool completed = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t) {
    if (!record) {
      completed = true;
    }
  });
  BOOST_CHECK_EXCEPTION(ios.run(), std::runtime_error, [damage](const std::runtime_error & error) {
    const auto message = std::string(error.what());
    return message.find(damage == 2 ? "Incomplete fragment in sealed log extent:"
                                   : "Sealed log extent endpoint does not match contents:") == 0;
  });
  BOOST_CHECK(!completed);
  BOOST_CHECK(boost::filesystem::exists(tail));
  BOOST_CHECK_EQUAL(boost::filesystem::file_size(tail), size);
}

BOOST_FIXTURE_TEST_CASE(RecoveryChecksSealedExtentContainingRecordContinuation, RaftLogInitializerTestFixture)
{
  blocks_per_extent = 2;
  add_log_records({{3*raft::leveldb::BLOCK_SIZE, 2}});
  const auto predecessor = find_log_file_by_id(0);
  BOOST_REQUIRE_EQUAL(predecessor.filename().string(), "log_0_0_0.bin");
  boost::filesystem::rename(predecessor, log_initializer_test_dir / "log_0_0_1.bin");
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  bool completed = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t) {
    if (!record) {
      completed = true;
    }
  });
  BOOST_CHECK_EXCEPTION(ios.run(), std::runtime_error, [](const std::runtime_error & error) {
    return std::string(error.what()).find("Sealed log extent endpoint does not match contents:") == 0;
  });
  BOOST_CHECK(!completed);
  BOOST_CHECK(boost::filesystem::exists(log_initializer_test_dir / "log_0_0_1.bin"));
}

BOOST_FIXTURE_TEST_CASE(InvalidSealedPredecessorDoesNotRepairIncompleteTail, RaftLogInitializerTestFixture)
{
  blocks_per_extent = 2;
  add_log_records({{3*raft::leveldb::BLOCK_SIZE, 3}});
  const auto predecessor = log_initializer_test_dir / "log_3_1_3.bin";
  boost::filesystem::rename(find_log_file_by_id(3), predecessor);
  const auto tail = find_log_file_by_id(4);
  BOOST_REQUIRE(!tail.empty());
  boost::filesystem::resize_file(tail, boost::filesystem::file_size(tail) - 1);
  const auto size = boost::filesystem::file_size(tail);
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  bool completed = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t) {
    if (!record) {
      completed = true;
    }
  });
  BOOST_CHECK_EXCEPTION(ios.run(), std::runtime_error, [](const std::runtime_error & error) {
    return std::string(error.what()).find("Sealed log extent endpoint does not match contents:") == 0;
  });
  BOOST_CHECK(!completed);
  BOOST_CHECK(boost::filesystem::exists(predecessor));
  BOOST_CHECK(boost::filesystem::exists(tail));
  BOOST_CHECK_EQUAL(boost::filesystem::file_size(tail), size);
}

BOOST_FIXTURE_TEST_CASE(RecoveryRepairsSealedTailWithIncompleteCrossExtentRecord, RaftLogInitializerTestFixture)
{
  blocks_per_extent = 2;
  add_log_records({{100, 1}, {3*raft::leveldb::BLOCK_SIZE, 1}});
  const auto boundary = find_log_file_by_id(0);
  BOOST_REQUIRE_EQUAL(boundary.filename().string(), "log_0_0_1.bin");
  for (std::size_t id = 1; !find_log_file_by_id(id).empty(); ++id) {
    BOOST_REQUIRE(boost::filesystem::remove(find_log_file_by_id(id)));
  }
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  unsigned count = 0;
  bool completed = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t index) {
    if (record) {
      BOOST_CHECK_EQUAL(index, 0U);
      ++count;
    } else {
      completed = true;
    }
  });
  ios.run();
  BOOST_CHECK(completed);
  BOOST_CHECK_EQUAL(count, 1U);
  const auto unsealed = find_log_file_by_id(0);
  BOOST_CHECK(!raft::asio::log_files_initializer::extent_metadata::is_sealed(unsealed));
  BOOST_CHECK_EQUAL(boost::filesystem::file_size(unsealed), 100 + raft::leveldb::HEADER_SIZE);
  ios.reset();
  inspectable_log_files runtime(recovered, policy);
  runtime.blocks_per_extent(1);
  std::vector<uint8_t> padding(raft::leveldb::BLOCK_SIZE - (100 + raft::leveldb::HEADER_SIZE), 0);
  raft::test::write_inline(*runtime.log_file_, padding.data(), padding.size(),
                           raft::asio::log_files::block_device_type::no_index());
  const uint8_t data = 17;
  bool appended = false;
  runtime.log_file_->write(&data, 1, 1,
    [&](boost::system::error_code ec, raft::asio::log_files::block_device_type::span_type) {
      BOOST_REQUIRE(!ec);
      appended = true;
    });
  ios.run();
  BOOST_CHECK(appended);
  BOOST_CHECK_EQUAL(find_log_file_by_id(0).filename().string(), "log_0_0_0.bin");
}

BOOST_FIXTURE_TEST_CASE(RecoveryRepairsIncompleteFirstRecordAcrossSealedExtents, RaftLogInitializerTestFixture)
{
  blocks_per_extent = 1;
  add_log_records({{3*raft::leveldb::BLOCK_SIZE, 1}});
  const auto tail = find_log_file_by_id(3);
  BOOST_REQUIRE(!tail.empty());
  boost::filesystem::resize_file(tail, boost::filesystem::file_size(tail) - 1);
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  bool completed = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t) {
    BOOST_CHECK(!record);
    completed = true;
  });
  ios.run();
  BOOST_CHECK(completed);
  BOOST_CHECK(recovered.record_to_first_block().empty());
  for (std::size_t id = 0; id != 4; ++id) {
    BOOST_CHECK(find_log_file_by_id(id).empty());
  }
  ios.reset();
  raft::asio::log_files_initializer restarted(ios, 0, log_initializer_test_dir);
  bool restarted_complete = false;
  restarted.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t) {
    BOOST_CHECK(!record);
    restarted_complete = true;
  });
  ios.run();
  BOOST_CHECK(restarted_complete);
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, RecoveryAtSuffixMetadataTransitionBoundaries,
                      boost::unit_test::data::make({0, 1, 2}), phase)
{
  blocks_per_extent = 2;
  const auto record_size = raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE;
  add_log_records({{record_size, 6}});
  boost::filesystem::remove(find_log_file_by_id(2));
  raft::asio::log_directory directory(ios, log_initializer_test_dir);
  boost::system::error_code ec;
  directory.sync_directory(ec);
  BOOST_REQUIRE(!ec);
  if (phase >= 1) {
    const auto unsealed = log_initializer_test_dir / raft::asio::log_files_initializer::extent_metadata::unsealed_path(1, 2);
    boost::filesystem::rename(find_log_file_by_id(1), unsealed);
    directory.sync_directory(ec);
    BOOST_REQUIRE(!ec);
    if (phase == 2) {
      boost::filesystem::resize_file(unsealed, raft::leveldb::BLOCK_SIZE);
      int fd = ::open(unsealed.c_str(), O_RDWR);
      BOOST_REQUIRE(fd != -1);
      BOOST_REQUIRE_EQUAL(0, ::fsync(fd));
      BOOST_REQUIRE_EQUAL(0, ::close(fd));
    }
  }
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  std::size_t count = 0;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t index) {
    if (record) {
      BOOST_CHECK_EQUAL(count++, index);
    }
  });
  ios.run();
  BOOST_CHECK_EQUAL(phase == 2 ? 3U : 4U, count);
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, RecoveryRejectsMissingDataBeforeLaterExtents,
                      boost::unit_test::data::make({0, 1}), retained_blocks)
{
  blocks_per_extent = 2;
  const auto record_size = raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE;
  add_log_records({{record_size, 6}});
  boost::filesystem::resize_file(find_log_file_by_id(0), retained_blocks*raft::leveldb::BLOCK_SIZE);
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  std::size_t count = 0;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t index) {
    if (record) {
      BOOST_CHECK_EQUAL(count++, index);
    }
  });
  BOOST_CHECK_THROW(ios.run(), std::runtime_error);
  BOOST_CHECK_EQUAL(retained_blocks, count);
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, RecoveryChecksFirstRetainedExtent,
                      boost::unit_test::data::make({0U, 2U}), start_index)
{
  blocks_per_extent = 2;
  const auto record_size = raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE;
  add_log_records({{record_size, 6}});
  set_start_index(start_index);
  BOOST_REQUIRE(boost::filesystem::remove(find_log_file_by_id(0)));
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  uint64_t count = 0;
  bool completed = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t index) {
    if (record) {
      BOOST_CHECK_EQUAL(index, start_index + count++);
    } else {
      completed = true;
    }
  });
  if (start_index == 0) {
    BOOST_CHECK_EXCEPTION(ios.run(), std::runtime_error, [](const std::runtime_error & error) {
      return std::string(error.what()) == "First log extent starts after the log header";
    });
    BOOST_CHECK(!completed);
    BOOST_CHECK_EQUAL(count, 0U);
  } else {
    BOOST_CHECK_NO_THROW(ios.run());
    BOOST_CHECK(completed);
    BOOST_CHECK_EQUAL(count, 4U);
    BOOST_CHECK_EQUAL(recovered.record_to_first_block().size(), 4U);
  }
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, RecoveryChecksInitialContinuation,
                      boost::unit_test::data::make({0U, 1U}) * boost::unit_test::data::make({1U, 3U}),
                      start_index, records)
{
  blocks_per_extent = 2;
  add_log_records({{3*raft::leveldb::BLOCK_SIZE, records}});
  set_start_index(start_index);
  BOOST_REQUIRE(boost::filesystem::remove(find_log_file_by_id(0)));
  const auto next_extent = find_log_file_by_id(1);
  BOOST_REQUIRE(!next_extent.empty());
  const auto size = boost::filesystem::file_size(next_extent);
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  uint64_t count = 0;
  bool completed = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t index) {
    if (record) {
      BOOST_CHECK_EQUAL(index, start_index + count++);
    } else {
      completed = true;
    }
  });
  if (start_index == 0) {
    BOOST_CHECK_EXCEPTION(ios.run(), std::runtime_error, [](const std::runtime_error & error) {
      return std::string(error.what()) == "Missing initial log record fragments";
    });
    BOOST_CHECK(!completed);
    BOOST_CHECK_EQUAL(count, 0U);
    BOOST_CHECK_EQUAL(boost::filesystem::file_size(next_extent), size);
  } else {
    BOOST_CHECK_NO_THROW(ios.run());
    BOOST_CHECK(completed);
    BOOST_CHECK_EQUAL(count, records - 1);
    BOOST_CHECK_EQUAL(recovered.record_to_first_block().size(), records - 1);
  }
}

BOOST_FIXTURE_TEST_CASE(RecoveryRejectsFirstCompleteRecordAfterHeader, RaftLogInitializerTestFixture)
{
  blocks_per_extent = 2;
  const auto record_size = 4*(raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE);
  add_log_records({{record_size, 2}});
  set_start_index(1);
  BOOST_REQUIRE(boost::filesystem::remove(find_log_file_by_id(0)));
  const auto first = find_log_file_by_id(1);
  BOOST_REQUIRE(!first.empty());
  // Keep the checkpointed continuation in the scan with an inconsistent sealed
  // endpoint, so its first complete record appears to be after the header.
  boost::filesystem::rename(first, log_initializer_test_dir / "log_1_0_1.bin");
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  bool notified = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type *, uint64_t) {
    notified = true;
  });
  BOOST_CHECK_EXCEPTION(ios.run(), std::runtime_error, [](const std::runtime_error & error) {
    return std::string(error.what()) == "First recovered log record starts after the log header";
  });
  BOOST_CHECK(!notified);
  BOOST_CHECK_EQUAL(recovered.record_to_first_block().size(), 0U);
}

BOOST_FIXTURE_TEST_CASE(HarnessDoesNotReportDurabilityAfterPublicationFailure, RaftLogInitializerTestFixture)
{
  raft::asio::log_files_initializer init(ios, 0, log_initializer_test_dir);
  init.start([](const raft::leveldb::record_reader::record_type *, uint64_t) {});
  ios.run();
  ios.reset();
  inspectable_log_files runtime(init, policy);
  runtime.blocks_per_extent(2);
  std::vector<uint8_t> data(raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE, 17);
  for (uint64_t index = 0; index != 3; ++index) {
    runtime.process_record(
      std::pair<boost::asio::const_buffer, raft::util::call_on_delete>(boost::asio::buffer(data), [] {}),
      index, [](boost::system::error_code ec) {
        if (ec) {
          throw boost::system::system_error(ec, "append test record");
        }
      });
  }
  boost::filesystem::create_directory(log_initializer_test_dir / "log_0_0_1.bin");
  bool notified = false;
  runtime.handle_timer([&](uint64_t) { notified = true; });
  BOOST_CHECK_THROW(ios.run(), boost::system::system_error);
  BOOST_CHECK(!notified);
  BOOST_CHECK(find_log_file_by_id(1).empty());
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, RecoveryCorruptionCannotCompleteOrSealExtents,
                      boost::unit_test::data::make({0, 1, 2, 3}), damage)
{
  blocks_per_extent = 4;
  const auto record_size = raft::leveldb::BLOCK_SIZE - raft::leveldb::HEADER_SIZE;
  add_log_records({{record_size, 4}});
  const auto unsealed = log_initializer_test_dir /
    raft::asio::log_files_initializer::extent_metadata::unsealed_path(0, 0);
  boost::filesystem::rename(find_log_file_by_id(0), unsealed);
  int fd = ::open(unsealed.c_str(), O_RDWR);
  BOOST_REQUIRE(fd != -1);
  if (damage < 2) {
    const auto offset = damage == 0 ? 0 : raft::leveldb::HEADER_SIZE;
    uint8_t byte;
    BOOST_REQUIRE_EQUAL(1, ::pread(fd, &byte, 1, offset));
    byte ^= 1;
    BOOST_REQUIRE_EQUAL(1, ::pwrite(fd, &byte, 1, offset));
  } else if (damage == 2) {
    std::vector<uint8_t> hole(raft::leveldb::BLOCK_SIZE, 0);
    BOOST_REQUIRE_EQUAL(hole.size(), ::pwrite(fd, hole.data(), hole.size(), raft::leveldb::BLOCK_SIZE));
  } else {
    // Rewrite FULL as an orphan LAST, with the checksum recomputed using the
    // existing encoding so this exercises framing validation, not CRC failure.
    const auto type = static_cast<char>(raft::leveldb::LAST);
    raft::leveldb::log_writer<raft::asio::log_files::block_device_type>::crc_32_c_type type_checksum;
    type_checksum.process_byte(type);
    std::vector<uint8_t> payload(record_size);
    BOOST_REQUIRE_EQUAL(payload.size(), ::pread(fd, payload.data(), payload.size(),
                                                raft::leveldb::BLOCK_SIZE + raft::leveldb::HEADER_SIZE));
    boost::crc_32_type checksum(type_checksum.checksum());
    checksum.process_bytes(payload.data(), payload.size());
    raft::leveldb::fragment_header header;
    header.crc = raft::leveldb::mask_checksum(checksum.checksum());
    header.length = payload.size();
    header.type = type;
    BOOST_REQUIRE_EQUAL(sizeof(header), ::pwrite(fd, &header, sizeof(header), raft::leveldb::BLOCK_SIZE));
  }
  BOOST_REQUIRE_EQUAL(0, ::close(fd));
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  bool completed = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t) {
    if (!record) {
      completed = true;
    }
  });
  BOOST_CHECK_THROW(ios.run(), raft::leveldb::corruption_error);
  BOOST_CHECK(!completed);
  BOOST_CHECK(boost::filesystem::exists(unsealed));
}

BOOST_FIXTURE_TEST_CASE(RecoveryRejectsMissingMiddleBlockBeforeContinuationExtent, RaftLogInitializerTestFixture)
{
  blocks_per_extent = 2;
  add_log_records({{3*raft::leveldb::BLOCK_SIZE, 1}});
  const auto first = find_log_file_by_id(0);
  // Even a sealed predecessor must reject corruption before a continuation.
  int fd = ::open(first.c_str(), O_RDWR);
  BOOST_REQUIRE(fd != -1);
  std::vector<uint8_t> hole(raft::leveldb::BLOCK_SIZE, 0);
  BOOST_REQUIRE_EQUAL(hole.size(), ::pwrite(fd, hole.data(), hole.size(), raft::leveldb::BLOCK_SIZE));
  BOOST_REQUIRE_EQUAL(0, ::close(fd));
  raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
  bool notified = false;
  recovered.start([&](const raft::leveldb::record_reader::record_type *, uint64_t) { notified = true; });
  BOOST_CHECK_THROW(ios.run(), raft::leveldb::corruption_error);
  BOOST_CHECK(!notified);
  BOOST_CHECK(boost::filesystem::exists(first));
}

BOOST_DATA_TEST_CASE_F(RaftLogInitializerTestFixture, TornFragmentHeaderIsRemovedBeforeAppendAndRestart,
                      boost::unit_test::data::xrange(1U, unsigned(raft::leveldb::HEADER_SIZE)) *
                      boost::unit_test::data::make({0U, 1U, 2U, 3U}),
                      header_bytes, prefix)
{
  blocks_per_extent = 1;
  const auto block = raft::leveldb::BLOCK_SIZE;
  if (prefix == 0) {
    add_log_records({{100, 1}});
  } else {
    add_log_records({{100, 1}, {3*block, 1}});
  }
  const auto boundary = prefix < 2 ? 0U : prefix - 1;
  // Keep a torn FULL header, or FIRST/MIDDLE followed by a torn continuation.
  for (std::size_t id = 4; id > boundary; --id) {
    const auto path = find_log_file_by_id(id);
    if (!path.empty()) {
      boost::filesystem::remove(path);
    }
  }
  auto tail = find_log_file_by_id(boundary);
  const auto unsealed = log_initializer_test_dir /
    raft::asio::log_files_initializer::extent_metadata::unsealed_path(boundary, boundary == 0 ? 0 : 1);
  if (tail != unsealed) {
    boost::filesystem::rename(tail, unsealed);
  }
  const auto kept = prefix == 1 ? 100 + raft::leveldb::HEADER_SIZE : 0;
  boost::filesystem::resize_file(unsealed, kept + header_bytes);
  {
    raft::asio::log_files_initializer recovered(ios, 0, log_initializer_test_dir);
    unsigned records = 0;
    bool complete = false;
    recovered.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t index) {
      if (record) {
        BOOST_CHECK_EQUAL(index, 0U);
        ++records;
      } else {
        complete = true;
      }
    });
    ios.run();
    BOOST_REQUIRE(complete);
    BOOST_CHECK_EQUAL(records, prefix == 0 ? 0U : 1U);
    if (prefix == 0) {
      BOOST_CHECK(find_log_file_by_id(0).empty());
    } else {
      BOOST_CHECK_EQUAL(boost::filesystem::file_size(find_log_file_by_id(0)),
                        100 + raft::leveldb::HEADER_SIZE);
      BOOST_CHECK(find_log_file_by_id(1).empty());
    }
    ios.reset();
    inspectable_log_files runtime(recovered, policy);
    runtime.blocks_per_extent(1);
    const std::vector<uint8_t> replacement(100, 7);
    bool appended = false;
    runtime.process_record(
      std::pair<boost::asio::const_buffer, raft::util::call_on_delete>(boost::asio::buffer(replacement), [] {}),
      prefix == 0 ? 0 : 1,
      [&](boost::system::error_code ec) { BOOST_REQUIRE(!ec); appended = true; });
    bool synced = false;
    runtime.log_file_->flush_and_sync([&](boost::system::error_code ec) {
      BOOST_REQUIRE(!ec);
      synced = true;
    });
    ios.run();
    BOOST_REQUIRE(appended);
    BOOST_REQUIRE(synced);
  }
  ios.reset();
  raft::asio::log_files_initializer restarted(ios, 0, log_initializer_test_dir);
  unsigned records = 0;
  bool complete = false;
  restarted.start([&](const raft::leveldb::record_reader::record_type * record, uint64_t index) {
    if (record) {
      BOOST_CHECK_EQUAL(index, records++);
      BOOST_REQUIRE_EQUAL(record->size(), 1U);
      const auto & payload = record->front().fragment();
      BOOST_CHECK_EQUAL(payload.size(), 100U);
      if (prefix == 0 || index == 1) {
        const auto data = raft::slice::buffer_cast<const uint8_t *>(payload);
        BOOST_CHECK(std::all_of(data, data + payload.size(), [](uint8_t byte) { return byte == 7; }));
      } else {
        BOOST_CHECK(check_buffer_contents(payload, 0));
      }
    } else {
      complete = true;
    }
  });
  ios.run();
  BOOST_CHECK(complete);
  BOOST_CHECK_EQUAL(records, prefix == 0 ? 1U : 2U);
}

// TODO: Tests that connect the log initializer to the protocol initializer
