#ifndef RAFT_WRITE_TEST_UTILITIES_HH
#define RAFT_WRITE_TEST_UTILITIES_HH

#include <optional>
#include <utility>
#include <boost/system/system_error.hpp>
#include <boost/test/unit_test.hpp>

namespace raft {
  namespace test {
    // Raw test files have no filename metadata to publish when sealed.
    template<typename File>
    struct sync_on_seal_file : File
    {
      using File::File;

      sync_on_seal_file(File && file) : File(std::move(file))
      {
      }

      template<typename Handler>
      void async_seal(Handler && handler)
      {
        this->async_sync(std::forward<Handler>(handler));
      }
    };

    template<typename Span, typename Start, typename Wait>
    Span write_result(Start && start, Wait && wait)
    {
      std::optional<Span> result;
      boost::system::error_code error;
      start([&](boost::system::error_code ec, Span span) {
        BOOST_REQUIRE(!result);
        result = span;
        error = ec;
      });
      if (!result) {
        wait();
      }
      BOOST_REQUIRE(result);
      if (error) {
        throw boost::system::system_error(error);
      }
      return *result;
    }

    template<typename Span, typename Start>
    Span inline_write_result(Start && start)
    {
      return write_result<Span>(std::forward<Start>(start), [] {});
    }

    template<typename File, typename... Args>
    typename File::span_type write_inline(File & file, Args &&... args)
    {
      return inline_write_result<typename File::span_type>([&](auto completion) {
        file.write(std::forward<Args>(args)..., std::move(completion));
      });
    }

    template<typename Writer, typename... Args>
    typename Writer::span_type append_record_inline(Writer & writer, Args &&... args)
    {
      return inline_write_result<typename Writer::span_type>([&](auto completion) {
        writer.append_record(std::forward<Args>(args)..., std::move(completion));
      });
    }
  }
}

#endif
