#ifndef _RAFT_LEVELDB_LOG_HH_
#define _RAFT_LEVELDB_LOG_HH_

#include <tuple>
#include <array>
#include <vector>
#include <algorithm>
#include <stdexcept>
#include <string>
#include <memory>
#include <type_traits>
#include <utility>
#include <boost/system/error_code.hpp>

#include "boost/crc.hpp"
#include "boost/dynamic_bitset.hpp"
#include "boost/endian/arithmetic.hpp"

#include "slice.hh"

namespace raft {
  namespace leveldb {

    
    enum record_type { ZERO, FULL, FIRST, MIDDLE, LAST };
    static const int MAX_RECORD_TYPE = LAST;
    static const std::size_t BLOCK_SIZE = 32768;
    // checksum + length + type
    static const std::size_t HEADER_SIZE = 4 + 2 + 1;

    static const uint32_t MASK_DELTA = 0xa282ead8ul;    
    uint32_t mask_checksum(uint32_t crc)
    {
      return ((crc >> 15) | (crc << 17)) + MASK_DELTA;
    }

    uint32_t unmask_checksum(uint32_t crc)
    {
      uint32_t tmp = crc - MASK_DELTA;
      return ((tmp >> 17) | (tmp << 15));
    }

    struct fragment_header
    {
      boost::endian::little_uint32_t crc;
      boost::endian::little_uint16_t length;
      char type;
    };

    // Fail-fast reader contract: callers must discard the reader after corruption.
    // In particular, recovery must not interpret this as EOF or finalize extents.
    class corruption_error : public std::runtime_error
    {
    public:
      explicit corruption_error(const std::string & reason)
        : std::runtime_error("Log corruption: " + reason)
      {
      }
    };

    enum class result_code { ZERO, FULL, FIRST, MIDDLE, LAST, BAD, eEOF, PADDING };

    class fragment_read_result : public std::tuple<raft::slice,raft::slice,result_code>
    {
    public:
      fragment_read_result()
      {
      }       
     fragment_read_result(std::tuple<raft::slice,raft::slice,result_code> && rhs)
        :
        std::tuple<raft::slice,raft::slice,result_code>(std::move(rhs))
      {
      }      
      const raft::slice & fragment() const
      {
        return std::get<0>(*this);
      }
      raft::slice & fragment()
      {
        return std::get<0>(*this);
      }
      const raft::slice & block() const
      {
        return std::get<1>(*this);
      }
      raft::slice & block()
      {
        return std::get<1>(*this);
      }
      result_code type() const
      {
        return std::get<2>(*this);
      }
    };

    template<typename Scheduler>
    class fragment_reader_operator
    {
    public:
      typedef Scheduler scheduler_type;
      typedef raft::slice input_type;
      typedef fragment_read_result output_type;
    private:
      enum state { BEGIN, READ, WRITE, WRITE_EOF, WRITE_INCOMPLETE_HEADER };
      scheduler_type & scheduler_;
      state state_;
      raft::slice block_;
      raft::slice slice_;
      std::size_t offset_;
      std::pair<raft::slice, result_code> output_;
      result_code sync_skip_;
      bool forward_;
      bool eof_;
      bool syncing_;
      bool partial_record_seen_;

      const fragment_header * header() const
      {
	return raft::slice::buffer_cast<const fragment_header *>(slice_);
      }

      result_code header_type() const
      {
	switch(header()->type) {
	case ZERO:
	  return result_code::ZERO;
	case FULL:
	  return result_code::FULL;
	case FIRST:
	  return result_code::FIRST;
	case MIDDLE:
	  return result_code::MIDDLE;
	case LAST:
	  return result_code::LAST;
	default:
	  return result_code::BAD;
	}
      }

      const char * header_string() const
      {
	switch(header()->type) {
	case ZERO:
	  return "ZERO";
	case FULL:
	  return "FULL";
	case MIDDLE:
	  return "MIDDLE";
	case LAST:
	  return "LAST";
	default:
	  return "BAD";
	}
      }

      std::pair<raft::slice, result_code> next_fragment()
      {
	auto buffer_size = raft::slice::buffer_size(slice_);
	BOOST_ASSERT(buffer_size >= HEADER_SIZE);
        if (header_type() == result_code::BAD ||
            (header_type() == result_code::ZERO && header()->length != 0)) {
          throw corruption_error("invalid fragment type at offset " + std::to_string(offset_));
        }
        if (HEADER_SIZE + header()->length > buffer_size) {
          auto expected = (HEADER_SIZE + header()->length);
          const char * header_type_str = header_string();
          auto save = offset_;
          offset_ += raft::slice::buffer_size(slice_);
          auto ret = std::move(slice_);
          slice_.clear();
          if (!eof_) {
            throw corruption_error("invalid fragment length at offset " + std::to_string(save));
          } else {
            // Stop processing but don't make this an error (could be unclean shutdown)
            BOOST_LOG_TRIVIAL(info) << "fragment_reader_operator::next_fragment incomplete EOF block " <<
              "at offset " << save << ": expected fragment "
              "of type " << header_type_str << " and size (including header) " <<
              expected << " available block size " << buffer_size;
            return std::make_pair(std::move(ret), result_code::eEOF);
          }
        }

	if (int(result_code::ZERO) == header()->type && 0 == header()->length) {
          // Retain compatibility with zero padding after a fragment, but do not
          // silently skip an entirely missing block or nonzero interior damage.
          const auto begin = slice::buffer_cast<const uint8_t *>(slice_);
          if (slice_.size() == block_.size() ||
              !std::all_of(begin, begin + slice_.size(), [](uint8_t byte) { return byte == 0; })) {
            throw corruption_error("zero fragment header at offset " + std::to_string(offset_));
          }
          offset_ += raft::slice::buffer_size(slice_);
	  slice_.clear();
	  return std::make_pair(raft::slice(nullptr, 0), result_code::PADDING);
	}

        BOOST_ASSERT(HEADER_SIZE + header()->length <= raft::slice::buffer_size(slice_));
        // Preserve the existing writer encoding: CRC-32 payload seeded with the
        // CRC-32C of the type byte. This is not standard LevelDB CRC-32C.
        boost::crc_optimal<32, 0x1EDC6F41, 0xFFFFFFFF, 0xFFFFFFFF, true, true> type_checksum;
        type_checksum.process_byte(header()->type);
        boost::crc_32_type checksum(type_checksum.checksum());
        checksum.process_bytes(slice::buffer_cast<const uint8_t *>(slice_) + HEADER_SIZE, header()->length);
        if (checksum.checksum() != unmask_checksum(header()->crc)) {
          throw corruption_error("checksum mismatch at offset " + std::to_string(offset_));
        }
	auto tmp = std::make_pair(slice_.share(0, HEADER_SIZE + header()->length), header_type());
        offset_ += HEADER_SIZE + header()->length;
	slice_.trim_prefix(HEADER_SIZE + header()->length);
	return tmp;
      }
	
    public:

      fragment_reader_operator(scheduler_type & scheduler, bool forward, bool syncing=false)
	:
	scheduler_(scheduler),
	state_(BEGIN),
        block_(nullptr, 0),
	slice_(nullptr, 0),
        offset_(0),
	output_({raft::slice(nullptr, 0), result_code::ZERO }),
        sync_skip_(forward ? result_code::LAST : result_code::FIRST),
        forward_(forward),
	eof_(false),
        syncing_(syncing),
        partial_record_seen_(false)
      {
      }
	
      void start()
      {
	state_ = BEGIN;
	eof_ = false;
	on_event();
      }

      void on_event()
      {
	switch(state_) {
	case BEGIN:
	  while(true) {
	    if (raft::slice::buffer_size(slice_) < HEADER_SIZE) {
              if (forward_ && eof_ && slice_.size() != 0) {
                // Probably an incomplete header written out by a crashing writer.
                // Preserve the torn header's location for durable tail repair.
                syncing_ = false;
                scheduler_.request_write(*this);
                state_ = WRITE_INCOMPLETE_HEADER;
                return;
              case WRITE_INCOMPLETE_HEADER:
                scheduler_.write(*this, std::make_tuple(std::move(slice_), block_.share(), result_code::eEOF));
                break;
              }
              {
                const auto begin = slice::buffer_cast<const uint8_t *>(slice_);
                if (!eof_ && slice_.size() != 0 &&
                    !std::all_of(begin, begin + slice_.size(), [](uint8_t byte) { return byte == 0; })) {
                  throw corruption_error("nonzero block trailer at offset " + std::to_string(offset_));
                }
              }
              offset_ += raft::slice::buffer_size(slice_);
              slice_.clear();
              scheduler_.request_read(*this);
              state_ = READ;
              return;
            case READ:
              slice_ = scheduler_.read(*this);
              if (0 == raft::slice::buffer_size(slice_)) {
                // Close up shop.  
                BOOST_LOG_TRIVIAL(info) << "fragment_reader_operator::on_event received block of size "  <<
                  raft::slice::buffer_size(slice_) << " sending EOF";
                slice_.clear();
                scheduler_.request_write(*this);
                state_ = WRITE_EOF;
                return;
              case WRITE_EOF:
                scheduler_.write(*this, std::make_tuple(raft::slice(nullptr, 0), raft::slice(nullptr, 0), result_code::eEOF));
                break;
              } else if (raft::slice::buffer_size(slice_) != BLOCK_SIZE) {
                if (forward_ && eof_) {
                  throw corruption_error("data following a short log block");
                }
                BOOST_ASSERT(forward_ || 0 == raft::slice::buffer_size(block_));
                BOOST_LOG_TRIVIAL(debug) << "fragment_reader_operator::on_event received block of size "  <<
                  raft::slice::buffer_size(slice_) << " setting EOF";
                eof_ = true;
              } else {
                if (forward_ && eof_) {
                  throw corruption_error("data following a short log block");
                }
                eof_ = false;
              }
              // Remember the block we read (may be full or partial).
              block_ = slice_.share();
              // Recheck the size: this block may be shorter than HEADER_SIZE.
              continue;
	    }

	    output_ = next_fragment();
            // If we are syncing forward then we skip result_code::LAST if backward we skip result_code::FIRST
            if (!syncing_ || (output_.second != result_code::MIDDLE && output_.second != sync_skip_)) {
	      if (syncing_ && output_.second != result_code::PADDING) {
		syncing_ = false;
	      }
	      scheduler_.request_write(*this);
	      state_ = WRITE;
	      return;
	    case WRITE:
              scheduler_.write(*this, std::make_tuple(std::move(output_.first), block_.share(), output_.second));
            } else if (syncing_) {
              partial_record_seen_ = true;
            }
          }
        }
      }

      bool partial_record_seen() const
      {
        return partial_record_seen_;
      }

      bool syncing() const
      {
        return syncing_;
      }
    };

    template<typename Scheduler>
    class fragment_reverser_operator
    {
    public:
      typedef Scheduler scheduler_type;
      typedef fragment_read_result input_type;
      typedef fragment_read_result output_type;
    private:
      enum state { BEGIN, READ, WRITE, WRITE_EOF };
      scheduler_type & scheduler_;
      state state_;
      raft::slice current_block_;
      input_type fragment_;
      std::vector<input_type> fragments_;
      std::vector<input_type>::reverse_iterator fragment_it_;

    public:

      fragment_reverser_operator(scheduler_type & scheduler)
        :
        scheduler_(scheduler),
        state_(BEGIN),
        current_block_(nullptr, 0)
      {
      }
        
      void start()
      {
        state_ = BEGIN;
        on_event();
      }

      void on_event()
      {
        switch(state_) {
        case BEGIN:
          while(true) {
            scheduler_.request_read(*this);
            state_ = READ;
            return;
          case READ:
            fragment_ = scheduler_.read(*this);
            
            if (fragments_.size() > 0 && fragment_.block().data() != current_block_.data()) {
              for(fragment_it_ = fragments_.rbegin(); fragment_it_ != fragments_.rend(); ++fragment_it_) {
                scheduler_.request_write(*this);
                state_ = WRITE;
                return;
              case WRITE:
                scheduler_.write(*this, std::move(*fragment_it_));
              }
              fragments_.resize(0);
            }
            if (result_code::eEOF != fragment_.type()) {
              current_block_ = fragment_.block().share();
              fragments_.push_back(std::move(fragment_));
            } else {
              scheduler_.request_write(*this);
              state_ = WRITE_EOF;
              return;
              case WRITE_EOF:
                scheduler_.write(*this, std::move(fragment_));
                break;
            }
          }
        }
      }
    };

    template<typename Scheduler>
    class record_reader_operator
    {
    public:
      typedef Scheduler scheduler_type;
      typedef fragment_read_result input_type;
      typedef std::vector<fragment_read_result> output_type;

    private:
      enum class state { BEGIN, READ, WRITE_FULL, WRITE_LAST, WRITE_EOF };
      scheduler_type & scheduler_;
      output_type record_slices_;
      state state_;
      input_type fragment_;

    public:
      record_reader_operator(scheduler_type & scheduler)
        :
        scheduler_(scheduler),
        state_(state::BEGIN),
        fragment_({ raft::slice(nullptr, 0), raft::slice(nullptr, 0), result_code::BAD })
      {
      }

      bool record_in_progress() const
      {
        return !record_slices_.empty();
      }

      void start()
      {
	state_ = state::BEGIN;
	record_slices_.clear();
	on_event();
      }
	
      void on_event()
      {
	switch(state_) {

	case state::BEGIN:	    

	  while(true) {
	    // Get next fragment 
	    scheduler_.request_read(*this);
	    state_ = state::READ;
	    return;
	  case state::READ:
	    fragment_ = scheduler_.read(*this);

	    // Incorporate fragment
            if(result_code::FULL == fragment_.type()) {
	      scheduler_.request_write(*this);
	      state_ = state::WRITE_FULL;
	      return;
	    case state::WRITE_FULL:
              if (0 == record_slices_.size()) {
                fragment_.fragment().trim_prefix(HEADER_SIZE);
                record_slices_.push_back(std::move(fragment_));
                scheduler_.write(*this, std::move(record_slices_));
                record_slices_.clear();
              } else {
                throw corruption_error("FULL fragment before previous record ended");
              }
            } else if (result_code::MIDDLE == fragment_.type()) {
              if (0 < record_slices_.size()) {
                record_slices_.push_back(std::move(fragment_));
              } else {
                throw corruption_error("MIDDLE fragment without FIRST");
              }
          } else if (result_code::FIRST == fragment_.type()) {
	      if (0 == record_slices_.size()) {
                record_slices_.push_back(std::move(fragment_));
	      } else {
                throw corruption_error("FIRST fragment before previous record ended");
	      }
          } else if (result_code::LAST == fragment_.type()) {
	      if (0 < record_slices_.size()) {
                record_slices_.push_back(std::move(fragment_));
                for(auto & s : record_slices_) {
                  s.fragment().trim_prefix(HEADER_SIZE);
                }
		scheduler_.request_write(*this);
		state_ = state::WRITE_LAST;
		return;
	      case state::WRITE_LAST:
		scheduler_.write(*this, std::move(record_slices_));
                record_slices_.clear();
	      } else {
                throw corruption_error("LAST fragment without FIRST");
	      }
	    } else if (result_code::PADDING == fragment_.type()) {
              // Validated block padding does not end a fragmented record.
            } else if (result_code::eEOF == fragment_.type()) {
	      BOOST_LOG_TRIVIAL(debug) << "record_reader_operator::on_event write eof";
              // Keep headers on EOF fragments so recovery can locate and remove
              // the incomplete final record.
              record_slices_.push_back(std::move(fragment_));
	      scheduler_.request_write(*this);
	      state_ = state::WRITE_EOF;
	      return;
	    case state::WRITE_EOF:
	      scheduler_.write(*this, std::move(record_slices_));
              record_slices_.clear();
	      // Return because the state machine is done
	      return;
	    } else {
              throw corruption_error("unexpected fragment type");
	    }
	  }
	}
      }
    };

    template<typename Scheduler>
    class record_reverse_reader_operator
    {
    public:
      typedef Scheduler scheduler_type;
      typedef fragment_read_result input_type;
      typedef std::vector<std::pair<raft::slice, raft::slice>> output_type;

    private:
      enum class state { BEGIN, READ, WRITE_FULL, WRITE_FIRST, WRITE_EOF };
      scheduler_type & scheduler_;
      output_type record_slices_;
      state state_;
      input_type fragment_;

    public:
      record_reverse_reader_operator(scheduler_type & scheduler)
        :
        scheduler_(scheduler),
        state_(state::BEGIN),
        fragment_({ raft::slice(nullptr, 0), raft::slice(nullptr, 0), result_code::BAD })
      {
      }

      void start()
      {
        state_ = state::BEGIN;
        record_slices_.clear();
        on_event();
      }
        
      void on_event()
      {
        switch(state_) {

        case state::BEGIN:          

          while(true) {
            // Get next fragment 
            scheduler_.request_read(*this);
            state_ = state::READ;
            return;
          case state::READ:
            fragment_ = scheduler_.read(*this);

            // Incorporate fragment
            if(result_code::FULL == fragment_.type()) {
              scheduler_.request_write(*this);
              state_ = state::WRITE_FULL;
              return;
            case state::WRITE_FULL:
              if (!record_slices_.empty()) {
                throw corruption_error("FULL fragment before reverse record ended");
              }
              fragment_.fragment().trim_prefix(HEADER_SIZE);
              scheduler_.write(*this, std::make_pair(std::move(fragment_.fragment()),
                                                     std::move(fragment_.block())));               
            } else if (result_code::MIDDLE == fragment_.type()) {
              if (0 < record_slices_.size()) {
                fragment_.fragment().trim_prefix(HEADER_SIZE);
                record_slices_.push_back(std::make_pair(std::move(fragment_.fragment()),
                                                        std::move(fragment_.block())));
              } else {
                throw corruption_error("MIDDLE fragment without LAST in reverse scan");
              }
            } else if (result_code::FIRST == fragment_.type()) {
              if (0 < record_slices_.size()) {
                fragment_.fragment().trim_prefix(HEADER_SIZE);
                record_slices_.push_back(std::make_pair(std::move(fragment_.fragment()),
                                                        std::move(fragment_.block())));
                std::reverse(record_slices_.begin(), record_slices_.end());
                scheduler_.request_write(*this);
                state_ = state::WRITE_FIRST;
                return;
              case state::WRITE_FIRST:
                scheduler_.write(*this, std::move(record_slices_));
                record_slices_.clear();
              } else {
                throw corruption_error("FIRST fragment without LAST in reverse scan");
              }
            } else if (result_code::LAST == fragment_.type()) {
              if (0 == record_slices_.size()) {
                fragment_.fragment().trim_prefix(HEADER_SIZE);
                record_slices_.push_back(std::make_pair(std::move(fragment_.fragment()),
                                                        std::move(fragment_.block())));
              } else {
                throw corruption_error("LAST fragment before reverse record ended");
              }
            } else if (result_code::PADDING == fragment_.type()) {
              // Validated block padding does not end a fragmented record.
            } else if (result_code::eEOF == fragment_.type()) {
              BOOST_LOG_TRIVIAL(debug) << "record_reverse_reader_operator::on_event write eof";
              record_slices_.clear();
              scheduler_.request_write(*this);
              state_ = state::WRITE_EOF;
              return;
            case state::WRITE_EOF:
              scheduler_.write(*this, std::move(record_slices_));
              record_slices_.clear();
              // Return because the state machine is done
              return;
            } else {
              throw corruption_error("unexpected fragment type in reverse scan");
            }
          }
        }
      }
    };

    class record_reader
    {
    public:
      typedef typename record_reader_operator<record_reader>::output_type record_type;

    private:      
      fragment_reader_operator<record_reader> fragment_op_;
      record_reader_operator<record_reader> record_op_;

      // These are the links/fifos that connect operators.
      // No buffering or read ahead configured right now so these have capacity 1.
      raft::slice block_;
      typename fragment_reader_operator<record_reader>::output_type fragment_;	
      record_type record_;

      // Conceptually (I didn't properly model the data structures yet) each of the above
      // fifos has an input port and output port attached to it (each port belonging to an operator).
      // For each port (i.e. input or output of an operator) we maintain 2 booleans
      // The first indicates whether an operator wants to access the port (requests_)
      // The second indicates whether a port can be access (i.e. fifo corresponding to an output port is empty or 
      // fifo corresponding to an input port is non-empty).
      boost::dynamic_bitset<> requests_;
      boost::dynamic_bitset<> buffers_;

      // HACK:
      enum { FRAGMENT_READ, FRAGMENT_WRITE, RECORD_READ, RECORD_WRITE, NUM_PORTS };

      const char * port_name(std::size_t i)
      {
	switch(i) {
	case 0:
	  return "FRAGMENT_READ";
	case 1:
	  return "FRAGMENT_WRITE";
	case 2:
	  return "RECORD_READ";
	case 3:
	  return "RECORD_WRITE";
	default:
	  return "INVALID PORT";
	}
      }

    public:
      record_reader(bool syncing=false)
	:
        fragment_op_(*this, true, syncing),
	record_op_(*this),
	block_(nullptr, 0),
        fragment_({ raft::slice(nullptr, 0), raft::slice(nullptr, 0), result_code::BAD }),
	requests_(NUM_PORTS),
	buffers_(NUM_PORTS)
      {
	// Writes are unblocked to start since the corresponding
	// fifo is empty to begin
	buffers_.set(FRAGMENT_WRITE);
	buffers_.set(RECORD_WRITE);
	// Now we can start operators
	fragment_op_.start();
	record_op_.start();
      }
	
      void request_write(const fragment_reader_operator<record_reader> & op)
      {
	requests_.set(FRAGMENT_WRITE);
      }
      void request_write(const record_reader_operator<record_reader> & op)
      {
	requests_.set(RECORD_WRITE);
      }
      void request_read(const fragment_reader_operator<record_reader> & op)
      {
	requests_.set(FRAGMENT_READ);
      }
      void request_read(const record_reader_operator<record_reader> & op)
      {
	requests_.set(RECORD_READ);
      }
      typename fragment_reader_operator<record_reader>::input_type && read(const fragment_reader_operator<record_reader> & op)
      {
	buffers_.reset(FRAGMENT_READ);
	return std::move(block_);
      }
      typename record_reader_operator<record_reader>::input_type && read(const record_reader_operator<record_reader> & op)
      {
	buffers_.reset(RECORD_READ);
	buffers_.set(FRAGMENT_WRITE);
	return std::move(fragment_);
      }
      void write(const fragment_reader_operator<record_reader> & op,
		 typename fragment_reader_operator<record_reader>::output_type && frag)
      {
	fragment_ = std::move(frag);
	buffers_.reset(FRAGMENT_WRITE);
	buffers_.set(RECORD_READ);
      }
      void write(const record_reader_operator<record_reader> & op,
                 record_type && rec)
      {
	record_ = std::move(rec);
	buffers_.reset(RECORD_WRITE);
	// TODO: Invoke callback
      }

      void write_block(raft::slice && rec)
      {
	block_ = std::move(rec);
	buffers_.set(FRAGMENT_READ);
      }

      bool can_read_record() const
      {
	return !buffers_.test(RECORD_WRITE);
      }

      bool waiting_on_block() const
      {
        return !buffers_.test(FRAGMENT_READ) && requests_.test(FRAGMENT_READ);
      }

      record_type read_record()
      {
        record_type tmp = std::move(record_);
	buffers_.set(RECORD_WRITE);
	return tmp;
      }

      bool partial_record_seen() const
      {
        return fragment_op_.partial_record_seen();
      }

      bool syncing() const
      {
        return fragment_op_.syncing();
      }

      bool record_in_progress() const
      {
        return record_op_.record_in_progress();
      }

      void run_all_enabled()
      {
	// Run until all requests are blocked (it will
	// require an external event to unblock something).
	bool all_requests_blocked = false;
	while(!all_requests_blocked) {
	  all_requests_blocked = true;
	  auto pos = requests_.find_first();
	  while (pos != boost::dynamic_bitset<>::npos) {
	    if (buffers_.test(pos)) {
	      all_requests_blocked = false;
	      requests_.reset(pos);
	      buffers_.reset(pos);
	      switch(pos) {
	      case FRAGMENT_READ:
	      case FRAGMENT_WRITE:
		fragment_op_.on_event();
		break;
	      case RECORD_READ:
	      case RECORD_WRITE:
		record_op_.on_event();
		break;
	      }
	    }
	    pos = requests_.find_next(pos);
	  }
	}
      }
    };
	
    class reverse_record_reader
    {
    public:
      typedef typename record_reverse_reader_operator<reverse_record_reader>::output_type output_type;
    private:
      fragment_reader_operator<reverse_record_reader> fragment_op_;
      fragment_reverser_operator<reverse_record_reader> reverser_op_;
      record_reverse_reader_operator<reverse_record_reader> record_op_;

      // These are the links/fifos that connect operators.
      // No buffering or read ahead configured right now so these have capacity 1.
      raft::slice block_;
      typename fragment_reader_operator<reverse_record_reader>::output_type fragment_;  
      typename fragment_reverser_operator<reverse_record_reader>::output_type reverser_;        
      typename record_reverse_reader_operator<reverse_record_reader>::output_type record_;

      // Conceptually (I didn't properly model the data structures yet) each of the above
      // fifos has an input port and output port attached to it (each port belonging to an operator).
      // For each port (i.e. input or output of an operator) we maintain 2 booleans
      // The first indicates whether an operator wants to access the port (requests_)
      // The second indicates whether a port can be access (i.e. fifo corresponding to an output port is empty or 
      // fifo corresponding to an input port is non-empty).
      boost::dynamic_bitset<> requests_;
      boost::dynamic_bitset<> buffers_;

      // HACK:
      enum { FRAGMENT_READ, FRAGMENT_WRITE, REVERSER_READ, REVERSER_WRITE, RECORD_READ, RECORD_WRITE, NUM_PORTS };

      const char * port_name(std::size_t i)
      {
        switch(i) {
        case 0:
          return "FRAGMENT_READ";
        case 1:
          return "FRAGMENT_WRITE";
        case 2:
          return "REVERSER_READ";
        case 3:
          return "REVERSER_WRITE";
        case 4:
          return "RECORD_READ";
        case 5:
          return "RECORD_WRITE";
        default:
          return "INVALID PORT";
        }
      }

    public:
      reverse_record_reader(bool syncing=false)
        :
        fragment_op_(*this, false, syncing),
        reverser_op_(*this),
        record_op_(*this),
        block_(nullptr, 0),
        fragment_({ raft::slice(nullptr, 0), raft::slice(nullptr, 0), result_code::BAD }),
        requests_(NUM_PORTS),
        buffers_(NUM_PORTS)
      {
        // Writes are unblocked to start since the corresponding
        // fifo is empty to begin
        buffers_.set(FRAGMENT_WRITE);
        buffers_.set(REVERSER_WRITE);
        buffers_.set(RECORD_WRITE);
        // Now we can start operators
        fragment_op_.start();
        reverser_op_.start();
        record_op_.start();
      }
        
      void request_write(const fragment_reader_operator<reverse_record_reader> & op)
      {
        requests_.set(FRAGMENT_WRITE);
      }
      void request_write(const fragment_reverser_operator<reverse_record_reader> & op)
      {
        requests_.set(REVERSER_WRITE);
      }
      void request_write(const record_reverse_reader_operator<reverse_record_reader> & op)
      {
        requests_.set(RECORD_WRITE);
      }
      void request_read(const fragment_reader_operator<reverse_record_reader> & op)
      {
        requests_.set(FRAGMENT_READ);
      }
      void request_read(const fragment_reverser_operator<reverse_record_reader> & op)
      {
        requests_.set(REVERSER_READ);
      }
      void request_read(const record_reverse_reader_operator<reverse_record_reader> & op)
      {
        requests_.set(RECORD_READ);
      }
      typename fragment_reader_operator<reverse_record_reader>::input_type && read(const fragment_reader_operator<reverse_record_reader> & op)
      {
        buffers_.reset(FRAGMENT_READ);
        return std::move(block_);
      }
      typename fragment_reverser_operator<reverse_record_reader>::input_type && read(const fragment_reverser_operator<reverse_record_reader> & op)
      {
        buffers_.reset(REVERSER_READ);
        buffers_.set(FRAGMENT_WRITE);
        return std::move(fragment_);
      }
      typename record_reverse_reader_operator<reverse_record_reader>::input_type && read(const record_reverse_reader_operator<reverse_record_reader> & op)
      {
        buffers_.reset(RECORD_READ);
        buffers_.set(REVERSER_WRITE);
        return std::move(reverser_);
      }
      void write(const fragment_reader_operator<reverse_record_reader> & op,
                 typename fragment_reader_operator<reverse_record_reader>::output_type && frag)
      {
        fragment_ = std::move(frag);
        buffers_.reset(FRAGMENT_WRITE);
        buffers_.set(REVERSER_READ);
      }
      void write(const fragment_reverser_operator<reverse_record_reader> & op,
                 typename fragment_reverser_operator<reverse_record_reader>::output_type && frag)
      {
        reverser_ = std::move(frag);
        buffers_.reset(REVERSER_WRITE);
        buffers_.set(RECORD_READ);
      }
      void write(const record_reverse_reader_operator<reverse_record_reader> & op,
                 typename record_reverse_reader_operator<reverse_record_reader>::output_type && rec)
      {
        record_ = std::move(rec);
        buffers_.reset(RECORD_WRITE);
        // TODO: Invoke callback
      }
      void write(const record_reverse_reader_operator<reverse_record_reader> & op,
                 std::pair<raft::slice, raft::slice> && rec)
      {
        record_.clear();
        record_.push_back(std::move(rec));
        buffers_.reset(RECORD_WRITE);
        // TODO: Invoke callback
      }

      void write_block(raft::slice && rec)
      {
        block_ = std::move(rec);
        buffers_.set(FRAGMENT_READ);
      }

      bool can_read_record() const
      {
        return !buffers_.test(RECORD_WRITE);
      }

      bool waiting_on_block() const
      {
        return !buffers_.test(FRAGMENT_READ) && requests_.test(FRAGMENT_READ);
      }

      bool partial_record_seen() const
      {
        return fragment_op_.partial_record_seen();
      }

      bool syncing() const
      {
        return fragment_op_.syncing();
      }

      typename record_reverse_reader_operator<reverse_record_reader>::output_type read_record()
      {
        typename record_reverse_reader_operator<reverse_record_reader>::output_type tmp = std::move(record_);
        buffers_.set(RECORD_WRITE);
        return tmp;
      }

      void run_all_enabled()
      {
        // Run until all requests are blocked (it will
        // require an external event to unblock something).
        bool all_requests_blocked = false;
        while(!all_requests_blocked) {
          all_requests_blocked = true;
          auto pos = requests_.find_first();
          while (pos != boost::dynamic_bitset<>::npos) {
            if (buffers_.test(pos)) {
              all_requests_blocked = false;
              requests_.reset(pos);
              buffers_.reset(pos);
              switch(pos) {
              case FRAGMENT_READ:
              case FRAGMENT_WRITE:
                fragment_op_.on_event();
                break;
              case REVERSER_READ:
              case REVERSER_WRITE:
                reverser_op_.on_event();
                break;
              case RECORD_READ:
              case RECORD_WRITE:
                record_op_.on_event();
                break;
              }
            }
            pos = requests_.find_next(pos);
          }
        }
      }
    };

    template<typename _Predicate>
    class reverse_seek
    {
    public:
      enum class state { BEGIN, READ_BLOCK, WRITE_BLOCK, WRITE_BLOCK_EOF, COMPLETE };
    private:
      raft::leveldb::reverse_record_reader reader_;
      raft::leveldb::reverse_record_reader::output_type record_;
      raft::leveldb::reverse_record_reader::output_type::reverse_iterator buffer_it_;
      _Predicate predicate_;
      std::deque<raft::slice> blocks_in_use_;
      std::deque<raft::slice>::iterator in_use_it_;
      raft::slice block_to_return_;
      std::size_t last_block_offset_;
      std::unique_ptr<std::size_t> return_;
      state state_;
      bool done_;
    public:
      reverse_seek(_Predicate && pred)
        :
        predicate_(std::move(pred)),
        last_block_offset_(0),
        state_(state::BEGIN),
        done_(false)
      {
      }

      state current_state() const
      {
        return state_;
      }

      const _Predicate & predicate() const
      {
        return predicate_;
      }
      
      void start()
      {
        done_ = false;
        state_ = state::BEGIN;
        on_event(raft::slice());
      }

      void on_event(raft::slice && block)
      {
        switch(state_) {
        case state::BEGIN:
          while(!done_) {
            BOOST_ASSERT(reader_.waiting_on_block());
            if (reader_.waiting_on_block()) {
              state_ = state::READ_BLOCK;
              return;
            case state::READ_BLOCK:
              if (0 != block.size()) {
                blocks_in_use_.push_back(block.share());
              } else {
                done_ = true;
              }
              reader_.write_block(std::move(block));
              reader_.run_all_enabled();
            }
            while(reader_.can_read_record()) {
              record_ = reader_.read_record();
              if (0 == record_.size()) {
                // We shouldn't see EOF on the record stream until
                // final block has been submitted.
                BOOST_ASSERT(done_);
                break;
              }
              // Update the offset
              // Return any blocks that are no longer in use
              // This makes use of the fact that the reversed list of blocks in the record
              // is a sublist of the in use blocks
              for(buffer_it_ = record_.rbegin(), in_use_it_ = blocks_in_use_.begin(); buffer_it_ != record_.rend(); ) {
                if(in_use_it_->data() != buffer_it_->second.data()) {
                  block_to_return_ = in_use_it_->share();
                  state_ = state::WRITE_BLOCK;
                  return;
                case state::WRITE_BLOCK:
                  last_block_offset_ += in_use_it_->size();
                  in_use_it_ = blocks_in_use_.erase(in_use_it_);
                } else {
                  ++in_use_it_;
                  ++buffer_it_;
                }
              }
              if (predicate_(record_)) {
                done_ = true;
                BOOST_ASSERT(!return_);
                return_ = std::make_unique<std::size_t>(offset());
                break;
              }
              reader_.run_all_enabled();
            }
          }
          for(in_use_it_ = blocks_in_use_.begin(); in_use_it_ != blocks_in_use_.end(); ++in_use_it_) {
            block_to_return_ = in_use_it_->share();
            state_ = state::WRITE_BLOCK_EOF;
            return;
          case state::WRITE_BLOCK_EOF:
            last_block_offset_ += in_use_it_->size();
          }
          state_ = state::COMPLETE;
        }
      }

      // Warning : this is not reliable if state_ == READ_BLOCK
      std::size_t offset() const
      {
        if (!!return_) {
          return *return_;
        }
        auto off = last_block_offset_;
        BOOST_ASSERT(record_.size() <= blocks_in_use_.size());
        for(auto it = record_.rbegin(); it != record_.rend(); ++it) {
          if ((it + 1) != record_.rend()) {
            off += it->second.size();
          } else {
            BOOST_ASSERT(0 == it->first.size() ||
                         reinterpret_cast<const uint8_t *>(it->second.data()) <= reinterpret_cast<const uint8_t *>(it->first.data()));
            BOOST_ASSERT(0 == it->first.size() ||
                         reinterpret_cast<const uint8_t *>(it->first.data()) < reinterpret_cast<const uint8_t *>(it->second.data()) + it->second.size());
            // Offset of beginning of first record fragment from end of the buffer (be sure to account for the
            // header on the fragment).
            off += it->second.size() - std::distance(reinterpret_cast<const uint8_t *>(it->second.data()),
                                                     reinterpret_cast<const uint8_t *>(it->first.data()));
            off += HEADER_SIZE;
          }
        }
        return off;
      }

      raft::slice block_to_return()
      {
        return block_to_return_.share();
      }
    };
        
    template<typename _WritableFileType>
    class log_writer
    {
    public:
      // TODO: Double check this is correct
      typedef boost::crc_optimal<32, 0x1EDC6F41, 0xFFFFFFFF, 0xFFFFFFFF, true, true> crc_32_c_type;
      typedef _WritableFileType writable_file_type;
      typedef typename writable_file_type::span_type span_type;
      typedef typename writable_file_type::span_aggregator_type span_aggregator_type;
    private:
      writable_file_type & file_;
      uint32_t type_checksums_[MAX_RECORD_TYPE+1];
      bool append_in_progress_ {false};

      template<typename ConstSliceSequence, typename Handler>
      struct append_operation : std::enable_shared_from_this<append_operation<ConstSliceSequence, Handler>>
      {
        enum state { BEGIN, POSITION, PADDING, HEADER, PAYLOAD, COMPLETE };
        state state_ {BEGIN};
        log_writer & writer;
        ConstSliceSequence input;
        typename std::remove_reference_t<ConstSliceSequence>::const_iterator current;
        typename std::remove_reference_t<ConstSliceSequence>::const_iterator end;
        uint64_t index;
        Handler handler;
        span_aggregator_type spans;
        fragment_header header;
        std::size_t offset {0};
        std::size_t remaining;
        std::size_t fragment_remaining {0};
        std::size_t write_size {0};
        bool first {true};
        bool driving {false};
        bool ready {true};
        boost::system::error_code error;
        span_type written_span;

        append_operation(log_writer & w, ConstSliceSequence in, uint64_t idx, Handler cb)
          : writer(w), input(std::forward<ConstSliceSequence>(in)),
            current(std::as_const(input).begin()), end(std::as_const(input).end()),
            index(idx), handler(std::move(cb)),
            remaining(slice::total_size(input))
        {
        }

        void prepare_fragment()
        {
          auto available = writer.file_.remaining_in_block();
          auto count = (std::min)(remaining, available - HEADER_SIZE);
          const auto type = first ? (count == remaining ? FULL : FIRST) :
                                    (count == remaining ? LAST : MIDDLE);
          boost::crc_32_type checksum(writer.type_checksums_[type]);
          auto it = current;
          auto position = offset;
          for (auto left = count; left != 0; ) {
            BOOST_ASSERT(it != end);
            const auto size = (std::min)(left, it->size() - position);
            if (size != 0) {
              checksum.process_bytes(slice::buffer_cast<const uint8_t *>(*it) + position, size);
            }
            left -= size;
            ++it;
            position = 0;
          }
          header.crc = mask_checksum(checksum.checksum());
          header.length = count;
          header.type = static_cast<char>(type);
          fragment_remaining = count;
          remaining -= count;
          first = false;
        }

        void write(const uint8_t * data, std::size_t size, uint64_t record_index, state resume)
        {
          ready = false;
          state_ = resume;
          writer.file_.write(data, size, record_index,
            [self = this->shared_from_this()](boost::system::error_code ec, span_type span) {
              self->error = ec;
              self->written_span = span;
              self->ready = true;
              self->run();
            });
        }

        void on_event()
        {
          switch (state_) {
          case BEGIN:
            ready = false;
            state_ = POSITION;
            writer.file_.remaining_in_block(
              [self = this->shared_from_this()](boost::system::error_code ec, std::size_t) {
                self->error = ec;
                self->ready = true;
                self->run();
              });
            return;
          case POSITION:
            if (error) {
              state_ = COMPLETE;
              return;
            }
            do {
              if (writer.file_.remaining_in_block() < HEADER_SIZE) {
                {
                  static const uint8_t zeros[HEADER_SIZE] = {};
                  write(zeros, writer.file_.remaining_in_block(), writable_file_type::no_index(), PADDING);
                }
                return;
              case PADDING:
                if (error) {
                  state_ = COMPLETE;
                  return;
                }
                continue;
              }
              prepare_fragment();
              write(reinterpret_cast<const uint8_t *>(&header), sizeof(header), index, HEADER);
              return;
            case HEADER:
              if (error) {
                state_ = COMPLETE;
                return;
              }
              spans.add(written_span);
              while (fragment_remaining != 0) {
                while (current != end && offset == current->size()) {
                  ++current;
                  offset = 0;
                }
                BOOST_ASSERT(current != end);
                write_size = (std::min)(fragment_remaining, current->size() - offset);
                write(slice::buffer_cast<const uint8_t *>(*current) + offset, write_size, index, PAYLOAD);
                return;
              case PAYLOAD:
                if (error) {
                  state_ = COMPLETE;
                  return;
                }
                spans.add(written_span);
                offset += write_size;
                fragment_remaining -= write_size;
              }
            } while (first || remaining != 0);
            state_ = COMPLETE;
            return;
          case COMPLETE:
            return;
          }
        }

        void run()
        {
          // Inline completions resume this loop rather than recursively calling
          // run once per header, slice, or fragment.
          if (driving) {
            return;
          }
          auto keep_alive = this->shared_from_this();
          driving = true;
          while (ready) {
            on_event();
            if (state_ == COMPLETE) {
              ready = false;
              if (!error) {
                writer.file_.flush();
              }
              writer.append_in_progress_ = false;
              driving = false;
              auto completion = std::move(handler);
              completion(error, error ? span_type{} : spans());
              return;
            }
          }
          driving = false;
        }
      };

    public:
      log_writer(writable_file_type & f)
	:
        file_(f)
      {
	for(int i=0; i<=MAX_RECORD_TYPE; ++i) {
	  crc_32_c_type cksum;
	  cksum.process_byte(static_cast<char>(i));
	  type_checksums_[i] = cksum.checksum();
	}
      }

      // One append at a time. Input bytes must live until completion, which may
      // run inline and reports readable acceptance, not durability. Lvalue slice
      // sequences are borrowed and must remain unchanged until completion;
      // rvalue sequences are moved into the operation.
      template<typename Handler>
      void append_record(const uint8_t * data, std::size_t sz, uint64_t log_index, Handler && handler)
      {
	std::array<slice, 1> slices = { slice(data, sz) };
        append_record(std::move(slices), log_index, std::forward<Handler>(handler));
      }

      template<typename ConstSliceSequence, typename Handler>
      void append_record(ConstSliceSequence && slices, uint64_t log_index, Handler && handler)
      {
        BOOST_ASSERT(!append_in_progress_);
        using input_type = std::conditional_t<std::is_lvalue_reference_v<ConstSliceSequence>,
          const std::remove_reference_t<ConstSliceSequence> &, std::decay_t<ConstSliceSequence>>;
        auto operation = std::make_shared<append_operation<input_type, std::decay_t<Handler>>>(
          *this, std::forward<ConstSliceSequence>(slices), log_index, std::forward<Handler>(handler));
        append_in_progress_ = true;
        operation->run();
      }
    };

  }
}

#endif
