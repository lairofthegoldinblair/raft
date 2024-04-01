#ifndef __RAFT_ASIO_SERVER_HH__
#define __RAFT_ASIO_SERVER_HH__

#include <condition_variable>
#include <deque>
#include <iterator>
#include <mutex>
#include <optional>
#include <regex>
#include <set>
#include <thread>

#include "boost/algorithm/string/predicate.hpp"
#include "boost/asio.hpp"
#include "boost/format.hpp"
#include "boost/lexical_cast.hpp"
#include "boost/log/trivial.hpp"

#include "asio/asio_checkpoint.hh"
#include "asio/asio_log.hh"
#include "asio/asio_messages.hh"
#include "asio/basic_file_object.hh"
#include "asio/disk_io_service.hh"
#include "asio/log_directory.hh"
#include "asio/log_header_store.hh"
#include "log/log_extent.hh"
#include "leveldb_log.hh"
#include "log.hh"
#include "log/block_device.hh"
#include "protocol.hh"
#include "slice.hh"
#include "state_machine/session.hh"
#include "util/builder_communicator.hh"
#include "util/protocol_operation.hh"

namespace raft {
  namespace asio {

    class single_thread_checkpoint_policy
    {
    public:
      typedef std::unique_ptr<basic_file_object<disk_io_service>> endpoint_type;
      class service
      {
      private:
        boost::asio::io_context & io_context_;
        
      public:
        service(boost::asio::io_context & ioc)
          :
          io_context_(ioc)
        {
        }
        endpoint_type create()
        {
          return endpoint_type();
        }
        endpoint_type create(int fd)
        {
          return std::make_unique<basic_file_object<disk_io_service>>(io_context_, fd);
        }
        uint64_t seek(endpoint_type & ep, uint64_t offset, file_base::seek_type ty)
        {
          return ep->seek(offset, ty);
        }        
        template<typename MutableBufferSequence, typename _Callback>
        void async_read(endpoint_type & ep, const MutableBufferSequence & buffers, _Callback && cb)
        {
          ep->async_read(buffers, std::move(cb));
        }
        template<typename MutableBufferSequence, typename _Callback>
        void async_read_at(endpoint_type & ep, const MutableBufferSequence & buffers, uint64_t offset, _Callback && cb)
        {
          ep->async_read_at(buffers, offset, std::move(cb));
        }
        template<typename ConstBufferSequence, typename _Callback>
        void async_write(endpoint_type & ep, const ConstBufferSequence & buffers, _Callback && cb)
        {
          ep->async_write(buffers, std::move(cb));
        }
        template<typename _Callback>
        void async_sync(endpoint_type & ep, _Callback && cb)
        {
          ep->async_sync(std::move(cb));
        }
      };
      typedef service service_type;
    };

    // ASIO is thread safe so we can call directly from the protocol thread
    // into it, but all callbacks must be queued between the service threads and
    // the protocol thread.
    class multi_thread_checkpoint_policy
    {
    public:
      template<typename _Callback>
      class read_write_operation : public raft::util::protocol_operation
      {
      private:
        boost::system::error_code ec_;
        std::size_t bytes_transferred_;
        _Callback cb_;
      public:
        read_write_operation(boost::system::error_code ec, size_t bytes_transferred, _Callback && cb)
          :
          raft::util::protocol_operation(&do_complete),
          ec_(ec),
          bytes_transferred_(bytes_transferred),
          cb_(std::move(cb))
        {
        }
        static void do_complete(void * owner, raft::util::protocol_operation * base)
        {
          read_write_operation * op(static_cast<read_write_operation *>(base));
          auto ec = std::move(op->ec_);
          auto bytes_transferred = std::move(op->bytes_transferred_);
          auto cb = std::move(op->cb_);
          delete op;
          if (nullptr != owner) {
            cb(ec, bytes_transferred);
          }
        }
      };

      template<typename _Callback>
      class file_operation : public raft::util::protocol_operation
      {
      private:
        boost::system::error_code ec_;
        _Callback cb_;
      public:
        file_operation(boost::system::error_code ec, _Callback && cb)
          :
          raft::util::protocol_operation(&do_complete),
          ec_(ec),
          cb_(std::move(cb))
        {
        }
        static void do_complete(void * owner, raft::util::protocol_operation * base)
        {
          file_operation * op(static_cast<file_operation *>(base));
          auto ec = std::move(op->ec_);
          auto cb = std::move(op->cb_);
          delete op;
          if (nullptr != owner) {
            cb(ec);
          }
        }
      };

      typedef std::unique_ptr<basic_file_object<disk_io_service>> endpoint_type;
      
      class service
      {
      public:
        typedef typename raft::util::protocol_operation::queue_type protocol_operation_queue_type;        
      private:
        boost::asio::io_context & io_context_;
        std::mutex & mutex_;
        protocol_operation_queue_type & op_queue_;
        
        template <typename _Callback>
        class read_write_callback_wrapper
        {
        private:
          service * service_;
          _Callback cb_;
        public:
          read_write_callback_wrapper(service * s,
                                      _Callback && cb)
            :
            service_(s),
            cb_(std::move(cb))
          {
          }

          read_write_callback_wrapper(read_write_callback_wrapper && ) = default;
          read_write_callback_wrapper(const read_write_callback_wrapper & ) = delete;;
          read_write_callback_wrapper & operator=(read_write_callback_wrapper && ) = default;
          read_write_callback_wrapper & operator=(const read_write_callback_wrapper & ) = delete;;

          void operator()(boost::system::error_code ec, std::size_t bytes_transferred)
          {
            auto op = new read_write_operation<_Callback>(ec, bytes_transferred, std::move(this->cb_));
            {
              std::unique_lock<std::mutex> lk(service_->mutex_);
              service_->op_queue_.push_back(*op);
            }
          }
        };

        template <typename _Callback>
        class file_callback_wrapper
        {
        private:
          service * service_;
          _Callback cb_;
        public:
          file_callback_wrapper(service * s,
                                _Callback && cb)
            :
            service_(s),
            cb_(std::move(cb))
          {
          }

          file_callback_wrapper(file_callback_wrapper && ) = default;
          file_callback_wrapper(const file_callback_wrapper & ) = delete;;
          file_callback_wrapper & operator=(file_callback_wrapper && ) = default;
          file_callback_wrapper & operator=(const file_callback_wrapper & ) = delete;;

          void operator()(boost::system::error_code ec)
          {
            auto op = new file_operation<_Callback>(ec, std::move(this->cb_));
            {
              std::unique_lock<std::mutex> lk(service_->mutex_);
              service_->op_queue_.push_back(*op);
            }
          }
        };
      public:
        service(boost::asio::io_context & ioc,
                std::mutex & mutex,
                protocol_operation_queue_type & op_queue)
          :
          io_context_(ioc),
          mutex_(mutex),
          op_queue_(op_queue)
        {
        }
        endpoint_type create()
        {
          return endpoint_type();
        }
        endpoint_type create(int fd)
        {
          return std::make_unique<basic_file_object<disk_io_service>>(io_context_, fd);
        }
        uint64_t seek(endpoint_type & ep, uint64_t offset, file_base::seek_type ty)
        {
          return ep->seek(offset, ty);
        }        
        template<typename MutableBufferSequence, typename _Callback>
        void async_read(endpoint_type & ep, const MutableBufferSequence & buffers, _Callback && cb)
        {
          ep->async_read(buffers, read_write_callback_wrapper<_Callback>(this, std::move(cb)));
        }
        template<typename MutableBufferSequence, typename _Callback>
        void async_read_at(endpoint_type & ep, const MutableBufferSequence & buffers, uint64_t offset, _Callback && cb)
        {
          ep->async_read_at(buffers, offset, read_write_callback_wrapper<_Callback>(this, std::move(cb)));
        }
        template<typename ConstBufferSequence, typename _Callback>
        void async_write(endpoint_type & ep, const ConstBufferSequence & buffers, _Callback && cb)
        {
          ep->async_write(buffers, read_write_callback_wrapper<_Callback>(this, std::move(cb)));
        }
        template<typename _Callback>
        void async_sync(endpoint_type & ep, _Callback && cb)
        {
          ep->async_sync(file_callback_wrapper<_Callback>(this, std::move(cb)));
        }
      };
      typedef service service_type;
    };

    struct communicator_peer
    {
      enum connection_state { DISCONNECTED, CONNECTING, CONNECTED };
      boost::asio::ip::tcp::endpoint peer_endpoint;
      boost::asio::ip::tcp::socket peer_socket;
      std::deque<std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete>> write_queue;
      connection_state state;
      bool write_outstanding;

      communicator_peer(boost::asio::io_service & ios)
	:
	peer_socket(ios),
        state(DISCONNECTED),
        write_outstanding(false)
      {
      }

      ~communicator_peer()
      {
        if (peer_socket.is_open()) {
          boost::system::error_code ec;
          peer_socket.shutdown(boost::asio::ip::tcp::socket::shutdown_both, ec);
          peer_socket.close(ec);
        }
      }
    };

    inline const char * to_string(communicator_peer::connection_state s)
    {
      switch(s) {
      case communicator_peer::DISCONNECTED:
        return "DISCONNECTED";
      case communicator_peer::CONNECTING:
        return "CONNECTING";
      case communicator_peer::CONNECTED:
        return "CONNECTED";
      default:
        return "UNKNOWN";
      }
    }

    template<typename T>
    class asio_tcp_base_communicator_single_thread_policy
    {
    public:
      typedef size_t endpoint;
    private:
      T & base_communicator()
      {
        return *static_cast<T *>(this);
      }

    protected:
      void internal_send(endpoint ep, const std::string & addr, std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete> && buf)
      {
        base_communicator().send_buffer(ep, addr, std::move(buf));
      }

      void dispatch()
      {
      }
    };

    template<typename T>
    class asio_tcp_base_communicator_multi_thread_policy
    {
    public:
      typedef size_t endpoint;
      struct message_and_endpoint
      {
        endpoint ep;
        std::string addr;
        std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete> buf;
      };
    private:
      std::deque<message_and_endpoint> thread_queue_;
      std::mutex mutex_;

      T & base_communicator()
      {
        return *static_cast<T *>(this);
      }

    protected:
      void internal_send(endpoint ep, const std::string & addr, std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete> && buf)
      {
        std::lock_guard<std::mutex> lk(mutex_);
        thread_queue_.push_front( { ep, addr, std::move(buf) } );
      }
      void dispatch()
      {
        std::deque<message_and_endpoint> tmp;
        {
          std::lock_guard<std::mutex> lk(mutex_);
          std::swap(tmp, thread_queue_);
        }
        while(!tmp.empty()) {
          base_communicator().send_buffer(tmp.back().ep, tmp.back().addr, std::move(tmp.back().buf));
          tmp.pop_back();
        }
      }
    };

    template<typename _Messages, typename _Serialization>
    class asio_tcp_base_communicator : public asio_tcp_base_communicator_multi_thread_policy<asio_tcp_base_communicator<_Messages, _Serialization>>
    {
    public:
      typedef size_t endpoint;    
      typedef serialization<_Messages, _Serialization> serialization_type;
      friend asio_tcp_base_communicator_multi_thread_policy<asio_tcp_base_communicator<_Messages, _Serialization>>;
    private:
      
      boost::asio::io_service & io_service_;
      boost::asio::ip::tcp::endpoint endpoint_;
      // This contains all sockets regardless of state
      std::map<std::string, std::shared_ptr<communicator_peer> > sockets_;
      // As a perf optimization (avoiding scan through all sockets in handle_timer), put disconnected sockets here as well
      std::map<std::string, std::shared_ptr<communicator_peer> > disconnected_;

      struct connect_and_send_handler
      {
        asio_tcp_base_communicator * this_;
        std::string addr;
        std::shared_ptr<communicator_peer> socket_;

        connect_and_send_handler(asio_tcp_base_communicator * _this, std::string && _addr, std::shared_ptr<communicator_peer> socket)
          :
          this_(_this),
          addr(std::move(_addr)),
          socket_(socket)
        {
        }

        void operator()(boost::system::error_code ec)
        {
          BOOST_ASSERT(socket_->state = communicator_peer::CONNECTING);
          if (ec) {
            BOOST_LOG_TRIVIAL(warning) << "asio_tcp_base_communicator " << this_->endpoint_ << " failed to connect to " << addr <<
              ": " << ec;            
            socket_->state = communicator_peer::DISCONNECTED;
            this_->disconnected_.emplace(addr, socket_);
            return;
          }
          socket_->state = communicator_peer::CONNECTED;
          BOOST_LOG_TRIVIAL(info) << "asio_tcp_base_communicator " << this_->endpoint_ << " connected to " << addr;
          this_->send_next(addr, socket_);
          // BOOST_LOG_TRIVIAL(trace) << "asio_tcp_base_communicator " << this_->endpoint_ << " sending " << boost::asio::buffer_size(buf) <<
          //   " bytes for operation " << reinterpret_cast<const rpc_header *>(buf[0].data())->operation <<
          //   " to " << ocket_[addr]->peer_endpoint;
        }
      };

      void send_next(const std::string & addr, std::shared_ptr<communicator_peer> socket)
      {
        // Perform any policy dispatch prior to checking socket queues
        this->dispatch();

        if(socket->write_queue.empty()) {
          return;
        }
	if (socket->state == communicator_peer::CONNECTED && !socket->write_outstanding) {
          auto buf = socket->write_queue.back().first;
          BOOST_ASSERT(nullptr != buf[0].data() && nullptr != buf[1].data());
	  BOOST_LOG_TRIVIAL(trace) << "asio_tcp_base_communicator " << endpoint_ << " sending " << boost::asio::buffer_size(buf) <<
	      " bytes for operation " << reinterpret_cast<const rpc_header *>(buf[0].data())->operation <<
	      " to " << socket->peer_endpoint;
          socket->write_outstanding = true;
	  boost::asio::async_write(socket->peer_socket,
				   buf,
				   [this, sock_addr = std::string(addr), sock = socket](boost::system::error_code ec, std::size_t bytes_transferred) {
                                     BOOST_ASSERT(sock->write_outstanding);
                                     BOOST_ASSERT(!sock->write_queue.empty());
                                     sock->write_outstanding = false;
                                     if (ec) {
                                       BOOST_LOG_TRIVIAL(warning) << "asio_tcp_base_communicator " << this->endpoint_ << " error writing to " << sock_addr
                                                                  << ": " << ec << ". Closing socket and reconnecting.";
                                       sock->peer_socket.shutdown(boost::asio::ip::tcp::socket::shutdown_both, ec);
                                       if (ec) {
                                         BOOST_LOG_TRIVIAL(warning) << "asio_tcp_base_communicator " << this->endpoint_ << " error shutting down socket to " << sock_addr
                                                                    << ": " << ec;
                                       }
                                       sock->peer_socket.close(ec);
                                       if (ec) {
                                         BOOST_LOG_TRIVIAL(warning) << "asio_tcp_base_communicator " << this->endpoint_ << " error closing socket to " << sock_addr
                                                                    << ": " << ec;
                                       }
                                       sock->state = communicator_peer::DISCONNECTED;
                                       this->disconnected_.emplace(sock_addr, sock);
                                     } else {
                                       BOOST_ASSERT(bytes_transferred == boost::asio::buffer_size(sock->write_queue.back().first));
                                       sock->write_queue.pop_back();                                       
                                       this->send_next(sock_addr, sock);
                                       BOOST_LOG_TRIVIAL(trace) << "asio_tcp_base_communicator " << this->endpoint_ << " completed write to " << sock_addr
                                                                << ", write_queue.size()=" << sock->write_queue.size();
                                     }
				   });
	}
      }

      void send_buffer(endpoint ep, const std::string & addr, std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete> && buf)
      {
	BOOST_LOG_TRIVIAL(trace) << "Entering asio_tcp_base_communicator::send_buffer on " << endpoint_;
	// TODO: Make sure at most one send outstanding on each socket?
	auto sit = sockets_.find(addr);
 	if (sit == sockets_.end()) {
	  // Only handling v4 addresses
	  auto pos = addr.find_last_of(':');
	  auto v4address = boost::asio::ip::address_v4::from_string(addr.substr(0, pos));
	  auto port = boost::lexical_cast<unsigned short>(addr.substr(pos+1));
	  auto ins_it = sockets_.emplace(addr, std::shared_ptr<communicator_peer>(new communicator_peer(io_service_)));
	  ins_it.first->second->peer_endpoint.address(v4address);
	  ins_it.first->second->peer_endpoint.port(port);
          ins_it.first->second->state = communicator_peer::CONNECTING;
          BOOST_ASSERT(nullptr != buf.first[0].data() && nullptr != buf.first[1].data());
	  ins_it.first->second->write_queue.push_front(std::move(buf));
          BOOST_LOG_TRIVIAL(info) << "asio_tcp_base_communicator " << endpoint_ << " connecting to " << addr;
          if (0 == ins_it.first->second->write_queue.size() % 100) {
            BOOST_LOG_TRIVIAL(warning) << "asio_tcp_base_communicator " << endpoint_ << " write queue for " << addr
                                       << " has " << ins_it.first->second->write_queue.size() << " elements"
                                       << ", write_outstanding=" << (ins_it.first->second->write_outstanding ? "true" : "false")
                                       << ", state=" << to_string(ins_it.first->second->state);
          }
          BOOST_LOG_TRIVIAL(trace) << "asio_tcp_base_communicator " << endpoint_ << " write queue for " << addr
                                   << " has " << ins_it.first->second->write_queue.size() << " elements"
                                   << ", write_outstanding=" << (ins_it.first->second->write_outstanding ? "true" : "false")
                                   << ", state=" << to_string(ins_it.first->second->state);
          ins_it.first->second->peer_socket.async_connect(ins_it.first->second->peer_endpoint, connect_and_send_handler(this, std::string(addr), ins_it.first->second));
	} else {
          BOOST_ASSERT(nullptr != buf.first[0].data() && nullptr != buf.first[1].data());
          sit->second->write_queue.push_front(std::move(buf));
          if (0 == sit->second->write_queue.size() % 100) {
            BOOST_LOG_TRIVIAL(warning) << "asio_tcp_base_communicator " << endpoint_ << " write queue for " << addr
                                       << " has " << sit->second->write_queue.size() << " elements"
                                       << ", write_outstanding=" << (sit->second->write_outstanding ? "true" : "false")
                                       << ", state=" << to_string(sit->second->state);
          }
          BOOST_LOG_TRIVIAL(trace) << "asio_tcp_base_communicator " << endpoint_ << " write queue for " << addr
                                   << " has " << sit->second->write_queue.size() << " elements"
                                   << ", write_outstanding=" << (sit->second->write_outstanding ? "true" : "false")
                                   << ", state=" << to_string(sit->second->state);
          if (sit->second->state == communicator_peer::CONNECTED) {
            send_next(addr, sit->second);
          } else if (sit->second->state == communicator_peer::DISCONNECTED) {
            BOOST_ASSERT(disconnected_.end() != disconnected_.find(addr));
            disconnected_.erase(addr);
            sit->second->state = communicator_peer::CONNECTING;
            BOOST_LOG_TRIVIAL(info) << "asio_tcp_base_communicator " << endpoint_ << " connecting to " << sit->first;
            sit->second->peer_socket.async_connect(sit->second->peer_endpoint, connect_and_send_handler(this, std::string(addr), sit->second));
          }
        }
      }

    protected:
      asio_tcp_base_communicator(boost::asio::io_service & ios,
                             const boost::asio::ip::tcp::endpoint & endpoint)
	:
	io_service_(ios),
	endpoint_(endpoint)
      {
      }

      template<typename _T>
      void send(endpoint ep, const std::string & addr, _T && msg)
      {
        // TODO: Fix this!!!!!!
        std::size_t sz = 128*1024;
	  uint8_t * mem = new uint8_t [sz];
	  auto buf = serialization_type::serialize(boost::asio::buffer(mem, sz), std::move(msg));
          for(const auto & b : buf.first) {
            BOOST_LOG_TRIVIAL(trace) << "asio_tcp_base_commmunicator at " << endpoint_ << " sending to Server(" << ep << ") at address " << addr << " : " << raft::slice(reinterpret_cast<const uint8_t *>(b.data()), b.size());
          }
	  this->internal_send(ep, addr, std::move(buf));
      }

    public:
      void handle_timer()
      {
        // Initiate connections for any disconnected sockets.
        if (!disconnected_.empty()) {
          for(auto & s : disconnected_) {
            BOOST_ASSERT(s.second->state == communicator_peer::DISCONNECTED);
            s.second->state = communicator_peer::CONNECTING;
            BOOST_LOG_TRIVIAL(info) << "asio_tcp_base_communicator " << endpoint_ << " connecting to " << s.first;
            s.second->peer_socket.async_connect(s.second->peer_endpoint, connect_and_send_handler(this, std::string(s.first), s.second));
          }
          disconnected_.clear();
        }
        // Perform any policy dispatch
        this->dispatch();
      }

      void shutdown()
      {
        boost::system::error_code ec;
        for(auto & sock : sockets_) {
          sock.second->peer_socket.shutdown(boost::asio::ip::tcp::socket::shutdown_both, ec);
          sock.second->peer_socket.close(ec);
        }
      }
    };

    template<typename _Builders, typename _Serialization>
    struct asio_tcp_communicator_metafunction
    {
      template <typename _Messages>
      struct apply
      {
        typedef raft::util::builder_communicator<_Messages, _Builders, asio_tcp_base_communicator<_Messages, _Serialization>> type;
      };
    };

    template<typename _Serialization>
    struct checkpoint_metafunction
    {
      template <typename _Messages>
      struct apply
      {
        typedef raft::asio::checkpoint_data_store<_Messages, _Serialization, multi_thread_checkpoint_policy> type;
      };
    };

    template<typename _BackingStore>
    struct in_memory_log_metafunction
    {
      template <typename _LogEntry, typename _LogEntryTraits>
      struct apply
      {
        typedef raft::in_memory_log<_LogEntry, _LogEntryTraits, _BackingStore> type;
      };
    };

    template<typename _Dispatcher>
    class raft_receiver
    {
    public:
      typedef _Dispatcher dispatcher_type;
    protected:
      boost::asio::ip::tcp::socket socket_;
      boost::asio::ip::tcp::endpoint endpoint_;
      rpc_header header_;
      uint8_t * buffer_;
      std::size_t buffer_size_;
      raft::util::call_on_delete deleter_;
      dispatcher_type dispatcher_;
      uint64_t my_cluster_id_;
      
      void dispatch(boost::asio::const_buffer buf)
      {
	uint16_t op = header_.operation;
	dispatcher_(op, buf, std::move(deleter_));
	if (!deleter_) {
          buffer_ = nullptr;
          buffer_size_ = 0;
	}
      }

      void shutdown_socket()
      {
        boost::system::error_code ec;
        socket_.shutdown(boost::asio::ip::tcp::socket::shutdown_both, ec);
        if (ec) {
          BOOST_LOG_TRIVIAL(warning) << "[raft_reciever::shutdown_socket] Server(" << my_cluster_id_ << ") at " << endpoint_ << " Error shutting down socket: " << ec;
        }
        socket_.close(ec);
        if (ec) {
          BOOST_LOG_TRIVIAL(warning) << "[raft_reciever::shutdown_socket] Server(" << my_cluster_id_ << ") at " << endpoint_ << " Error closing socket: " << ec;
        }
      }

      void handle_body_read(boost::system::error_code ec, std::size_t bytes_transferred)
      {
	if (ec) {
          BOOST_LOG_TRIVIAL(warning) << "[raft_reciever::handle_body_read] Server(" << my_cluster_id_ << ") at " << endpoint_ << " Error reading socket: " << ec
                                     << ".  Shutting down socket.";
          shutdown_socket();
          return;
	}
        BOOST_LOG_TRIVIAL(trace) << "[raft_receiver::handle_body_read] Server(" << my_cluster_id_ << ") at " << endpoint_ << " handle_body_read : " << raft::slice(&buffer_[0], bytes_transferred);
        dispatch(boost::asio::const_buffer(&buffer_[0], bytes_transferred));
	header_.magic = rpc_header::POISON;
	header_.payload_length = 0;
	boost::asio::async_read(socket_,
				boost::asio::buffer(&header_, sizeof(rpc_header)),
				std::bind(&raft_receiver::handle_header_read, this, std::placeholders::_1, std::placeholders::_2));
      }

      void handle_header_read(boost::system::error_code ec, std::size_t bytes_transferred)
      {
	if (ec) {
          BOOST_LOG_TRIVIAL(warning) << "[raft_reciever::handle_header_read] Server(" << my_cluster_id_ << ") at " << endpoint_ << " Error reading socket: " << ec << ".  Read " << bytes_transferred << " of " << sizeof(rpc_header)
                                   << " header bytes";
          if (bytes_transferred > 0) {
            BOOST_LOG_TRIVIAL(warning) << "[raft_reciever::handle_header_read] Server(" << my_cluster_id_ << ") at " << endpoint_ << " header read = { \"magic\" = " << header_.magic << ", \"payload_length\" = " << header_.payload_length << " }";
          }
          shutdown_socket();
	  return;
	}
	BOOST_ASSERT(bytes_transferred == sizeof(rpc_header));
	BOOST_ASSERT(header_.magic == rpc_header::MAGIC());
	BOOST_ASSERT(header_.payload_length > 0);
        BOOST_LOG_TRIVIAL(trace) << "[raft_reciever::handle_header_read] Server(" << my_cluster_id_
                                 << ") at " << endpoint_
                                 << " header read = { \"magic\" = " << (uint16_t) header_.magic
                                 << ", \"payload_length\" = " << (uint32_t) header_.payload_length
                                 << ", \"service\" = " << (uint16_t) header_.service
                                 << ", \"operation\" = " << (uint16_t) header_.operation
                                 << " }";
        if (buffer_size_ < header_.payload_length) {
          // Don't worry about overwriting buffer_ since deleter_ has a copy of it
          buffer_ = new uint8_t[header_.payload_length];
          buffer_size_ = header_.payload_length;
          deleter_ = raft::util::call_on_delete([ptr = buffer_](){ delete [] ptr; });
        }
        BOOST_ASSERT(buffer_ != nullptr);
        BOOST_ASSERT(deleter_);
        
	boost::asio::async_read(this->socket_,
				boost::asio::buffer(&buffer_[0], header_.payload_length),
				std::bind(&raft_receiver::handle_body_read, this, std::placeholders::_1, std::placeholders::_2));
      }
      
    public:

      virtual ~raft_receiver()
      {
        if (socket_.is_open()) {
          boost::system::error_code ec;
          socket_.shutdown(boost::asio::ip::tcp::socket::shutdown_both, ec);
          socket_.close(ec);
        }
      }
      
      template<typename _Callback>
      raft_receiver(uint64_t server_id, boost::asio::ip::tcp::socket && s, boost::asio::ip::tcp::endpoint && e, _Callback && dispatcher)
	:
	socket_(std::move(s)),
	endpoint_(std::move(e)),
	buffer_(nullptr),
        buffer_size_(0),
	dispatcher_(std::move(dispatcher)),
        my_cluster_id_(server_id)
      {
	header_.magic = rpc_header::POISON;
	header_.payload_length = 0;
	boost::asio::async_read(socket_,
				boost::asio::buffer(&header_, sizeof(rpc_header)),
				std::bind(&raft_receiver::handle_header_read, this, std::placeholders::_1, std::placeholders::_2));
      }
    };

    template<typename _Messages, typename _Builders, typename _Serialization, typename _Protocol, typename _Client, typename _ClientSessionManager>
    class client_dispatcher
    {
    public:
      typedef serialization<_Messages, _Serialization> serialization_type;
      typedef _Messages messages_type;
      typedef _Builders builders_type;
      typedef _Protocol protocol_type;
      typedef _Client client_type;
      typedef _ClientSessionManager session_manager_type;
      typedef typename messages_type::client_result_type client_result_type;
    private:
      protocol_type & protocol_;
      session_manager_type & session_manager_;
      client_type * client_;
    public:
      client_dispatcher(protocol_type & protocol, session_manager_type & session_manager)
    	:
    	protocol_(protocol),
        session_manager_(session_manager),
    	client_(nullptr)
      {
      }
      void set_client(client_type * client)
      {
	client_ = client;
      }
      void operator()(uint16_t op, boost::asio::const_buffer buf, raft::util::call_on_delete && deleter)
      {
    	switch(op) {
    	case serialization_type::SET_CONFIGURATION_REQUEST:
    	  {
    	    protocol_.on_set_configuration(*client_, serialization_type::deserialize_set_configuration_request(buf, std::move(deleter)), std::chrono::steady_clock::now());
    	    break;
    	  }
    	case serialization_type::GET_CONFIGURATION_REQUEST:
    	  {
            auto callback = [this](client_result_type result, uint64_t id, std::vector<std::pair<uint64_t, std::string>> && cfg) {
                              this->client_->on_get_configuration_response(result, id, std::move(cfg));
                            };
    	    protocol_.on_get_configuration(std::move(callback), serialization_type::deserialize_get_configuration_request(buf, std::move(deleter)), std::chrono::steady_clock::now());
    	    break;
    	  }
        case serialization_type::OPEN_SESSION_REQUEST:
          {
    	    session_manager_.on_open_session(client_, serialization_type::deserialize_open_session_request(buf, std::move(deleter)), std::chrono::steady_clock::now());
            break;
          }
        case serialization_type::CLOSE_SESSION_REQUEST:
          {
    	    session_manager_.on_close_session(client_, serialization_type::deserialize_close_session_request(buf, std::move(deleter)), std::chrono::steady_clock::now());
            break;
          }
        case serialization_type::LINEARIZABLE_COMMAND_REQUEST:
          {
    	    session_manager_.on_linearizable_command(client_, serialization_type::deserialize_linearizable_command_request(buf, std::move(deleter)), std::chrono::steady_clock::now());
            break;
          }
    	default:
    	  BOOST_LOG_TRIVIAL(error) << "client_dispatcher received unsupported operation " << op;
    	  break;
    	}
      }
    };

    template<typename T>
    class raft_client_single_thread_policy
    {
    public:
      typedef size_t endpoint;
    private:
      T & base_client()
      {
        return *static_cast<T *>(this);
      }

    protected:
      void internal_send(std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete> && buf)
      {
        base_client().send_buffer(std::move(buf));
      }
    public:
      static void handle_timer()
      {
      }
    };

    template<typename T>
    class raft_client_multi_thread_policy
    {
    private:
      static std::deque<std::pair<T *, std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete>>> & thread_queue()
      {
        static std::deque<std::pair<T *, std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete>>> thread_queue_;
        return thread_queue_;
      }
      
      static std::mutex & mutex()
      {
        static std::mutex mutex_;
        return mutex_;
      }

      T & base_client()
      {
        return *static_cast<T *>(this);
      }

    protected:
      void internal_send(std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete> && buf)
      {
        std::lock_guard<std::mutex> lk(mutex());
        thread_queue().push_front(std::make_pair(&base_client(), std::move(buf)));
      }
    public:
      static void handle_timer()
      {
        std::deque<std::pair<T *, std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete>>> tmp;
        {
          std::lock_guard<std::mutex> lk(mutex());
          std::swap(tmp, thread_queue());
        }
        while(!tmp.empty()) {
          tmp.back().first->send_buffer(std::move(tmp.back().second));
          tmp.pop_back();
        }
      }
    };

    // This is both a client communicator and receiver
    template<typename _Messages, typename _Builders, typename _Serialization, typename _Protocol, typename _ClientSessionManager>
    class raft_client : public raft_receiver<client_dispatcher<_Messages, _Builders, _Serialization, _Protocol, raft_client<_Messages, _Builders, _Serialization, _Protocol, _ClientSessionManager>, _ClientSessionManager>>, public raft_client_multi_thread_policy<raft_client<_Messages, _Builders, _Serialization, _Protocol, _ClientSessionManager>>, public raft::client_completion_operation<_Messages>
    {
    private:
      std::deque<std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete>> write_queue_;
      bool write_outstanding_;

      void handle_send(boost::system::error_code ec, std::size_t bytes_transferred)
      {
        BOOST_ASSERT(write_outstanding_);
        BOOST_ASSERT(!write_queue_.empty());
        write_outstanding_ = false;
        if(ec) {
          BOOST_LOG_TRIVIAL(warning) << "[raft_client::handle_send] error writing to client " << ec;
          this->shutdown_socket();
          // We can't recover this client socket so just clear the write queue.   If the client
          // picks with a different peer (or perhaps even us again) the linearizability protocol
          // will handle resending
          write_queue_.clear();
        } else {
          write_queue_.pop_back();
        }
        send_next();
      }

      void send_next()
      {
        if (!write_outstanding_ && !write_queue_.empty()) {
          write_outstanding_ = true;
	  boost::asio::async_write(this->socket_,
				   write_queue_.back().first,
				   [this](boost::system::error_code ec, std::size_t bytes_transferred) {
                                     this->handle_send(ec, bytes_transferred);
				   });
        }
      }
      
    public:
      typedef client_dispatcher<_Messages, _Builders, _Serialization, _Protocol, raft_client<_Messages, _Builders, _Serialization, _Protocol, _ClientSessionManager>, _ClientSessionManager> dispatcher_type;
      typedef typename dispatcher_type::messages_type::client_result_type client_result_type;
      typedef typename dispatcher_type::serialization_type serialization_type;
      typedef typename dispatcher_type::builders_type::set_configuration_response_builder_type set_configuration_response_builder;
      typedef typename dispatcher_type::messages_type::set_configuration_response_traits_type::arg_type set_configuration_response_arg_type;
      typedef typename dispatcher_type::builders_type::get_configuration_response_builder_type get_configuration_response_builder;
      typedef typename dispatcher_type::messages_type::get_configuration_response_traits_type::arg_type get_configuration_response_arg_type;
      typedef typename dispatcher_type::messages_type::open_session_response_traits_type::arg_type open_session_response_arg_type;
      typedef typename dispatcher_type::messages_type::close_session_response_traits_type::arg_type close_session_response_arg_type;
      typedef typename dispatcher_type::messages_type::client_response_traits_type::arg_type client_response_arg_type;

      raft_client(uint64_t server_id, boost::asio::ip::tcp::socket && s, boost::asio::ip::tcp::endpoint && e, dispatcher_type && dispatcher)
	:
	raft_receiver<dispatcher_type>(server_id, std::move(s), std::move(e), std::move(dispatcher)),
        client_completion_operation<_Messages>(&do_client_complete),
        write_outstanding_(false)
      {
	// TODO: This is grotesque; set the dispatcher to know that this is the client
	this->dispatcher_.set_client(this);
      }

      void shutdown()
      {
        this->shutdown_socket();
      }

      void send_buffer(std::pair<std::array<boost::asio::const_buffer, 2>, raft::util::call_on_delete> && buf)
      {
        write_queue_.push_front(std::move(buf));
        BOOST_LOG_TRIVIAL(trace) << "raft_client sending " << boost::asio::buffer_size(write_queue_.front().first) <<
          " bytes for response to operation " << reinterpret_cast<const rpc_header *>(write_queue_.front().first[0].data())->operation <<
          " to " << this->endpoint_;
        send_next();
      }
      
      template<typename _T>
      void send(_T && msg)
      {
        uint8_t * mem = new uint8_t [128*1024];
        this->internal_send(serialization_type::serialize(boost::asio::buffer(mem, 128*1024), std::move(msg)));
      }

      void send_set_configuration_response(set_configuration_response_arg_type && resp)
      {
        send(std::move(resp));
      }
      void send_get_configuration_response(get_configuration_response_arg_type && resp)
      {
        send(std::move(resp));
      }
      void send_open_session_response(open_session_response_arg_type && resp)
      {
        send(std::move(resp));
      }
      void send_close_session_response(close_session_response_arg_type && resp)
      {
        send(std::move(resp));
      }
      void send_client_response(client_response_arg_type && resp)
      {
        send(std::move(resp));
      }

      // Set configuration client completion
      static void do_client_complete(client_completion_operation<_Messages> * base,
                                     client_result_type result,
                                     std::vector<std::pair<uint64_t, std::string>> && bad_servers)
      {
        raft_client * cli(static_cast<raft_client *>(base));
        cli->on_configuration_response(result, std::move(bad_servers));
      }

      void on_configuration_response(client_result_type result, std::vector<std::pair<uint64_t, std::string>> && bad_servers)
      {
        set_configuration_response_builder bld;
	bld.result(result);
	{
	  auto scdb = bld.bad_servers();
	  for(const auto & bs : bad_servers) {
	    scdb.server().id(bs.first).address(bs.second.c_str());
	  }
	}
	auto resp = bld.finish();
	send_set_configuration_response(std::move(resp));	
      }

      void on_get_configuration_response(client_result_type result, uint64_t id, std::vector<std::pair<uint64_t, std::string>> && cfg)
      {
        get_configuration_response_builder bld;
	bld.result(result);
        bld.id(id);
	{
	  auto scdb = bld.configuration();
	  for(const auto & server : cfg) {
	    scdb.server().id(server.first).address(server.second.c_str());
	  }
	}
	auto resp = bld.finish();
	send_get_configuration_response(std::move(resp));	
      }
    };

    template<typename _Messages, typename _Builders, typename _Serialization, typename _BackingStore>
    struct raft_protocol_type_builder
    {
      typedef raft::protocol<asio_tcp_communicator_metafunction<_Builders, _Serialization>,
                             checkpoint_metafunction<_Serialization>,
                             in_memory_log_metafunction<_BackingStore>,
                             _Messages> type;
    };

    template<typename _Messages, typename _Builders, typename _Serialization, typename _StateMachine, typename _ClientCommunicator, typename _LogWriter>
    class protocol_box
    {
    public:
      typedef single_thread_checkpoint_policy checkpoint_policy_type;
      typedef protocol_box<_Messages, _Builders, _Serialization, _StateMachine, _ClientCommunicator, _LogWriter> this_type;
      typedef _Messages messages_type;
      typedef typename messages_type::log_entry_type log_entry_type;
      typedef typename messages_type::log_entry_traits_type::const_arg_type log_entry_const_arg_type;
      typedef typename messages_type::client_result_type client_result_type;
      typedef typename messages_type::vote_request_traits_type::arg_type vote_request_arg_type;
      typedef typename messages_type::vote_response_traits_type::arg_type vote_response_arg_type;
      typedef typename messages_type::append_checkpoint_chunk_request_traits_type::arg_type append_checkpoint_chunk_request_arg_type;
      typedef typename messages_type::append_checkpoint_chunk_response_traits_type::arg_type append_checkpoint_chunk_response_arg_type;
      typedef typename messages_type::append_entry_request_traits_type::arg_type append_entry_request_arg_type;
      typedef typename messages_type::append_entry_response_traits_type::arg_type append_entry_response_arg_type;
      typedef typename messages_type::set_configuration_request_traits_type::arg_type set_configuration_request_arg_type;
      typedef typename messages_type::get_configuration_request_traits_type::arg_type get_configuration_request_arg_type;
      typedef typename messages_type::open_session_request_traits_type::arg_type open_session_request_arg_type;
      typedef typename messages_type::close_session_request_traits_type::arg_type close_session_request_arg_type;
      typedef typename messages_type::linearizable_command_request_traits_type::arg_type linearizable_command_request_arg_type;
      typedef serialization<messages_type, _Serialization> serialization_type;
      typedef typename raft_protocol_type_builder<messages_type, _Builders, _Serialization, _LogWriter>::type raft_protocol_type;
      typedef typename raft_protocol_type::communicator_type communicator_type;
      typedef _StateMachine state_machine_type;
      typedef _ClientCommunicator client_communicator_type;
      typedef ::raft::state_machine::client_session_manager<_Messages, _Builders, _Serialization, raft_protocol_type, client_communicator_type, state_machine_type> session_manager_type;
      typedef _LogWriter log_writer_type;
      typedef typename raft_protocol_type::communicator_type::endpoint endpoint_type;
      typedef typename raft_protocol_type::checkpoint_data_store_type checkpoint_data_store_type;
      typedef typename raft_protocol_type::configuration_manager_type configuration_manager_type;
    private:
      typename raft_protocol_type::log_type log_;
      checkpoint_data_store_type & store_;
      configuration_manager_type & config_manager_;
      std::shared_ptr<raft_protocol_type> protocol_;
      std::shared_ptr<session_manager_type> session_manager_;
      state_machine_type state_machine_;
      log_writer_type & log_writer_;
      uint64_t last_log_index_written_;
      bool log_write_in_progress_ {false};
      bool driving_log_writes_ {false};

      // Checkpoint when the log has this many entries
      uint32_t checkpoint_interval_ = 100000;

    public:
      protocol_box(configuration_manager_type & config_manager,
                   std::pair<const log_entry_type *, raft::util::call_on_delete> && config,
                   typename raft_protocol_type::communicator_type & protocol_comm,
                   client_communicator_type & client_comm,
                   log_writer_type & log_writer,
                   checkpoint_data_store_type & store)
        :
        log_(log_writer),
        store_(store),
        config_manager_(config_manager),
        log_writer_(log_writer),
        last_log_index_written_(0)
      {
        if (nullptr != config.first) {
          log_.append(std::move(config));
          config_manager_.add_logged_description(0, log_.entry(0), std::chrono::steady_clock::now());
        }
        log_.update_header(0, INVALID_PEER_ID);
        protocol_.reset(new raft_protocol_type(protocol_comm, log_, store_, config_manager_));
        // Create the session manager and connect it up to the protocol box
        session_manager_.reset(new session_manager_type(*protocol_.get(), client_comm, state_machine_));
        protocol_->set_state_machine([this](log_entry_const_arg_type le, uint64_t idx, size_t leader_id) { this->session_manager_->apply(le, idx, leader_id); });
        protocol_->set_state_machine_for_checkpoint([this](const typename raft_protocol_type::checkpoint_block_type & b, bool is_final) {
                                                      this->session_manager_->restore_checkpoint_block(raft::slice(reinterpret_cast<const uint8_t *>(b.data()), b.size()), is_final);
                                                    });
        protocol_->set_state_change_listener([this](typename raft_protocol_type::state s, uint64_t t) { this->session_manager_->on_protocol_state_change(s, t); });
      }

      protocol_box(configuration_manager_type & config_manager,
                   std::deque<std::pair<const log_entry_type *, raft::util::call_on_delete>> && entries,
                   const log_header & header,
                   typename raft_protocol_type::communicator_type & protocol_comm,
                   client_communicator_type & client_comm,
                   log_writer_type & log_writer,
                   checkpoint_data_store_type & store)
        :
        log_(log_writer,
             std::move(entries),
             header.start_index,
             header.current_term,
             header.voted_for),
        store_(store),
        config_manager_(config_manager),
        log_writer_(log_writer),
        last_log_index_written_(log_.index_end())
      {
        protocol_.reset(new raft_protocol_type(protocol_comm, log_, store_, config_manager_));
        // Create the session manager and connect it up to the protocol box
        session_manager_.reset(new session_manager_type(*protocol_.get(), client_comm, state_machine_));
        protocol_->set_state_machine([this](log_entry_const_arg_type le, uint64_t idx, size_t leader_id) { this->session_manager_->apply(le, idx, leader_id); });
        protocol_->set_state_machine_for_checkpoint([this](const typename raft_protocol_type::checkpoint_block_type & b, bool is_final) {
                                                      this->session_manager_->restore_checkpoint_block(raft::slice(reinterpret_cast<const uint8_t *>(b.data()), b.size()), is_final);
                                                    });
        protocol_->set_state_change_listener([this](typename raft_protocol_type::state s, uint64_t t) { this->session_manager_->on_protocol_state_change(s, t); });
      }

      template<typename _Callback>
      void start(_Callback && cb)
      {
        protocol_->start(std::chrono::steady_clock::now(), std::move(cb));
      }

      void on_vote_request(vote_request_arg_type && req)
      {
        protocol_->on_vote_request(std::move(req), std::chrono::steady_clock::now());
      }

      void on_vote_response(vote_response_arg_type && resp)
      {
        protocol_->on_vote_response(std::move(resp), std::chrono::steady_clock::now());
      }
      void on_append_entry_request(append_entry_request_arg_type && req)
      {
        protocol_->on_append_entry_request(std::move(req), std::chrono::steady_clock::now());
      }
      void on_append_entry_response(append_entry_response_arg_type && resp)
      {
        protocol_->on_append_entry_response(std::move(resp), std::chrono::steady_clock::now());
      }
    
      void on_append_checkpoint_chunk_request(append_checkpoint_chunk_request_arg_type && req)
      {
        protocol_->on_append_checkpoint_chunk_request(std::move(req), std::chrono::steady_clock::now());
      }
      void on_append_checkpoint_chunk_response(append_checkpoint_chunk_response_arg_type && resp)
      {
        protocol_->on_append_checkpoint_chunk_response(std::move(resp), std::chrono::steady_clock::now());
      }
    
      template<typename _Client>
      void on_set_configuration(_Client & client, set_configuration_request_arg_type && req, std::chrono::time_point<std::chrono::steady_clock> now)
      {
        protocol_->on_set_configuration(client, std::move(req), now);
      }
      
      template<typename _Client>
      void on_get_configuration(_Client && client, get_configuration_request_arg_type && req, std::chrono::time_point<std::chrono::steady_clock> now)
      {
        protocol_->on_get_configuration(std::move(client), std::move(req), now);
      }
      
      void on_log_sync(uint64_t index)
      {
        on_log_sync(index, std::chrono::steady_clock::now());
      }
      
      void on_log_sync(uint64_t index, std::chrono::time_point<std::chrono::steady_clock> now)
      {
        protocol_->on_log_sync(index, now);
      }
      
      template<typename _ClientEndpoint>
      void on_open_session(const _ClientEndpoint & ep,
                           open_session_request_arg_type && req,
                           std::chrono::time_point<std::chrono::steady_clock> clock_now)
      {
        session_manager_->on_open_session(ep, std::move(req), clock_now);
      }
      template<typename _ClientEndpoint>
      void on_close_session(const _ClientEndpoint & ep,
                            close_session_request_arg_type && req,
                            std::chrono::time_point<std::chrono::steady_clock> clock_now)
      {
        session_manager_->on_close_session(ep, std::move(req), clock_now);
      }
      template<typename _ClientEndpoint>
      void on_linearizable_command(const _ClientEndpoint & ep,
                                   linearizable_command_request_arg_type && req,
                                   std::chrono::time_point<std::chrono::steady_clock> clock_now)
      {
        session_manager_->on_linearizable_command(ep, std::move(req), clock_now);
      }
    
      void handle_timer()
      {
        if (!!protocol_) {
          protocol_->on_timer();

          write_log_records();

          // Time to take a periodic checkpoint?
          if (log_.index_begin() + checkpoint_interval_ <= log_.index_end()) {
            BOOST_LOG_TRIVIAL(info) << "[raft::asio::protocol_box::handle_timer] Server(" << config_manager_.configuration().my_cluster_id()
                                    << ") initiating checkpoint";
            session_manager_->on_checkpoint_request(std::chrono::steady_clock::now());
          }
        }
      }

    private:
      void write_log_records()
      {
        // Storage admission is serialized here. Protocol-level admission remains
        // separate from this timer-driven persistence of the in-memory log.
        if (driving_log_writes_ || log_write_in_progress_) {
          return;
        }
        driving_log_writes_ = true;
        if (last_log_index_written_ < log_.index_begin()) {
          last_log_index_written_ = log_.index_begin();
        }
        while (!log_write_in_progress_ && last_log_index_written_ < log_.index_end()) {
          const auto index = last_log_index_written_;
          boost::array<uint8_t, 128*1024> tmp_buf;
          auto serialized = serialization_type::serialize(boost::asio::buffer(tmp_buf), log_.entry(index));
          log_write_in_progress_ = true;
          log_writer_.append_record(std::move(serialized), index,
            [this, index](boost::system::error_code ec) {
              log_write_in_progress_ = false;
              if (ec) {
                driving_log_writes_ = false;
                BOOST_LOG_TRIVIAL(error) << "[protocol_box] Failed to append log record: " << ec;
                throw boost::system::system_error(ec, "append log record");
              }
              last_log_index_written_ = index + 1;
              write_log_records();
            });
        }
        driving_log_writes_ = false;
      }

    public:
      void checkpoint_interval(uint32_t val)
      {
        checkpoint_interval_ = val;
      }

      // ONLY FOR TESTING!!!! Not safe to use when things are running!
      const state_machine_type & state_machine() const
      {
        return state_machine_;
      }
    };

    class multi_thread_policy
    {
    public:
      typedef raft::util::protocol_operation protocol_operation_type;
      typedef typename raft::util::protocol_operation::queue_type protocol_operation_queue_type;
      protocol_operation_queue_type op_queue_;
      std::mutex op_queue_mutex_;
      std::condition_variable condvar_;
      uint64_t my_cluster_id_;

      multi_thread_policy(uint64_t server_id)
        :
        my_cluster_id_(server_id)
      {
      }

      ~multi_thread_policy()
      {
        // No need to lock as protocol thread is shutdown
        while(!op_queue_.empty()) {
          auto & front = op_queue_.front();
          op_queue_.pop_front();
          front.destroy();          
        }
      }
        
      void enqueue(protocol_operation_type * op)
      {
        std::size_t sz = 0;
        {
          std::unique_lock<std::mutex> lk(op_queue_mutex_);
          op_queue_.push_back(*op);
          sz = op_queue_.size();
        }
        BOOST_LOG_TRIVIAL(trace) << "[raft::asio::protocol_box_thread::enqueue] Server(" << my_cluster_id_
                                 << ") op_queue_.size()=" << sz;
      }

      protocol_operation_queue_type dequeue()
      {
        protocol_operation_queue_type tmp;
        {
          std::unique_lock<std::mutex> lk(this->op_queue_mutex_);
          if (!this->op_queue_.empty()) {
            this->op_queue_.swap(tmp);
          } else {
            // BOOST_LOG_TRIVIAL(trace) << "[raft::asio::protocol_box_thread::thread_proc] Server(" << my_cluster_id_
            //                          << ") beginning condition variable wait";
            this->condvar_.wait_for(lk, std::chrono::milliseconds(1));
            // BOOST_LOG_TRIVIAL(trace) << "[raft::asio::protocol_box_thread::thread_proc] Server(" << my_cluster_id_
            //                          << ") ending condition variable wait";
          }
        }
        return tmp;
      }

      void notify_all()
      {
        condvar_.notify_all();
      }
    };
      
    template<typename _Messages, typename _Builders, typename _Serialization, typename _StateMachine, typename _ClientCommunicator, typename _LogWriter>
    class protocol_box_thread
    {
    public:
      typedef protocol_box_thread<_Messages, _Builders, _Serialization, _StateMachine, _ClientCommunicator, _LogWriter> this_type;
      typedef protocol_box<_Messages, _Builders, _Serialization, _StateMachine, _ClientCommunicator, _LogWriter> protocol_box_type;
      typedef _Messages messages_type;
      typedef typename messages_type::log_entry_type log_entry_type;
      typedef typename messages_type::log_entry_traits_type::const_arg_type log_entry_const_arg_type;
      typedef typename messages_type::client_result_type client_result_type;
      typedef typename messages_type::vote_request_traits_type::arg_type vote_request_arg_type;
      typedef typename messages_type::vote_response_traits_type::arg_type vote_response_arg_type;
      typedef typename messages_type::append_checkpoint_chunk_request_traits_type::arg_type append_checkpoint_chunk_request_arg_type;
      typedef typename messages_type::append_checkpoint_chunk_response_traits_type::arg_type append_checkpoint_chunk_response_arg_type;
      typedef typename messages_type::append_entry_request_traits_type::arg_type append_entry_request_arg_type;
      typedef typename messages_type::append_entry_response_traits_type::arg_type append_entry_response_arg_type;
      typedef typename messages_type::set_configuration_request_traits_type::arg_type set_configuration_request_arg_type;
      typedef typename messages_type::get_configuration_request_traits_type::arg_type get_configuration_request_arg_type;
      typedef typename messages_type::open_session_request_traits_type::arg_type open_session_request_arg_type;
      typedef typename messages_type::close_session_request_traits_type::arg_type close_session_request_arg_type;
      typedef typename messages_type::linearizable_command_request_traits_type::arg_type linearizable_command_request_arg_type;
      typedef serialization<messages_type, _Serialization> serialization_type;
      typedef typename protocol_box_type::raft_protocol_type raft_protocol_type;
      typedef typename raft_protocol_type::communicator_type communicator_type;
      typedef typename protocol_box_type::state_machine_type state_machine_type;
      typedef typename protocol_box_type::client_communicator_type client_communicator_type;
      typedef typename protocol_box_type::session_manager_type session_manager_type;
      typedef typename protocol_box_type::log_writer_type log_writer_type;
      typedef typename protocol_box_type::endpoint_type endpoint_type;
      typedef typename protocol_box_type::checkpoint_data_store_type checkpoint_data_store_type;
      typedef typename protocol_box_type::configuration_manager_type configuration_manager_type;
      
      // Protocol operations
      typedef raft::util::protocol_operation protocol_operation_type;
      typedef typename raft::util::protocol_operation::queue_type protocol_operation_queue_type;
      typedef raft::util::vote_request_operation<messages_type, protocol_box_type> vote_request_operation_type;
      typedef raft::util::vote_response_operation<messages_type, protocol_box_type> vote_response_operation_type;
      typedef raft::util::append_entry_request_operation<messages_type, protocol_box_type> append_entry_request_operation_type;
      typedef raft::util::append_entry_response_operation<messages_type, protocol_box_type> append_entry_response_operation_type;
      typedef raft::util::append_checkpoint_chunk_request_operation<messages_type, protocol_box_type> append_checkpoint_chunk_request_operation_type;
      typedef raft::util::append_checkpoint_chunk_response_operation<messages_type, protocol_box_type> append_checkpoint_chunk_response_operation_type;

      typedef raft::util::log_sync_operation<protocol_box_type> log_sync_operation_type;

    private:
      multi_thread_policy & policy_;
      protocol_box_type protocol_box_;
      std::atomic<bool> shutdown_;
      std::unique_ptr<std::thread> protocol_thread_;
      std::chrono::time_point<std::chrono::steady_clock> timer_;
      uint64_t my_cluster_id_;

      void enqueue(protocol_operation_type * op)
      {
        policy_.enqueue(op);
      }
      
      template<typename _Callback>
      void thread_proc(_Callback && cb)
      {
        BOOST_LOG_TRIVIAL(info) << "[raft::asio::protocol_box_thread::thread_proc] Server(" << my_cluster_id_
                                << ") protocol thread proc starting";
        this->protocol_box_.start(std::move(cb));
        while(!this->shutdown_.load()) {
          protocol_operation_queue_type tmp = policy_.dequeue();
          auto now = std::chrono::steady_clock::now();
          if (now > this->timer_) {
            this->protocol_box_.handle_timer();
            this->timer_ = std::chrono::steady_clock::now() + std::chrono::milliseconds(1);
          }
          if (!tmp.empty()) {
            auto sz = tmp.size();
            BOOST_LOG_TRIVIAL(trace) << "[raft::asio::protocol_box_thread::thread_proc] Server(" << my_cluster_id_
                                     << ") beginning " << sz << " operation completions";
            while(!tmp.empty()) {
              protocol_operation_type * op = &tmp.front();
              tmp.pop_front();
              op->complete(&this->protocol_box_);
            }
            BOOST_LOG_TRIVIAL(trace) << "[raft::asio::protocol_box_thread::thread_proc] Server(" << my_cluster_id_
                                     << ") ending operation " << sz << " completions";
          }
        }
        BOOST_LOG_TRIVIAL(info) << "[raft::asio::protocol_box_thread::thread_proc] Server(" << my_cluster_id_
                                << ") protocol thread proc exiting";
      }

    public:
      protocol_box_thread(multi_thread_policy & policy,
                          configuration_manager_type & config_manager,
                          std::pair<const log_entry_type *, raft::util::call_on_delete> && config,
                          communicator_type & protocol_comm,
                          client_communicator_type & client_comm,
                          log_writer_type & log_writer,
                          checkpoint_data_store_type & store)
        :
        policy_(policy),
        protocol_box_(config_manager, std::move(config), protocol_comm, client_comm, log_writer, store),
        shutdown_(false),
        timer_(std::chrono::steady_clock::now() + std::chrono::milliseconds(config_manager.configuration().my_cluster_id()*100)),
        my_cluster_id_(config_manager.configuration().my_cluster_id())
      {
      }

      protocol_box_thread(multi_thread_policy & policy,
                          configuration_manager_type & config_manager,
                          std::deque<std::pair<const log_entry_type *, raft::util::call_on_delete>> && entries,
                          const log_header & header,
                          communicator_type & protocol_comm,
                          client_communicator_type & client_comm,
                          log_writer_type & log_writer,
                          checkpoint_data_store_type & store)
        :
        policy_(policy),
        protocol_box_(config_manager, std::move(entries), header, protocol_comm, client_comm, log_writer, store),
        shutdown_(false),
        timer_(std::chrono::steady_clock::now() + std::chrono::milliseconds(config_manager.configuration().my_cluster_id()*100)),
        my_cluster_id_(config_manager.configuration().my_cluster_id())
      {
      }

      ~protocol_box_thread()
      {
        shutdown();
      }

      template<typename _Callback>
      void start(_Callback && cb)
      {
        protocol_thread_.reset(new std::thread([this, cb = std::move(cb)]() { this->thread_proc(std::move(cb)); }));
      }
      
      void shutdown()
      {
        shutdown_.store(true);
        if (!!protocol_thread_) {
          policy_.notify_all();
          protocol_thread_->join();
          protocol_thread_.reset();
        }
      }

      void on_vote_request(vote_request_arg_type && req)
      {
        enqueue(new vote_request_operation_type(&protocol_box_, std::move(req)));
      }

      void on_vote_response(vote_response_arg_type && resp)
      {
        enqueue(new vote_response_operation_type(&protocol_box_, std::move(resp)));
      }
      void on_append_entry_request(append_entry_request_arg_type && req)
      {
        enqueue(new append_entry_request_operation_type(&protocol_box_, std::move(req)));
      }
      void on_append_entry_response(append_entry_response_arg_type && resp)
      {
        enqueue(new append_entry_response_operation_type(&protocol_box_, std::move(resp)));
      }
    
      void on_append_checkpoint_chunk_request(append_checkpoint_chunk_request_arg_type && req)
      {
        enqueue(new append_checkpoint_chunk_request_operation_type(&protocol_box_, std::move(req)));
      }
      void on_append_checkpoint_chunk_response(append_checkpoint_chunk_response_arg_type && resp)
      {
        enqueue(new append_checkpoint_chunk_response_operation_type(&protocol_box_, std::move(resp)));
      }
    
      template<typename _Client>
      void on_set_configuration(_Client & client, set_configuration_request_arg_type && req, std::chrono::time_point<std::chrono::steady_clock> clock_now)
      {
        typedef raft::util::set_configuration_request_operation<messages_type, protocol_box_type, _Client> set_configuration_request_operation_type;
        enqueue(new set_configuration_request_operation_type(&protocol_box_, client, std::move(req), clock_now));
      }
      
      template<typename _Client>
      void on_get_configuration(_Client && client, get_configuration_request_arg_type && req, std::chrono::time_point<std::chrono::steady_clock> clock_now)
      {
        typedef raft::util::get_configuration_request_operation<messages_type, protocol_box_type, _Client> get_configuration_request_operation_type;
        enqueue(new get_configuration_request_operation_type(&protocol_box_, std::move(client), std::move(req), clock_now));
      }
      
      void on_log_sync(uint64_t index)
      {
        enqueue(new log_sync_operation_type(&protocol_box_, index, std::chrono::steady_clock::now()));
      }
      
      template<typename _ClientEndpoint>
      void on_open_session(const _ClientEndpoint & ep,
                           open_session_request_arg_type && req,
                           std::chrono::time_point<std::chrono::steady_clock> clock_now)
      {
        typedef raft::util::open_session_request_operation<messages_type, protocol_box_type, _ClientEndpoint> open_session_request_operation_type;
        enqueue(new open_session_request_operation_type(&protocol_box_, ep, std::move(req), clock_now));
      }
      template<typename _ClientEndpoint>
      void on_close_session(const _ClientEndpoint & ep,
                            close_session_request_arg_type && req,
                            std::chrono::time_point<std::chrono::steady_clock> clock_now)
      {
        typedef raft::util::close_session_request_operation<messages_type, protocol_box_type, _ClientEndpoint> close_session_request_operation_type;
        enqueue(new close_session_request_operation_type(&protocol_box_, ep, std::move(req), clock_now));
      }
      template<typename _ClientEndpoint>
      void on_linearizable_command(const _ClientEndpoint & ep,
                                   linearizable_command_request_arg_type && req,
                                   std::chrono::time_point<std::chrono::steady_clock> clock_now)
      {
        typedef raft::util::linearizable_command_request_operation<messages_type, protocol_box_type, _ClientEndpoint> linearizable_command_request_operation_type;
        enqueue(new linearizable_command_request_operation_type(&protocol_box_, ep, std::move(req), clock_now));
      }
    
      void handle_timer()
      {
      }


      void checkpoint_interval(uint32_t val)
      {
        protocol_box_.checkpoint_interval(val);
      }
      
      // ONLY FOR TESTING!!!! Not safe to use when things are running!
      const state_machine_type & state_machine() const
      {
        return protocol_box_.state_machine();
      }
    };

    template<typename _Protocol, typename _Serialization>
    class peer_dispatcher
    {
    public:
      typedef _Protocol raft_protocol_type;
      typedef typename raft_protocol_type::messages_type messages_type;
      typedef serialization<messages_type, _Serialization> serialization_type;
    private:
      raft_protocol_type & protocol_;      
    public:
      peer_dispatcher(raft_protocol_type & protocol)
	:
	protocol_(protocol)
      {
      }
      void operator()(uint16_t op, boost::asio::const_buffer buf, raft::util::call_on_delete && deleter)
      {
	switch(op) {
	case serialization_type::VOTE_REQUEST:
	  {
	    protocol_.on_vote_request(serialization_type::deserialize_vote_request(buf, std::move(deleter)));
	    break;
	  }
	case serialization_type::VOTE_RESPONSE:
	  {
	    protocol_.on_vote_response(serialization_type::deserialize_vote_response(buf, std::move(deleter)));
	    break;
	  }
	case serialization_type::APPEND_ENTRY_REQUEST:
	  {
	    protocol_.on_append_entry_request(serialization_type::deserialize_append_entry_request(buf, std::move(deleter)));
	    break;
	  }
	case serialization_type::APPEND_ENTRY_RESPONSE:
	  {
	    protocol_.on_append_entry_response(serialization_type::deserialize_append_entry_response(buf, std::move(deleter)));
	    break;
	  }
	case serialization_type::APPEND_CHECKPOINT_CHUNK_REQUEST:
	  {
	    protocol_.on_append_checkpoint_chunk_request(serialization_type::deserialize_append_checkpoint_chunk_request(buf, std::move(deleter)));
	    break;
	  }
	case serialization_type::APPEND_CHECKPOINT_CHUNK_RESPONSE:
	  {
	    protocol_.on_append_checkpoint_chunk_response(serialization_type::deserialize_append_checkpoint_chunk_response(buf, std::move(deleter)));
	    break;
	  }
	default:
	  BOOST_LOG_TRIVIAL(error) << "peer_dispatcher received unsupported operation " << op;
	  break;
	}
      }
    };

    // Log file initializer takes in a configuration of log files, performs an initial scan of
    // log files and creates a log files instance
    class log_files_initializer
    {
    public:
      friend class log_files;
      typedef raft::log::log_extent<basic_file_object<disk_io_service>, log_directory> extent_type;
      typedef log_header_store header_store_type;
      enum class state { START, READ_BLOCK, COMPLETE };

      typedef raft::log::log_extent_metadata<log_directory> extent_metadata;
      
    private:
      struct extent_load_state
      {
        extent_load_state(extent_type && _extent, size_t _extent_size, size_t _extent_first_block)
          :
          extent(std::move(_extent)),
          extent_size(_extent_size),
          extent_first_block(_extent_first_block)
        {
        }
        
        extent_type extent;
        size_t extent_size;
        size_t extent_first_block;
        std::optional<uint64_t> observed_end;
        std::optional<uint64_t> completed_end;
      };
      boost::asio::io_service & io_service_;
      boost::filesystem::path log_directory_;
      std::unique_ptr<log_directory> directory_;
      std::size_t next_log_file_;
      uint64_t my_cluster_id_;
      // Log Disk Infrastructure
      std::unique_ptr<header_store_type> header_store_;
      log_header header_;
      std::map<int, std::unique_ptr<extent_metadata>> fd_to_extent_metadata_;
      std::vector<std::unique_ptr<extent_load_state>> files_;
      std::vector<std::unique_ptr<extent_load_state>>::iterator files_it_;
      // The number of the block in which record number header_.start_index_+i begins is 
      // placed in record_to_first_block_[i]
      boost::circular_buffer<std::size_t> record_to_first_block_;
      // Slices are non-owning; retain ownership even if parsing throws while
      // blocks are still inside the reader.
      std::map<uint8_t *, std::unique_ptr<uint8_t[]>> read_buffers_;
      raft::leveldb::record_reader log_reader_;
      // Buffer containing most recently read block
      uint8_t * current_buffer_;
      // Buffer last seen exiting the record reader
      uint8_t * last_exit_buffer_;
      state state_;
      std::size_t offset_;
      std::size_t block_number_;
      std::size_t starting_record_first_non_syncing_file_;
      // First block of the record being constructed
      std::size_t record_first_block_number_;
      // First file of the record being constructed
      std::vector<std::unique_ptr<extent_load_state>>::iterator record_first_file_it_;
      uint64_t record_number_;

      uint64_t first_record_number(int fd) const
      {
        return fd_to_extent_metadata_.at(fd)->log_index_start();
      }
      
      uint64_t first_record_number(extent_type & f) const
      {
        return first_record_number(f.native_handle());
      }
      
      int open_log_file(const boost::filesystem::path & log_file, uint64_t log_file_id, uint64_t log_index_start, uint64_t log_index_end)
      {
        // DO NOT open with O_APPEND as we only use positioned writes to log files
        int fd = ::open(log_file.c_str(), O_RDWR);
        if (-1 == fd) {
          BOOST_LOG_TRIVIAL(error) << "[log_files_initializer::start_initializing_scan] Server(" << my_cluster_id_
                                   << ") Failed to open log header file " << log_file << ": " << ::strerror(errno);
          throw boost::system::system_error({errno, boost::system::generic_category()}, "open log extent");
        }
        fd_to_extent_metadata_[fd] = std::make_unique<extent_metadata>(*directory_, fd, log_file, log_file_id, log_index_start, log_index_end);
        return fd;
      }

      void start_initializing_scan()
      {
        // Search for existing log files
        boost::system::error_code ec;
        boost::filesystem::directory_iterator it (log_directory_, ec);
        if(ec) {
          BOOST_LOG_TRIVIAL(error) << "[log_files_initializer::start_initializing_scan] Server(" << my_cluster_id_
                                   << ") Failed to open log file directory " << log_directory_ << ": " << ec;
          throw boost::system::system_error(ec, "scan log directory");
        } else {
          std::regex e("^.*log_([0-9]+)_([0-9]+)_([0-9]+)\\.bin$");
          std::map<uint64_t, std::tuple<boost::filesystem::path, uint64_t, uint64_t>> paths;
          for( ; it != boost::filesystem::directory_iterator(); ++it) {
            std::cmatch m;
            if (std::regex_match(it->path().c_str(), m, e) && m.size()>3) {
              auto file_id = boost::lexical_cast<uint64_t>(std::string(m[1].first, m[1].second));
              if (file_id >= next_log_file_) {
                next_log_file_ = file_id+1;
              }
              auto starting_log_index = boost::lexical_cast<uint64_t>(std::string(m[2].first, m[2].second));
              auto ending_log_index = boost::lexical_cast<uint64_t>(std::string(m[3].first, m[3].second));
              if (ending_log_index < starting_log_index ||
                  !paths.emplace(file_id, std::make_tuple(*it, starting_log_index, ending_log_index)).second) {
                throw std::runtime_error("Invalid or duplicate log extent metadata: " + it->path().string());
              }
            }
          }
          // Rollover durably seals each predecessor before creating a successor.
          // Reject older multi-unsealed histories rather than repairing them.
          for (auto path = paths.begin(); path != paths.end(); ++path) {
            if (std::get<2>(path->second) == extent_metadata::unsealed_marker() &&
                std::next(path) != paths.end()) {
              throw std::runtime_error("Unsealed non-tail log extent: " + std::get<0>(path->second).string());
            }
          }
          // Check for any files that are no longer needed due to checkpointing and delete them
          for(auto it = paths.begin(); it != paths.end(); ) {
            if (std::get<2>(it->second) >= header_.start_index) {
              break;
            }
            BOOST_LOG_TRIVIAL(info) << "[log_files_initializer::start_initializing_scan] Server(" << my_cluster_id_
                                    << ") Log header starts at index " << header_.start_index
                                    << " removing old log file " << std::get<0>(it->second) << " that covers log records with indexes in ["
                                    << std::get<1>(it->second) << ", " << std::get<2>(it->second) << "]";
            boost::filesystem::remove(std::get<0>(it->second));
            boost::system::error_code ec;
            directory_->sync_directory(ec);
            if (ec) {
              throw boost::system::system_error(ec, "delete checkpointed log extent");
            }
            it = paths.erase(it);
          }
          if (!paths.empty() && std::get<1>(paths.begin()->second) > header_.start_index) {
            throw std::runtime_error("First log extent starts after the log header");
          }
          for(auto & p : paths) {
            boost::system::error_code ec;
            std::size_t file_size = boost::filesystem::file_size(std::get<0>(p.second), ec);
            if (ec) {
              throw std::runtime_error("[log_files_initializer::start_initializing_scan] Failed to get file size of log file");
            }
            int fd = open_log_file(std::get<0>(p.second), p.first, std::get<1>(p.second), std::get<2>(p.second));
            files_.push_back(std::make_unique<extent_load_state>(extent_type(*fd_to_extent_metadata_.at(fd), io_service_, fd), file_size, 0));
            BOOST_LOG_TRIVIAL(debug) << "[log_files_initializer::start_initializing_scan] Server(" << my_cluster_id_ << ") Opening log file " << std::get<0>(p.second)
                                     << " of size " << file_size << " that covers log records with indexes in ["
                                     << std::get<1>(p.second) << ", " << std::get<2>(p.second) << "]";
          }
        }
      }

      bool reading_first_record() const
      {
        return record_number_ == std::numeric_limits<uint64_t>::max();
      }
       
      bool reading_first_block_of_first_record() const
      {
        return record_first_block_number_ == std::numeric_limits<uint64_t>::max();
      }
       
      static std::size_t BLOCK_SIZE()
      {
        // TODO: Get from block device
        return 32768;
      }
    public:

      log_files_initializer(boost::asio::io_service & ios,
                            uint64_t server_id,
                            const boost::filesystem::path & log_directory)
        :
        io_service_(ios),
        log_directory_(log_directory),
        directory_(std::make_unique<raft::asio::log_directory>(ios, log_directory)),
        next_log_file_(0),
        my_cluster_id_(server_id),
        log_reader_(true),
        current_buffer_(nullptr),
        last_exit_buffer_(nullptr),
        state_(state::START),
        offset_(0),
        block_number_(0),
        starting_record_first_non_syncing_file_(0),
        record_first_block_number_(std::numeric_limits<uint64_t>::max()),
        record_number_(std::numeric_limits<uint64_t>::max())
      {
        header_.current_term = header_.start_index = 0;
        header_.voted_for = INVALID_PEER_ID;
      }

      bool early_termination(const raft::leveldb::record_reader::record_type & rec)
      {
        return rec.size() > 0 && std::get<2>(rec.back()) == raft::leveldb::result_code::eEOF;
      }

      void free_blocks(const raft::leveldb::record_reader::record_type & rec)
      {
        // Free any blocks no longer referenced by the reader
        for(auto & frag : rec) {
          auto fragment_block = const_cast<uint8_t *>(raft::slice::buffer_cast<const uint8_t *>(frag.block()));
          if (last_exit_buffer_ != fragment_block) {
            if (nullptr == current_buffer_) {
              current_buffer_ = last_exit_buffer_;
            } else {
              read_buffers_.erase(last_exit_buffer_);
            }
          }
          last_exit_buffer_ = fragment_block;
        }
      }

      void observe_record(extent_load_state & file, uint64_t index, bool complete)
      {
        file.observed_end = index;
        if (complete) {
          file.completed_end = index;
          auto & metadata = *fd_to_extent_metadata_.at(file.extent.native_handle());
          if (!metadata.is_sealed()) {
            metadata.log_index_end(index);
          }
        }
      }

      void validate_sealed_extents() const
      {
        for (const auto & file : files_) {
          const auto & metadata = *fd_to_extent_metadata_.at(file->extent.native_handle());
          if (metadata.is_sealed() &&
              (!file->observed_end || *file->observed_end != metadata.log_index_end())) {
            throw std::runtime_error("Sealed log extent endpoint does not match contents: " + metadata.path().string());
          }
        }
      }

      void observe_incomplete_record(std::vector<std::unique_ptr<extent_load_state>>::iterator end)
      {
        // A sealed predecessor can end in a valid FIRST or MIDDLE fragment;
        // its filename includes that record even when the tail needs repair.
        const auto index = reading_first_record()
          ? starting_record_first_non_syncing_file_ + (log_reader_.partial_record_seen() ? 1 : 0)
          : record_number_ + 1;
        for (auto file = record_first_file_it_; file != end; ++file) {
          observe_record(**file, index, false);
        }
      }
      
      void truncate_incomplete_record(const raft::leveldb::record_reader::record_type & rec)
      {
        // This is the case of unclean shutdown with an incomplete
        // record at the end of a log file.   We truncate at the end
        // of the last record read.  Note this may require deleting entire
        // extents!
        BOOST_ASSERT(!rec.empty());
        auto block_truncate = std::distance(raft::slice::buffer_cast<const uint8_t *>(rec[0].block()),
                                            raft::slice::buffer_cast<const uint8_t *>(rec[0].fragment()));
        const auto truncate_to = BLOCK_SIZE()*(record_first_block_number_ - (*record_first_file_it_)->extent_first_block)
          + block_truncate;
        const auto boundary = std::distance(files_.begin(), record_first_file_it_);
        const auto new_size = boundary + (truncate_to != 0);
        // Delete from the tail, durably, before shortening the retained boundary.
        // Restarting a crashed repair must never join a shortened prefix to an old
        // later extent and accidentally reinterpret its records.
        while (files_.size() > static_cast<std::size_t>(new_size)) {
          auto fd = files_.back()->extent.native_handle();
          auto & extent = *(fd_to_extent_metadata_.find(fd)->second);
          boost::filesystem::remove(extent.path());
          boost::system::error_code ec;
          directory_->sync_directory(ec);
          if (ec) {
            throw boost::system::system_error(ec, "delete incomplete log extent");
          }
          files_.pop_back();
          fd_to_extent_metadata_.erase(fd);
        }
        if (truncate_to != 0) {
          auto & file = *files_.back();
          auto & extent = *fd_to_extent_metadata_.at(file.extent.native_handle());
          auto ec = extent.make_mutable();
          if (ec) {
            throw boost::system::system_error(ec, "unseal incomplete log extent");
          }
          extent.log_index_end(file.completed_end ? *file.completed_end : extent.log_index_start());
          boost::filesystem::resize_file(extent.path(), truncate_to);
          file_ops::sync(extent.fd(), ec);
          if (ec) {
            throw boost::system::system_error(extent.fail(ec), "sync repaired log extent");
          }
          file.extent_size = truncate_to;
        }

        free_blocks(rec);
      }

    public:
      template<typename _Callback>
      void start(_Callback && cb)
      {
        state_ = state::START;
        // Fresh-server callers configure the protocol immediately after construction.
        // Preserve inline initialization only for a genuinely empty directory.
        if (boost::filesystem::is_empty(log_directory_)) {
          next(boost::system::error_code(), 0, std::move(cb));
          return;
        }
        boost::asio::post(io_service_, [this, cb = std::move(cb)]() mutable {
          next(boost::system::error_code(), 0, std::move(cb));
        });
      }

      template<typename _Callback>
      void next(boost::system::error_code ec, std::size_t bytes_transferred, _Callback && cb)
      {
        // Parsing raises leveldb::corruption_error rather than skipping damage.
        // Let it escape to the I/O runner: do not report recovery completion or
        // publish sealed metadata for a history that failed validation.
        switch(state_) {
        case state::START:
          header_store_ = open_log_header_store(io_service_, log_directory_, *directory_);
          header_ = header_store_->value();
          BOOST_LOG_TRIVIAL(info) << "[log_files_initializer::next] Server(" << my_cluster_id_
                                  << ") Read log header with { \"current_term\": " << header_.current_term
                                  << ", \"voted_for\": " << header_.voted_for
                                  << ", \"start_index\": " << header_.start_index
                                  << " }";
          start_initializing_scan();
          for(files_it_ = files_.begin(); files_it_ != files_.end(); ++files_it_) {
            // Validate continuity even for sealed extents: sealing does not
            // replace corruption checks. Empty final extents are normal.
            if (((*files_it_)->extent_size == 0 && std::next(files_it_) != files_.end()) ||
                (!reading_first_record() &&
                 first_record_number((*files_it_)->extent) != record_number_ + 1)) {
              throw std::runtime_error("Discontinuous log extent record ranges");
            }
            offset_ = 0;
            (*files_it_)->extent_first_block = block_number_;
            while(offset_ < (*files_it_)->extent_size) {
              if (nullptr == current_buffer_) {
                auto buffer = std::make_unique<uint8_t[]>(BLOCK_SIZE());
                auto data = buffer.get();
                read_buffers_.emplace(data, std::move(buffer));
                current_buffer_ = data;
              }
              (*files_it_)->extent.async_read_at(boost::asio::mutable_buffer(current_buffer_, BLOCK_SIZE()),
                                               offset_,
                                               [this, cb = std::move(cb)](boost::system::error_code ec, std::size_t bytes_transferred) {
                                                 this->next(ec, bytes_transferred, std::move(cb));
                                               });
              state_ = state::READ_BLOCK;
              return;
            case state::READ_BLOCK:
              if (ec) {
                throw std::runtime_error("Failed to read block of log file");
              }
              if (bytes_transferred != (std::min)(BLOCK_SIZE(), (*files_it_)->extent_size - offset_)) {
                throw std::runtime_error("Short read of block of log file");
              }
              {
                const bool was_syncing = log_reader_.syncing();
                log_reader_.write_block(raft::slice(current_buffer_, bytes_transferred));
                log_reader_.run_all_enabled();
                if (was_syncing && log_reader_.partial_record_seen()) {
                  observe_record(**files_it_, first_record_number(files_.front()->extent), false);
                }
              }
              // The initial skipped continuation is safe only when its record
              // precedes the persisted checkpoint boundary.
              if (log_reader_.partial_record_seen() &&
                  first_record_number(files_.front()->extent) >= header_.start_index) {
                throw std::runtime_error("Missing initial log record fragments");
              }
              if (!log_reader_.syncing()) {
                // Current buffer is in the reader now so we can't use it until it exits cleanly
                // If we are syncing at the end of the block then it's been read entirely
                current_buffer_ = nullptr;
                if (reading_first_block_of_first_record()) {
                  // Super subtle.   The first block number of the first record
                  // will be the one in which we stop syncing.  Any blocks which
                  // leaves us in the syncing state contain only fragments for the
                  // initial partial record.
                  record_first_block_number_ = block_number_;
                  record_first_file_it_ = files_it_;
                  starting_record_first_non_syncing_file_ = first_record_number((*files_it_)->extent);
                }
              }
              while(log_reader_.can_read_record()) {
                BOOST_ASSERT(!log_reader_.syncing());
                auto rec = log_reader_.read_record();
                
                if (early_termination(rec)) {
                  const auto & metadata = *fd_to_extent_metadata_.at((*files_it_)->extent.native_handle());
                  if (metadata.is_sealed()) {
                    throw std::runtime_error("Incomplete fragment in sealed log extent: " + metadata.path().string());
                  }
                  observe_incomplete_record(std::next(files_it_));
                  validate_sealed_extents();
                  truncate_incomplete_record(rec);
                  state_ = state::COMPLETE;
                  cb(nullptr, 0);
                  return;
                }
                
                if (!reading_first_record()) {
                  ++record_number_;
                } else {
                  // Number of the first complete record in the first file.   The record in the first file have been
                  // partial which we have to check the record reader about.
                  record_number_ = starting_record_first_non_syncing_file_ + (log_reader_.partial_record_seen() ? 1 : 0);
                }
                if (record_number_ >= header_.start_index && record_to_first_block_.empty() &&
                    record_number_ != header_.start_index) {
                  throw std::runtime_error("First recovered log record starts after the log header");
                }
                // Track all extents touched, including continuation fragments.
                // Only unsealed metadata may be reconstructed from the scan.
                for (auto file = record_first_file_it_; file != std::next(files_it_); ++file) {
                  observe_record(**file, record_number_, true);
                }
                if (record_number_ >= header_.start_index) {
                  if (record_to_first_block_.full()) {
                    record_to_first_block_.set_capacity((std::max)(2U*record_to_first_block_.capacity(), std::size_t(1000)));
                  }
                  record_to_first_block_.push_back(record_first_block_number_);
                  // TODO: Perhaps we should allow this to be async
                  cb(&rec, record_number_);
                }
                free_blocks(rec);
                
                // This is an approximation, the current block may only have padding
                // remaining, so in fact the first block number of the next record may be block_number_ + 1.
                record_first_block_number_ = block_number_;
                record_first_file_it_ = files_it_;
                log_reader_.run_all_enabled();
                if (!log_reader_.can_read_record() && !log_reader_.record_in_progress()) {
                  // Here we catch when the current block had only padding left,
                  // so the next record begins in the next block (if either exists).
                  ++record_first_block_number_;
                  if ((*files_it_)->extent_size == offset_ + bytes_transferred) {
                    // This was also the last block of the current file
                    // so next record starts in next file
                    ++record_first_file_it_;
                  }
                }
              }
              block_number_ += 1;
              offset_ += bytes_transferred;
            }
          }

          if (!files_.empty()) {
            // Flush any remaining fragments through the reader.   We may have an
            // incomplete record to delete
            log_reader_.write_block(raft::slice(nullptr, 0));
            log_reader_.run_all_enabled();
            if (log_reader_.can_read_record()) {
              auto rec = log_reader_.read_record();
              if (!rec.empty() && rec[0].fragment().size() > 0) {
                observe_incomplete_record(files_.end());
                validate_sealed_extents();
                truncate_incomplete_record(rec);
              }
            }
          }

          validate_sealed_extents();
          // Only the tail may be unsealed, including a boundary shortened during
          // repair. Runtime rollover seals it before allocating a successor.
          state_ = state::COMPLETE;
          cb(nullptr, 0);
          while(true) {
            return;
          case state::COMPLETE:
            ;
          }
        }
      }

      const log_header & header() const
      {
        return header_;
      }

      const boost::circular_buffer<std::size_t> & record_to_first_block() const
      {
        return record_to_first_block_;
      }

      uint64_t log_index_start() const
      {
        return (uint64_t) header_.start_index;
      }

      uint64_t log_index_end() const
      {
        return reading_first_record() ? (uint64_t) header_.start_index : record_number_ + 1;
      }
    };

    class log_files : public log_files_base<log_files_multi_thread_policy_metafunction, log_header_store, raft::log::writable_file<log_files>>
    {
    public:
      typedef log_files_initializer::extent_type extent_type;
      typedef raft::log::writable_file<log_files> block_device_type;
      typedef log_files_base<log_files_multi_thread_policy_metafunction, log_header_store, block_device_type> base_type;
    private:
      boost::asio::io_service & io_service_;
      boost::filesystem::path log_directory_;
      // Transfer the owner, not the directory itself: recovered metadata retains
      // references to its stable address. It must outlive the metadata map below.
      std::unique_ptr<log_directory> directory_;
      std::size_t next_log_file_;
      std::size_t blocks_per_extent_;
      // Log Disk Infrastructure
      std::map<int, std::unique_ptr<log_files_initializer::extent_metadata>> fd_to_extent_metadata_;

    public:
      log_files(log_files_initializer & init,
                multi_thread_policy & policy)
        :
        base_type(policy.op_queue_mutex_, policy.op_queue_, init.my_cluster_id_, init.log_index_end(),
                  std::move(init.header_store_)),
        io_service_(init.io_service_),
        log_directory_(init.log_directory_),
        directory_(std::move(init.directory_)),
        next_log_file_(init.next_log_file_),
        blocks_per_extent_(8*1024)
      {
        fd_to_extent_metadata_ = std::move(init.fd_to_extent_metadata_);
        std::vector<extent_type> files;
        for(auto & f : init.files_) {
          files.push_back(std::move(f->extent));
        }
        init.files_.clear();
        for (auto & metadata : fd_to_extent_metadata_) {
          if (!files.empty() && metadata.first == files.back().native_handle()) {
            auto ec = metadata.second->activate();
            if (ec) {
              throw boost::system::system_error(ec, "activate recovered log extent");
            }
          } else {
            metadata.second->deactivate();
          }
        }
        if (0 == files.size()) {
          files.emplace_back(create_extent(init.header_.start_index));
        }
        log_file_.reset(new block_device_type(*this, files.begin(), files.end(),
                                              init.header_.start_index,
                                              std::move(init.record_to_first_block_)));;
        log_writer_.reset(new raft::leveldb::log_writer<block_device_type>(*log_file_.get()));
      }

      ~log_files()
      {
        // Destroy file owners before their metadata; never close their raw handles
        // here (the Asio file object owns and closes each descriptor).
        log_writer_.reset();
        log_file_.reset();
      }

      void blocks_per_extent(std::size_t val)
      {
        blocks_per_extent_ = val;
      }

      std::size_t blocks_per_extent() const
      {
        return blocks_per_extent_;
      }

      extent_type create_extent(uint64_t log_index)
      {
        for (const auto & previous : fd_to_extent_metadata_) {
          if (!previous.second->is_sealed()) {
            throw boost::system::system_error({EINVAL, boost::system::generic_category()},
                                              "create log extent before predecessor is sealed");
          }
        }
        const auto id = next_log_file_++;
        const auto path = log_directory_ / log_files_initializer::extent_metadata::unsealed_path(id, log_index);
        int fd = ::open(path.c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, S_IRUSR | S_IWUSR);
        if (fd == -1) {
          throw boost::system::system_error({errno, boost::system::generic_category()}, "create log extent");
        }
        auto metadata = std::make_unique<log_files_initializer::extent_metadata>(*directory_, fd, path, id, log_index);
        extent_type file(*metadata, io_service_, fd);
        boost::system::error_code ec;
        file_ops::sync(fd, ec);
        if (!ec) {
          directory_->sync_directory(ec);
        }
        if (ec) {
          throw boost::system::system_error(ec, "publish new log extent");
        }
        fd_to_extent_metadata_.emplace(fd, std::move(metadata));
        return file;
      }

      void delete_extent(extent_type && f)
      {
        int fd = f.native_handle();
        auto it = fd_to_extent_metadata_.find(fd);
        if(fd_to_extent_metadata_.end() != it) {
          boost::filesystem::remove(it->second->path());
          boost::system::error_code ec;
          directory_->sync_directory(ec);
          if (ec) {
            throw boost::system::system_error(ec, "delete log extent");
          }
          f.close(ec);
          if (ec) {
            throw boost::system::system_error(ec, "close deleted log extent");
          }
          fd_to_extent_metadata_.erase(fd);
        } else {
          BOOST_LOG_TRIVIAL(error) << "[log_files::delete_extent] Server(" << my_cluster_id_
                                   << ") Request to delete unknown file descriptor " << fd;
          throw boost::system::system_error({EBADF, boost::system::generic_category()}, "delete unknown log extent");
        }
      }

      void write(extent_type & f, uint64_t log_index)
      {
        int fd = f.native_handle();
        auto it = fd_to_extent_metadata_.find(fd);
        BOOST_ASSERT(it != fd_to_extent_metadata_.end());
        BOOST_ASSERT(it->second->log_index_start() <= log_index);
        BOOST_ASSERT(it->second->log_index_end() <= log_index);
        auto ec = it->second->activate();
        if (ec) {
          throw boost::system::system_error(ec, "unseal log extent for append");
        }
        it->second->log_index_end(log_index);
      }

      void unwrite(extent_type & f, uint64_t log_index)
      {
        int fd = f.native_handle();
        auto it = fd_to_extent_metadata_.find(fd);
        BOOST_ASSERT(it != fd_to_extent_metadata_.end());
        BOOST_ASSERT(log_index >= it->second->log_index_start());
        const auto last_index = log_index > it->second->log_index_start() ? log_index - 1 : log_index;
        BOOST_ASSERT(it->second->log_index_end() >= last_index);
        it->second->log_index_end(last_index);
      }
    };

    template<typename _Messages, typename _Serialization, typename _ConfigurationManager>
    class in_memory_log_initializer
    {
    public:
      typedef typename _Messages::log_entry_type log_entry_type;
      typedef serialization<_Messages, _Serialization> serialization_type;
      typedef _ConfigurationManager configuration_manager_type;
      typedef protocol_initializer<configuration_manager_type, _Messages> protocol_initializer_type;
    private:
      protocol_initializer_type protocol_initializer_;
      std::deque<std::pair<const log_entry_type *, raft::util::call_on_delete>> entries_;
      std::chrono::steady_clock::time_point now_;
    public:
      in_memory_log_initializer(configuration_manager_type & config_manager,
                                std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now())
        :
        protocol_initializer_(config_manager),
        now_(now)
      {
      }

      void on_log_record(const std::vector<raft::leveldb::fragment_read_result> * rec,
                         uint64_t idx)
      {
        if (rec) {
          // TODO: is there a way to avoid the copy here?   Memory
          // management due to multiple entries in a block is a problem as well as deserializing from
          // potentially non-contiguous buffers/blocks.
          std::size_t sz=0;
          for(auto & f : *rec) {
            sz += f.fragment().size();
          }
          auto buf = new uint8_t [sz];
          auto deleter = [buf] () { delete [] buf; };
          sz = 0;
          for(auto & f : *rec) {
            ::memcpy(buf + sz, f.fragment().data(), f.fragment().size());
            sz += f.fragment().size();
          }
          boost::asio::const_buffer abuf = boost::asio::buffer(buf, sz);
          auto le = serialization_type::deserialize_log_entry(abuf, std::move(deleter));
          protocol_initializer_.on_log_entry(idx, *le.first, now_);
          entries_.push_back(std::move(le));
        }
      }

      std::deque<std::pair<const log_entry_type *, raft::util::call_on_delete>> take()
      {
        auto tmp = std::move(entries_);
        return tmp;
      }
    };

    template<typename _Messages, typename _Builders, typename _Serialization, typename _StateMachine>
    class tcp_server
    {
    public:
      typedef log_files log_files_type;
      typedef tcp_server<_Messages, _Builders, _Serialization, _StateMachine> this_type;
      typedef typename _Messages::log_entry_type log_entry_type;
      typedef typename _Messages::log_entry_traits_type::const_arg_type log_entry_const_arg_type;
      typedef serialization<_Messages, _Serialization> serialization_type;
      typedef protocol_box_thread<_Messages, _Builders, _Serialization, _StateMachine, this_type, log_files_type> raft_protocol_type;
      typedef typename raft_protocol_type::state_machine_type state_machine_type;
      typedef typename raft_protocol_type::checkpoint_data_store_type checkpoint_data_store_type;
      typedef typename raft_protocol_type::configuration_manager_type configuration_manager_type;
      typedef raft_client<_Messages, _Builders, _Serialization, raft_protocol_type, raft_protocol_type> raft_client_type;
      typedef typename raft_client_type::dispatcher_type client_dispatcher_type;
      typedef peer_dispatcher<raft_protocol_type, _Serialization> peer_dispatcher_type;
      typedef raft_receiver<peer_dispatcher_type> peer_receiver_type;
      typedef typename raft_protocol_type::communicator_type communicator_type;
    private:
      boost::asio::io_service & io_service_;
      boost::asio::deadline_timer timer_;

      // Thread policy object includes thread communication
      multi_thread_policy policy_;      

      // Network Infrastructure
      boost::asio::ip::tcp::acceptor peer_listener_;
      boost::asio::ip::tcp::socket peer_listen_socket_;
      boost::asio::ip::tcp::endpoint peer_listen_endpoint_;
      std::vector<std::shared_ptr<peer_receiver_type>> receivers_;
      boost::asio::ip::tcp::acceptor client_listener_;
      boost::asio::ip::tcp::socket client_listen_socket_;
      boost::asio::ip::tcp::endpoint client_listen_endpoint_;
      std::set<std::unique_ptr<raft_client_type>> clients_;

      // Configuration manager
      configuration_manager_type config_manager_;

      // Checkpoint store
      multi_thread_checkpoint_policy::service_type checkpoint_service_;
      checkpoint_data_store_type store_;      

      // // Log Disk Infrastructure
      std::unique_ptr<log_files_type> log_files_;
      uint64_t my_cluster_id_;
      std::unique_ptr<raft_protocol_type> protocol_;

      // Log initialization Infrastructure
      std::unique_ptr<log_files_initializer> extent_initializer_;
      std::unique_ptr<in_memory_log_initializer<_Messages, _Serialization, configuration_manager_type>> log_initializer_;
      std::pair<const log_entry_type *, raft::util::call_on_delete> initial_config_;
      
      communicator_type comm_;

      std::atomic<bool> shutdown_;

      void handle_timer(boost::system::error_code ec)
      {
        // Periodic work for timer such as attempting reconnects
        comm_.handle_timer();

        raft_client_type::handle_timer();
        
	if (!!protocol_) {
          protocol_->handle_timer();
          log_files_->handle_timer([this] (uint64_t idx) { this->protocol_->on_log_sync(idx); });
	}

        if (!shutdown_.load()) {
          timer_.expires_from_now(boost::posix_time::milliseconds(1));
          timer_.async_wait(std::bind(&tcp_server::handle_timer, this, std::placeholders::_1));
        } else {
          // Use error code to prevent exception
          boost::system::error_code ec;
          peer_listener_.close(ec);
          client_listener_.close(ec);
          BOOST_LOG_TRIVIAL(info) << "[raft::asio::tcp_server::handle_timer] Server(" << my_cluster_id_ << ") shutdown peer and client listeners";
          
          for(auto & c : clients_) {
            c->shutdown();
          }
          BOOST_LOG_TRIVIAL(info) << "[raft::asio::tcp_server::handle_timer] Server(" << my_cluster_id_ << ") shutdown all clients";
          
          timer_.cancel();
          
          if (!!protocol_) {
            protocol_->shutdown();
            BOOST_LOG_TRIVIAL(info) << "[raft::asio::tcp_server::handle_timer] Server(" << my_cluster_id_ << ") shutdown protocol instance";
          }
          comm_.shutdown();
          BOOST_LOG_TRIVIAL(info) << "[raft::asio::tcp_server::handle_timer] Server(" << my_cluster_id_ << ") shutdown peer communicator";
        }
      }
      
      void peer_handle_accept(boost::system::error_code ec)
      {
	if (ec) {
          BOOST_LOG_TRIVIAL(warning) << "[raft::asio::tcp_server::peer_handle_accept] Server(" << my_cluster_id_
                                     << ") failed accepting connection: " << ec;
	  return;
	}
	
	BOOST_LOG_TRIVIAL(info) << "Server(" << my_cluster_id_ << ") raft::asio::tcp_server got connection on " << peer_listen_endpoint_;
	receivers_.push_back(std::make_shared<peer_receiver_type>(my_cluster_id_, std::move(peer_listen_socket_), std::move(peer_listen_endpoint_), peer_dispatcher_type(*protocol_.get())));
	BOOST_LOG_TRIVIAL(info) << "Server(" << my_cluster_id_ << ") raft::asio::tcp_server listening on " << peer_listener_.local_endpoint();
	peer_listener_.async_accept(peer_listen_socket_, peer_listen_endpoint_,
			       std::bind(&tcp_server::peer_handle_accept, this, std::placeholders::_1));
      }

      void client_handle_accept(boost::system::error_code ec)
      {
	if (ec) {
          BOOST_LOG_TRIVIAL(warning) << "[raft::asio::tcp_server::client_handle_accept] Server(" << my_cluster_id_
                                     << ") failed accepting connection: " << ec;
	  return;
	}
	
	BOOST_LOG_TRIVIAL(info) << "Server(" << my_cluster_id_ << ") raft::asio::tcp_server got connection on " << client_listen_endpoint_;
	clients_.insert(std::make_unique<raft_client_type>(my_cluster_id_, std::move(client_listen_socket_), std::move(client_listen_endpoint_), client_dispatcher_type(*protocol_.get(), *protocol_.get())));
	BOOST_LOG_TRIVIAL(info) << "Server(" << my_cluster_id_ << ") raft::asio::tcp_server listening on " << client_listener_.local_endpoint();
	client_listener_.async_accept(client_listen_socket_, client_listen_endpoint_,
			       std::bind(&tcp_server::client_handle_accept, this, std::placeholders::_1));
      }

      void post_checkpoint_init()
      {
	// Setup listener for interprocess communication
	// if (protocol_->includes_self()) {
	  // TODO: Handle v6
	  BOOST_LOG_TRIVIAL(info) << "Server(" << my_cluster_id_ << ") raft::asio::tcp_server listening for peers on " << peer_listener_.local_endpoint();
	  peer_listener_.async_accept(peer_listen_socket_, peer_listen_endpoint_,
				  std::bind(&tcp_server::peer_handle_accept, this, std::placeholders::_1));
	  // TODO: Handle v6
	  BOOST_LOG_TRIVIAL(info) << "Server(" << my_cluster_id_ << ") raft::asio::tcp_server listening for clients on " << client_listener_.local_endpoint();
	  client_listener_.async_accept(client_listen_socket_, client_listen_endpoint_,
				  std::bind(&tcp_server::client_handle_accept, this, std::placeholders::_1));
	// }
        
      }

      void initialize_protocol_from_log(const raft::leveldb::record_reader::record_type * rec,
                                        uint64_t record_number)
      {
        if (rec != nullptr) {
          log_initializer_->on_log_record(rec, record_number);
        } else {
          log_files_.reset(new log_files_type(*extent_initializer_, policy_));
          // Temporary(?) logic to be backward compatible with construct to seeds the
          // log with a config.
          auto entries = log_initializer_->take();
          if (entries.size() || initial_config_.first == nullptr) {
            protocol_.reset(new raft_protocol_type(policy_, config_manager_, std::move(entries), extent_initializer_->header(), comm_, *this, *log_files_.get(), store_));
          } else {
            protocol_.reset(new raft_protocol_type(policy_, config_manager_, std::move(initial_config_), comm_, *this, *log_files_.get(), store_));
          }
          log_initializer_.reset();
          extent_initializer_.reset();
          // Setup periodic timer callbacks from ASIO (we need timers to process reading log and checkpoint as part of
          // starting up the protocol).
          timer_.expires_from_now(boost::posix_time::milliseconds(my_cluster_id_*100));
          timer_.async_wait(std::bind(&tcp_server::handle_timer, this, std::placeholders::_1));
          protocol_->start([this](std::chrono::time_point<std::chrono::steady_clock> clock_now) { this->post_checkpoint_init(); });
        }
      }

    public:
      tcp_server(boost::asio::io_service & ios,
		 uint64_t server_id,
		 const boost::asio::ip::tcp::endpoint & e,
		 const boost::asio::ip::tcp::endpoint & client_endpoint,
		 std::pair<const log_entry_type *, raft::util::call_on_delete> && config,
		 const std::string & log_directory)
	:
	io_service_(ios),
	timer_(io_service_),
        policy_(server_id),
	peer_listener_(io_service_, e),
	peer_listen_socket_(io_service_),
	client_listener_(io_service_, client_endpoint),
	client_listen_socket_(io_service_),
        config_manager_(server_id),
        checkpoint_service_(ios, policy_.op_queue_mutex_, policy_.op_queue_),
        store_(checkpoint_service_, log_directory),
	comm_(io_service_, e),
        my_cluster_id_(server_id),
        extent_initializer_(std::make_unique<log_files_initializer>(ios, server_id, log_directory)),
        log_initializer_(std::make_unique<in_memory_log_initializer<_Messages, _Serialization, configuration_manager_type>>(config_manager_)),
        initial_config_(std::move(config)),
        shutdown_(false)
      {
        extent_initializer_->start([this](const raft::leveldb::record_reader::record_type * rec, uint64_t record_number) {
          this->initialize_protocol_from_log(rec, record_number);
        });
      }

      ~tcp_server()
      {
        shutdown();
      }

      void shutdown()
      {
        if (!shutdown_.load()) {
          BOOST_LOG_TRIVIAL(info) << "[raft::asio::tcp_server::shutdown] Server(" << my_cluster_id_ << ") received shutdown request";
        }
        shutdown_.store(true);
      }
      
      void checkpoint_interval(uint32_t val)
      {
        protocol_->checkpoint_interval(val);
      }

      ///
      /// Client Session Communicator
      ///
      typedef _Messages messages_type;
      typedef typename messages_type::open_session_response_traits_type::arg_type open_session_response_arg_type;
      typedef typename messages_type::close_session_response_traits_type::arg_type close_session_response_arg_type;
      typedef typename messages_type::client_response_traits_type::arg_type client_response_arg_type;
      // These make tcp_server a valid client session communicator
      typedef raft_client_type * endpoint_type;

      void send_open_session_response(open_session_response_arg_type && resp, endpoint_type ep)
      {
        ep->send_open_session_response(std::move(resp));
      }
      void send_close_session_response(close_session_response_arg_type && resp, endpoint_type ep)
      {
        ep->send_close_session_response(std::move(resp));
      }
      void send_client_response(client_response_arg_type && resp, endpoint_type ep)
      {
        ep->send_client_response(std::move(resp));
      }

      // For testing
      const state_machine_type & state_machine() const
      {
        return protocol_->state_machine();
      }
    };
  }
}

#endif
