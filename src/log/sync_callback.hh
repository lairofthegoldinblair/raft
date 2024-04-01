#ifndef RAFT_LOG_SYNC_CALLBACK_HH
#define RAFT_LOG_SYNC_CALLBACK_HH

#include <utility>
#include <boost/intrusive/list.hpp>
#include <boost/system/error_code.hpp>

namespace raft {
  namespace log {

    // Non-polymorphic base class that "inlines" a vtable for a method
    class sync_callback
    {
    public:
      typedef boost::intrusive::list_member_hook<boost::intrusive::link_mode<boost::intrusive::normal_link> > link_type;
      link_type list_hook_;

      typedef boost::intrusive::member_hook<sync_callback,
                                            link_type,
                                            &sync_callback::list_hook_> operation_queue_option;
      typedef boost::intrusive::list<sync_callback, operation_queue_option, boost::intrusive::constant_time_size<true> > queue_type;

    protected:
      typedef void (*func_type)(void *, sync_callback*, const boost::system::error_code &);
      sync_callback(func_type func)
        :
        func_(func)
      {
      }

      ~sync_callback()
      {
      }
    private:
      func_type func_;
    public:
      void complete(void  * owner, const boost::system::error_code & ec)
      {
        func_(owner, this, ec);
      }

      void destroy()
      {
        func_(nullptr, this, boost::system::error_code());
      }
    };

    template<typename _Callback>
    class generic_sync_callback : public sync_callback
    {
    private:
      _Callback completion_;
    public:
      generic_sync_callback(_Callback && completion)
        :
        sync_callback(&do_complete),
        completion_(std::move(completion))
      {
      }

      ~generic_sync_callback()
      {
      }

      static void do_complete(void * owner, sync_callback * base, const boost::system::error_code & ec)
      {
        generic_sync_callback * op(static_cast<generic_sync_callback *>(base));
        _Callback cb = std::move(op->completion_);
        delete op;
        if (nullptr != owner) {
          cb(ec);
        }
      }
    };
  }
}

#endif
