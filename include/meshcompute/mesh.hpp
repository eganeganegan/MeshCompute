#ifndef MESHCOMPUTE_MESH_HPP
#define MESHCOMPUTE_MESH_HPP
#include "mesh.h"
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <memory>
#include <string>
#include <utility>
#include <vector>
namespace meshcompute {
class error:public std::runtime_error {public:int code;error(int c,std::string message):std::runtime_error(std::move(message)),code(c){}};
class buffer {
    mesh_buffer_v1 value_{};
public:
    buffer()=default;explicit buffer(mesh_buffer_v1 value):value_(value){}
    ~buffer(){mesh_buffer_free_v1(&value_);}
    buffer(const buffer&)=delete;buffer& operator=(const buffer&)=delete;
    buffer(buffer&& other) noexcept:value_(std::exchange(other.value_,{})){}
    buffer& operator=(buffer&& other) noexcept {if(this!=&other){mesh_buffer_free_v1(&value_);value_=std::exchange(other.value_,{});}return *this;}
    std::string string()const{return value_.len?std::string(reinterpret_cast<const char*>(value_.data),value_.len):std::string{};}
    const uint8_t* data()const noexcept{return value_.data;}size_t size()const noexcept{return value_.len;}
};
inline void check(int code,mesh_buffer_v1 failure){buffer message(failure);if(code!=MESH_OK)throw error(code,message.string());}
class handle {
protected:uint64_t id_=0;
public:
    handle()=default;explicit handle(uint64_t id):id_(id){}
    virtual ~handle(){if(id_)mesh_handle_release_v1(id_,nullptr);}
    handle(const handle&)=delete;handle& operator=(const handle&)=delete;
    handle(handle&& other)noexcept:id_(std::exchange(other.id_,0)){}
    handle& operator=(handle&& other)noexcept{if(this!=&other){if(id_)mesh_handle_release_v1(id_,nullptr);id_=std::exchange(other.id_,0);}return *this;}
    uint64_t id()const noexcept{return id_;}
    void close(){if(id_){mesh_buffer_v1 failure{};auto code=mesh_handle_release_v1(id_,&failure);if(code==MESH_OK)id_=0;check(code,failure);}}
};
struct reply {buffer metadata;buffer data;uint64_t handle=0;uint64_t job_id=0;int32_t job_state=0;explicit reply(mesh_reply_v1 v):metadata(v.metadata),data(v.data),handle(v.handle),job_id(v.job_id),job_state(v.job_state){}};
class request:public handle {
public:
    using handle::handle;
    static request start(uint64_t owner,const std::string& metadata,const std::vector<uint8_t>& data={}){
        uint64_t id=0;mesh_buffer_v1 failure{};int code=mesh_request_start_v1(owner,reinterpret_cast<const uint8_t*>(metadata.data()),metadata.size(),data.data(),data.size(),&id,&failure);check(code,failure);return request(id);
    }
    reply get(std::chrono::milliseconds timeout=std::chrono::minutes(10))const {
        const auto end=std::chrono::steady_clock::now()+timeout;
        do{mesh_reply_v1 value{};mesh_buffer_v1 failure{};auto code=mesh_request_poll_v1(id_,25,&value,&failure);if(code==MESH_OK)return reply(value);if(code!=MESH_PENDING)check(code,failure);else{buffer ignored(failure);}}while(std::chrono::steady_clock::now()<end);
        throw error(MESH_TIMEOUT,"local result wait timed out; request remains active");
    }
    void cancel(){mesh_buffer_v1 failure{};auto code=mesh_request_cancel_v1(id_,&failure);check(code,failure);}
};
class task_future {
    std::shared_ptr<handle> client_;uint64_t job_;
public:
    task_future(uint64_t client,uint64_t job):job_(job){uint64_t retained=0;mesh_buffer_v1 failure{};auto code=mesh_handle_retain_v1(client,&retained,&failure);check(code,failure);client_=std::make_shared<handle>(retained);}
    uint64_t id()const noexcept{return job_;}
    request wait_async(uint64_t timeout_ms=600000)const{return request::start(client_->id(),"{\"api_version\":1,\"op\":\"wait_job\",\"id\":"+std::to_string(job_)+",\"timeout_ms\":"+std::to_string(timeout_ms)+"}");}
    reply get(std::chrono::milliseconds timeout=std::chrono::minutes(10))const{auto r=wait_async(static_cast<uint64_t>(timeout.count())).get(timeout);if(r.job_state!=4)throw error(MESH_REMOTE_ERROR,r.metadata.string());return r;}
    reply cancel()const{return request::start(client_->id(),"{\"api_version\":1,\"op\":\"cancel_job\",\"id\":"+std::to_string(job_)+"}").get();}
};
class cluster:public handle {
public:
    using handle::handle;
    static cluster connect(const std::string& configuration_json){auto result=request::start(0,"{\"api_version\":1,\"op\":\"connect\",\"config\":"+configuration_json+"}").get();return cluster(result.handle);}
    request call(const std::string& request_json,const std::vector<uint8_t>& data={})const{return request::start(id_,request_json,data);}
    reply workers()const{return call("{\"api_version\":1,\"op\":\"workers\"}").get();}
    task_future submit(const std::string& task_json)const{auto r=call("{\"api_version\":1,\"op\":\"submit\",\"task\":"+task_json+"}").get();return task_future(id_,r.job_id);}
};
class distributed_array:public handle {
public:
    using handle::handle;
    request call(const std::string& request_json)const{return request::start(id_,request_json);}
    reply gather()const{return call("{\"api_version\":1,\"op\":\"array_gather\"}").get();}
    distributed_array transpose()const{return distributed_array(call("{\"api_version\":1,\"op\":\"array_transpose\"}").get().handle);}
    distributed_array matmul(const distributed_array& rhs)const{return distributed_array(call("{\"api_version\":1,\"op\":\"array_matmul\",\"other\":"+std::to_string(rhs.id())+"}").get().handle);}
};
class group:public handle {
public:
    using handle::handle;
    static group join(const std::string& configuration_json){return group(request::start(0,"{\"api_version\":1,\"op\":\"group_join\",\"config\":"+configuration_json+"}").get().handle);}
    request call(const std::string& request_json,const std::vector<uint8_t>& data={})const{return request::start(id_,request_json,data);}
    distributed_array array(const std::string& description_json,const std::vector<uint8_t>& local_data)const{return distributed_array(call(description_json,local_data).get().handle);}
    void finish(){call("{\"api_version\":1,\"op\":\"group_close\"}").get();close();}
};
}
#endif
