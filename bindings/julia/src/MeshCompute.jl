module MeshCompute
using JSON3, Libdl, SHA, LinearAlgebra
export connect, Cluster, TaskFuture, JobArray, Deployment, Operation, submit, parallelmap,
       jobarray, workflow, cancel!, artifacts_put, artifacts_get, artifacts_putbytes,
       artifacts_getbytes, workergroup, WorkerGroup, DistributedArray, from_local,
       full, localpart, gather, finish!, request, tensor, collective, send_async,
       receive_async, write_deployment, worker_main, MeshError, RemoteTaskError, BatchError,
       conjugate_gradient, jacobi, repartition, cast

struct MeshError <: Exception
    code::Int
    message::String
end
Base.showerror(io::IO,e::MeshError)=print(io,"MeshCompute error ",e.code,": ",e.message)
struct Buffer
    data::Ptr{UInt8}
    len::Csize_t
    id::UInt64
end
Buffer()=Buffer(C_NULL,0,0)
struct Reply
    metadata::Buffer
    data::Buffer
    handle::UInt64
    job_id::UInt64
    job_state::Int32
end
Reply()=Reply(Buffer(),Buffer(),0,0,0)
const library=Ref{Ptr{Cvoid}}(C_NULL)
const symbols=Dict{Symbol,Ptr{Cvoid}}()
function __init__()
    path=get(ENV,"MESH_LIBRARY",joinpath(@__DIR__,"..","..","..","target","release",Sys.isapple() ? "libmeshffi.dylib" : "libmeshffi.so"))
    library[]=Libdl.dlopen(path)
    for name in (:mesh_abi_version_v1,:mesh_request_start_v1,:mesh_request_poll_v1,:mesh_request_cancel_v1,:mesh_handle_release_v1,:mesh_buffer_free_v1)
        symbols[name]=Libdl.dlsym(library[],name)
    end
    version=ccall(symbols[:mesh_abi_version_v1],UInt32,())
    version>>16==1 || error("incompatible MeshCompute C ABI major")
end
function bytes_and_free(value::Buffer)
    bytes=value.len==0 ? UInt8[] : copy(unsafe_wrap(Vector{UInt8},value.data,Int(value.len);own=false))
    slot=Ref(value)
    code=ccall(symbols[:mesh_buffer_free_v1],Int32,(Ref{Buffer},),slot)
    code==0 || throw(MeshError(code,"buffer release failed"))
    bytes
end
function check(code,failure)
    bytes=bytes_and_free(failure[])
    if code!=0
        text=isempty(bytes) ? "native call failed" : String(bytes)
        throw(MeshError(code,text))
    end
end
mutable struct NativeHandle
    id::UInt64
    function NativeHandle(id::Integer)
        handle=new(UInt64(id))
        finalizer(handle) do value
            if value.id!=0
                ccall(symbols[:mesh_handle_release_v1],Int32,(UInt64,Ptr{Cvoid}),value.id,C_NULL)
                value.id=0
            end
        end
        handle
    end
end
function Base.close(handle::NativeHandle)
    if handle.id!=0
        failure=Ref(Buffer())
        code=ccall(symbols[:mesh_handle_release_v1],Int32,(UInt64,Ref{Buffer}),handle.id,failure)
        check(code,failure)
        handle.id=0
    end
    nothing
end
mutable struct Request
    native::NativeHandle
    cached::Any
end
function request(owner::Integer,op::AbstractString;data=UInt8[],kwargs...)
    value=Dict{String,Any}("api_version"=>1,"op"=>op)
    for (key,item) in kwargs value[string(key)]=item end
    metadata=Vector{UInt8}(codeunits(JSON3.write(value)))
    payload=Vector{UInt8}(data)
    output=Ref{UInt64}(0);failure=Ref(Buffer())
    code=GC.@preserve metadata payload ccall(symbols[:mesh_request_start_v1],Int32,(UInt64,Ptr{UInt8},Csize_t,Ptr{UInt8},Csize_t,Ref{UInt64},Ref{Buffer}),UInt64(owner),metadata,length(metadata),payload,length(payload),output,failure)
    check(code,failure)
    Request(NativeHandle(output[]),nothing)
end
function poll!(request::Request)
    request.cached===nothing || return request.cached
    reply=Ref(Reply());failure=Ref(Buffer())
    code=ccall(symbols[:mesh_request_poll_v1],Int32,(UInt64,UInt32,Ref{Reply},Ref{Buffer}),request.native.id,0,reply,failure)
    code==1 && return nothing
    check(code,failure)
    r=reply[]
    metadata=try JSON3.read(String(bytes_and_free(r.metadata)),Dict{String,Any}) catch
        bytes_and_free(r.data);rethrow()
    end
    data=bytes_and_free(r.data)
    r.handle!=0 && (metadata["handle"]=r.handle) # Never route opaque IDs through floating-point JSON.
    request.cached=(metadata,data)
end
function Base.fetch(request::Request;timeout=600.0)
    start=time()
    while true
        result=poll!(request)
        result===nothing || return result
        time()-start<timeout || throw(MeshError(6,"local result wait timed out; request remains active"))
        sleep(0.005)
    end
end
Base.wait(request::Request)=(fetch(request);request)
Base.isready(request::Request)=poll!(request)!==nothing
Base.close(request::Request)=close(request.native)
function cancel!(request::Request)
    failure=Ref(Buffer())
    code=ccall(symbols[:mesh_request_cancel_v1],Int32,(UInt64,Ref{Buffer}),request.native.id,failure)
    check(code,failure)
end
function invoke(owner,op;kwargs...)
    r=request(owner,op;kwargs...)
    try fetch(r) finally close(r) end
end
mutable struct Cluster
    native::NativeHandle
end
Base.close(cluster::Cluster)=close(cluster.native)
request(cluster::Cluster,op;kwargs...)=request(cluster.native.id,op;kwargs...)
function connect(endpoint="localhost:50051";token=nothing,ca=nothing,rpc_timeout=5.0)
    metadata,_=invoke(0,"connect";config=Dict("endpoint"=>endpoint,"token"=>token,"ca"=>ca,"rpc_timeout_ms"=>round(Int,rpc_timeout*1000)))
    Cluster(NativeHandle(metadata["handle"]))
end
workers(cluster::Cluster)=first(invoke(cluster.native.id,"workers"))["workers"]
struct RemoteTaskError <: Exception
    job::Dict{String,Any}
    logs::Any
end
function Base.showerror(io::IO,e::RemoteTaskError)
    print(io,"job ",e.job["id"]," ended in state ",e.job["state"])
    e.logs===nothing || print(io,"; stderr=",repr(String(UInt8.(e.logs["stderr"]))))
end
struct BatchError <: Exception
    results::Vector
end
function Base.showerror(io::IO,e::BatchError)
    print(io,"job array failed; partial results retained:")
    for value in e.results
        value isa Exception && (print(io,"\n");showerror(io,value))
    end
end
struct TaskFuture
    cluster::Cluster
    id::UInt64
    output::Union{Nothing,String}
end
function submit(cluster::Cluster,argv::AbstractVector{<:AbstractString};resources=Dict(),kwargs...)
    task=Dict{String,Any}("argv"=>argv,"resources"=>resources)
    for (k,v) in kwargs task[string(k)]=v end
    metadata,_=invoke(cluster.native.id,"submit";task)
    TaskFuture(cluster,metadata["job"]["id"],nothing)
end
function Base.fetch(future::TaskFuture;timeout=600.0)
    metadata,_=invoke(future.cluster.native.id,"wait_job";id=future.id,timeout_ms=round(Int,timeout*1000),deadline_ms=round(Int,timeout*1000)+1000)
    if metadata["state"]!="succeeded"
        logs=try first(invoke(future.cluster.native.id,"logs";id=future.id)) catch; nothing end
        throw(RemoteTaskError(metadata,logs))
    end
    future.output===nothing && return metadata
    entries=filter(x->x["path"]==future.output,metadata["outputs"])
    isempty(entries) && throw(MeshError(2,"task did not publish its result"))
    JSON3.read(String(artifacts_getbytes(future.cluster,entries[1]["artifact"]["digest"])))
end
Base.wait(future::TaskFuture)=(fetch(future);future)
Base.isready(future::TaskFuture)=first(invoke(future.cluster.native.id,"job";id=future.id))["state"] in ("succeeded","failed","cancelled","lost")
cancel!(future::TaskFuture)=first(invoke(future.cluster.native.id,"cancel_job";id=future.id))
struct JobArray
    futures::Vector{Any}
    array_id::String
end
Base.length(a::JobArray)=length(a.futures)
Base.getindex(a::JobArray,i)=a.futures[i]
Base.iterate(a::JobArray,state=1)=state>length(a) ? nothing : (a[state],state+1)
function gather(array::JobArray;timeout=600.0,return_exceptions=false)
    tasks=map(array.futures) do future
        @async try future isa Exception ? future : fetch(future;timeout) catch e e end
    end
    results=fetch.(tasks)
    !return_exceptions && any(x->x isa Exception,results) && throw(BatchError(results))
    results
end
Base.fetch(array::JobArray)=gather(array)
cancel!(array::JobArray)=[cancel!(f) for f in array.futures if f isa TaskFuture]
function jobarray(cluster::Cluster,tasks;array_id=bytes2hex(rand(UInt8,16)),output=nothing)
    length(tasks)<=10000 || throw(ArgumentError("job array exceeds 10000 elements"))
    prepared=map(enumerate(tasks)) do (index,task)
        value=Dict{String,Any}(string(k)=>v for (k,v) in pairs(task))
        get!(value,"request_id",bytes2hex(sha256("$array_id:$(index-1)")[1:16]))
        value
    end
    metadata,_=invoke(cluster.native.id,"submit_many";tasks=prepared)
    futures=Any[haskey(r,"error") ? MeshError(8,r["error"]) : TaskFuture(cluster,r["job"]["id"],output) for r in metadata["jobs"]]
    JobArray(futures,array_id)
end
artifacts_put(cluster::Cluster,path;kind="input")=first(invoke(cluster.native.id,"put";path=abspath(path),kind))
artifacts_get(cluster::Cluster,digest,path)=first(invoke(cluster.native.id,"get";digest,path=abspath(path)))
artifacts_putbytes(cluster::Cluster,data;kind="input")=first(invoke(cluster.native.id,"put_bytes";data,kind))
artifacts_getbytes(cluster::Cluster,digest)=last(invoke(cluster.native.id,"get_bytes";digest))
function workflow(cluster::Cluster,spec;checkpoint,source_path=abspath("workflow.json"),concurrency=16,timeout=3600)
    if spec isa AbstractString
        source_path=abspath(spec);spec=JSON3.read(read(spec,String),Dict{String,Any})
    end
    request(cluster,"workflow";request=Dict("workflow"=>spec,"source_path"=>source_path,"checkpoint"=>abspath(checkpoint),"concurrency"=>concurrency,"timeout_ms"=>round(Int,timeout*1000)),deadline_ms=round(Int,timeout*1000)+1000)
end
include("arrays.jl")
include("deployment.jl")
end
