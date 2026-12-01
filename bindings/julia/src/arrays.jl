mutable struct WorkerGroup
    native::NativeHandle
    rank::Int
    size::Int
    capacities::Vector
end
function workergroup(manifest,rank;token,capacity=nothing,tuning=Dict(),timeout=30,memory="host",tls=nothing)
    manifest isa AbstractString && (manifest=JSON3.read(read(manifest,String),Dict{String,Any}))
    metadata,_=invoke(0,"group_join";config=Dict("manifest"=>manifest,"rank"=>rank,"token"=>token,"capacity"=>capacity,"tuning"=>tuning,"timeout_ms"=>round(Int,timeout*1000),"memory"=>memory,"tls"=>tls))
    WorkerGroup(NativeHandle(metadata["handle"]),metadata["rank"],metadata["size"],metadata["capacities"])
end
Base.close(group::WorkerGroup)=close(group.native)
function finish!(group::WorkerGroup)
    invoke(group.native.id,"group_close")
    close(group)
end
request(group::WorkerGroup,op;kwargs...)=request(group.native.id,op;kwargs...)
function rowbytes(values,precision)
    T=precision=="f64" ? Float64 : precision in ("f32","mixed") ? Float32 : throw(ArgumentError("unsupported precision"))
    data=Array{T}(values)
    rowmajor=ndims(data)>1 ? vec(permutedims(data,reverse(1:ndims(data)))) : vec(data)
    ENDIAN_BOM==0x04030201 || error("this Julia adapter currently requires a little-endian host")
    copy(reinterpret(UInt8,rowmajor))
end
function frombytes(bytes,precision,shape)
    T=precision=="f64" ? Float64 : Float32
    values=copy(reinterpret(T,bytes))
    ndimsout=length(shape)
    ndimsout==0 && return reshape(values,())
    ndimsout==1 && return values
    permutedims(reshape(values,Tuple(reverse(shape))),reverse(1:ndimsout))
end
struct DistributedArray{T,N} <: AbstractArray{T,N}
    native::NativeHandle
    group::WorkerGroup
    plan::Dict{String,Any}
    precision::String
    solver::Any
end
function distributed(group::WorkerGroup,metadata)
    precision=metadata["precision"];T=precision=="f64" ? Float64 : Float32
    DistributedArray{T,length(metadata["plan"]["shape"])}(NativeHandle(metadata["handle"]),group,metadata["plan"],precision,get(metadata,"solver",nothing))
end
Base.size(array::DistributedArray)=Tuple(Int.(array.plan["shape"]))
Base.getindex(::DistributedArray,indices...)=throw(ArgumentError("global scalar indexing is a collective; use gather or localpart explicitly"))
Base.close(array::DistributedArray)=close(array.native)
function from_local(group::WorkerGroup,values,shape;precision="f64",axis=1,tile=nothing,plan=nothing)
    metadata,_=invoke(group.native.id,"array_create";data=rowbytes(values,precision),shape=collect(shape),precision,axis=axis-1,tile,plan)
    distributed(group,metadata)
end
function full(group::WorkerGroup,shape,value;precision="f64",axis=1)
    metadata,_=invoke(group.native.id,"array_full";shape=collect(shape),value,precision,axis=axis-1)
    distributed(group,metadata)
end
function gather(array::DistributedArray)
    metadata,data=invoke(array.native.id,"array_gather")
    frombytes(data,metadata["precision"],metadata["shape"])
end
function localpart(array::DistributedArray)
    metadata,data=invoke(array.native.id,"array_local")
    offset=0;out=[]
    for part in metadata["partitions"]
        shard=array.plan["shards"][part["shard"]+1]
        count=prod(Int.(shard["shape"]));bytes=count*(array.precision=="f64" ? 8 : 4)
        push!(out,(part["shard"]+1,frombytes(data[offset+1:offset+bytes],array.precision,shard["shape"])))
        offset+=bytes
    end
    out
end
function arrayop(array::DistributedArray,op;kwargs...)
    metadata,_=invoke(array.native.id,op;kwargs...)
    distributed(array.group,metadata)
end
function operand(a::DistributedArray,b::DistributedArray)
    a.group===b.group || throw(ArgumentError("arrays belong to different local group objects"))
    b.native.id
end
Base.:+(a::DistributedArray,b::DistributedArray)=arrayop(a,"array_binary";other=operand(a,b),operator="add")
Base.:-(a::DistributedArray,b::DistributedArray)=arrayop(a,"array_binary";other=operand(a,b),operator="subtract")
Base.:*(a::DistributedArray,b::DistributedArray)=arrayop(a,ndims(b)==1 ? "array_matvec" : "array_matmul";other=operand(a,b))
Base.transpose(a::DistributedArray)=arrayop(a,"array_transpose")
Base.adjoint(a::DistributedArray)=transpose(a) # only real dtypes are exposed
LinearAlgebra.dot(a::DistributedArray,b::DistributedArray)=first(invoke(a.native.id,"array_dot";other=operand(a,b)))["value"]
LinearAlgebra.norm(a::DistributedArray,p::Real=2)=first(invoke(a.native.id,"array_norm";norm=p==2 ? "l2" : p==1 ? "l1" : isinf(p) ? "l-inf" : throw(ArgumentError("supported norms are 1, 2 and Inf"))))["value"]
Base.sum(a::DistributedArray)=first(invoke(a.native.id,"array_reduce";reduction="sum"))["value"]
function tensor(values;precision="f64")
    (layout=Dict("dtype"=>precision=="f64" ? "f64" : "f32","shape"=>collect(size(values))),data=rowbytes(values,precision))
end
send_async(group::WorkerGroup,destination,tag,value)=request(group,"send";data=value.data,destination,tag,layout=value.layout)
receive_async(group::WorkerGroup,source,tag)=request(group,"receive";source,tag)
function collective(group::WorkerGroup,operation,tensors=[])
    invoke(group.native.id,"collective";data=vcat([t.data for t in tensors]...),operation,layouts=[t.layout for t in tensors])
end

repartition(a::DistributedArray,plan)=arrayop(a,"array_repartition";plan)
cast(a::DistributedArray,precision)=arrayop(a,"array_cast";precision)
conjugate_gradient(a::DistributedArray,b::DistributedArray;kwargs...)=arrayop(a,"cg";rhs=operand(a,b),config=Dict(string(k)=>v for (k,v) in kwargs))
jacobi(a::DistributedArray,b::DistributedArray;kwargs...)=arrayop(a,"jacobi";rhs=operand(a,b),config=Dict(string(k)=>v for (k,v) in kwargs))
function Base.map(f,a::DistributedArray)
    operator=f===abs ? "abs" : f===sqrt ? "sqrt" : f===exp ? "exp" : f===(-) ? "negate" : throw(ArgumentError("supported local maps are abs, sqrt, exp and unary minus; arbitrary callbacks are not serialized"))
    arrayop(a,"array_map";operators=[operator])
end
for (function_,operator) in ((+ ,"add"),(-,"subtract"),(*,"multiply"),(/,"divide"))
    @eval Base.Broadcast.broadcasted(::typeof($function_),a::DistributedArray,b::DistributedArray)=arrayop(a,"array_binary";other=operand(a,b),operator=$operator)
end
Base.Broadcast.materialize(a::DistributedArray)=a
