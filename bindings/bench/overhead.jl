using MeshCompute, JSON3
op=ARGS[1];bytes=parse(Int,ARGS[2]);iterations=parse(Int,ARGS[3])
payload=fill(UInt8(42),bytes)
function operation(op,payload,pointer)
    if op=="version"
        return ccall(pointer,UInt32,())
    end
    _,data=MeshCompute.invoke(0,"echo";data=payload)
    length(data)==length(payload)||error("payload size changed")
    nothing
end
pointer=MeshCompute.symbols[:mesh_abi_version_v1]
for _ in 1:32 operation(op,payload,pointer) end
samples=Float64[]
for _ in 1:7
    start=time_ns()
    for _ in 1:iterations operation(op,payload,pointer) end
    push!(samples,(time_ns()-start)/iterations)
end
println(JSON3.write(Dict("language"=>"julia-cabi","operation"=>op,"bytes"=>bytes,"iterations"=>iterations,"batch_mean_ns"=>samples)))
