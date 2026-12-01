using MeshCompute, JSON3, Test
config=JSON3.read(read(ARGS[2],String),Dict{String,Any})["config"]
rank=parse(Int,ARGS[3])
group=workergroup(config["manifest"],rank;token=config["token"],capacity=config["capacity"])
if rank==0
    r=send_async(group,1,4001,tensor([42.0]));fetch(r);close(r)
else
    r=receive_async(group,0,4001);metadata,data=fetch(r);@test copy(reinterpret(Float64,data))==[42.0];close(r)
end
array=from_local(group,[rank*2+1.,rank*2+2.],(2,2))
transposed=transpose(array)
@test gather(transposed)==[1.0 3.0;2.0 4.0]
close(array);close(transposed);finish!(group)
println("group-ok")
