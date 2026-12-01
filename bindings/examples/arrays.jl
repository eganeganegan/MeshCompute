# Run every rank concurrently: julia --project=bindings/julia arrays.jl config.json
using MeshCompute, JSON3, LinearAlgebra
config=JSON3.read(read(ARGS[1],String),Dict{String,Any})
g=MeshCompute.workergroup(config["manifest"],config["rank"];token=config["token"],capacity=config["capacity"])
a=MeshCompute.full(g,(4,4),2.0;precision="f64")
b=transpose(a)
println((rank=g.rank,norm=norm(b),array=gather(b)))
close(a);close(b);MeshCompute.finish!(g)
