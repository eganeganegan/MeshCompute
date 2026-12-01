struct Deployment
    julia::String
    project::String
    library::String
    manifest::String
    digest::String
    platform::Any
end
struct Operation
    deployment::Deployment
    name::String
end
Operation(deployment::Deployment,name::AbstractString)=Operation(deployment,String(name))
function write_deployment(path,entrypoints;project,platform=nothing)
    project=abspath(project);script=abspath(entrypoints)
    platform===nothing && (platform=first(invoke(0,"version"))["platform"])
    libpath=abspath(Libdl.dlpath(library[]))
    versioned=joinpath(project,"Manifest-v$(VERSION.major).$(VERSION.minor).toml")
    manifestfile=isfile(versioned) ? versioned : joinpath(project,"Manifest.toml")
    files=[joinpath(project,"Project.toml"),manifestfile,script,libpath]
    all(isfile,files)||throw(ArgumentError("deployment needs an instantiated project, manifest and trusted entry-point script"))
    metadata=Dict("version"=>1,"julia"=>string(VERSION),"entrypoints"=>script,"files"=>Dict(p=>bytes2hex(sha256(read(p))) for p in files))
    bytes=JSON3.write(metadata);write(path,bytes)
    Deployment(joinpath(Sys.BINDIR,Base.julia_exename()),project,libpath,abspath(path),bytes2hex(sha256(bytes)),platform)
end
function parallelmap(cluster::Cluster,operation::Operation,inputs;resources=Dict(),array_id=bytes2hex(rand(UInt8,16)))
    d=operation.deployment
    tasks=map(inputs) do value
        artifact=artifacts_putbytes(cluster,last(invoke(0,"json_data";data=Vector{UInt8}(codeunits(JSON3.write(value))))))
        Dict("argv"=>[d.julia,"--project="*d.project,"--startup-file=no","--history-file=no","-e","ENV[\"MESH_LIBRARY\"]=popfirst!(ARGS); using MeshCompute; MeshCompute.worker_main(ARGS)","--",d.library,d.manifest,d.digest,operation.name,"mesh-input.json","mesh-result.json"],"resources"=>resources,"platform"=>d.platform,"inputs"=>[Dict("artifact"=>artifact,"path"=>"mesh-input.json","executable"=>false)],"outputs"=>[Dict("path"=>"mesh-result.json","kind"=>"output")])
    end
    jobarray(cluster,tasks;array_id,output="mesh-result.json")
end
parallelmap(::Cluster,::Function,args...;kwargs...)=throw(ArgumentError("functions and serialized closures are not deployed automatically; use Operation with an explicit Deployment"))
function worker_main(args)
    length(args)==5 || error("expected deployment, digest, operation, input and output")
    file,digest,name,input,output=args
    filesize(file)<=16*1024*1024 || error("deployment exceeds 16 MiB")
    bytes=read(file);bytes2hex(sha256(bytes))==digest || error("deployment digest mismatch")
    manifest=JSON3.read(String(bytes),Dict{String,Any})
    manifest["version"]==1 && manifest["julia"]==string(VERSION) || error("deployment version mismatch")
    for (path,expected) in manifest["files"]
        bytes2hex(sha256(read(path)))==expected || error("deployment file changed: $path")
    end
    # Only this operator-approved, hash-verified script can provide executable code.
    LinearAlgebra.BLAS.set_num_threads(max(1,parse(Int,get(ENV,"MESH_CPU_SLOTS","1"))))
    entrypoints=Base.include(Main,manifest["entrypoints"])
    haskey(entrypoints,name) || error("operation not approved by deployment")
    filesize(input)<=16*1024*1024 || error("input exceeds 16 MiB")
    value=JSON3.read(String(last(invoke(0,"json_data";data=read(input)))))
    result=Base.invokelatest(entrypoints[name],value)
    encoded=JSON3.write(result)
    ncodeunits(encoded)<=16*1024*1024 || error("result exceeds 16 MiB")
    write(output,last(invoke(0,"json_data";data=Vector{UInt8}(codeunits(encoded)))))
    nothing
end
