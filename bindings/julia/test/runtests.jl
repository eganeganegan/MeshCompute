using Test, MeshCompute, JSON3, LinearAlgebra, SHA
@testset "shared ABI and asynchronous requests" begin
    r=MeshCompute.request(0,"echo";data=UInt8[1,2,3])
    @test last(fetch(r))==UInt8[1,2,3]
    @test isready(r)
    close(r)
    @test_throws MeshError fetch(MeshCompute.request(0,"version";surprise=1))
end
if haskey(ENV,"MESH_TEST_ENDPOINT")
    @testset "controller tasks, artifacts, maps and workflows" begin
        cluster=connect(ENV["MESH_TEST_ENDPOINT"])
        @test any(w->w["online"],MeshCompute.workers(cluster))
        task=submit(cluster,["/bin/echo","julia-binding"])
        @test fetch(task)["state"]=="succeeded"
        @test isready(task)
        bytes=UInt8[0,1,2,3,255]
        artifact=artifacts_putbytes(cluster,bytes)
        @test artifacts_getbytes(cluster,artifact["digest"])==bytes
        jobs=jobarray(cluster,[Dict("argv"=>["/usr/bin/true"]),Dict("argv"=>["/usr/bin/true"])] ;array_id="julia-fixed")
        @test all(j->j["state"]=="succeeded",gather(jobs))
        again=jobarray(cluster,[Dict("argv"=>["/usr/bin/true"]),Dict("argv"=>["/usr/bin/true"])] ;array_id="julia-fixed")
        @test again[1].id==jobs[1].id
        @test_throws ArgumentError parallelmap(cluster,x->x,[1,2])
        mktempdir() do directory
            script=joinpath(directory,"operations.jl")
            write(script,"using LinearAlgebra\nDict(\"spectrum\"=>x->eigvals(Symmetric(Matrix{Float64}(I,Int(x),Int(x)))))\n")
            deployment=write_deployment(joinpath(directory,"deployment.json"),script;project=joinpath(@__DIR__,".."))
            mapped=parallelmap(cluster,Operation(deployment,"spectrum"),[2,3])
            @test gather(mapped)==[[1.0,1.0],[1.0,1.0,1.0]]
            definition=Dict("version"=>"1","name"=>"julia-workflow","tasks"=>Dict("first"=>Dict("command"=>["/usr/bin/true"]),"second"=>Dict("command"=>["/usr/bin/true"],"dependencies"=>["first"])))
            driver=workflow(cluster,definition;checkpoint=joinpath(directory,"workflow.json"))
            @test first(fetch(driver))["status"]=="succeeded"
            close(driver)
        end
        first_task=@async fetch(submit(cluster,["/bin/sleep",".1"]))
        second_task=@async fetch(submit(cluster,["/usr/bin/true"]))
        @test fetch(first_task)["state"]=="succeeded"
        @test fetch(second_task)["state"]=="succeeded"
        close(cluster)
    end
end
