#!/usr/bin/env python3
"""Native numerical validation, strong/weak scaling and optimization experiments."""
import sys
sys.dont_write_bytecode=True
import argparse
import importlib.util
import json
import os
from pathlib import Path
import secrets
import shlex
import socket
import subprocess
import tempfile
import time

for name in ["OPENBLAS_NUM_THREADS","OMP_NUM_THREADS","MKL_NUM_THREADS","VECLIB_MAXIMUM_THREADS","BLIS_NUM_THREADS"]:
    os.environ[name]="1"

ROOT=Path(__file__).resolve().parents[3]
def module(name,path):
    spec=importlib.util.spec_from_file_location(name,path);result=importlib.util.module_from_spec(spec);spec.loader.exec_module(result);return result
shared=module("collective_bench",ROOT/"docs/benchmarks/collectives/run.py")
sys.modules["run"]=shared
lan=module("collective_lan",ROOT/"docs/benchmarks/collectives/lan.py")
def command(args):return subprocess.check_output(args,text=True,stderr=subprocess.STDOUT,timeout=600).strip()
def ssh(host,args):return command(["ssh","-o","BatchMode=yes",host,shlex.join(args)])


def cases(args,ranks):
    operations=args.workloads or (["matmul","matvec","dot","reduce","transpose","norm","axpby","axpby-unfused","cg","jacobi","monte-carlo","nbody","histogram","repartition","adaptive","tensor-permute"] if args.suite=="validation" else ["matmul","dot","cg","jacobi","monte-carlo","nbody","histogram"])
    out=[]
    for precision in args.precisions:
        for operation in operations:
            if args.suite=="validation":sizes=[1001 if operation=="monte-carlo" else 9]
            elif operation in {"matmul","matvec","transpose"}:sizes=args.matrix_sizes
            elif operation in {"cg","jacobi"}:sizes=args.solver_sizes
            elif operation=="monte-carlo":sizes=args.sample_sizes
            elif operation=="nbody":sizes=args.particle_sizes
            else:sizes=args.vector_sizes
            if args.suite=="weak":sizes=sizes[:1]
            for base in sizes:
                exponent=3 if operation=="matmul" else 2 if operation in {"matvec","transpose","cg","jacobi","nbody"} else 1
                n=round(base*ranks**(1/exponent)) if args.suite=="weak" else base
                case={"operation":operation,"size":n,"precision":precision,"iterations":args.iterations,"warmup":args.warmup,"emit_values":True,"seed":7,"solver":{"rtol":1e-9 if precision=="f64" else 1e-5,"atol":0.0,"max_iterations":200,"local_sweeps":1,"residual_replacement":50},"tuning":{"chunk_elements":8192,"panel_width":32,"overlap":False,"reduction":"linear"},"tiled":args.suite=="validation" and operation in {"matmul","transpose","tensor-permute"}}
                out.append(case)
    if args.suite=="optimizations":
        out=[]
        for precision in args.precisions:
            for overlap in [False,True]:
                for panel in [16,64]:
                    for chunk in [512,8192]:out.append({"operation":"matmul","size":args.matrix_sizes[-1],"precision":precision,"iterations":args.iterations,"warmup":args.warmup,"emit_values":True,"tuning":{"chunk_elements":chunk,"panel_width":panel,"overlap":overlap,"reduction":"linear"}})
            for op in ["axpby","axpby-unfused","adaptive"]:out.append({"operation":op,"size":args.vector_sizes[-1],"precision":precision,"iterations":args.iterations,"warmup":args.warmup,"emit_values":True})
            for sweeps in [1,4]:out.append({"operation":"jacobi","size":args.solver_sizes[-1],"precision":precision,"iterations":args.iterations,"warmup":args.warmup,"emit_values":True,"solver":{"rtol":1e-9 if precision=="f64" else 1e-5,"max_iterations":200,"local_sweeps":sweeps}})
    return out


def launch(args,ranks,plan,directory):
    remote=bool(args.remote)
    if remote:
        if ranks%2:raise ValueError("LAN groups need equal positive ranks per host")
        half=ranks//2;addresses=[f"{args.local_ip if rank<half else args.remote_ip}:{args.port+rank}" for rank in range(ranks)];control=f"{args.local_ip}:{args.port+ranks}";domains=["local" if rank<half else "remote" for rank in range(ranks)]
    else:
        sockets=[socket.socket() for _ in range(ranks+1)]
        for sock in sockets:sock.bind(("127.0.0.1",0))
        addresses=[f"127.0.0.1:{sock.getsockname()[1]}" for sock in sockets]
        for sock in sockets:sock.close()
        control=addresses.pop();domains=["loopback"]*ranks
    group=shared.manifest(addresses,control,domains);(directory/"group.json").write_text(json.dumps(group));(directory/"plan.json").write_text(json.dumps(plan))
    processes=[];streams=[];remote_dir=None;token=secrets.token_hex(32)
    try:
        if remote:
            lan.certificates(directory);remote_dir=ssh(args.remote,["mktemp","-d","/tmp/mesh-numerics-XXXXXXXX"])
            command(["scp",*[str(directory/name) for name in ["group.json","plan.json","ca.pem","remote.pem","remote.key"]],f"{args.remote}:{remote_dir}/"])
        for rank in range(ranks):
            local=not remote or rank<ranks//2;root=str(directory) if local else remote_dir
            env={"MESH_GROUP_TOKEN":token,"MESH_NUMERICS_TIMEOUT_MS":"120000","MESH_NUMERICS_MEMORY":"metal" if args.metal_local and local else "host"}
            if remote:env.update(MESH_COLLECTIVE_CA=root+"/ca.pem",MESH_COLLECTIVE_CERT=root+("/local.pem" if local else "/remote.pem"),MESH_COLLECTIVE_KEY=root+("/local.key" if local else "/remote.key"))
            binary=str(Path(args.binary).resolve()) if local else args.remote_repo+"/target/release/mesh-numerics"
            cmd=[binary,"distributed",root+"/group.json",str(rank),root+"/plan.json"]
            script=None
            if not local:script="".join(f"export {key}={shlex.quote(value)}\n" for key,value in env.items())+"exec "+shlex.join(cmd)+"\n";cmd=["ssh","-o","BatchMode=yes",args.remote,"sh -s"]
            out=(directory/f"rank-{rank}.jsonl").open("w+");err=(directory/f"rank-{rank}.stderr").open("w+");streams.append((out,err))
            process=subprocess.Popen(cmd,stdout=out,stderr=err,stdin=subprocess.PIPE if script else subprocess.DEVNULL,text=True,env={**os.environ,**env} if local else None);processes.append(process)
            if script:process.stdin.write(script);process.stdin.close()
        deadline=time.monotonic()+max(180,len(plan)*(args.iterations+args.warmup)*60)
        while any(p.poll() is None for p in processes):
            if any(p.poll() not in (None,0) for p in processes):raise RuntimeError("numerical rank failed")
            if time.monotonic()>deadline:raise TimeoutError("numerical benchmark process deadline")
            time.sleep(0.02)
        if any(p.returncode for p in processes):raise RuntimeError("numerical rank failed")
        streams[0][0].seek(0);records=[json.loads(line) for line in streams[0][0]]
        if len(records)!=len(plan):raise RuntimeError("missing numerical case output")
        return records
    except BaseException:
        for out,err in streams:err.seek(0);print(err.read(),file=sys.stderr)
        raise
    finally:
        for p in processes:
            if p.poll() is None:p.kill()
        for p in processes:p.wait()
        for out,err in streams:out.close();err.close()
        if remote_dir:ssh(args.remote,["rm","-rf","--",remote_dir])


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--binary",required=True);p.add_argument("--ranks",type=int,nargs="+",default=[1,2,4]);p.add_argument("--suite",choices=["validation","strong","weak","optimizations"],default="validation");p.add_argument("--precisions",nargs="+",choices=["f32","f64","mixed"],default=["f64"]);p.add_argument("--workloads",nargs="+");p.add_argument("--matrix-sizes",nargs="+",type=int,default=[32,128,256]);p.add_argument("--vector-sizes",nargs="+",type=int,default=[1024,65536,262144]);p.add_argument("--solver-sizes",nargs="+",type=int,default=[16,64]);p.add_argument("--sample-sizes",nargs="+",type=int,default=[10000,1000000]);p.add_argument("--particle-sizes",nargs="+",type=int,default=[32,256,1024]);p.add_argument("--iterations",type=int,default=5);p.add_argument("--warmup",type=int,default=2);p.add_argument("--reference",action="store_true");p.add_argument("--mpi-binary");p.add_argument("--remote");p.add_argument("--remote-repo",default="/home/anthony/MeshCompute");p.add_argument("--local-ip");p.add_argument("--remote-ip");p.add_argument("--port",type=int,default=34600);p.add_argument("--metal-local",action="store_true");p.add_argument("--power-state",required=True);p.add_argument("--output",required=True);args=p.parse_args()
    if not all(1<=n<=64 for n in args.ranks):p.error("ranks must be 1..64")
    report={"schema_version":1,"environment":shared.source_metadata(),"command":sys.argv,"power_state":args.power_state,"suite":args.suite,"transport":"TCP/mutual TLS LAN" if args.remote else "TCP loopback","trials":[]}
    if args.remote:
        if not args.local_ip or not args.remote_ip:p.error("LAN needs local-ip and remote-ip")
        revision=ssh(args.remote,["git","-C",args.remote_repo,"rev-parse","HEAD"])
        if revision!=report["environment"]["revision"] or report["environment"]["git_status"] or ssh(args.remote,["git","-C",args.remote_repo,"status","--porcelain"]):raise RuntimeError("LAN verification requires identical clean committed checkouts")
        report["remote_environment"]={"revision":revision,"uname":ssh(args.remote,["uname","-a"]),"rustc":ssh(args.remote,["rustc","-Vv"]),"cargo":ssh(args.remote,["cargo","-V"]),"cpu":ssh(args.remote,["lscpu"])}
    if args.mpi_binary:
        report["mpi_version"]=command(["mpirun","--version"]);report["mpi_compiler"]=command(["mpicc","--showme"]);report["mpi_linkage"]=command((["otool","-L"] if sys.platform=="darwin" else ["ldd"])+[str(Path(args.mpi_binary).resolve())])
    for ranks in args.ranks:
        plan=cases(args,ranks)
        with tempfile.TemporaryDirectory(prefix="mesh-numerics-") as tmp:
            directory=Path(tmp);records=launch(args,ranks,plan,directory)
            serial=json.loads("[]")
            serial=[json.loads(line) for line in command([str(Path(args.binary).resolve()),"serial",str(directory/"plan.json")]).splitlines()]
            mpi=[]
            if args.mpi_binary:
                supported={"matmul","matvec","dot","reduce","norm","axpby","cg","jacobi","monte-carlo","nbody","histogram"}
                for i,case in enumerate(plan):
                    if case["precision"]!="f64" or case["operation"] not in supported:continue
                    for count in sorted({1,ranks}):
                        result=json.loads(command(["mpirun","--oversubscribe","--bind-to","none","-n",str(count),str(Path(args.mpi_binary).resolve()),case["operation"],str(case["size"]),str(args.iterations),str(args.warmup),str(case.get("seed",7)),str(case.get("solver",{}).get("local_sweeps",1))]));result.update(case=case,case_index=i);mpi.append(result)
            report["trials"].append({"ranks":ranks,"records":records,"serial":serial,"mpi":mpi})
        Path(args.output).write_text(json.dumps(report,indent=2)+"\n")
    if args.reference:report=module("numerical_validator",ROOT/"docs/benchmarks/numerics/validate.py").validate_report(report)
    Path(args.output).write_text(json.dumps(report,indent=2)+"\n");print(args.output)

if __name__=="__main__":main()
