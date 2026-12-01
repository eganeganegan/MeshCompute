#!/usr/bin/env python3
"""Validate recorded outputs with NumPy/SciPy and measure their single-node kernels."""
import os
for _name in ["OPENBLAS_NUM_THREADS","OMP_NUM_THREADS","MKL_NUM_THREADS","VECLIB_MAXIMUM_THREADS","BLIS_NUM_THREADS"]:
    os.environ[_name]="1"
import argparse
import json
import hashlib
import math
from pathlib import Path
import platform
import time
import warnings
import numpy as np
import scipy
from scipy.sparse.linalg import cg


def unit(seed,index):
    with np.errstate(over="ignore"):
        x=np.asarray(index,dtype=np.uint64)^np.uint64(seed)
        x=x+np.uint64(0x9e3779b97f4a7c15)
        x=(x^(x>>np.uint64(30)))*np.uint64(0xbf58476d1ce4e5b9)
        x=(x^(x>>np.uint64(27)))*np.uint64(0x94d049bb133111eb)
        x=x^(x>>np.uint64(31))
    return (x>>np.uint64(11)).astype(np.float64)/(2**53)


def reference(case):
    n=case["size"];op=case["operation"];p=case.get("precision","f64")
    dtype=np.float64 if p=="f64" else np.float32
    def vector_a():return (((np.arange(n)*17+7)%101)/101.0-0.5).astype(dtype)
    def vector_b():return (((np.arange(n)*11+3)%97)/97.0-0.5).astype(dtype)
    def accum(x):return x.astype(np.float64) if p=="mixed" else x
    info={}
    if op in {"matmul","matvec","transpose"}:
        i,j=np.indices((n,n));a=(((i*17+j*13+7)%31)/31.0-0.5).astype(dtype)
        if op=="matmul":
            b=(((i*11+j*19+3)%29)/29.0-0.5).astype(dtype)
            return lambda:(accum(a)@accum(b)).astype(dtype),info
        if op=="matvec":
            b=vector_b();return lambda:(accum(a)@accum(b)).astype(dtype),info
        return lambda:a.T.copy(),info
    if op in {"cg","jacobi"}:
        i,j=np.indices((n,n));a=np.where(i==j,4.0+(i%7)*0.01,np.where(np.abs(i-j)==1,-1.0,0.0)).astype(dtype);b=vector_b()
        aa=a.astype(np.float64);bb=b.astype(np.float64);exact=np.linalg.solve(aa,bb) if n else np.array([])
        solver=case.get("solver",{});rtol=solver.get("rtol",1e-10);atol=solver.get("atol",0.0);limit=solver.get("max_iterations",1000)
        info.update(matrix=aa,rhs=bb,exact=exact,rtol=rtol,atol=atol)
        if op=="cg":
            def solve():
                trace=[]
                def callback(x):trace.append(float(np.linalg.norm(bb-aa@x.astype(np.float64))))
                x,status=cg(accum(a),accum(b),rtol=rtol,atol=atol,maxiter=limit,callback=callback)
                info["reference_solver_info"]=int(status);info["reference_residuals"]=trace
                return x.astype(dtype)
            return solve,info
        def jacobi():
            x=np.zeros(n,dtype=dtype);diagonal=np.diag(a);off=a.copy();np.fill_diagonal(off,0)
            tolerance=max(atol,rtol*np.linalg.norm(bb));trace=[]
            for _ in range(limit+1):
                residual=float(np.linalg.norm(bb-aa@x.astype(np.float64)));trace.append(residual)
                if residual<=tolerance:break
                for _ in range(solver.get("local_sweeps",1)):
                    x=((accum(b)-accum(off)@accum(x))/accum(diagonal)).astype(dtype)
            info["reference_residuals"]=trace;return x
        return jacobi,info
    if op=="monte-carlo":
        seed=case.get("seed",7);x=unit(seed,np.arange(n,dtype=np.uint64)*2);y=unit(seed,np.arange(n,dtype=np.uint64)*2+1)
        def sample():
            hits=int(np.count_nonzero(x*x+y*y<=1));probability=hits/n
            return np.array([hits,4*probability,4*math.sqrt(probability*(1-probability)/n)])
        # Counter generation belongs in Monte Carlo timing, not just the final test.
        def timed_sample():
            xx=unit(seed,np.arange(n,dtype=np.uint64)*2);yy=unit(seed,np.arange(n,dtype=np.uint64)*2+1)
            hits=int(np.count_nonzero(xx*xx+yy*yy<=1));probability=hits/n
            return np.array([hits,4*probability,4*math.sqrt(probability*(1-probability)/n)])
        return timed_sample,info
    if op=="nbody":
        positions=(unit(case.get("seed",7),np.arange(n*3))-0.5).astype(dtype).reshape(n,3);masses=(1+np.arange(n)%5*0.1).astype(dtype)
        def nbody():
            a=accum(positions);mass=accum(masses);out=np.zeros((n,3),dtype=accum(positions).dtype)
            for start in range(0,n,128):
                d=a[None,:,:]-a[start:start+128,None,:];r2=np.sum(d*d,axis=2)+0.01**2
                inverse=1/np.sqrt(r2);f=mass[None,:]*inverse**3
                row=np.arange(start,min(start+128,n));f[np.arange(len(row)),row]=0
                out[start:start+128]=np.sum(f[:,:,None]*d,axis=1)
            return out.astype(dtype)
        return nbody,info
    a=vector_a()
    if op=="tensor-permute":
        a=(((np.arange(n*6)*17+7)%101)/101.0-0.5).astype(dtype).reshape(n,2,3)
        return lambda:a.transpose(2,0,1).copy(),info
    if op in {"axpby","axpby-unfused","dot"}:
        b=vector_b()
        if op=="dot":return lambda:np.atleast_1d(np.dot(accum(a),accum(b))),info
        return lambda:(2*accum(a)+3*accum(b)).astype(dtype),info
    if op=="reduce":return lambda:np.atleast_1d(np.sum(accum(a))),info
    if op=="norm":return lambda:np.atleast_1d(np.linalg.norm(accum(a))),info
    if op=="histogram":return lambda:np.histogram(a,bins=[-0.5,-0.25,0,0.25,0.5])[0],info
    if op in {"repartition","adaptive"}:return lambda:a.copy(),info
    raise ValueError(op)


def validate_record(record,measure=True,keep_values=False):
    case=record["case"];function,info=reference(case)
    if case["operation"] in {"cg","jacobi"}:
        expected=info["exact"]
    else:expected=np.asarray(function(),dtype=np.float64).ravel()
    actual=np.asarray(record["values"],dtype=np.float64).ravel()
    if actual.shape!=expected.shape:raise AssertionError((case,actual.shape,expected.shape))
    delta=actual-expected
    maximum=float(np.max(np.abs(delta))) if len(delta) else 0.0
    relative=float(np.linalg.norm(delta)/max(float(np.linalg.norm(expected)),1e-300))
    tolerance=1e-9 if case.get("precision","f64")=="f64" else 1e-4
    if case["operation"] in {"histogram","repartition","adaptive","tensor-permute","transpose"}:tolerance=0
    if not np.allclose(actual,expected,atol=tolerance,rtol=tolerance):raise AssertionError((case,maximum,relative))
    error={"max_absolute":maximum,"relative_l2":relative,"atol":tolerance,"rtol":tolerance}
    if case["operation"] in {"cg","jacobi"}:
        residual=float(np.linalg.norm(info["rhs"]-info["matrix"]@actual));target=max(info["atol"],info["rtol"]*float(np.linalg.norm(info["rhs"])))
        error.update(true_residual_float64=residual,tolerance=target,converged_float64=residual<=target*(1+1e-6)+1e-14)
        if not error["converged_float64"]:raise AssertionError((case,error,record.get("details")))
    if case["operation"]=="monte-carlo":error.update(pi_absolute_error=abs(float(actual[1])-math.pi),standard_error=float(actual[2]))
    record["validation"]={"reference":"NumPy/SciPy","passed":True,**error}
    if measure:
        samples=[]
        for iteration in range(case.get("warmup",2)+case.get("iterations",5)):
            start=time.perf_counter_ns();function();elapsed=time.perf_counter_ns()-start
            if iteration>=case.get("warmup",2):samples.append(elapsed)
        record["trusted_single_node"]={"samples_ns":samples,"p50_ns":sorted(samples)[(len(samples)-1)//2],"reference_iterations":len(info.get("reference_residuals",[])),"reference_residuals":info.get("reference_residuals",[])}
    if not keep_values:record.pop("values",None)


def validate_report(report,keep_values=False):
    reference_environment={"numpy":np.__version__,"scipy":scipy.__version__,"uname":platform.uname()._asdict(),"thread_limits":{name:os.environ[name] for name in ["OPENBLAS_NUM_THREADS","OMP_NUM_THREADS","MKL_NUM_THREADS","VECLIB_MAXIMUM_THREADS","BLIS_NUM_THREADS"]}}
    try:
        from threadpoolctl import threadpool_info
        reference_environment["threadpools"]=threadpool_info()
    except ImportError:reference_environment["threadpools"]="threadpoolctl unavailable; environment limits recorded"
    reference_environment["validator_sha256"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    reference_environment["numpy_build"] = np.__config__.show(mode="dicts")
    report["reference_environment"]=reference_environment
    report["reference_warnings"] = []
    report["reference_timing_comparable"] = platform.node() in report["environment"]["uname"]
    for trial in report["trials"]:
        for kind, records in [("distributed", trial["records"]), ("serial", trial.get("serial", [])), ("mpi", trial.get("mpi", []))]:
            for record in records:
                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always", RuntimeWarning)
                    validate_record(record, measure=kind=="distributed", keep_values=keep_values)
                if caught:
                    report["reference_warnings"].append({"mode": kind, "ranks": record.get("ranks"), "case": record["case"], "messages": sorted({str(w.message) for w in caught})})
    return report

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument("report");parser.add_argument("--output",required=True);parser.add_argument("--keep-values",action="store_true");args=parser.parse_args()
    report=validate_report(json.loads(Path(args.report).read_text()),args.keep_values);Path(args.output).write_text(json.dumps(report,indent=2)+"\n");print(args.output)
