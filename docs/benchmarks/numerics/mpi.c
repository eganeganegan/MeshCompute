/* f64 CPU alternatives. mpicc -O3 -Wall -Wextra -Werror mpi.c -lblas -lm */
#include <mpi.h>
#include <cblas.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <math.h>

static int rank_id, ranks, n, local, first, *counts, *offsets;
static double *a, *b, *x, *global, *temporary, *direction, *residual, *product;
static double history[201];
static int history_count, solver_iterations;
static const char *solver_status;
static void *alloc(size_t count) { void *p=calloc(count ? count : 1,sizeof(double)); if (!p) MPI_Abort(MPI_COMM_WORLD,3); return p; }
static double va(int i) { return ((i*17+7)%101)/101.0-0.5; }
static double vb(int i) { return ((i*11+3)%97)/97.0-0.5; }
static double ma(int i,int j) { return ((i*17+j*13+7)%31)/31.0-0.5; }
static double mb(int i,int j) { return ((i*11+j*19+3)%29)/29.0-0.5; }
static uint64_t mix(uint64_t value) { value+=UINT64_C(0x9e3779b97f4a7c15);value=(value^(value>>30))*UINT64_C(0xbf58476d1ce4e5b9);value=(value^(value>>27))*UINT64_C(0x94d049bb133111eb);return value^(value>>31); }
static double unit(uint64_t seed,uint64_t index) { return (mix(seed^index)>>11)*(1.0/9007199254740992.0); }
static double total(double value) { double out=value; if(ranks>1) MPI_Allreduce(&value,&out,1,MPI_DOUBLE,MPI_SUM,MPI_COMM_WORLD); return out; }
static void gather(const double *part,double *all) { if(ranks>1) MPI_Allgatherv(part,local,MPI_DOUBLE,all,counts,offsets,MPI_DOUBLE,MPI_COMM_WORLD);else memcpy(all,part,(size_t)n*sizeof(double)); }
static void matvec(const double *vector,double *out) { if(local && n) cblas_dgemv(CblasRowMajor,CblasNoTrans,local,n,1,a,n,vector,1,0,out,1); }
static double actual_residual(void) { gather(x,global);matvec(global,temporary);for(int i=0;i<local;++i) temporary[i]=b[i]-temporary[i];return sqrt(total(cblas_ddot(local,temporary,1,temporary,1))); }
static void solve(int conjugate,int sweeps) {
    memset(x,0,(size_t)local*sizeof(double));memcpy(residual,b,(size_t)local*sizeof(double));memcpy(direction,b,(size_t)local*sizeof(double));
    double rr=total(cblas_ddot(local,residual,1,residual,1)), tolerance=1e-9*sqrt(rr);
    history_count=1;history[0]=sqrt(rr);solver_iterations=0;solver_status="iteration-limit";
    for(int iteration=0;iteration<200;++iteration) {
        if(history[history_count-1]<=tolerance) {solver_status="converged";break;}
        if(conjugate) {
            gather(direction,global);matvec(global,product);double pap=total(cblas_ddot(local,direction,1,product,1));
            if(pap<=0) {solver_status="non-positive-curvature";break;}
            double alpha=rr/pap;cblas_daxpy(local,alpha,direction,1,x,1);cblas_daxpy(local,-alpha,product,1,residual,1);
            double norm=actual_residual();history[history_count++]=norm;solver_iterations=iteration+1;
            if(norm<=tolerance) {solver_status="converged";break;}
            if((iteration+1)%50==0) memcpy(residual,temporary,(size_t)local*sizeof(double));
            double next=total(cblas_ddot(local,residual,1,residual,1));
            if(rr==0 || next==0) {solver_status="stagnated";break;}
            double beta=next/rr;
            for(int i=0;i<local;++i) direction[i]=(iteration+1)%50==0 ? residual[i] : residual[i]+beta*direction[i];
            rr=next;
        } else {
            gather(x,global);
            for(int sweep=0;sweep<sweeps;++sweep) {
                for(int i=0;i<local;++i) {double off=0;for(int j=0;j<n;++j) if(j!=first+i) off+=a[(size_t)i*n+j]*((j>=first && j<first+local)?x[j-first]:global[j]);temporary[i]=(b[i]-off)/a[(size_t)i*n+first+i];}
                memcpy(x,temporary,(size_t)local*sizeof(double));
            }
            history[history_count++]=actual_residual();solver_iterations=iteration+1;
        }
    }
    if(history[history_count-1]<=tolerance) solver_status="converged";
}
static int compare(const void *a0,const void *b0) { double a1=*(const double*)a0,b1=*(const double*)b0;return (a1>b1)-(a1<b1); }
int main(int argc,char **argv) {
    MPI_Init(&argc,&argv);MPI_Comm_rank(MPI_COMM_WORLD,&rank_id);MPI_Comm_size(MPI_COMM_WORLD,&ranks);
    if(argc!=7) MPI_Abort(MPI_COMM_WORLD,2);
    const char *op=argv[1];n=atoi(argv[2]);int iterations=atoi(argv[3]),warmup=atoi(argv[4]),sweeps=atoi(argv[6]);uint64_t seed=strtoull(argv[5],NULL,10);
    if(n<1 || n>8388608 || iterations<1 || iterations>20 || warmup<0 || warmup>100 || sweeps<1 || sweeps>1000) MPI_Abort(MPI_COMM_WORLD,2);
    int matrix=!strcmp(op,"matmul")||!strcmp(op,"matvec")||!strcmp(op,"cg")||!strcmp(op,"jacobi");
    if(matrix && (size_t)n*n>8388608) MPI_Abort(MPI_COMM_WORLD,2);
    counts=calloc((size_t)ranks,sizeof(int));offsets=calloc((size_t)ranks,sizeof(int));
    if(!counts || !offsets) MPI_Abort(MPI_COMM_WORLD,3);
    for(int r=0;r<ranks;++r) {counts[r]=n/ranks+(r<n%ranks);offsets[r]=r*(n/ranks)+(r<n%ranks?r:n%ranks);}
    local=counts[rank_id];first=offsets[rank_id];
    a=alloc(matrix?(size_t)local*n:(size_t)local);b=alloc((size_t)local);x=alloc((size_t)local);global=alloc((size_t)n);temporary=alloc((size_t)local);direction=alloc((size_t)local);residual=alloc((size_t)local);product=alloc((size_t)local);
    double *bmatrix=alloc(!strcmp(op,"matmul")?(size_t)n*n:1),*output=alloc(!strcmp(op,"matmul")?(size_t)local*n:!strcmp(op,"nbody")?(size_t)local*3:(size_t)local);
    double *packed=alloc(!strcmp(op,"nbody")?(size_t)local*4:1),*bodies=alloc(!strcmp(op,"nbody")?(size_t)n*4:1);
    for(int i=0;i<local;++i) {b[i]=vb(first+i);if(matrix) for(int j=0;j<n;++j) a[(size_t)i*n+j]=!strcmp(op,"cg")||!strcmp(op,"jacobi")?(first+i==j?4.0+(j%7)*0.01:abs(first+i-j)==1?-1.0:0.0):ma(first+i,j);else a[i]=va(first+i);}
    if(!strcmp(op,"matmul") && rank_id==0) for(int i=0;i<n;++i) for(int j=0;j<n;++j) bmatrix[(size_t)i*n+j]=mb(i,j);
    if(!strcmp(op,"nbody")) for(int i=0;i<local;++i) {for(int d=0;d<3;++d) packed[i*4+d]=unit(seed,(uint64_t)(first+i)*3+d)-0.5;packed[i*4+3]=1.0+((first+i)%5)*0.1;}
    double *samples=alloc((size_t)iterations), scalar[4]={0,0,0,0};int scalar_count=0;
    for(int iteration=-warmup;iteration<iterations;++iteration) {
        MPI_Barrier(MPI_COMM_WORLD);double start=MPI_Wtime();scalar_count=0;
        if(!strcmp(op,"matmul")) {if(ranks>1) MPI_Bcast(bmatrix,n*n,MPI_DOUBLE,0,MPI_COMM_WORLD);if(local)cblas_dgemm(CblasRowMajor,CblasNoTrans,CblasNoTrans,local,n,n,1,a,n,bmatrix,n,0,output,n);}
        else if(!strcmp(op,"matvec")) {gather(b,global);matvec(global,output);}
        else if(!strcmp(op,"dot")) {scalar[0]=total(cblas_ddot(local,a,1,b,1));scalar_count=1;}
        else if(!strcmp(op,"reduce")) {double sum=0;for(int i=0;i<local;++i) sum+=a[i];scalar[0]=total(sum);scalar_count=1;}
        else if(!strcmp(op,"norm")) {double norm=cblas_dnrm2(local,a,1);scalar[0]=sqrt(total(norm*norm));scalar_count=1;}
        else if(!strcmp(op,"axpby")) {for(int i=0;i<local;++i) output[i]=2*a[i]+3*b[i];}
        else if(!strcmp(op,"cg")||!strcmp(op,"jacobi")) {solve(!strcmp(op,"cg"),sweeps);memcpy(output,x,(size_t)local*sizeof(double));}
        else if(!strcmp(op,"monte-carlo")) {uint64_t hits=0,all=0;for(int i=first;i<first+local;++i){double xx=unit(seed,(uint64_t)i*2),yy=unit(seed,(uint64_t)i*2+1);hits+=xx*xx+yy*yy<=1.0;}if(ranks>1)MPI_Allreduce(&hits,&all,1,MPI_UINT64_T,MPI_SUM,MPI_COMM_WORLD);else all=hits;double probability=(double)all/n;scalar[0]=(double)all;scalar[1]=4*probability;scalar[2]=4*sqrt(probability*(1-probability)/n);scalar_count=3;}
        else if(!strcmp(op,"histogram")) {uint64_t bins[4]={0,0,0,0},all[4];for(int i=0;i<local;++i){int bin=(int)floor((a[i]+0.5)*4);if(bin>=0 && bin<4)bins[bin]++;}if(ranks>1)MPI_Allreduce(bins,all,4,MPI_UINT64_T,MPI_SUM,MPI_COMM_WORLD);else memcpy(all,bins,sizeof(all));for(int i=0;i<4;++i)scalar[i]=(double)all[i];scalar_count=4;}
        else if(!strcmp(op,"nbody")) {
            int *c4=calloc((size_t)ranks,sizeof(int)),*o4=calloc((size_t)ranks,sizeof(int));if(!c4 || !o4)MPI_Abort(MPI_COMM_WORLD,3);for(int r=0;r<ranks;++r){c4[r]=counts[r]*4;o4[r]=offsets[r]*4;}
            if(ranks>1)MPI_Allgatherv(packed,local*4,MPI_DOUBLE,bodies,c4,o4,MPI_DOUBLE,MPI_COMM_WORLD);else memcpy(bodies,packed,(size_t)n*4*sizeof(double));free(c4);free(o4);memset(output,0,(size_t)local*3*sizeof(double));
            for(int i=0;i<local;++i)for(int j=0;j<n;++j)if(first+i!=j){double dx=bodies[j*4]-packed[i*4],dy=bodies[j*4+1]-packed[i*4+1],dz=bodies[j*4+2]-packed[i*4+2],inverse=1/sqrt(dx*dx+dy*dy+dz*dz+0.0001),scale=bodies[j*4+3]*inverse*inverse*inverse;output[i*3]+=scale*dx;output[i*3+1]+=scale*dy;output[i*3+2]+=scale*dz;}
        } else MPI_Abort(MPI_COMM_WORLD,2);
        double elapsed=(MPI_Wtime()-start)*1e9,maximum=0;MPI_Reduce(&elapsed,&maximum,1,MPI_DOUBLE,MPI_MAX,0,MPI_COMM_WORLD);if(iteration>=0 && rank_id==0)samples[iteration]=maximum;
    }
    int width=!strcmp(op,"matmul")?n:!strcmp(op,"nbody")?3:1;
    double *values=alloc((size_t)n*width);
    if(!scalar_count) {for(int r=0;r<ranks;++r){counts[r]*=width;offsets[r]*=width;}MPI_Gatherv(output,local*width,MPI_DOUBLE,values,counts,offsets,MPI_DOUBLE,0,MPI_COMM_WORLD);}
    if(rank_id==0) {
        double *ordered=alloc((size_t)iterations);memcpy(ordered,samples,(size_t)iterations*sizeof(double));qsort(ordered,(size_t)iterations,sizeof(double),compare);
        printf("{\"mode\":\"mpi-blas\",\"ranks\":%d,\"decomposition\":\"equal row blocks\",\"samples_ns\":[",ranks);
        for(int i=0;i<iterations;++i) {printf("%s%.0f",i?",":"",samples[i]);}
        printf("],\"p50_ns\":%.0f,\"p95_ns\":%.0f,\"values\":[",ordered[(iterations-1)/2],ordered[(iterations-1)*95/100]);
        int count=scalar_count?scalar_count:n*width;for(int i=0;i<count;++i)printf("%s%.17g",i?",":"",scalar_count?scalar[i]:values[i]);
        printf("],\"details\":{\"iterations\":%d,\"status\":\"%s\",\"residual_norms\":[",solver_iterations,solver_status?solver_status:"not-a-solver");for(int i=0;i<history_count;++i)printf("%s%.17g",i?",":"",history[i]);puts("]}}");free(ordered);
    }
    free(a);free(b);free(x);free(global);free(temporary);free(direction);free(residual);free(product);free(bmatrix);free(output);free(packed);free(bodies);free(samples);free(values);free(counts);free(offsets);MPI_Finalize();return 0;
}
