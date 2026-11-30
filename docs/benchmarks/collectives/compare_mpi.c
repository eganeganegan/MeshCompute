/* Comparable f64/SUM CPU baselines. Compile with mpicc -O3 -Wall -Wextra. */
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <limits.h>
#include <math.h>

int main(int argc, char **argv) {
    MPI_Init(&argc, &argv);
    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank); MPI_Comm_size(MPI_COMM_WORLD, &size);
    if (argc != 5) { MPI_Abort(MPI_COMM_WORLD, 2); }
    char *op = argv[1];
    long count = strtol(argv[2], NULL, 10), iterations = strtol(argv[3], NULL, 10), warmup = strtol(argv[4], NULL, 10);
    if (count < 0 || count > INT_MAX / size || iterations < 1 || iterations > 100000 || warmup < 0 || warmup > 10000) MPI_Abort(MPI_COMM_WORLD, 2);
    size_t capacity = (size_t)(count ? count : 1) * (size_t)size;
    double *input = calloc(capacity, sizeof(double)), *output = calloc(capacity, sizeof(double));
    if (!input || !output) MPI_Abort(MPI_COMM_WORLD, 3);
    for (int destination = 0; destination < size; ++destination)
        for (long i = 0; i < count; ++i)
            input[destination * count + i] = !strcmp(op, "scatter") ? destination + 1 : !strcmp(op, "all-to-all") ? 1000 * rank + destination : rank + 1;
    double *samples = calloc((size_t)iterations, sizeof(double));
    if (!samples) MPI_Abort(MPI_COMM_WORLD, 3);
    for (long iteration = -warmup; iteration < iterations; ++iteration) {
        if (!strcmp(op,"broadcast")) memcpy(output,input,(size_t)count*sizeof(double));
        MPI_Barrier(MPI_COMM_WORLD);
        double start = MPI_Wtime();
        if (!strcmp(op,"broadcast")) { MPI_Bcast(output,(int)count,MPI_DOUBLE,0,MPI_COMM_WORLD); }
        else if (!strcmp(op,"scatter")) MPI_Scatter(input,(int)count,MPI_DOUBLE,output,(int)count,MPI_DOUBLE,0,MPI_COMM_WORLD);
        else if (!strcmp(op,"gather")) MPI_Gather(input,(int)count,MPI_DOUBLE,output,(int)count,MPI_DOUBLE,0,MPI_COMM_WORLD);
        else if (!strcmp(op,"all-gather")) MPI_Allgather(input,(int)count,MPI_DOUBLE,output,(int)count,MPI_DOUBLE,MPI_COMM_WORLD);
        else if (!strcmp(op,"reduce")) MPI_Reduce(input,output,(int)count,MPI_DOUBLE,MPI_SUM,0,MPI_COMM_WORLD);
        else if (!strcmp(op,"all-reduce")) MPI_Allreduce(input,output,(int)count,MPI_DOUBLE,MPI_SUM,MPI_COMM_WORLD);
        else if (!strcmp(op,"barrier")) MPI_Barrier(MPI_COMM_WORLD);
        else if (!strcmp(op,"all-to-all")) MPI_Alltoall(input,(int)count,MPI_DOUBLE,output,(int)count,MPI_DOUBLE,MPI_COMM_WORLD);
        else MPI_Abort(MPI_COMM_WORLD, 2);
        double elapsed = MPI_Wtime() - start, maximum;
        MPI_Reduce(&elapsed,&maximum,1,MPI_DOUBLE,MPI_MAX,0,MPI_COMM_WORLD);
        if (iteration >= 0 && rank == 0) samples[iteration] = maximum * 1e9;
        int blocks = !strcmp(op,"all-gather") || !strcmp(op,"all-to-all") || (!strcmp(op,"gather") && rank==0) ? size : 1;
        if ((!strcmp(op,"gather") || !strcmp(op,"reduce")) && rank!=0) blocks=0;
        if (!strcmp(op,"barrier")) blocks=0;
        for (int block=0; block<blocks; ++block) {
            double expected = !strcmp(op,"broadcast") ? 1 : !strcmp(op,"scatter") ? rank+1 : !strcmp(op,"all-to-all") ? block*1000+rank : (!strcmp(op,"gather") || !strcmp(op,"all-gather")) ? block+1 : size*(size+1)/2;
            for (long i=0; i<count; ++i) if (output[block*count+i]!=expected) MPI_Abort(MPI_COMM_WORLD,4);
        }
    }
    if (rank==0) {
        printf("{\"operation\":\"%s\",\"ranks\":%d,\"elements\":%ld,\"iterations\":%ld,\"warmup\":%ld,\"rank_max_samples_ns\":[",op,size,count,iterations,warmup);
        for (long i=0;i<iterations;++i) printf("%s%.0f",i?",":"",samples[i]);
        puts("],\"correct\":true}");
    }
    free(input);free(output);free(samples);MPI_Finalize();return 0;
}
