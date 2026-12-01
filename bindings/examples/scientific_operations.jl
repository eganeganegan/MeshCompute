# Operator-approved script; include returns the entry-point whitelist.
using LinearAlgebra, Statistics, SparseArrays
Dict(
    "spectrum" => n -> eigvals(Symmetric(Matrix{Float64}(I, Int(n), Int(n)))),
    "mean" => values -> mean(Float64.(values)),
    "sparse_sum" => n -> sum(spdiagm(0 => ones(Int(n)))),
)
