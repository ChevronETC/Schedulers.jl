# Each top-level @testset of testsets.jl runs in its own fresh process, in parallel
# (ParallelTestRunner.jl), and its output is printed as one block after the run.
# `julia --project=test test/runtests.jl --help` lists the options, e.g. `--list`,
# `--jobs=N`, or test names (prefixes, `!` to skip) to run only those, and
# `--shard=i/n` runs only the i-th of n shares of the tests (CI splits them over runners).
using Schedulers
using ParallelTestRunner

# testsets.jl is shared setup (`using`, ENV, helpers) followed by top-level @testsets. Each
# @testset becomes one test named by its title, run after the setup in Main of a process of
# its own: the tests define functions on their workers with @everywhere and count every
# worker in the cluster.
const TESTSETS = joinpath(@__DIR__, "testsets.jl")
const setup = Expr(:toplevel)
testsuite = Dict{String,Expr}()
let line = nothing
    for ex in Meta.parseall(read(TESTSETS, String); filename=TESTSETS).args
        if ex isa LineNumberNode
            line = ex
        elseif Meta.isexpr(ex, :macrocall) && ex.args[1] === Symbol("@testset")
            testsuite[ex.args[3]] = quote
                cd(mktempdir())
                Core.eval(Main, $(QuoteNode(setup)))
                Core.eval(Main, $(QuoteNode(Expr(:toplevel, line, ex))))
            end
        else
            push!(setup.args, line, ex)
        end
    end
end

# A fresh process per test, with its own TMPDIR and working directory (above), which its workers
# inherit: tests write files to tempdir() and to the working directory under fixed names.
test_worker(name) = addworker(; env=["TMPDIR" => mktempdir()])

args = parse_args(ARGS; custom=["shard"])

# Shard i of n is every n-th test by name, from the i-th: each test is in exactly one shard,
# new tests included. Dealing them out by measured duration instead balances the shards only
# slightly better.
let shard = args.custom["shard"]
    if shard !== nothing
        spec = something(shard)
        m = spec === nothing ? nothing : match(r"^(\d+)/(\d+)$", spec)
        i, n = m === nothing ? (0, 0) : parse.(Int, m.captures)
        1 <= i <= n || error("expected --shard=i/n with 1 <= i <= n, got $(repr(spec))")
        names = sort!(collect(keys(testsuite)))
        filter!(((name, _),) -> mod1(findfirst(==(name), names), n) == i, testsuite)
    end
end

runtests(Schedulers, args; testsuite, test_worker)
