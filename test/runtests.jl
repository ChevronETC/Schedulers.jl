using Distributed, Logging, Random, Schedulers, Test

ENV["JULIA_WORKER_TIMEOUT"] = "120"

function safe_addprocs(n)
    try
        length(addprocs(n))
    catch e
        Schedulers.logerror(e)
        @warn "problem calling addprocs, nworkers=$(nworkers())"
    end
end

@testset "pmap, stable cluster test" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers
    s = randstring(6)
    @everywhere function foo1(tsk, s)
        write(joinpath(tempdir(), "task-$s-$tsk.txt"), "$tsk,$(myid())")
        sleep(10)
    end
    epmap(foo1, 1:10, s)

    h = Dict()
    for w in workers()
        h[w] = 0
    end

    @test nworkers() == 5
    rmprocs(workers())

    for tsk = 1:10
        r = read(joinpath(tempdir(), "task-$s-$tsk.txt"), String)
        r_tsk, r_pid = split(r, ",")
        h[parse(Int,r_pid)] += 1
        @test r_tsk == "$tsk"
        rm(joinpath(tempdir(), "task-$s-$tsk.txt"))
    end

    for (key,value) in h
        @test value ∈ 0:4
    end
end

@testset "pmap, growing cluster test" begin
    safe_addprocs(2)
    @everywhere using Distributed, Schedulers
    s = randstring(6)
    @everywhere function foo2(tsk, s)
        write(joinpath(tempdir(), "task-$s-$tsk.txt"), "$tsk, $(myid())")
        sleep(10)
    end

    options = SchedulerOptions(;maxworkers=10,minworkers=10)
    epmap(options, foo2, 1:100, s)

    h = Dict()
    for w in workers()
        h[w] = 0
    end

    @test nworkers() > 5
    rmprocs(workers())

    for tsk = 1:100
        r = read(joinpath(tempdir(), "task-$s-$tsk.txt"), String)
        r_tsk, r_pid = split(r, ",")
        h[parse(Int,r_pid)] += 1
        @test r_tsk == "$tsk"
        rm(joinpath(tempdir(), "task-$s-$tsk.txt"))
    end

    for (key,value) in h
        @test value ∈ 0:30
    end
end

@testset "pmap, elastic cluster with faults" begin
    safe_addprocs(10)
    wrkrs = workers()
    @everywhere using Distributed, Schedulers
    s = randstring(6)
    @everywhere function foo3(tsk, s)
        write(joinpath(tempdir(), "task-$s-$tsk.txt"), "$tsk, $(myid())")
        sleep(10)
    end
    options = SchedulerOptions(;maxworkers=10)
    tsk = @async epmap(options, foo3, 1:100, s)

    sleep(15)
    faulty_pids = workers()[randperm(length(workers()))[1:2]]
    rmprocs(faulty_pids)

    wait(tsk)
    _wrkrs = workers()
    @test wrkrs != _wrkrs

    h = Dict()

    rmprocs(workers())

    for tsk = 1:100
        r = read(joinpath(tempdir(), "task-$s-$tsk.txt"), String)
        r_tsk, r_pid = split(r, ",")
        if haskey(h, parse(Int, r_pid))
            h[parse(Int,r_pid)] += 1
        else
            h[parse(Int,r_pid)] = 1
        end
        @test r_tsk == "$tsk"
        rm(joinpath(tempdir(), "task-$s-$tsk.txt"))
    end

    for (key,value) in h
        if key ∈ _wrkrs
            @test value ∈ 5:15
        end
    end
end

@testset "pmap with shrinking cluster" begin
    safe_addprocs(10)
    @everywhere using Distributed, Schedulers
    s = randstring(6)
    @everywhere function foo4(tsk, s)
        write(joinpath(tempdir(), "task-$s-$tsk.txt"), "$tsk, $(myid())")
        sleep(10)
    end

    h = Dict()
    for w in workers()
        h[w] = 0
    end

    options = SchedulerOptions(;maxworkers=10, minworkers=4)
    epmap(options, foo4, 1:105, s)

    @test nworkers() == 4
    rmprocs(workers())

    for tsk = 1:105
        r = read(joinpath(tempdir(), "task-$s-$tsk.txt"), String)
        r_tsk, r_pid = split(r, ",")
        h[parse(Int,r_pid)] += 1
        @test r_tsk == "$tsk"
        rm(joinpath(tempdir(), "task-$s-$tsk.txt"))
    end

    for (key,value) in h
        @test value ∈ 5:15
    end
end

@testset "pmap with interactive growing cluster" begin
    safe_addprocs(2)
    @everywhere using Distributed, Schedulers
    s = randstring(6)
    @everywhere function foo5(tsk, s)
        write(joinpath(tempdir(), "task-$s-$tsk.txt"), "$tsk, $(myid())")
        sleep(10)
    end

    _nworkers = 5

    options = SchedulerOptions(;maxworkers=()->_nworkers, minworkers=()->_nworkers)
    tsk = @async epmap(options, foo5, 1:100, s)

    sleep(15)
    _nworkers = 10

    wait(tsk)
    @test nworkers() > 5

    h = Dict()
    for w in workers()
        h[w] = 0
    end

    rmprocs(workers())

    for tsk = 1:100
        r = read(joinpath(tempdir(), "task-$s-$tsk.txt"), String)
        r_tsk, r_pid = split(r, ",")
        h[parse(Int,r_pid)] += 1
        @test r_tsk == "$tsk"
        rm(joinpath(tempdir(), "task-$s-$tsk.txt"))
    end

    for (key,value) in h
        @test value ∈ 0:20
    end
end

@testset "pmap with blocking addprocs" begin
    using Distributed, Schedulers

    s = randstring(6)
    function foo5b(tsk, s)
        write(joinpath(tempdir(), "task-$s-$tsk.txt"), "$tsk, $(myid())")
        sleep(1)
    end

    i = 0
    function myaddprocs(n)
        i += 1
        @info "nworkers()=$(nworkers()), i=$i"
        if i == 1
            addprocs(n, "foo")
        elseif i == 5
            sleep(9999999) # block
        else
            sleep(2)
            addprocs(n)
        end
    end

    options = SchedulerOptions(;maxworkers=5, addprocs=myaddprocs, quantum=1)
    epmap(options, foo5b, 1:100, s)

    h = Dict()
    for w in workers()
        h[w] = 0
    end

    rmprocs(workers())

    for tsk = 1:100
        r = read(joinpath(tempdir(), "task-$s-$tsk.txt"), String)
        r_tsk, r_pid = split(r, ",")
        h[parse(Int,r_pid)] += 1
        @test r_tsk == "$tsk"
        rm(joinpath(tempdir(), "task-$s-$tsk.txt"))
    end

    for (key,value) in h
        @test value ∈ 10:50
    end
end

# Starts local workers, and connects to the first worker of each `addprocs` call 5 seconds late. Until then, Distributed
# lists the other workers of the call in `workers()`, but does not send them the cluster cookie yet: it first needs the
# address of the first worker, to send it to them.
struct LateFirstConnectManager <: ClusterManager
    manager::Distributed.LocalManager
    isfirst::Base.RefValue{Bool}
end
LateFirstConnectManager(n) = LateFirstConnectManager(Distributed.LocalManager(n, true), Ref(true))
Distributed.launch(m::LateFirstConnectManager, params::Dict, launched::Array, c::Condition) = Distributed.launch(m.manager, params, launched, c)
Distributed.manage(m::LateFirstConnectManager, pid::Integer, config::WorkerConfig, op::Symbol) = Distributed.manage(m.manager, pid, config, op)
Distributed.kill(m::LateFirstConnectManager, pid::Int, config::WorkerConfig) = Distributed.kill(m.manager, pid, config)
function Distributed.connect(m::LateFirstConnectManager, pid::Int, config::WorkerConfig)
    if m.isfirst[]
        m.isfirst[] = false
        sleep(5)
    end
    invoke(Distributed.connect, Tuple{ClusterManager,Int,WorkerConfig}, m, pid, config)
end

@testset "epmap initializes a new worker once it has joined the cluster" begin
    safe_addprocs(1)
    @everywhere using Distributed, Schedulers
    @everywhere foo_joined(tsk) = (sleep(1); nothing)

    added = Int[]
    options = SchedulerOptions(; minworkers=4, maxworkers=4, addprocs=n->append!(added, addprocs(LateFirstConnectManager(n))))
    journal, tsks = epmap(options, foo_joined, 1:20)

    # a message that reaches a new worker before the cluster cookie breaks its connection, so that it never joins, and
    # its `addprocs` call fails
    @test length(added) == 3
    @test nworkers() == 4

    rmprocs(workers())
end

@testset "pmap with timeout" begin
    using Distributed, Schedulers

    s = randstring('a':'z', 4)

    function foo5c(tsk, s)
        if tsk == 20 && !isfile(joinpath(tempdir(), "touch.txt"))
            write(joinpath(tempdir(), "touch.txt"), "touch")
            sleep(600)
        else
            sleep(1)
        end
        write(joinpath(tempdir(), "task-$s-$tsk.txt"), "$tsk, $(myid())")
    end

    options = SchedulerOptions(;maxworkers=5)
    journal,tsks = epmap(options, foo5c, 1:20, s)
    @test isempty(tsks)
    rm(joinpath(tempdir(), "touch.txt"))

    for tsk = 1:20
        @test isfile(joinpath(tempdir(), "task-$s-$tsk.txt"))
        rm(joinpath(tempdir(), "task-$s-$tsk.txt"))
    end
end

@testset "pmap with timeout and skip_tasks_that_timeout=true" begin
    using Distributed, Schedulers

    s = randstring('a':'z', 4)

    function foo5c(tsk, s)
        if tsk == 20
            sleep(600)
        else
            sleep(1)
        end
        write(joinpath(tempdir(), "task-$s-$tsk.txt"), "$tsk, $(myid())")
    end

    options = SchedulerOptions(;maxworkers=5, skip_tasks_that_timeout=true)
    journal,tsks = epmap(options, foo5c, 1:20, s)
    @test tsks == [20]

    for tsk = 1:20
        if tsk == 20
            @test isfile(joinpath(tempdir(), "task-$s-$tsk.txt")) == false
        else
            @test isfile(joinpath(tempdir(), "task-$s-$tsk.txt"))
            rm(joinpath(tempdir(), "task-$s-$tsk.txt"))
        end
    end
end

@testset "pmap with task checkpoint and restart" begin
    s = Dict{Int,Future}()
    p = Dict{Int,Future}()

    function init(pid, s)
        s[pid] = remotecall(ones, pid, Int, 1)
        p[pid] = remotecall(Channel{Bool}, pid, 1)
    end

    r = randstring('a':'z', 6)

    function foo5d(tsk, s, r)
        _s = fetch(s[myid()])::Vector{Int}
        for i = _s[1]:10
            _s .= i
            touch("testfile-$r-$tsk-$i.txt")
            @info "_s on pid=$(myid()) is $(_s[1])"
            sleep(5)
        end
        _s .= 1
    end

    function checkpoint_task(tsk, s)
        @info "checkpoint task..."
        _s = fetch(s[myid()])::Vector{Int}
        write("task_checkpoint_$tsk.bin", _s)
        @info "...checkpoint task with state=$(_s[1])."
    end

    function restart_task!(tsk, s)
        @info "restart task..."
        _s = fetch(s[myid()])::Vector{Int}
        if isfile("task_checkpoint_$tsk.bin")
            read!("task_checkpoint_$tsk.bin", _s)
            rm("task_checkpoint_$tsk.bin")
        end
        @info "...restart task, " _s
    end

    function signal_preempt(p)
        put!(fetch(p[myid()]), true)
    end

    options = SchedulerOptions(;
        minworkers = 0,
        maxworkers = 2,
        init = pid->init(pid, s),
        checkpoint_task = tsk->checkpoint_task(tsk, s),
        restart_task = tsk->restart_task!(tsk, s),
        preempt_channel_future = pid->p[pid]
    )

    t = @async epmap(options, i->foo5d(i,s,r), 1:4)

    sleep(25)
    remotecall_wait(signal_preempt, workers()[1], p)

    journal,tsks = fetch(t)
    files = filter(f->startswith(f, "testfile-$r"), readdir())
    @test length(files) == 40
    rm.(files)
end

@testset "pmapreduce, stable cluster test, backwards compatibility" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere function foo6(x, tsk, a; b)
        fetch(x)::Vector{Float32} .+= a*b*tsk
        nothing
    end

    tmpdir = mktempdir(;cleanup=false)

    a,b = 2,3
    options = SchedulerOptions(;scratch=tmpdir)
    options_init = deepcopy(options)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo6, 1:100, a; b=b)

    rmprocs(workers())
    for field ∈ fieldnames(SchedulerOptions)
        @test getfield(options_init, field) == getfield(options, field)
    end
    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true, force=true)
end

@testset "pmapreduce, stable cluster test" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere function foo6b(x, tsk, a; b)
        x .+= a*b*tsk
        nothing
    end

    tmpdir = mktempdir(;cleanup=false)

    a,b = 2,3
    options = SchedulerOptions(;scratch=tmpdir)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo6b, 1:100, a; b=b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true, force=true)
end

@testset "pmapreduce, cluster with ProcessExitedException during tasks" begin
    safe_addprocs(5)
    wrkrs = workers()
    @everywhere using Distributed, Schedulers, Random
    s = randstring(6)
    @everywhere function foo7(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    a,b = 2,3

    tmpdir = mktempdir(;cleanup=false)

    options = SchedulerOptions(;maxworkers=5, scratch=tmpdir)
    tsk = @async epmapreduce!(zeros(Float32,10), options, foo7, 1:100, a, b)

    sleep(10)
    rmprocs(workers()[randperm(nworkers())[1]])

    x,tsks = fetch(tsk)
    @test nworkers() == 5
    _wrkrs = workers()
    @test wrkrs != _wrkrs

    rmprocs(workers())

    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true, force=true)
end

@testset "pmapreduce, cluster with ErrorException during checkpoint" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere wrkrs = workers()

    s = randstring(6)
    @everywhere function foo7b(x, tsk, a, b)
        fetch(x)::Vector{Float32} .+= a*b*tsk
        sleep(1)
        nothing
    end

    @everywhere function test_save_checkpoint(checkpoint, localresult)
        x = rand()
        if x > 0.8
            error("foo,x=$x")
        end
        Schedulers.default_save_checkpoint(checkpoint, localresult)
    end

    @everywhere function test_load_checkpoint(checkpoint)
        x = rand()
        if x > 0.8
            error("bar,x=$x")
        end
        Schedulers.default_load_checkpoint(checkpoint)
    end

    a,b = 2,3

    tmpdir = mktempdir(;cleanup=false)

    options = SchedulerOptions(;maxworkers=5, scratch=tmpdir, load_checkpoint=test_load_checkpoint, save_checkpoint = test_save_checkpoint, retries=0)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo7b, 1:100, a, b)

    rmprocs(workers())

    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true, force=true)
end

@testset "pmapreduce, cluster with ErrorException during checkpoint and retries=1" begin
    # important to test with retries=1 since we need to ensure that we don't reduce things twice
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere wrkrs = workers()

    s = randstring(6)
    @everywhere function foo7b(x, tsk, a, b)
        fetch(x)::Vector{Float32} .+= a*b*tsk
        sleep(1)
        nothing
    end

    @everywhere function test_save_checkpoint(checkpoint, localresult)
        x = rand()
        if x > 0.8
            error("foo,x=$x")
        end
        Schedulers.default_save_checkpoint(checkpoint, localresult)
    end

    @everywhere function test_load_checkpoint(checkpoint)
        x = rand()
        if x > 0.8
            error("bar,x=$x")
        end
        Schedulers.default_load_checkpoint(checkpoint)
    end

    a,b = 2,3

    tmpdir = mktempdir(;cleanup=false)

    options = SchedulerOptions(;maxworkers=5, scratch=tmpdir, load_checkpoint=test_load_checkpoint, save_checkpoint = test_save_checkpoint, retries=1)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo7b, 1:100, a, b)

    rmprocs(workers())

    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true, force=true)
end

@testset "pmapreduce, force overlap of map and reduce" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere wrkrs = workers()

    s = randstring(6)
    @everywhere function foo7c(x, tsk, a, b)
        fetch(x)::Vector{Float32} .+= a*b*tsk
        if tsk ∈ (97,98,99,100)
            sleep(60) # this should force the reduction to start before all tasks are finished.
        else
            sleep(1)
        end
        nothing
    end

    a,b = 2,3

    tmpdir = mktempdir(;cleanup=false)

    options = SchedulerOptions(;maxworkers=5, scratch=tmpdir, retries=0, timeout_function_multiplier=70)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo7c, 1:100, a, b)

    rmprocs(workers())

    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true, force=true)
end

@testset "pmapreduce, cluster with RemoteException during tasks" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    s = randstring(6)
    @everywhere function foo8(x, tsk, a, b)
        r = rand()
        if r > 0.9
            error("throwing a task error because $r is larger than 0.9")
        end

        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    a,b = 2,3

    tmpdir = mktempdir(;cleanup=false)

    options = SchedulerOptions(;minworkers=5, maxworkers=5, scratch=tmpdir, retries=0, maxerrors=typemax(Int))
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo8, 1:10, a, b)

    rmprocs(workers())

    @test x ≈ sum(a*b*[1:10;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true, force=true)
end

@testset "pmapreduce, cluster with RemoteException during tasks, and max errors triggered" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    s = randstring(6)
    @everywhere function foo9(x, tsk, a, b, toggle, fault_id)
        _toggle = fetch(toggle)
        if myid() == fault_id && _toggle[1]
            _toggle[1] = false
            error("throwing an error")
        end

        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    a,b = 2,3

    tmpdir = mktempdir(;cleanup=false)

    _pid = workers()[randperm(nworkers())[1]]
    toggle = remotecall_wait(()->[true], _pid)
    options = SchedulerOptions(; maxworkers=5, scratch=tmpdir, retries=1, maxerrors=1)
    @test_throws Exception epmapreduce!(zeros(Float32,10), options, foo9, 1:10, a, b, toggle, _pid)
    rmprocs(workers())

    rm(tmpdir; recursive=true, force=true)
end

@testset "pmapreduce, cluster with ProcessExitedException during reduce" begin
    function foo9b(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    function myreducer!(x, y)
        r = rand()
        @info "myreducer, r=$r"
        if r > 0.5
            pids = randperm(nworkers())
            if pids[1] != 1
                @info "removing process $(pids[1])"
                remotecall_fetch(rmprocs, 1, pids[1])
            end
        end
        x .+= y
        nothing
    end

    a,b = 2,3
    tmpdir = mktempdir(;cleanup=false)
    options = SchedulerOptions(;maxworkers=5, scratch=tmpdir, reducer! = myreducer!)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo9b, 1:10, a, b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:10;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true)
end

@testset "pmapreduce, cluster with RemoteException during reduce" begin
    function foo9c(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    function myreducer!(x, y)
        r = rand()
        R = 0.5
        if r > R && myid() != 1
            error("this is an error because $r is greater than $R")
        end
        x .+= y
        nothing
    end

    a,b = 2,3
    tmpdir = mktempdir(;cleanup=false)
    options = SchedulerOptions(;maxworkers=5, scratch=tmpdir, reducer! = myreducer!)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo9c, 1:10, a, b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:10;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true)
end

@testset "pmapreduce, cluster with RemoteException during delete checkpoints" begin
    function foo9d(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(1)
        nothing
    end

    function myrm(checkpoint)
        r = rand()
        R = 0.5
        if r > R && myid() != 1
            error("this is an error because $r is greater than $R")
        end
        isfile(checkpoint) && rm(checkpoint)
        nothing
    end

    a,b = 2,3
    tmpdir = mktempdir(;cleanup=false)
    options = SchedulerOptions(;maxworkers=5, scratch=tmpdir, rm_checkpoint = myrm)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo9d, 1:10, a, b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:10;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true)
end

@testset "epmapreduce! removing a checkpoint does not time out in less than a minute" begin
    safe_addprocs(4)
    @everywhere using Distributed, Schedulers
    pids = workers()
    dir = mktempdir()
    @everywhere rm_dir = $dir

    @everywhere function foo_rm(r, tsk)
        r .+= tsk
        sleep(1)
        nothing
    end

    # The reduction removes the checkpoints that a merge has read. The map removes checkpoints that were never read.
    @everywhere function load_checkpoint_rm(checkpoint)
        touch(joinpath(rm_dir, "read-" * basename(checkpoint)))
        Schedulers.default_load_checkpoint(checkpoint)
    end

    # Removals are timed as a second, so with the default timeout_multiplier they would time out after 5 seconds, once
    # enough of them are timed (4 by the map, 3 by the reduction). The 6th removal by the map and the 4th by the
    # reduction take 10 seconds, as when the storage throttles requests.
    @everywhere function rm_checkpoint_slow(checkpoint)
        if myid() != 1
            stage = isfile(joinpath(rm_dir, "read-" * basename(checkpoint))) ? "reduce" : "map"
            # each removal takes the next number of its stage, by creating a directory for it
            n = 1
            while true
                try
                    mkdir(joinpath(rm_dir, "$stage-$n"))
                    break
                catch
                    ispath(joinpath(rm_dir, "$stage-$n")) || rethrow()
                    n += 1
                end
            end
            n == (stage == "map" ? 6 : 4) && sleep(10)
        end
        Schedulers.default_rm_checkpoint(checkpoint)
    end

    tmpdir = mktempdir(;cleanup=false)
    options = SchedulerOptions(; scratch=tmpdir, load_checkpoint=load_checkpoint_rm, rm_checkpoint=rm_checkpoint_slow)
    r,tsks = epmapreduce!(zeros(Float32, 10), options, foo_rm, 1:12)

    @test r ≈ sum(1:12) * ones(10)
    @test isdir(joinpath(dir, "map-6")) && isdir(joinpath(dir, "reduce-4")) # the slow removals ran
    @test workers() == pids # and cost no worker

    rmprocs(workers())
    rm(tmpdir; recursive=true, force=true)
    rm(dir; recursive=true, force=true)
end

@testset "epmapreduce! a worker that is being removed gets no more work" begin
    safe_addprocs(4)
    @everywhere using Distributed, Schedulers
    badpid = workers()[1]
    @everywhere function foo_removed(r, tsk, badpid)
        if myid() == badpid
            # hold up the removal of this worker, as while other workers join the cluster: rmprocs waits for this lock
            remotecall_fetch(1) do
                @async begin
                    lock(Distributed.worker_lock)
                    try
                        sleep(5)
                    finally
                        unlock(Distributed.worker_lock)
                    end
                end
                nothing
            end
            error("this worker is bad")
        end
        r .+= tsk
        sleep(1)
        nothing
    end

    tmpdir = mktempdir(;cleanup=false)
    options = SchedulerOptions(;scratch=tmpdir)
    logger = Test.TestLogger(; min_level=Logging.Debug, catch_exceptions=true)
    r,tsks = with_logger(logger) do
        epmapreduce!(zeros(Float32, 10), options, foo_removed, 1:12, badpid)
    end
    msgs = [string(l.message) for l in logger.logs]

    @test r ≈ sum(1:12) * ones(10)
    # the bad worker was given to the map once, failed its task, and got no more tasks or merges while it was removed
    @test count(==("map, pid=$badpid"), msgs) == 1
    @test count(==("reduce, pid=$badpid"), msgs) == 0
    @test badpid ∉ workers()
    rmprocs(workers())
    rm(tmpdir; recursive=true, force=true)
end

@testset "epmap does not initialize a worker again once its initialization failed" begin
    safe_addprocs(4)
    @everywhere using Distributed, Schedulers
    badpid = workers()[1]
    @everywhere foo_init(tsk) = (sleep(1); nothing)

    ninits = Ref(0)
    function init_fails(pid)
        if pid == badpid
            ninits[] += 1
            # hold up the removal of this worker, as while other workers join the cluster: rmprocs waits for this lock
            ninits[] == 1 && @async begin
                lock(Distributed.worker_lock)
                try
                    sleep(5)
                finally
                    unlock(Distributed.worker_lock)
                end
            end
            error("this worker fails to initialize")
        end
        nothing
    end

    options = SchedulerOptions(;init=init_fails)
    epmap(options, foo_init, 1:12)

    @test ninits[] == 1 # neither while it waits for its removal to start, nor while rmprocs waits for the lock
    @test badpid ∉ workers()
    rmprocs(workers())
end

@testset "pmapreduce, growing cluster test" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random, Test
    s = randstring(6)
    @everywhere function foo12(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(5)
        nothing
    end

    a,b = 2,3

    tmpdir = mktempdir(;cleanup=false)

    options = SchedulerOptions(; minworkers=5, maxworkers=11, scratch=tmpdir, addprocs=safe_addprocs)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo12, 1:100, a, b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:100;]) * ones(10)

    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true, force=true)
end

@testset "pmapreduce, interactive growing cluster test" begin
    safe_addprocs(5)
    sleep(2)
    @everywhere using Distributed, Schedulers, Random
    s = randstring(6)
    @everywhere function foo13(x, tsk, a, b)
        x .+= a*b*tsk
        sleep(5)
        nothing
    end

    a,b = 2,3

    tmpdir = mktempdir(;cleanup=false)

    _nworkers = 5

    local x
    options = SchedulerOptions(; maxworkers=()->_nworkers, scratch=tmpdir, nworkers=()->nprocs()-1)
    tsk = @async epmapreduce!(zeros(Float32,10), options, foo13, 1:100, a, b)

    sleep(20)
    _nworkers = 10
    sleep(20)
    @test nworkers() > 5

    x,tsks = fetch(tsk)

    rmprocs(workers())
    @test x ≈ sum(a*b*[1:100;]) * ones(10)

    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true, force=true)
end

@testset "pmapreduce, structured data test" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    s = randstring(6)
    @everywhere function foo14(x, tsk, a, b)
        x.y .+= a*tsk
        x.z .+= b*tsk
        sleep(1)
        nothing
    end

    a,b = 2,3

    tmpdir = mktempdir(;cleanup=false)

    my_zeros() = (y=zeros(Float32,10),z=zeros(Float32,10))
    x = my_zeros()

    options = SchedulerOptions(;maxworkers = 10, scratch = tmpdir, zeros = my_zeros, reducer! = (x,y)->(x.y .+= y.y; x.z .+= y.z; nothing))
    epmapreduce!(x, options, foo14, 1:100, a, b)

    rmprocs(workers())

    @test x.y ≈ sum([a*tsk for tsk in 1:100])*ones(Float32,10)
    @test x.z ≈ sum([b*tsk for tsk in 1:100])*ones(Float32,10)
end

@testset "pmapreduce, multiple scratch locations" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere function foo15(x, tsk, a; b)
        x .+= a*b*tsk
        nothing
    end

    tmpdirs = [mktempdir(;cleanup=false) for i=1:3]

    a,b = 2,3
    options = SchedulerOptions(;scratch=tmpdirs, keepcheckpoints=true)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo15, 1:100, a; b=b)

    ncheckpoints = [length(readdir(tmpdir)) for tmpdir in tmpdirs]
    ncheckpoints_average = sum(ncheckpoints) / 3
    for i = 1:3
        @test ncheckpoints[i] > 0
        @test (ncheckpoints[i] - ncheckpoints_average) < .1*ncheckpoints_average
    end

    rmprocs(workers())
    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    rm.(tmpdirs; recursive=true, force=true)
end

@testset "pmapreduce, partial reduction" begin
    using Distributed, Schedulers

    function foo16(r, i)
        r .+= i
        sleep(5)
        nothing
    end

    function my_reduce_trigger(eloop, ntasks)
        if length(complete_tasks(eloop)) - ntasks[] > 50
            trigger_reduction!(eloop)
            ntasks[] = length(complete_tasks(eloop))
        end
    end

    tmpdir = mktempdir(;cleanup=false)
    tmpfile = tempname()

    ntasks = Ref(0)
    options = SchedulerOptions(;maxworkers=10, scratch=tmpdir, reduce_trigger=eloop->my_reduce_trigger(eloop, ntasks), save_partial_reduction=input->write(tmpfile, input))
    r,tsks = epmapreduce!(zeros(10), options, foo16, 1:100)

    @test r ≈ sum([1:100;]) * ones(10)

    x = read!(tmpfile, zeros(10))
    @test x[1] >= sum([1:50;])
    for i in eachindex(x)
        @test x[i] ≈ x[1]
    end

    rm(tmpfile)
    rm(tmpdir; recursive=true, force=true)
end

@testset "epmapreduce, timeout during f eval" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere function foo17(x, tsk, a; b)
        if tsk == 20 && !isfile(joinpath(tempdir(), "touch.txt"))
            write(joinpath(tempdir(), "touch.txt"), "touch")
            sleep(600)
        else
            sleep(0.1)
        end
        x .+= a*b*tsk
        nothing
    end

    tmpdirs = [mktempdir(;cleanup=false) for i=1:3]

    a,b = 2,3
    options = SchedulerOptions(;scratch=tmpdirs, keepcheckpoints=true)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo17, 1:100, a; b=b)
    rm(joinpath(tempdir(), "touch.txt"))
    @test isempty(tsks)

    ncheckpoints = [length(readdir(tmpdir)) for tmpdir in tmpdirs]
    ncheckpoints_average = sum(ncheckpoints) / 3
    for i = 1:3
        @test ncheckpoints[i] > 0
        @test (ncheckpoints[i] - ncheckpoints_average) < .1*ncheckpoints_average
    end

    rmprocs(workers())
    @test x ≈ (sum(a*b*[1:100;])) * ones(10)
    rm.(tmpdirs; recursive=true, force=true)
end

@testset "epmapreduce, timeout during f eval, and skip_tasks_that_timeout=true" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere function foo17(x, tsk, a; b)
        if tsk == 20
            sleep(600)
        else
            sleep(0.1)
        end
        x .+= a*b*tsk
        nothing
    end

    tmpdirs = [mktempdir(;cleanup=false) for i=1:3]

    a,b = 2,3
    options = SchedulerOptions(;scratch=tmpdirs, keepcheckpoints=true, skip_tasks_that_timeout=true)
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo17, 1:100, a; b=b)
    @test tsks == [20]

    ncheckpoints = [length(readdir(tmpdir)) for tmpdir in tmpdirs]
    ncheckpoints_average = sum(ncheckpoints) / 3
    for i = 1:3
        @test ncheckpoints[i] > 0
        @test (ncheckpoints[i] - ncheckpoints_average) < .1*ncheckpoints_average
    end

    rmprocs(workers())
    @test x ≈ (sum(a*b*[1:100;]) - a*b*20) * ones(10)
    rm.(tmpdirs; recursive=true, force=true)
end

@testset "pmapreduce with task checkpoint and restart" begin
    s = Dict{Int,Future}()
    p = Dict{Int,Future}()

    function init(pid, s)
        s[pid] = remotecall(ones, pid, Int, 1)
        p[pid] = remotecall(Channel{Bool}, pid, 1)
    end

    r = randstring('a':'z', 6)

    function foo18(result, tsk, s, r)
        _s = fetch(s[myid()])::Vector{Int}
        for i = _s[1]:10
            _s .= i
            touch("testfile-$r-$tsk-$i.txt")
            @info "_s on pid=$(myid()) is $(_s[1])"
            sleep(5)
        end
        result .+= _s[1]
        _s .= 1
    end

    function checkpoint_task(tsk, s)
        @info "checkpoint task..."
        _s = fetch(s[myid()])::Vector{Int}
        write("task_checkpoint_$tsk.bin", _s)
        @info "...checkpoint task with state=$(_s[1])."
    end

    function restart_task!(tsk, s)
        @info "restart task..."
        _s = fetch(s[myid()])::Vector{Int}
        if isfile("task_checkpoint_$tsk.bin")
            read!("task_checkpoint_$tsk.bin", _s)
            rm("task_checkpoint_$tsk.bin")
        end
        @info "...restart task, " _s
    end

    function signal_preempt(p)
        put!(fetch(p[myid()]), true)
    end

    tmpdir = mktempdir(;cleanup=false)

    options = SchedulerOptions(;
        minworkers = 0,
        maxworkers = 2,
        init = pid->init(pid, s),
        checkpoint_task = tsk->checkpoint_task(tsk, s),
        restart_task = tsk->restart_task!(tsk, s),
        preempt_channel_future = pid->p[pid],
        scratch = tmpdir
    )

    t = @async epmapreduce!(zeros(2), options, (result,i)->foo18(result,i,s,r), 1:4)

    sleep(25)
    while nprocs() == 1
        sleep(25)
    end
    remotecall_wait(signal_preempt, workers()[1], p)

    result,tsks = fetch(t)
    @test result ≈ [40.0,40.0]
    files = filter(f->startswith(f, "testfile-$r"), readdir())
    @test length(files) == 40
    rm.(files)
    rm(tmpdir; recursive=true, force=true)
end

@testset "remote calls return as soon as they finish" begin
    safe_addprocs(1)
    @everywhere using Distributed, Schedulers
    pid = workers()[1]
    # a map task times out after timeout_function_multiplier times the median time of the earlier tasks
    options = SchedulerOptions(; timeout_function_multiplier=2)
    eloop = Schedulers.ElasticLoop(Nothing, 1:4, options; isreduce=false)
    call_wait(f, times=Float64[]) = Schedulers.remotecall_wait_timeout(times, 1, 5.0, nothing, tsk->nothing, tsk->nothing, 0, f, pid)
    call_fetch(f) = Schedulers.remotecall_fetch_timeout(60, 1, 1, nothing, tsk->nothing, tsk->nothing, 0, f, pid)
    call_task(f, times=Float64[]) = Schedulers.remotecall_func_wait_timeout(times, eloop, options, nothing, tsk->nothing, tsk->nothing, 1, f, pid)
    call_wait(()->nothing); call_fetch(gethostname); call_task(()->nothing) # compile
    # the fastest of a few calls, so that an occasional pause (for example for garbage collection) does not count;
    # waiting with sleep(1) made every call take at least a second
    fastest(f) = minimum(_->@elapsed(f()), 1:3)

    @test fastest(()->call_wait(()->nothing)) < 0.5   # saving, merging or removing checkpoints
    @test fastest(()->call_fetch(gethostname)) < 0.5  # looking up the hostname of a worker
    @test fastest(()->call_task(()->nothing)) < 0.5   # running a map task
    # failures are reported right away too
    @test fastest(()->try call_wait(()->error("expected error")) catch end) < 0.5
    # and timeouts still apply: here after 2 times the median of the earlier task times, 1 second
    t = @elapsed @test_throws Schedulers.TimeoutException call_task(()->sleep(10), [1.0, 1.0])
    @test 2 <= t < 4
    # times are recorded in whole seconds, rounded up, and at least a second, as when calls were polled once a second,
    # so that the timeouts that are based on them stay as they were
    task_times, rm_times = Float64[], Float64[]
    call_task(()->nothing, task_times)
    call_task(()->sleep(1.2), task_times)
    call_wait(()->nothing, rm_times)
    @test task_times == [1.0, 2.0]
    @test rm_times == [1.0]
    rmprocs(workers())
end

@testset "copy SchedulerOptions" begin
    options = SchedulerOptions()
    _options = copy(options)

    for fieldname in fieldnames(SchedulerOptions)
        @test getfield(options, fieldname) == getfield(_options, fieldname)
    end
end

@testset "logerror" begin
    try
        notafunction()
    catch e
        io = IOBuffer()
        with_logger(ConsoleLogger(io, Logging.Info)) do
            Schedulers.logerror(e, Logging.Warn)
        end
        s = String(take!(io))
        @test contains(s, "notafunction")
    end
end

@testset "epmapreduce! hostname lookup failure" begin
    safe_addprocs(5)
    @everywhere using Distributed, Schedulers, Random
    @everywhere function foo6(x, tsk, a; b)
        x .+= a*b*tsk
        nothing
    end

    tmpdir = mktempdir(;cleanup=false)

    a,b = 2,3
    options = SchedulerOptions(;scratch=tmpdir, gethostname=()->rand() > 0.8 ? error("error") : gethostname())
    x,tsks = epmapreduce!(zeros(Float32,10), options, foo6, 1:100, a; b=b)
    rmprocs(workers())
    @test x ≈ sum(a*b*[1:100;]) * ones(10)
    @test mapreduce(file->startswith(file, "checkpoint"), +, ["x";readdir(tmpdir)]) == 0
    rm(tmpdir; recursive=true, force=true)
end

@testset "epmapreduce! no tasks completed" begin
    tmpdir = mktempdir(;cleanup=false)

    function foo7(x, tsk, iter)
        @show iter
        if iter < 3
            sleep(2)
        else
            sleep(10)
        end
        error("I don't want the task to complete, iteration=$iter")
    end

    options = SchedulerOptions(;scratch=tmpdir, skip_tasks_that_timeout=true, minworkers=0, maxworkers=1, timeout_function_multiplier=2)

    global it = Ref{Int}(1)
    function getiter(it)
        it[] = it[] + 1
    end
    x,tsks = epmapreduce!(zeros(Float32,10), options, (x,i)->(getiter(it); foo7(x, i, it[])), 1:1)
    rmprocs(workers())
    rm(tmpdir; recursive=true, force=true)
    @test x ≈ zeros(Float32, 10)
    @test tsks == [1]
end

@testset "epmapreduce! slow/late task termination" begin
    safe_addprocs(5)

    @everywhere function fg!(g, ishot, c)
        tsk_len = [30, 1,  15, 1]
        tsk_num = [1,  10, 1, 10]
        timetable = vcat([fill(tsk_len[i], tsk_num[i]) for i in 1:length(tsk_len)]...)
        sleep(timetable[ishot])
        g .+= ishot * c
        nothing
    end

    tmpdir = mktempdir(;cleanup=false)

    options = SchedulerOptions(;
        scratch=tmpdir,
        maxworkers = 5,
        timeout_function_multiplier = 2.,
        null_tsk_runtime_threshold = 0.1,
        skip_tsk_tol_ratio = 0.3,
        grace_period_ratio = 0.1,
        skip_tasks_that_timeout = true,
    )

    g = zeros(Float32, 5)
    g, tsks = epmapreduce!(g, options, fg!, 1 : 22, 2)
    rmprocs(workers())
    rm(tmpdir; recursive=true, force=true)

    @test 1 ∈ tsks
    @test 12 ∈ tsks
    # besides the slow tasks, only tasks after 12 can be skipped: those that are still running, or not started yet, when
    # the grace period ends, and whether there are any depends on timing
    @test all(tsk->tsk ∈ (1, 12) || tsk > 12, tsks)
    @test g == ones(size(g)) .* (sum([1 : 22;]) - sum(tsks)) * 2
end

@testset "epmapreduce! grace period skips tasks not started" begin
    safe_addprocs(4)
    @everywhere using Distributed, Schedulers
    dir = mktempdir()

    @everywhere function fg_grace!(g, tsk, dir)
        touch(joinpath(dir, "start-$tsk"))
        sleep(2)
        g .+= tsk
        nothing
    end

    tmpdir = mktempdir(;cleanup=false)
    options = SchedulerOptions(; scratch=tmpdir, minworkers=4, maxworkers=4, skip_tsk_tol_ratio=0.5,
        grace_period_ratio=0.1, skip_tasks_that_timeout=true)
    g, tsks = epmapreduce!(zeros(Float32, 5), options, fg_grace!, 1:24, dir)
    rmprocs(workers())

    started = filter(tsk -> isfile(joinpath(dir, "start-$tsk")), 1:24)
    @test !isempty(setdiff(tsks, started))
    @test g == ones(Float32, 5) .* sum(setdiff(1:24, tsks))

    rm(tmpdir; recursive=true, force=true)
    rm(dir; recursive=true, force=true)
end

@testset "epmapreduce! grace period skips a task requeued after the window closed" begin
    safe_addprocs(4)
    @everywhere using Distributed, Schedulers
    pids = workers()
    dir = mktempdir()
    @everywhere requeue_dir = $dir

    @everywhere function fg_requeue!(g, tsk, dir)
        touch(joinpath(dir, "start-$tsk"))
        sleep(2)
        g .+= tsk
        touch(joinpath(dir, "done-$tsk"))
        nothing
    end

    # The first checkpoint save after more than half of the tasks have run holds its worker until
    # the grace window has closed, then fails, so its task returns to the pool after the window closed.
    # It records the tasks that are done when it starts, its own task among them.
    @everywhere function save_checkpoint_requeue(checkpoint, localresult)
        done = filter(startswith("done-"), readdir(requeue_dir))
        if length(done) > 12
            claimed = try
                mkdir(joinpath(requeue_dir, "failed"))
                true
            catch
                false
            end
            if claimed
                write(joinpath(requeue_dir, "failed", "done"), join(done, "\n"))
                sleep(8)
                write(joinpath(requeue_dir, "failed", "at"), string(time()))
                error("checkpoint save failed after the grace window closed")
            end
        end
        Schedulers.default_save_checkpoint(checkpoint, localresult)
    end

    tmpdir = mktempdir(;cleanup=false)
    # retries=1 keeps the worker after the failed save; timeout_multiplier=Inf lets the held save
    # fail instead of timing out.
    options = SchedulerOptions(; scratch=tmpdir, minworkers=4, maxworkers=4, addprocs=n -> nothing,
        skip_tsk_tol_ratio=0.5, grace_period_ratio=0.1, skip_tasks_that_timeout=true,
        save_checkpoint=save_checkpoint_requeue, retries=1, timeout_multiplier=Inf)
    t = @async epmapreduce!(zeros(Float32, 5), options, fg_requeue!, 1:24, dir)
    finished = timedwait(() -> istaskdone(t), 300) === :ok
    @test finished

    if finished
        g, tsks = fetch(t)
        started = filter(tsk -> isfile(joinpath(dir, "start-$tsk")), 1:24)
        # Tasks still running when the window closed are only abandoned by the master: their workers can finish them
        # before they are removed. That is after the failed save started, since the grace period only starts once more
        # than half of the tasks are saved, so only count the skipped tasks that were done when it started.
        done_before_failure = readlines(joinpath(dir, "failed", "done"))
        requeued = filter(tsk -> "done-$tsk" ∈ done_before_failure, tsks)
        failed_at = parse(Float64, read(joinpath(dir, "failed", "at"), String))
        @test length(requeued) == 1
        @test all(tsk -> mtime(joinpath(dir, "start-$tsk")) < failed_at, started)
        @test !isempty(setdiff(tsks, started))
        @test g == ones(Float32, 5) .* sum(setdiff(1:24, tsks))
        # tasks running when the window closed are timed out and their workers removed; none are added back
        @test workers() ⊆ pids
    end

    rmprocs(workers())
    rm(tmpdir; recursive=true, force=true)
    rm(dir; recursive=true, force=true)
end

@testset "epmap grace period times out running tasks" begin
    safe_addprocs(4)
    @everywhere using Distributed, Schedulers
    dir = mktempdir()

    # task 1 is still running when the grace period ends, and is timed out rather than awaited
    @everywhere function f_slow(tsk, dir)
        touch(joinpath(dir, "start-$tsk"))
        sleep(tsk == 1 ? 120 : 2)
        touch(joinpath(dir, "done-$tsk"))
        nothing
    end

    options = SchedulerOptions(; minworkers=4, maxworkers=4, skip_tsk_tol_ratio=0.5, grace_period_ratio=0.1,
        skip_tasks_that_timeout=true)
    tic = time()
    journal, tsks = epmap(options, f_slow, 1:24, dir)
    elapsed = time() - tic

    started = filter(tsk -> isfile(joinpath(dir, "start-$tsk")), 1:24)
    done = filter(tsk -> isfile(joinpath(dir, "done-$tsk")), 1:24)
    @test elapsed < 120
    @test 1 ∈ tsks
    @test 1 ∉ done
    @test !isempty(setdiff(tsks, started))
    @test setdiff(1:24, tsks) ⊆ done

    rmprocs(workers())
    rm(dir; recursive=true, force=true)
end

@testset "epmap grace period without skipping lets tasks finish" begin
    safe_addprocs(4)
    @everywhere using Distributed, Schedulers
    pids = workers()
    dir = mktempdir()

    @everywhere function f_noskip(tsk, dir)
        sleep(2)
        touch(joinpath(dir, "done-$tsk"))
        nothing
    end

    added = Ref(0)
    options = SchedulerOptions(; minworkers=4, maxworkers=4, addprocs=n -> (added[] += n; nothing),
        skip_tsk_tol_ratio=0.5, grace_period_ratio=0.1)
    journal, tsks = epmap(options, f_noskip, 1:16, dir)

    @test isempty(tsks)
    @test all(tsk -> isfile(joinpath(dir, "done-$tsk")), 1:16)
    @test added[] == 0
    @test workers() == pids

    rmprocs(workers())
    rm(dir; recursive=true, force=true)
end

@testset "epmapreduce! assigning the result to a global at the top level" begin
    safe_addprocs(2)
    @everywhere using Distributed, Schedulers
    @everywhere foo_toplevel(r, tsk) = (r .+= tsk; nothing)

    # since Julia 1.12, a top-level assignment declares its global before the right-hand side runs, so the global is a
    # name of Main without a value while epmapreduce! starts the workers, and copies the functions of Main to them
    tmpdir = mktempdir(;cleanup=false)
    options = SchedulerOptions(;scratch=tmpdir)
    t = @async Core.eval(Main, :(schedulers_test_result = epmapreduce!(zeros(10), $options, foo_toplevel, 1:4)))
    @test timedwait(()->istaskdone(t), 120.0; pollint=1.0) == :ok # the workers start, instead of failing to
    if istaskdone(t)
        @test !istaskfailed(t)
        @test Main.schedulers_test_result[1] ≈ sum(1:4) * ones(10)
    end

    rmprocs(workers())
    rm(tmpdir; recursive=true, force=true)
end

@testset "minworkers > maxworkers" begin
    options = SchedulerOptions(;minworkers=10, maxworkers=5)

    tsk = @async epmap(SchedulerOptions(;minworkers=10, maxworkers=5), x->2 .* x, 1:10)

    while !istaskdone(tsk)
        @test nworkers() <= 5
        sleep(0.01)
    end
end
