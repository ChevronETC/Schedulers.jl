module Schedulers

using Dates, Distributed, JSON, Logging, Printf, Random, Serialization, Statistics

epmap_default_addprocs = n->addprocs(n)
epmap_default_preempt_channel_future = pid->nothing
epmap_default_checkpoint_task = pid->nothing
epmap_default_restart_task = pid->nothing
epmap_default_init = pid->nothing

function logerror(e, loglevel=Logging.Debug)
    io = IOBuffer()
    showerror(io, e)
    write(io, "\n\terror type: $(typeof(e))\n")
    if VERSION >= v"1.7"
        show(io, current_exceptions())
    else
        for (exc, bt) in Base.catch_stack()
            showerror(io, exc, bt)
            println(io)
        end
    end
    @logmsg loglevel String(take!(io))
end

# see https://github.com/JuliaTime/TimeZones.jl/issues/374
now_formatted() = Dates.format(now(Dates.UTC), dateformat"yyyy-mm-dd\THH:MM:SS\Z")

function journal_init(tsks, epmap_journal_init_callback; reduce)
    journal = reduce ? Dict{String,Any}("tasks"=>Dict(), "checkpoints"=>Dict(), "rmcheckpoints"=>Dict(), "pids"=>Dict()) : Dict{String,Any}("tasks"=>Dict())
    journal["start"] = now_formatted()
    for tsk in tsks
        journal["tasks"][tsk] = Dict("id"=>"$tsk", "trials"=>Dict[])
        if reduce
            journal["checkpoints"][tsk] = Dict("id"=>"$tsk", "trials"=>Dict[])
            journal["rmcheckpoints"][tsk] = Dict("id"=>"$tsk", "trials"=>Dict[])
        end
    end
    epmap_journal_init_callback(tsks)
    journal
end

function journal_final(journal)
    if haskey(journal, "pids")
        for pid in keys(journal["pids"])
            pop!(journal["pids"][pid], "tic")
        end
    end
    journal["done"] = now_formatted()
end

function journal_write(journal, filename)
    if !isempty(filename)
        write(filename, JSON.json(journal, 2))
    end
end

function journal_start!(journal, epmap_journal_task_callback=tsk->nothing; stage, tsk, pid, hostname)
    if stage ∈ ("tasks", "checkpoints", "rmcheckpoints")
        push!(journal[stage][tsk]["trials"],
            Dict(
                "pid" => pid,
                "hostname" => hostname,
                "start" => now_formatted()
            )
        )
    elseif stage ∈ ("restart", "reduce") && pid ∉ keys(journal["pids"])
        journal["pids"][pid] = Dict(
            "restart" => Dict(
                "elapsed" => 0.0,
                "faults" => 0
            ),
            "reduce" => Dict(
                "elapsed" => 0.0,
                "faults" => 0
            ),
            "hostname" => hostname,
            "tic" => time()
        )
    end

    if stage == "reduced"
        journal["tasks"][tsk]["trials"][end]["reduced"] = false
        journal["tasks"][tsk]["trials"][end]["reducedat"] = ""
    end

    if stage ∈ ("tasks", "reduced")
        epmap_journal_task_callback(journal["tasks"][tsk])
    end
end

function journal_stop!(journal, epmap_journal_task_callback=tsk->nothing; stage, tsk, pid, fault)
    if stage ∈ ("tasks", "checkpoints", "rmcheckpoints")
        journal[stage][tsk]["trials"][end]["status"] = fault ? "failed" : "succeeded"
        journal[stage][tsk]["trials"][end]["stop"] = now_formatted()
    elseif stage == "reduced"
        trials = journal["tasks"][tsk]["trials"]
        # a task skipped when the grace period ended may never have started
        if !isempty(trials)
            trials[end]["reduced"] = true
            trials[end]["reducedat"] = now_formatted()
        end
    elseif stage ∈ ("restart", "reduce")
        journal["pids"][pid][stage]["elapsed"] += time() - journal["pids"][pid]["tic"]
        if fault
            journal["pids"][pid][stage]["faults"] += 1
        end
    end

    if stage ∈ ("tasks", "reduced")
        epmap_journal_task_callback(journal["tasks"][tsk])
    end
end

# The names of Main that have a value. Since Julia 1.12, a top-level assignment such as `x = epmapreduce!(...)`
# declares the global `x` before the right-hand side runs, and evaluating `x` throws until it is assigned.
assigned_names_of_main() = filter(name->isdefined(Main, name), names(Main; imported=true))

function load_modules_on_new_workers(pid)
    _names = assigned_names_of_main()
    for _name in _names
        try
            if isa(Base.eval(Main, _name), Module) && _name ∉ (:Base, :Core, :InteractiveUtils, :VSCodeServer, :Main, :_vscodeserver)
                remotecall_fetch(Base.eval, pid, Main, :(using $_name))
            end
        catch e
            @debug "caught error in load_modules_on_new_workers for module $_name"
            logerror(e, Logging.Debug)
        end
    end
    nothing
end

function load_functions_on_new_workers(pid)
    ignore = (Symbol("@enter"), Symbol("@run"), :ans, :eval, :include, :vscodedisplay)
    _names = filter(name->name ∉ ignore && isa(Base.eval(Main, name), Function), assigned_names_of_main())

    for _name in _names
        try
            remotecall_fetch(Base.eval, pid, Main, :(function $_name end))
        catch e
            @debug "caught error in load_functions_on_new_workers (function) for pid '$pid' and function '$_name'"
            logerror(e, Logging.Debug)
        end
    end

    for _name in _names
        for method in Base.eval(Main, :(methods($_name)))
            try
                remotecall_fetch(Base.eval, pid, Main, :($method))
            catch e
                @debug "caught error in load_functions_on_new_workers (methods) for pid '$pid', function '$_name', method '$method'"
                logerror(e, Logging.Debug)
            end
        end
    end
    nothing
end

# for performance metrics, track when the pid is started
const _pid_up_timestamp = Dict{Int, Float64}()

"""
    DemandObservation(workers, phase, evaluated_at)

One evaluation of how many worker processes an elastic loop can use. `phase` is
`:active` while it dispatches work, `:idle` after it finished normally, and
`:stopping` after an error or interrupt. `evaluated_at` is the `time_ns()` when
the evaluation began.
"""
struct DemandObservation
    workers::Int
    phase::Symbol
    evaluated_at::UInt64
end

"""
    DemandFeed(publish; queue_limit=16)

Demand hooks for a resource manager that admits capacity against the
application's current need. Pass it as `SchedulerOptions(; demand=feed)`.

Each pass of the elastic loop evaluates the useful number of workers,
`clamp(remaining tasks and reductions, minworkers, maxworkers)`, and hands it to
`publish(::DemandObservation)` on a separate task. The loop never waits for
`publish`; an observation not yet delivered is replaced by a newer one. When the
loop ends it publishes `:idle` with the number of workers it kept, or
`:stopping` after an error or interrupt. In demand mode the loop never calls
`addprocs`: growth belongs to the resource manager. Retirement is unchanged, so
pair the feed with `worker_group` when a resource runs several worker processes.

[`request_evaluation`](@ref) answers an admission check with an evaluation made
after the request. A feed serves one loop at a time and can be reused by
consecutive loops.
"""
mutable struct DemandFeed
    publish::Function
    queue_limit::Int
    lock::ReentrantLock
    attached::Bool
    resting::DemandObservation        # the answer while no loop is attached
    pending::Union{Nothing,DemandObservation}
    delivering::Bool
    requests::Vector{Tuple{UInt64,Channel{DemandObservation}}}
end

DemandFeed(publish::Function; queue_limit::Integer=16) = DemandFeed(publish, Int(queue_limit),
    ReentrantLock(), false, DemandObservation(0, :idle, time_ns()), nothing, false,
    Tuple{UInt64,Channel{DemandObservation}}[])

"""
    request_evaluation(feed; timeout=10) -> Union{DemandObservation,Nothing}

A fresh evaluation of the loop's demand: the first that began after this call.
With no loop running, the resting state (`:idle` or `:stopping`) is returned,
evaluated now. Returns `nothing` when the loop does not answer within `timeout`
seconds or too many requests are waiting; treat that as "do not admit".
"""
function request_evaluation(feed::DemandFeed; timeout::Real=10)
    received = time_ns()
    reply = Channel{DemandObservation}(1)
    queued = lock(feed.lock) do
        feed.attached || return DemandObservation(feed.resting.workers, feed.resting.phase, received)
        length(feed.requests) < feed.queue_limit || return false
        push!(feed.requests, (received, reply))
        true
    end
    queued isa DemandObservation && return queued
    queued || return nothing
    timedwait(() -> isready(reply), Float64(timeout); pollint=0.02)
    lock(feed.lock) do
        filter!(request -> request[2] !== reply, feed.requests)
    end
    isready(reply) ? take!(reply) : nothing
end

function _attach!(feed::DemandFeed)
    lock(feed.lock) do
        feed.attached && throw(ArgumentError("a DemandFeed serves one elastic loop at a time"))
        feed.attached = true
    end
    nothing
end

# Answer the requests `obs` was evaluated after (all of them when detaching),
# then queue `obs` for publishing.
function _observe!(feed::DemandFeed, obs::DemandObservation; answer_all::Bool=false)
    lock(feed.lock) do
        filter!(feed.requests) do (received, reply)
            (answer_all || received <= obs.evaluated_at) || return true
            put!(reply, obs)
            false
        end
        feed.pending = obs
        if !feed.delivering
            feed.delivering = true
            @async _deliver(feed)
        end
    end
    nothing
end

function _deliver(feed::DemandFeed)
    while true
        obs = lock(feed.lock) do
            next = feed.pending
            feed.pending = nothing
            next === nothing && (feed.delivering = false)
            next
        end
        obs === nothing && return
        try
            feed.publish(obs)
        catch e
            @warn "demand publish failed"
            logerror(e, Logging.Debug)
        end
    end
end

function _detach!(feed::DemandFeed, obs::DemandObservation; flush_timeout::Real=5)
    lock(feed.lock) do
        feed.attached = false
        feed.resting = obs
    end
    _observe!(feed, obs; answer_all=true)
    timedwait(() -> lock(() -> !feed.delivering, feed.lock), Float64(flush_timeout); pollint=0.02)
    nothing
end

#=
A streaming merge, which runs as copies on workers: a whole copy reduces all of the chunks, and a part copy the chunks
of one part, once the merge is split into parts.  Several copies of a part can run at once; the master commits the
merged checkpoint once every part has a copy that finished (a whole copy covers every part), keeping the chunks of
those copies (`winners`), and cancels the other copies.  If a part is left without any copy, queued or running, and
no whole copy runs, the merge fails, and is done again from its inputs.
=#
mutable struct Merge{C}
    inputs::Vector{C}
    output::C
    nparts::Int             # parts that the chunks are split into, 0 while the merge only runs whole
    winners::Vector{Int}    # for each part, the copy of it that finished first, 0 until one does
    pending::Vector{Int}    # for each part, its copies that are queued or running
    whole::Int              # whole copies that run
    ncopies::Int            # copies started so far, which numbers them
    running::Int            # copies that run on workers, including those that lost
    resolved::Bool          # committed, or given up on
    remove_output::Bool     # the merged checkpoint was merged further, and is removed once no copy writes to it
    tic::Float64
end
Merge(inputs::Vector{C}, output) where {C} = Merge{C}(inputs, output, 0, Int[], Int[], 0, 0, 0, false, false, time())

# a copy of a merge: of part `part`, or of the whole merge if `part == 0`
struct MergeCopy{C}
    merge::Merge{C}
    part::Int
end

mutable struct ElasticLoop{FAddProcs<:Function,FInit<:Function,FMinWorkers<:Function,FMaxWorkers<:Function,FMaxReduceWorkers<:Function,FNWorkers<:Function,FTrigger<:Function,FSave<:Function,FQuantum<:Function,T,C}
    epmap_use_master::Bool
    initialized_pids::Set{Int}
    used_pids_map::Set{Int}
    used_pids_reduce::Set{Int}
    pid_channel_map_add::Channel{Int}
    pid_channel_map_remove::Channel{Tuple{Int,Bool}}
    pid_channel_reduce_add::Channel{Int}
    pid_channel_reduce_remove::Channel{Tuple{Int,Bool}}
    reduce_trigger_channel::Channel{Bool}
    epmap_addprocs::FAddProcs
    epmap_init::FInit
    is_reduce_triggered::Bool
    epmap_reduce_trigger::FTrigger
    epmap_save_partial_reduction::FSave
    epmap_minworkers::FMinWorkers
    epmap_maxworkers::FMaxWorkers
    epmap_maxreduceworkers::FMaxReduceWorkers
    epmap_quantum::FQuantum
    epmap_nworkers::FNWorkers
    tsk_pool_todo::Vector{T}
    tsk_pool_done::Vector{T}
    tsk_pool_timed_out::Vector{T}
    tsk_pool_reduced::Vector{T}
    tsk_count::Int
    reduce_checkpoints::Vector{C}
    reduce_checkpoints_snapshot::Vector{C}
    checkpoints_are_flushed::Bool
    reduce_checkpoints_is_dirty::Dict{Int,Bool}
    checkpoints::Dict{Int,Union{C,Nothing}}
    interrupted::Bool
    errored::Bool
    pid_failures::Dict{Int,Int}
    grace_period_start_time::Float64
    null_tsk_runtime_threshold::Float64
    skip_tsk_tol_ratio::Float64
    grace_period_ratio::Float64
    skip_tasks_that_timeout::Bool
    grace_closed::Bool
    tsk_times::Vector{Float64}
    worker_group::Union{Nothing,Function}
    group_keys::Dict{Int,Any}
    retiring_groups::Set{Any}
    retiring_pids::Set{Int}
    demand::Union{Nothing,DemandFeed}
    reclaim::Union{Nothing,Function}
    reclaimed_pids::Set{Int}
    reduce_fanin::Int
    load_partial_reduction::Function
    reduce_merges_in_flight::Int
    reduce_busy::Int                   # reducers running a copy of a merge
    reduce_parts::Vector{MergeCopy{C}} # copies of parts that merges need, waiting for a reducer
    reduce_spares::Vector{MergeCopy{C}} # extra copies, for reducers that would otherwise be idle once the map is done
    reduce_whole::Vector{Merge{C}}     # streaming merges that run whole, which can be split once the map is done
    reduce_maxparts::Int               # the largest number of parts that a merge can be split into
    reduce_resplit::Bool               # split merges that run whole, once the map is done
    reduce_times_whole::Vector{Float64} # how long whole copies took, and copies of parts
    reduce_times_part::Vector{Float64}
    wakeup::Threads.Event              # wakes the elastic loop before its next poll, for example to start reducers for parts
    removed_pids::Set{Int}             # workers that are bad, or are being removed: they get no more work
end
function ElasticLoop(::Type{C}, tasks, options; isreduce) where {C}
    _tsk_pool_todo = vec(collect(tasks))

    eloop = ElasticLoop(
        options.usemaster,
        options.usemaster ? Set{Int}() : Set(1),
        options.usemaster ? Set{Int}() : Set(1),
        Set{Int}(),
        Channel{Int}(Inf),
        Channel{Tuple{Int,Bool}}(Inf),
        Channel{Int}(Inf),
        Channel{Tuple{Int,Bool}}(Inf),
        Channel{Bool}(1),
        options.addprocs,
        options.init,
        false,
        options.reduce_trigger,
        options.save_partial_reduction,
        options.minworkers,
        options.maxworkers,
        options.maxreduceworkers,
        options.quantum,
        options.nworkers,
        _tsk_pool_todo,
        empty(_tsk_pool_todo),
        empty(_tsk_pool_todo),
        empty(_tsk_pool_todo),
        length(_tsk_pool_todo),
        C[],
        C[],
        false,
        Dict{Int,Bool}(),
        Dict{Int,Union{Nothing,C}}(),
        false,
        false,
        Dict{Int,Int}(),
        Inf,
        options.null_tsk_runtime_threshold,
        options.skip_tsk_tol_ratio,
        options.grace_period_ratio,
        options.skip_tasks_that_timeout,
        false,
        Float64[],
        options.worker_group,
        Dict{Int,Any}(),
        Set{Any}(),
        Set{Int}(),
        options.demand,
        options.reclaim,
        Set{Int}(),
        options.reduce_streaming ? options.reduce_fanin : 2,
        deserialize,
        0,
        0,
        MergeCopy{C}[],
        MergeCopy{C}[],
        Merge{C}[],
        1,
        options.reduce_resplit,
        Float64[],
        Float64[],
        Threads.Event(true),
        Set{Int}(),
    )

    if !isreduce
        close(eloop.pid_channel_reduce_add)
        close(eloop.pid_channel_reduce_remove)
    end

    eloop
end

struct TimeoutException <: Exception
    pid::Int
    elapsed::Float64
end

#=
Removing a checkpoint usually takes a fraction of a second, which `remotecall_wait_timeout` times as a second, so it
would time out after `timeout_multiplier` seconds. But it can take longer, for example when the storage throttles
requests and its client retries with a backoff, and a removal that times out costs its worker, which is taken to be
bad. So every call timed with `maximum_task_time`, such as saving, merging or removing checkpoints, is given at least a
minute.
=#
const RM_CHECKPOINT_MIN_TIMEOUT = 60.0

maximum_task_time(tsk_times, tsk_count, timeout_multiplier) = length(tsk_times) > max(0, floor(Int, 0.3*tsk_count)) ? max(median(tsk_times)*timeout_multiplier, RM_CHECKPOINT_MIN_TIMEOUT) : Inf

struct PreemptException <: Exception end

function default_threadpool_checkpoint_call(preempt_channel_future, checkpoint_task, restart_task, tsk, f, args...; kwargs...)
    # see: https://github.com/JuliaLang/julia/issues/53217
    # We explicitly use a default thread here.  If we don't do this, then the work is sent to the
    # interactive thread pool, and we do not want to block an interactive thread.  For example,
    # in AzManagers.jl we use the interactive thread pool to poll for spot evictions.
    t = Threads.@spawn begin
        try
            restart_task(tsk)
        catch e
            @warn "error restarting task $tsk"
            logerror(e, Logging.Debug)
        end
        f(args...; kwargs...)
    end

    if preempt_channel_future !== nothing
        preempt_channel = fetch(preempt_channel_future)::Channel{Bool}
        # this loop runs on the interactive thread
        while !istaskdone(t)
            if isready(preempt_channel)
                take!(preempt_channel)
                try
                    checkpoint_task(tsk)
                catch e
                    @warn "error checkpointing task $tsk"
                    logerror(e, Logging.Debug)
                end
                @async Base.throwto(t, InterruptException())
                throw(PreemptException())
            end
            sleep(0.1)
        end
    end

    fetch(t)
end

#=
Wait for the task `t`, waking up as soon as it is done. `check()` is called first, and then at least once a second
while `t` runs, for example to throw on a timeout. Waiting with `sleep(1)` instead added up to a second to every
remote call.
=#
function wait_for(check, t::Task)
    done = Threads.Event(true)
    # wake up as soon as `t` is done; if `t` failed, `wait(t)` throws its exception, which is ignored here, since the
    # caller rethrows it with `fetch(t)`
    @async begin
        try
            wait(t)
        catch
        end
        notify(done)
    end
    # and once a second, to call `check()`: one repeating timer per wait, rather than a new timer every second. It is
    # closed however the loop ends, including when `check()` throws, since it would keep running otherwise.
    timer = Timer(_->notify(done), 1; interval=1)
    try
        while !istaskdone(t)
            check()
            wait(done)
        end
    finally
        close(timer)
    end
    nothing
end

# sleep for `seconds`, or until `event` is notified
function sleep_or_wakeup(event, seconds)
    timer = Timer(_->notify(event), seconds)
    try
        wait(event)
    finally
        close(timer)
    end
    nothing
end

#=
Record the time of a call rounded up to whole seconds, and at least a second, as when calls were polled once a second.
Timeouts are multiples of the median time of earlier calls (see `maximum_task_time` and `robust_average`), so this keeps
them as they were: with the default multiplier of 5, a map task that takes 0.2 s still times out after 5 s rather than
after 1 s, and one that takes 1.2 s after 10 s rather than 6 s, which the first task on a new worker can take.
=#
record_time!(tsk_times, tic) = isa(tsk_times, AbstractArray) && push!(tsk_times, max(ceil(time() - tic), 1.0))

#=
The times of whole merges, as seen by a copy of a merge: a copy times out like a whole merge, and its own time is not
recorded with them, since copies of parts, and copies that are cancelled, take less time than a whole merge.  Parts do
not take a fixed share of the time of their merge either: one that the storage slows down can take several times as
long as the other parts of its merge.
=#
struct PartTimes <: AbstractVector{Float64}
    times::Vector{Float64}
end
Base.size(t::PartTimes) = size(t.times)
Base.getindex(t::PartTimes, i::Int) = t.times[i]
Base.push!(t::PartTimes, time) = t

function remotecall_wait_timeout(tsk_times, tsk_count, timeout_multiplier, preempt_channel_future, checkpoint_task, restart_task, tsk, f, pid, args...; kwargs...)
    t = @async remotecall_wait(default_threadpool_checkpoint_call, pid, preempt_channel_future, checkpoint_task, restart_task, tsk, f, args...; kwargs...)
    tic = time()
    wait_for(t) do
        if time() - tic > maximum_task_time(tsk_times, tsk_count, timeout_multiplier)
            throw(TimeoutException(pid, time() - tic))
        end
    end
    record_time!(tsk_times, tic)
    if istaskfailed(t)
        fetch(t)
    end
    nothing
end

function remotecall_fetch_timeout(tsk_times, tsk_count, timeout_multiplier, preempt_channel_future, checkpoint_task, restart_task, tsk, f, pid, args...; kwargs...)
    t = @async remotecall_fetch(default_threadpool_checkpoint_call, pid, preempt_channel_future, checkpoint_task, restart_task, tsk, f, args...; kwargs...)
    tic = time()
    wait_for(t) do
        if time() - tic > maximum_task_time(tsk_times, tsk_count, timeout_multiplier)
            throw(TimeoutException(pid, time() - tic))
        end
    end
    record_time!(tsk_times, tic)
    fetch(t)
end

struct HostnameNotNeeded <: Exception end

#=
Look up the hostname of a worker that is about to map, which also checks that it responds: the lookup times out after
60 seconds.  It is given up, returning `nothing`, once `done()` is true, for example once there are no tasks left for
the worker, so that a worker that does not respond does not hold up the end of the map, nor the reduction, which waits
for the map workers: the last merge waits for them, since they could still produce checkpoints.
=#
function map_hostname(done, options, pid)
    t = @async remotecall_fetch(default_threadpool_checkpoint_call, pid, nothing, tsk->nothing, tsk->nothing, 0, options.gethostname)
    tic = time()
    try
        wait_for(t) do
            done() && throw(HostnameNotNeeded())
            time() - tic > 60 && throw(TimeoutException(pid, time() - tic))
        end
    catch e
        e isa HostnameNotNeeded && return nothing
        rethrow()
    end
    fetch(t)
end

function robust_average(tsk_times, null_tsk_runtime_threshold, tsk_count, tsk, report)
    my_extrema(x) = isempty(x) ? (0.0, 0.0) : extrema(x)

    tsk_times_robust = filter(tsk_time->tsk_time > null_tsk_runtime_threshold, tsk_times)
    if report
        @debug "calculating robust average for tsk=$tsk, length(tsk_times)=$(length(tsk_times)), length(tsk_times_robust)=$(length(tsk_times_robust)), tsk_count=$tsk_count, null_tsk_runtime_threshold=$null_tsk_runtime_threshold, tsk_times=$(my_extrema(tsk_times)), tsk_times_robust=$(my_extrema(tsk_times_robust))"
    end
    if length(tsk_times_robust) >= 0.3 * tsk_count     # Start statistics after 30% of the tasks are done
        return median(tsk_times_robust)
    elseif length(tsk_times) > 0.6 * tsk_count # in case the user has set null_tsk_runtime_threshold too high, we will still calculate a value so that we still get a finite timeout
        return median(tsk_times)
    else
        return Inf
    end
end

function check_timeout_status(tic, tsk_times, tsk_count, timeout_function_multiplier, grace_period_start_time, null_tsk_runtime_threshold, grace_period_ratio, tsk, report)
    toc = time()
    average_task_time = robust_average(tsk_times, null_tsk_runtime_threshold, tsk_count, tsk, report)
    is_timeout_function,is_timeout_grace = false,false
    if toc - tic > average_task_time * timeout_function_multiplier
        is_timeout_function = true
    elseif toc - grace_period_start_time > grace_period_ratio * average_task_time
        is_timeout_grace = true
    end
    report && @debug "checking timeout status, tsk=$tsk, toc-tic=$(toc - tic), average_task_time=$average_task_time, timeout_function_multiplier=$timeout_function_multiplier, grace_period_start_time=$(isinf(grace_period_start_time) ? "Inf" : unix2datetime(grace_period_start_time)), grace_period_ratio=$grace_period_ratio, is_timeout_function=$is_timeout_function, is_timeout_grace=$is_timeout_grace"
    is_timeout_function ? :function : is_timeout_grace ? :grace : nothing
end

function grace_window_closed(eloop::ElasticLoop)
    (eloop.skip_tasks_that_timeout && isfinite(eloop.grace_period_start_time)) || return false
    average_task_time = robust_average(eloop.tsk_times, eloop.null_tsk_runtime_threshold, eloop.tsk_count, nothing, false)
    time() - eloop.grace_period_start_time > eloop.grace_period_ratio * average_task_time
end

# Once the grace period has ended, no task starts: skip those not started yet. Safe to call
# repeatedly: the elastic loop calls it on every pass after the window closes, so tasks that
# return to the pool later (a failed task or checkpoint save is requeued) are skipped as well.
function close_grace_window!(eloop::ElasticLoop)
    eloop.grace_closed || @debug "grace period over"
    eloop.grace_closed = true
    isempty(eloop.tsk_pool_todo) && return nothing
    @warn "skipping $(length(eloop.tsk_pool_todo)) tasks that had not started when the grace period ended"
    append!(eloop.tsk_pool_done, eloop.tsk_pool_todo)
    append!(eloop.tsk_pool_timed_out, eloop.tsk_pool_todo)
    empty!(eloop.tsk_pool_todo)
    nothing
end

function remotecall_func_wait_timeout(tsk_times, eloop, options, preempt_channel_future, checkpoint_task, restart_task, tsk, f, pid, args...; kwargs...)
    t = @async remotecall_wait(default_threadpool_checkpoint_call, pid, preempt_channel_future, checkpoint_task, restart_task, tsk, f, args...; kwargs...)
    tic = time()
    tic_report = time()
    wait_for(t) do
        report = false
        if time() - tic_report > 600
            report = true
            tic_report = time()
        end
        timeout = check_timeout_status(tic, tsk_times, eloop.tsk_count, options.timeout_function_multiplier, eloop.grace_period_start_time, options.null_tsk_runtime_threshold, options.grace_period_ratio, tsk, report)
        if timeout === :grace && options.skip_tasks_that_timeout
            # A running task can see the grace period end before the elastic loop's own check;
            # closing the window here records that in eloop.grace_closed for the loop.
            close_grace_window!(eloop)
        end
        # without skipping, a task cut by the grace period would only run again
        (timeout === :function || (timeout === :grace && options.skip_tasks_that_timeout)) && throw(TimeoutException(pid, time() - tic))
    end
    record_time!(tsk_times, tic)
    if istaskfailed(t)
        fetch(t)
    end
    nothing
end

remotecall_default_threadpool(f, pid, args...; kwargs...) = remotecall(default_threadpool_checkpoint_call, pid, nothing, tsk->nothing, tsk->nothing, 0, f, args...; kwargs...)

function handle_exception(e::PreemptException, pid, hostname, fails, epmap_maxerrors, epmap_retries)
    @warn "preempt exception caught on process with id=$pid ($hostname)"
    (bad_pid = true, do_break=true, do_interrupt=false, do_error=true)
end

function handle_exception(e::TimeoutException, pid, hostname, fails, epmap_maxerrors, epmap_retries)
    logerror(e, Logging.Debug)

    fails[pid] += 1
    nerrors = sum(values(fails))

    # If the task times out than we make the conservative assumption that there might be something
    # wrong with the machine it is running on, hence we set bad_pid=true.
    r = (bad_pid = true, do_break=true, do_interrupt=false, do_error=false)

    if nerrors >= epmap_maxerrors
        @error "too many total errors, $nerrors errors"
        r = (bad_pid = true, do_break=true, do_interrupt=true, do_error=true)
    end

    r
end

# the use of async tasks to allow for timeout logic means we need to handle TaskFailedException's which, in turn, wraps their tasks whose result should be an exception:
function handle_exception(e::TaskFailedException, pid, hostname, fails, epmap_maxerrors, epmap_retries)
    handle_exception(e.task.result, pid, hostname, fails, epmap_maxerrors, epmap_retries)
end

function handle_exception(e, pid, hostname, fails, epmap_maxerrors, epmap_retries)
    logerror(e, Logging.Debug)

    fails[pid] += 1
    nerrors = sum(values(fails))

    r = (bad_pid = false, do_break=false, do_interrupt=false, do_error=false)

    if isa(e, InterruptException)
        r = (bad_pid = false, do_break=false, do_interrupt=true, do_error=false)
    elseif isa(e, ProcessExitedException)
        @warn "process with id=$pid ($hostname) exited, marking as bad for removal."
        r = (bad_pid = true, do_break=true, do_interrupt=false, do_error=false)
    elseif fails[pid] > epmap_retries
        @warn "too many failures on process with id=$pid ($hostname), removing from process list"
        r = (bad_pid = true, do_break=true, do_interrupt=false, do_error=false)
    end

    if nerrors >= epmap_maxerrors
        @error "too many total errors, $nerrors errors"
        r = (bad_pid = false, do_break=true, do_interrupt=true, do_error=true)
    end

    r
end

function reduce_checkpoints_is_dirty(eloop::ElasticLoop)
    # a split merge can be in flight with none of its parts running, while they wait for reducers
    eloop.reduce_merges_in_flight > 0 && return true
    for value in values(eloop.reduce_checkpoints_is_dirty)
        if value
            return value
        end
    end
    false
end

#=
Is the snapshot of a triggered (partial) reduction reduced, so that `reduce_trigger` saves it in this iteration of the
elastic loop?  The reduction must not be declared done before then: the final reduction would remove the checkpoint
that the save reads, while a streaming load reads it.
=#
is_partial_reduction_due(eloop::ElasticLoop) = eloop.is_reduce_triggered && eloop.checkpoints_are_flushed && length(eloop.reduce_checkpoints_snapshot) == 1

#=
Number of merges that reducers can start now: whole groups of `fanin` checkpoints, or, once no more checkpoints
can arrive and no reducer is free to take them, the remaining checkpoints (at least two), so that the reduction can
not stall on a partial group.  With `fanin=2`, this is the number of pairs.
=#
function reduce_groups(ncheckpoints, fanin, nreducers, more_expected)
    ngroups = div(ncheckpoints, fanin)
    if ngroups == 0 && ncheckpoints >= 2 && nreducers == 0 && !more_expected
        ngroups = 1
    end
    ngroups
end

#=
Number of checkpoints a reducer should merge now: a full group of `fanin`, or, once no more checkpoints can arrive,
the remaining checkpoints (at least two); 0 means that it should not merge now.  Waiting for full groups keeps the
reduction tree as shallow as possible.
=#
reduce_group_size(ncheckpoints, fanin, more_expected) = ncheckpoints >= fanin ? fanin : (ncheckpoints >= 2 && !more_expected ? ncheckpoints : 0)

# are map workers still producing checkpoints?
is_more_map_checkpoints(eloop::ElasticLoop) = !isempty(eloop.tsk_pool_todo) || !isempty(eloop.checkpoints)

# is there nothing left for a map worker to do: no tasks, or the map stops, or the checkpoints are flushed for a partial reduction?
map_worker_done(eloop::ElasticLoop) = isempty(eloop.tsk_pool_todo) || eloop.grace_closed || eloop.interrupted || (eloop.is_reduce_triggered && !eloop.checkpoints_are_flushed)
# ... or the worker is retiring
map_worker_done(eloop::ElasticLoop, pid) = map_worker_done(eloop) || retiring(eloop, pid)

# can more checkpoints still join the queue, from map workers or from merges that are running?
more_checkpoints_expected(eloop::ElasticLoop) = is_more_map_checkpoints(eloop) || eloop.reduce_merges_in_flight > 0

# reducers that are not merging right now, and so can take a group of checkpoints or a part of a split merge
free_reducers(eloop::ElasticLoop) = max(0, length(eloop.used_pids_reduce) - eloop.reduce_busy)

#=
The number of checkpoints that reducers merge from, and whether more can still join them.  During a triggered
(partial) reduction, reducers only merge the snapshot, which map checkpoints do not join.  Starting reducers and
taking groups must both use this, otherwise a final partial group can be left without a reducer.
=#
function reduce_queue(eloop::ElasticLoop)
    if eloop.is_reduce_triggered
        length(eloop.reduce_checkpoints_snapshot), eloop.reduce_merges_in_flight > 0
    else
        length(eloop.reduce_checkpoints), more_checkpoints_expected(eloop)
    end
end

# groups of checkpoints, copies of parts that merges need, and spare work, that wait for a reducer
function reduce_work_waiting(eloop::ElasticLoop, nfree)
    nqueued, more_expected = reduce_queue(eloop)
    reduce_groups(nqueued, eloop.reduce_fanin, nfree, more_expected) + length(eloop.reduce_parts) + reduce_spare_work(eloop)
end

# spare work (extra copies, and splitting merges that run whole) is only for workers that would otherwise be idle: once the map is done
spare_work_allowed(eloop::ElasticLoop) = !is_more_map_checkpoints(eloop)

#=
Is it worth splitting `merge`, which runs whole, into parts that run alongside it?  When what is left of it is expected
to take more than twice as long as a part, going by how long whole copies, and copies of parts, took so far.
=#
function resplit_worthwhile(eloop::ElasticLoop, merge)
    whole = isempty(eloop.reduce_times_whole) ? Inf : median(eloop.reduce_times_whole)
    part = isempty(eloop.reduce_times_part) ? 0.0 : median(eloop.reduce_times_part)
    whole - (time() - merge.tic) > 2*part
end

# spare work that waits for reducers: extra copies, and the parts of merges that run whole and are worth splitting
function reduce_spare_work(eloop::ElasticLoop)
    spare_work_allowed(eloop) || return 0
    n = length(eloop.reduce_spares)
    if eloop.reduce_resplit && eloop.reduce_maxparts > 1
        n += eloop.reduce_maxparts*count(merge->resplit_worthwhile(eloop, merge), eloop.reduce_whole)
    end
    n
end

let COPYID::Int = 0
    global next_copy_id
    next_copy_id() = (COPYID += 1)
end

# the exception that a task, or tasks wrapping it, failed with
function unwrap_exception(e)
    while e isa TaskFailedException
        e = e.task.result
    end
    e
end

#=
The number of parts to split a merge into, so that workers that would otherwise be idle run it together: one part
per idle worker, after the work that already waits for workers (copies of parts that merges need, and `nwaiting`
other groups of checkpoints; spare work does not count, since it only takes workers that nothing else needs), and at
most `maxparts`.  Map tasks come first, so a merge is not split while any are left.  At most `maxreduceworkers`
workers reduce at once, which bounds the load on the scratch storage.
=#
function merge_parts(eloop::ElasticLoop, maxparts, nwaiting)
    (maxparts == 1 || !isempty(eloop.tsk_pool_todo)) && return 1
    maxreduceworkers = try
        eloop.epmap_maxreduceworkers()
    catch e
        @warn "problem getting maxreduceworkers, not splitting the merge"
        logerror(e, Logging.Debug)
        return 1
    end
    # workers that are up, not mapping, and not retiring; `initialized_pids` still holds workers that were removed since
    nworkers = min(maxreduceworkers, count(pid->pid ∈ eloop.initialized_pids && pid ∉ eloop.used_pids_map && pid ∉ eloop.removed_pids && !retiring(eloop, pid), workers()))
    nidle = nworkers - eloop.reduce_busy - length(eloop.reduce_parts) - nwaiting - 1
    clamp(1 + nidle, 1, maxparts)
end

function save_partial_reduction(eloop)
    if isempty(eloop.reduce_checkpoints)
        @warn "reduction is empty, nothing to save."
    else
        try
            x = eloop.load_partial_reduction(eloop.reduce_checkpoints_snapshot[1])
            empty!(eloop.reduce_checkpoints_snapshot)
            eloop.epmap_save_partial_reduction(x)
        catch e
            @error "problem running user-supplied save_partial_reduction"
            logerror(e, Logging.Debug)
        end
    end
end

trigger_reduction!(eloop::ElasticLoop) = put!(eloop.reduce_trigger_channel, true)

"""
    n = total_tasks(eloop)

Given `eloop::ElasticLoop`, return the number of total tasks that are being mapped over.
"""
total_tasks(eloop::ElasticLoop) = eloop.tsk_count

"""
    tsks = pending_tasks(eloop)

Given `eloop::ElasticLoop`, return a list of tasks that are still pending.
"""
pending_tasks(eloop::ElasticLoop) = eloop.tsk_pool_todo

"""
    tsks = complete_tasks(eloop)

Given `eloop::ElasticLoop`, return a list of tasks that are complete.
"""
complete_tasks(eloop::ElasticLoop) = eloop.tsk_pool_done

"""
    tsks = reduced_tasks(eloop)

Given `eloop::ElasticLoop`, return a list of tasks that are complete and reduced.
"""
reduced_tasks(eloop::ElasticLoop) = eloop.tsk_pool_reduced

function reduce_trigger(eloop::ElasticLoop, journal, journal_task_callback, loop_log_cache)
    push!(loop_log_cache, "running user reduce trigger")
    try
        eloop.epmap_reduce_trigger(eloop)
    catch e
        @error "problem running user-supplied reduce trigger"
        logerror(e, Logging.Debug)
    end

    push!(loop_log_cache, "checking for reduce trigger")
    if !isempty(eloop.reduce_trigger_channel)
        take!(eloop.reduce_trigger_channel)
        if !(eloop.is_reduce_triggered)
            eloop.is_reduce_triggered = true
            eloop.checkpoints_are_flushed = false
        end
    end

    push!(loop_log_cache, "eloop.is_reduce_triggered=$(eloop.is_reduce_triggered), length(eloop.checkpoints)=$(length(eloop.checkpoints)), length(eloop.reduce_checkpoints)=$(length(eloop.reduce_checkpoints))")
    if eloop.is_reduce_triggered && eloop.checkpoints_are_flushed && !reduce_checkpoints_is_dirty(eloop) && length(eloop.reduce_checkpoints_snapshot) == 1
        @info "saving partial reduction, length(eloop.checkpoints)=$(length(eloop.checkpoints)), length(eloop.reduce_checkpoints)=$(length(eloop.reduce_checkpoints))"
        save_partial_reduction(eloop)
        @info "done saving partial reduction"
        try
            for tsk in eloop.tsk_pool_done
                if tsk ∉ eloop.tsk_pool_reduced
                    journal_stop!(journal, journal_task_callback; stage="reduced", tsk, pid=0, fault=false)
                end
            end
        catch e
            @warn "error stopping journal"
            logerror(e, Logging.Debug)
        end
        eloop.tsk_pool_reduced = copy(eloop.tsk_pool_done)
        eloop.is_reduce_triggered = false
        eloop.checkpoints_are_flushed = true
    end
    eloop.is_reduce_triggered
end

function robust_rmprocs(pids; waitfor)
    try
        rmprocs(pids; waitfor)
    catch e
        @warn "unable to run rmprocs on $pids, using fall-back strategy"
        logerror(e, Logging.Debug)
        try
            rmprocset = Union{Distributed.LocalProcess, Distributed.Worker}[]
            for pid in pids
                if pid != 1 && haskey(Distributed.map_pid_wrkr, pid)
                    w = Distributed.map_pid_wrkr[pid]
                    push!(rmprocset, w)
                end
            end
            unremoved = [wrkr.id for wrkr in filter(w -> w.state !== Distributed.W_TERMINATED, rmprocset)]

            lock(Distributed.worker_lock)
            try
                for pid in unremoved
                    @debug "robust_rmprocs, setting worker state, and calling kill"
                    if haskey(Distributed.map_pid_wrkr, pid)
                        w = Distributed.map_pid_wrkr[pid]
                        Distributed.set_worker_state(w, Distributed.W_TERMINATED)
                        Distributed.deregister_worker(pid)
                        Distributed.kill(w.manager, pid, w.config)
                    end
                end
            catch
            finally
                unlock(Distributed.worker_lock)
            end
        catch e
            @warn "rmprocs fall-back strategy failed."
            logerror(e, Logging.Debug)
        end
    end
end

"""
    worker_groups!(group_keys, worker_group, pids) -> (groups, unknown)

Group the workers in `pids` (excluding the master) by `worker_group(pid)`,
caching each pid's key in `group_keys` once known. Pids whose group is not
known yet (`worker_group` returned `nothing` or failed) are returned in `unknown`.
"""
function worker_groups!(group_keys::Dict{Int,Any}, worker_group::Function, pids)
    groups = Dict{Any,Vector{Int}}()
    unknown = Int[]
    for pid in pids
        pid == 1 && continue
        key = get(group_keys, pid, nothing)
        if key === nothing
            key = try
                worker_group(pid)
            catch e
                @warn "worker_group failed for pid=$pid"
                logerror(e, Logging.Debug)
                nothing
            end
            if key === nothing
                push!(unknown, pid)
                continue
            end
            group_keys[pid] = key
        end
        push!(get!(Vector{Int}, groups, key), pid)
    end
    foreach(sort!, values(groups))
    groups, unknown
end

"""
    plan_group_retirement(groups, busy, retiring, excess) -> (retiring, rm_pids)

One pass of group-aware retirement. `groups` maps keys to their live pids,
`busy` holds pids running map or reduce work, `retiring` holds the keys of
groups already retiring, and `excess` is the number of workers to shed.
Retiring groups count toward `excess`; further groups retire, fewest busy
workers first, only while whole groups fit in what remains. Retiring groups
that are entirely idle are returned for removal. Groups stay retiring until
no member is alive, so none of their workers receives new work.
"""
function plan_group_retirement(groups::AbstractDict, busy, retiring, excess::Integer)
    retiring = Set{Any}(key for key in retiring if haskey(groups, key))
    shed = excess - sum(key -> length(groups[key]), retiring; init=0)
    candidates = sort!([key for key in keys(groups) if key ∉ retiring];
        by=key -> (count(in(busy), groups[key]), length(groups[key]), first(groups[key])))
    for key in candidates
        n = length(groups[key])
        n <= shed || continue
        push!(retiring, key)
        shed -= n
    end
    rm_pids = Int[]
    for key in retiring
        any(in(busy), groups[key]) || append!(rm_pids, groups[key])
    end
    retiring, sort!(rm_pids)
end

"""
Update the loop's retiring groups for one pass and return the pids to remove:
idle retiring groups, failed pids, and idle reclaimed pids whose group was never
known. A failed pid is removed on its own: the other workers of its group run in
their own processes (and, on shared machines, their own containers), so one
worker's fault is not taken as the machine's, and they keep their work. A
reclaimed pid retires its whole group, since the resource manager wants the
machine back.
"""
function retire_worker_groups!(eloop::ElasticLoop, bad_pids::Set{Int}, δ::Integer)
    live = workers()
    groups, _ = worker_groups!(eloop.group_keys, eloop.worker_group, live)
    busy = union(eloop.used_pids_map, eloop.used_pids_reduce)
    failed = sort!([pid for pid in bad_pids if pid ∈ live])
    empty!(bad_pids)
    # Plan whole-group retirement on what remains of each group once the failed pids leave.
    for key in collect(keys(groups))
        filter!(∉(failed), groups[key])
        isempty(groups[key]) && delete!(groups, key)
    end
    lone = copy(failed)
    for pid in eloop.reclaimed_pids
        pid ∈ failed && continue
        key = get(eloop.group_keys, pid, nothing)
        if key !== nothing
            push!(eloop.retiring_groups, key)
        elseif pid ∈ live && pid ∉ busy
            push!(lone, pid)
        end
    end
    eloop.retiring_groups, rm_pids = plan_group_retirement(
        groups, busy, eloop.retiring_groups, max(-δ, 0) - length(lone))
    eloop.retiring_pids = Set{Int}(pid for key in eloop.retiring_groups for pid in groups[key])
    sort!(union(rm_pids, lone))
end

# Pids the resource manager wants back this pass; they get no new work.
function reclaimed_pids(eloop::ElasticLoop)
    eloop.reclaim === nothing && return Set{Int}()
    try
        Set{Int}(eloop.reclaim())
    catch e
        @warn "reclaim callback failed"
        logerror(e, Logging.Debug)
        Set{Int}()
    end
end

retiring(eloop::ElasticLoop, pid) = pid ∈ eloop.retiring_pids || pid ∈ eloop.reclaimed_pids

"""
Pids of whole groups to remove after a run: every retiring group, then other
groups (smallest first) while at least `minworkers` workers remain.
"""
function trim_worker_groups(groups::AbstractDict, minworkers::Integer, retiring=Set{Any}())
    remaining = sum(length, values(groups); init=0)
    rm_pids = Int[]
    for key in sort!(collect(keys(groups));
            by=key -> (key ∉ retiring, length(groups[key]), first(groups[key])))
        n = length(groups[key])
        (key ∈ retiring || remaining - n >= minworkers) || continue
        append!(rm_pids, groups[key])
        remaining -= n
    end
    sort!(rm_pids)
end

# Has the worker `pid` joined the cluster? Distributed lists a worker in `workers()` as soon as the master is connected
# to it, but only sends it the cluster cookie once the master is connected to the workers with lower pids too, for
# example to workers of the same `addprocs` call that are slower to start. A message that reaches the worker before the
# cookie is taken for an invalid cookie: the worker drops the connection and never joins, and its `addprocs` call fails,
# possibly only after `JULIA_WORKER_TIMEOUT`. The master records the Julia version of a worker once it has joined.
function has_joined(pid)
    w = get(Distributed.map_pid_wrkr, pid, nothing)
    w isa Distributed.Worker || return w !== nothing
    hasfield(Distributed.Worker, :version) || return true # a Distributed that does not record it: do not wait
    isdefined(w, :version) && w.version !== nothing
end

function loop(eloop::ElasticLoop, journal, journal_task_callback, tsk_map, tsk_reduce)
    polling_interval = parse(Int, get(ENV, "SCHEDULERS_POLLING_INTERVAL", "1"))
    addrmprocs_timeout = parse(Int, get(ENV, "SCHEDULERS_ADDRMPROCS_TIMEOUT", "60"))

    tsk_addrmprocs = @async nothing
    tsk_addrmprocs_interrupt = @async nothing
    tsk_addrmprocs_tic = time()

    initializing_pids = Set{Int}()
    bad_pids = Set{Int}()
    wrkrs = Dict{Int, Union{Distributed.LocalProcess, Distributed.Worker}}()

    is_tasks_done_message_sent = false
    is_reduce_done_message_sent = false
    is_grace_period = false

    loop_log_cache = Vector{String}()
    loop_log_timeout = parse(Float32, get(ENV, "JULIA_SCHEDULERS_LOOP_LOG_TIMEOUT", "300"))
    loop_log_cache_lock = ReentrantLock()
    loop_tic = time()

    # async tasks to show log messages if the loop is stuck for more than loop_log_timeout seconds
    timer_loop_log = Timer(loop_log_timeout; interval=loop_log_timeout) do _
        lock(loop_log_cache_lock)
        try
            loop_iteration_elapsed_time = time() - loop_tic
            if loop_iteration_elapsed_time > loop_log_timeout
                @debug "triggered elastic loop logging due to timeout indicating that the loop is stuck, loop_iteration_elapsed_time=$loop_iteration_elapsed_time, loop_log_timeout=$loop_log_timeout"
                for msg in loop_log_cache
                    @debug msg
                end
            end
        catch e
            @warn "caught error in loop timeout logging"
            logerror(e, Logging.Debug)
        finally
            unlock(loop_log_cache_lock)
        end
    end

    while true
        # initializing cache of log messages that are only shown if the loop is stuck for more than loop_log_timeout seconds
        lock(loop_log_cache_lock)
        try
            loop_tic = time()
            empty!(loop_log_cache)
        catch e
            @warn "caught error in loop iteration"
            logerror(e, Logging.Debug)
        finally
            unlock(loop_log_cache_lock)
        end

        push!(loop_log_cache, "checking for interrupt=$(eloop.interrupted), error=$(eloop.errored)")
        yield()
        if eloop.interrupted
            put!(eloop.pid_channel_map_add, -1)
            if isopen(eloop.pid_channel_reduce_add)
                put!(eloop.pid_channel_reduce_add, -1)
            end
            if eloop.errored
                error("")
            end
            break
        end

        push!(loop_log_cache, "check for setting grace period timestamp, length(eloop.tsk_pool_done)=$(length(eloop.tsk_pool_done)), eloop.tsk_count=$(eloop.tsk_count), eloop.skip_tsk_tol_ratio=$(eloop.skip_tsk_tol_ratio), lhs=$(length(eloop.tsk_pool_done) / eloop.tsk_count), rhs=$(1 - eloop.skip_tsk_tol_ratio)), is_grace_period=$is_grace_period")
        # once we complete 100*eloop.skip_tsk_tol_ratio percent of the tasks, we enter a grace period where we timeout tasks that reach the end of the grace period.
        if (length(eloop.tsk_pool_done) / eloop.tsk_count > (1 - eloop.skip_tsk_tol_ratio)) && !is_grace_period
            eloop.grace_period_start_time = time()
            @debug "entering grace period, setting eloop.grace_period_start_time=$(isinf(eloop.grace_period_start_time) ? "Inf" : unix2datetime(eloop.grace_period_start_time))"
            is_grace_period = true
        end
        # Once closed, the window stays closed, and close_grace_window! runs on every later pass:
        #   * grace_closed may have been set by a running task (remotecall_func_wait_timeout), and
        #     grace_window_closed can turn false again as the average task time grows;
        #   * a task that fails after the window closed is put back in tsk_pool_todo, and since no
        #     task starts once the window is closed, it is skipped here or the map would never finish.
        if is_grace_period && (eloop.grace_closed || grace_window_closed(eloop))
            close_grace_window!(eloop)
        end
        is_tasks_done = length(eloop.tsk_pool_done) == eloop.tsk_count
        is_more_tasks = length(eloop.tsk_pool_todo) > 0
        is_reduce_active = reduce_checkpoints_is_dirty(eloop) || length(eloop.reduce_checkpoints) > 1 || length(eloop.checkpoints) > 0 || is_partial_reduction_due(eloop)

        push!(loop_log_cache, "check for complete tasks when the number of completed tasks ($(length(eloop.tsk_pool_done))) equals the total number of tasks ($(eloop.tsk_count)))")
        yield()
        if is_tasks_done && !is_tasks_done_message_sent
            put!(eloop.pid_channel_map_add, -1)
            is_tasks_done_message_sent = true
        end

        push!(loop_log_cache, "check for complete reduction when tasks are done ($is_tasks_done) and reduce is not active ($(!is_reduce_active)), and there are no more checkpoints: ($(length(eloop.reduce_checkpoints)) pending, $(length(eloop.checkpoints)) active, $(length(filter(v->v, collect(values(eloop.reduce_checkpoints_is_dirty))))) dirty)")
        if is_tasks_done && !is_reduce_active
            @debug "elastic loop, check for open reduce channel, and if the reduce done message is already sent, isopen(eloop.pid_channel_reduce_add)=$(isopen(eloop.pid_channel_reduce_add)), is_reduce_done_message_sent=$is_reduce_done_message_sent"
            if isopen(eloop.pid_channel_reduce_add) && !is_reduce_done_message_sent
                @debug "elastic loop, putting -1 onto pid_channel_reduce_add, length(eloop.pid_channel_reduce_add.data)=$(length(eloop.pid_channel_reduce_add.data)))"
                put!(eloop.pid_channel_reduce_add, -1)
                @debug "elastic loop, done putting -1 onto pid_channel_reduce_add"
                is_reduce_done_message_sent = true

                @debug "recording reduced tasks"
                for tsk in eloop.tsk_pool_done
                    if tsk ∉ eloop.tsk_pool_reduced
                        journal_stop!(journal, journal_task_callback; stage="reduced", tsk, pid=0, fault=false)
                    end
                end
                eloop.tsk_pool_reduced = copy(eloop.tsk_pool_done)
            end
        end

        push!(loop_log_cache, "check for complete/failed tsk_map")
        yield()
        if istaskdone(tsk_map)
            @debug "map task done"
            isopen(eloop.pid_channel_map_add) && close(eloop.pid_channel_map_add)
            isopen(eloop.pid_channel_map_remove) && close(eloop.pid_channel_map_remove)
            if istaskfailed(tsk_map)
                @error "map task failed"
                if !istaskdone(tsk_reduce)
                    @async Base.throwto(tsk_reduce, InterruptException())
                end
                try
                    fetch(tsk_map)
                catch e
                    @warn "failed tsk_map"
                    logerror(e, Logging.Debug)
                end
                break
            end
        end

        push!(loop_log_cache, "check for failed reduce_map")
        if istaskfailed(tsk_reduce)
            @error "reduce task failed"
            if !istaskdone(tsk_map)
                @async Base.throwto(tsk_map, InterruptException())
            end
            fetch(tsk_reduce)
            break
        end

        push!(loop_log_cache, "check for complete map and reduce tasks, map: $(istaskdone(tsk_map)), reduce: $(istaskdone(tsk_reduce))")
        yield()
        if istaskdone(tsk_map) && istaskdone(tsk_reduce)
            isopen(eloop.pid_channel_reduce_add) && close(eloop.pid_channel_reduce_add)
            isopen(eloop.pid_channel_reduce_remove) && close(eloop.pid_channel_reduce_remove)
            break
        end

        local _epmap_nworkers,_epmap_minworkers,_epmap_maxworkers,_epmap_maxreduceworkers
        evaluated_at = time_ns()
        try
            _epmap_nworkers,_epmap_minworkers,_epmap_maxworkers,_epmap_maxreduceworkers = eloop.epmap_nworkers(),eloop.epmap_minworkers(),eloop.epmap_maxworkers(),eloop.epmap_maxreduceworkers()
        catch e
            @warn "problem in Schedulers.jl elastic loop when getting nworkers,minworkers,maxworkers,maxreduceworkers"
            logerror(e, Logging.Debug)
            continue
        end

        if _epmap_minworkers > _epmap_maxworkers
            @warn "epmap_minworkers > epmap_maxworkers, setting epmap_minworkers to epmap_maxworkers"
            _epmap_minworkers = _epmap_maxworkers
        end

        uninitialized_pids = filter(pid->(pid ∉ initializing_pids && pid ∉ eloop.initialized_pids && pid ∉ bad_pids && pid ∉ eloop.removed_pids), workers())

        for uninitialized_pid in uninitialized_pids
            if !haskey(Distributed.map_pid_wrkr, uninitialized_pid)
                @warn "worker with pid=$uninitialized_pid is not registered"
            elseif !has_joined(uninitialized_pid)
                push!(loop_log_cache, "waiting for $uninitialized_pid to join the cluster before initializing it")
            else
                wrkrs[uninitialized_pid] = Distributed.map_pid_wrkr[uninitialized_pid]
                push!(initializing_pids, uninitialized_pid)
                @async try
                    push!(loop_log_cache, "initializing failure count on $uninitialized_pid")
                    yield()
                    eloop.pid_failures[uninitialized_pid] = 0
                    push!(loop_log_cache, "loading modules on $uninitialized_pid")
                    yield()
                    load_modules_on_new_workers(uninitialized_pid)
                    push!(loop_log_cache, "loading functions on $uninitialized_pid")
                    yield()
                    load_functions_on_new_workers(uninitialized_pid)
                    push!(loop_log_cache, "calling init on new $uninitialized_pid")
                    yield()
                    eloop.epmap_init(uninitialized_pid)
                    push!(loop_log_cache, "done loading functions modules, and calling init on $uninitialized_pid")
                    yield()
                    _pid_up_timestamp[uninitialized_pid] = time()
                    push!(eloop.initialized_pids, uninitialized_pid)
                    pop!(initializing_pids, uninitialized_pid)
                catch e
                    @warn "problem initializing $uninitialized_pid, removing $uninitialized_pid from cluster."
                    logerror(e, Logging.Debug)
                    uninitialized_pid ∈ eloop.initialized_pids && pop!(eloop.initialized_pids, uninitialized_pid)
                    uninitialized_pid ∈ initializing_pids && pop!(initializing_pids, uninitialized_pid)
                    haskey(eloop.pid_failures, uninitialized_pid) && pop!(eloop.pid_failures, uninitialized_pid)
                    push!(bad_pids, uninitialized_pid)
                    push!(eloop.removed_pids, uninitialized_pid)
                end
            end
        end

        eloop.reclaimed_pids = reclaimed_pids(eloop)
        #=
        A worker that is removed stays in `workers()` until rmprocs gets to it, which can take a while: rmprocs waits for
        Distributed's lock, which is held while workers join.  So a worker that is removed, or will be, is not free,
        even after it leaves `bad_pids`.
        =#
        free_pids = filter(pid->(pid ∈ eloop.initialized_pids && pid ∉ eloop.used_pids_map && pid ∉ eloop.used_pids_reduce && pid ∉ bad_pids && pid ∉ eloop.removed_pids && !retiring(eloop, pid)), workers())

        push!(loop_log_cache, "workers()=$(workers()), free_pids=$free_pids, used_pids_map=$(eloop.used_pids_map), used_pids_reduce=$(eloop.used_pids_reduce), bad_pids=$bad_pids, initialized_pids=$(eloop.initialized_pids)")
        push!(loop_log_cache, "channel lengths: map_add=$(eloop.pid_channel_map_add.n_avail_items), map_remove=$(eloop.pid_channel_map_remove.n_avail_items), reduce_add=$(eloop.pid_channel_reduce_add.n_avail_items), reduce_remove=$(eloop.pid_channel_reduce_remove.n_avail_items)")
        yield()

        push!(loop_log_cache, "checking for reduction trigger")
        reduce_trigger(eloop, journal, journal_task_callback, loop_log_cache)
        push!(loop_log_cache, "trigger=$(eloop.is_reduce_triggered)")

        for free_pid in free_pids
            if eloop.is_reduce_triggered && !(eloop.checkpoints_are_flushed) && length(eloop.checkpoints) == 0
                eloop.reduce_checkpoints_snapshot = copy(eloop.reduce_checkpoints)
                eloop.checkpoints_are_flushed = true
            end

            is_waiting_on_flush = eloop.is_reduce_triggered && !(eloop.checkpoints_are_flushed)
            push!(loop_log_cache, "is_reduce_triggered=$(eloop.is_reduce_triggered), checkpoints_are_flushed=$(eloop.checkpoints_are_flushed), is_waiting_on_flush=$is_waiting_on_flush, reduce_machine_count=$(length(eloop.used_pids_reduce))")

            # start reducers while more work (groups of checkpoints, copies of parts that merges need, and spare work once the
            # map is done) waits than there are free reducers (those not merging) to take it
            nfree = free_reducers(eloop)
            nwaiting = reduce_work_waiting(eloop, nfree)
            wait_for_reduced_trigger = eloop.is_reduce_triggered && nwaiting > nfree
            if is_more_tasks && !is_waiting_on_flush && !wait_for_reduced_trigger
                push!(loop_log_cache, "putting pid=$free_pid onto map channel")
                push!(eloop.used_pids_map, free_pid)
                put!(eloop.pid_channel_map_add, free_pid)
            elseif !is_waiting_on_flush && length(eloop.used_pids_reduce) < _epmap_maxreduceworkers && nwaiting > nfree
                push!(loop_log_cache, "putting pid=$free_pid onto reduce channel")
                push!(eloop.used_pids_reduce, free_pid)
                put!(eloop.pid_channel_reduce_add, free_pid)
            end
        end

        # check to see if we need to add or remove machines
        δ,n_remaining_tasks = 0,0
        try
            n_remaining_tasks = eloop.tsk_count - length(eloop.tsk_pool_done) + cld(max(length(eloop.reduce_checkpoints) - 1, 0), eloop.reduce_fanin - 1)
            δ = min(n_remaining_tasks - _epmap_nworkers, _epmap_maxworkers - _epmap_nworkers)
            # note that 1. we will only remove a machine if it is not in the 'eloop.used_pids' vector.
            # and 2. we will only remove machines if we are left with at least epmap_minworkers.
            if _epmap_nworkers + δ < _epmap_minworkers
                δ = _epmap_minworkers - _epmap_nworkers
            end
        catch e
            @warn "problem in Schedulers.jl elastic loop when computing the number of new machines to add"
            logerror(e, Logging.Debug)
        end

        if eloop.demand !== nothing
            _observe!(eloop.demand, DemandObservation(
                clamp(n_remaining_tasks, _epmap_minworkers, _epmap_maxworkers), :active, evaluated_at))
        end

        push!(loop_log_cache, "add machines when there are less than $_epmap_maxworkers, and there are less then the current task count: $n_remaining_tasks (δ=$δ, n=$_epmap_nworkers)")
        push!(loop_log_cache, "remove machine when there are more than $_epmap_minworkers, and less tasks ($n_remaining_tasks) than workers ($_epmap_nworkers), and when those workers are free (currently there are $_epmap_nworkers workers, $(length(eloop.used_pids_map)) map workers, and $(length(eloop.used_pids_reduce)) reduce workers)")

        if istaskdone(tsk_addrmprocs)
            try
                fetch(tsk_addrmprocs)
            catch e
                @warn "problem adding or removing processes"
                logerror(e, Logging.Debug)
            end

            group_rm_pids = eloop.worker_group === nothing ? nothing : retire_worker_groups!(eloop, bad_pids, δ)
            idle_reclaimed = group_rm_pids !== nothing ? Int[] : [pid for pid in eloop.reclaimed_pids
                if pid ∈ workers() && pid ∉ eloop.used_pids_map && pid ∉ eloop.used_pids_reduce]
            if group_rm_pids !== nothing && !isempty(group_rm_pids)
                push!(loop_log_cache, "retiring worker groups, calling rmprocs on $group_rm_pids")
                union!(eloop.removed_pids, group_rm_pids)
                tsk_addrmprocs_tic = time()
                tsk_addrmprocs = @async begin
                    try
                        robust_rmprocs(group_rm_pids; waitfor=addrmprocs_timeout)
                    catch
                        @warn "unable to run rmprocs on $group_rm_pids in $addrmprocs_timeout seconds."
                    end
                    for rm_pid in group_rm_pids
                        haskey(wrkrs, rm_pid) && delete!(wrkrs, rm_pid)
                    end
                end
            elseif group_rm_pids === nothing && (δ < 0 || length(bad_pids) > 0 || !isempty(idle_reclaimed))
                rm_pids = Int[]
                while !isempty(bad_pids)
                    push!(rm_pids, pop!(bad_pids))
                end
                append!(rm_pids, setdiff(idle_reclaimed, rm_pids))
                δ += length(rm_pids)
                if δ < 0
                    idle_pids = filter(pid->pid ∉ rm_pids && pid ∉ eloop.used_pids_map && pid ∉ eloop.used_pids_reduce, workers())
                    push!(rm_pids, idle_pids[1:min(-δ, length(idle_pids))]...)
                end
                union!(eloop.removed_pids, rm_pids)
                tsk_addrmprocs_tic = time()
                tsk_addrmprocs = @async begin
                    push!(loop_log_cache, "calling rmprocs on $rm_pids")
                    try
                        robust_rmprocs(rm_pids; waitfor=addrmprocs_timeout)
                    catch
                        @warn "unable to run rmprocs on $rm_pids in $addrmprocs_timeout seconds."
                    end

                    for rm_pid in rm_pids
                        haskey(wrkrs, rm_pid) && delete!(wrkrs, rm_pid)
                    end
                end
            elseif δ > 0 && eloop.demand === nothing
                try
                    push!(loop_log_cache, "adding $δ procs")
                    tsk_addrmprocs_tic = time()
                    tsk_addrmprocs = @async eloop.epmap_addprocs(δ)
                    sleep(2) # TODO: this seems needed for running with Distributed.SSHManager on a local cluster
                catch e
                    @error "problem adding new processes"
                    logerror(e, Logging.Debug)
                end
            end
        elseif time() - tsk_addrmprocs_tic > addrmprocs_timeout+10 && istaskdone(tsk_addrmprocs_interrupt)
            @warn "addprocs/rmprocs taking longer than expected, cancelling."
            tsk_addrmprocs_interrupt = @async Base.throwto(tsk_addrmprocs, InterruptException())
        end

        push!(loop_log_cache, "checking for workers sent from the map")
        yield()
        try
            while isready(eloop.pid_channel_map_remove)
                pid,isbad = take!(eloop.pid_channel_map_remove)
                push!(loop_log_cache, "map channel, received pid=$pid, making sure that it is initialized")
                yield()
                isbad && (push!(bad_pids, pid); push!(eloop.removed_pids, pid))
                push!(loop_log_cache, "map channel, $pid is initialized, removing from used_pids")
                pid ∈ eloop.used_pids_map && pop!(eloop.used_pids_map, pid)
                push!(loop_log_cache, "map channel, done removing $pid from used_pids_map, used_pids_map=$(eloop.used_pids_map)")
            end
        catch e
            @warn "problem in Schedulers.jl elastic loop when removing workers from map"
            logerror(e, Logging.Debug)
        end

        push!(loop_log_cache, "checking for workers sent from the reduce")
        yield()
        try
            while isready(eloop.pid_channel_reduce_remove)
                pid,isbad = take!(eloop.pid_channel_reduce_remove)
                push!(loop_log_cache, "reduce channel, received pid=$pid (isbad=$isbad), making sure that it is initialized")
                yield()
                isbad && (push!(bad_pids, pid); push!(eloop.removed_pids, pid))
                push!(loop_log_cache, "reduce_channel, $pid is initialized, removing from used_pids")
                pid ∈ eloop.used_pids_reduce && pop!(eloop.used_pids_reduce, pid)
                push!(loop_log_cache, "reduce channel, done removing $pid from used_pids, used_pids=$(eloop.used_pids_reduce)")
            end
        catch e
            @warn "problem in Schedulers.jl elastic loop when removing workers from reduce"
            logerror(e, Logging.Debug)
        end

        push!(loop_log_cache, "sleeping for $polling_interval seconds")
        # reducers wake the loop up when they need more workers, or return one, so that it does not wait for the next poll
        sleep_or_wakeup(eloop.wakeup, polling_interval)
    end
    @debug "exited the elastic loop"

    # interrupr the loop logging task
    close(timer_loop_log)

    @debug "cancel any pending add/rm procs task"
    while true
        istaskdone(tsk_addrmprocs) && break
        if time() - tsk_addrmprocs_tic > addrmprocs_timeout+10
            @warn "addprocs/rmprocs taking longer than expected, cancelling."
            @async Base.throwto(tsk_addrmprocs, InterruptException())
            break
        end
        sleep(polling_interval)
    end

    # ensure we are left with epmap_minworkers
    @debug "elastic loop, trimminig workers"
    try
        if eloop.worker_group !== nothing
            groups, unknown = worker_groups!(eloop.group_keys, eloop.worker_group, workers())
            rm_pids = trim_worker_groups(groups, eloop.epmap_minworkers() - length(unknown), eloop.retiring_groups)
            if !isempty(rm_pids)
                @debug "trimming worker groups" rm_pids
                robust_rmprocs(rm_pids; waitfor=addrmprocs_timeout)
            end
        else
            _workers = workers()
            if 1 ∈ _workers
                popfirst!(_workers)
            end
            n = length(_workers) - eloop.epmap_minworkers()
            if n > 0
                @debug "trimming $n workers"
                tsk_addrmprocs_tic = time()
                tsk_addrmprocs = robust_rmprocs(workers()[1:n]; waitfor=addrmprocs_timeout)
                @debug "done trimming $n workers"
            end
        end
    catch e
        @warn "problem trimming workers after map-reduce"
        logerror(e, Logging.Debug)
    end
    @debug "elastic loop, done trimming workers"

    nothing
end

# Run the elastic loop with its demand feed attached; publish how it ended, however it ends.
function with_demand(f::Function, eloop::ElasticLoop, tasks_failed::Function)
    feed = eloop.demand
    feed === nothing && return f()
    _attach!(feed)
    finished = false
    try
        result = f()
        finished = !(eloop.errored || eloop.interrupted || tasks_failed())
        result
    finally
        _detach!(feed, DemandObservation(count(!=(1), workers()),
            finished ? :idle : :stopping, time_ns()))
    end
end

default_reducer!(x, y) = (x .+= y; nothing)

mutable struct SchedulerOptions{C}
    retries::Int
    maxerrors::Int
    timeout_multiplier::Float64
    timeout_function_multiplier::Float64
    null_tsk_runtime_threshold::Float64
    skip_tsk_tol_ratio::Float64
    grace_period_ratio::Float64
    skip_tasks_that_timeout::Bool
    minworkers::Function
    maxworkers::Function
    maxreduceworkers::Function
    nworkers::Function
    usemaster::Bool
    quantum::Function
    addprocs::Function
    init::Function
    preempt_channel_future::Function
    checkpoint_task::Function
    restart_task::Function
    reporttasks::Bool
    keepcheckpoints::Bool
    journalfile::String
    journal_init_callback::Function
    journal_task_callback::Function
    # reduce specific:
    reducer!::Function
    zeros::Function
    scratch::Vector{C}
    id::String
    epmapreduce_fetch::Function
    save_checkpoint::Function
    load_checkpoint::Function
    rm_checkpoint::Function
    reduce_trigger::Function
    save_partial_reduction::Function
    gethostname::Function
    worker_group::Union{Nothing,Function}
    demand::Union{Nothing,DemandFeed}
    reclaim::Union{Nothing,Function}
    # streaming reduction:
    reduce_streaming::Bool
    reduce_fanin::Int
    reduce_chunkbytes::Int
    reduce_depth::Int
    reducer_chunk!::Union{Function,Nothing}
    reduce_partbytes::Int
    reduce_partcopies::Int
    reduce_resplit::Bool
end

function SchedulerOptions(;
        retries = 0,
        maxerrors = typemax(Int),
        timeout_multiplier = 5,
        timeout_function_multiplier = 5,
        null_tsk_runtime_threshold = 0.,
        skip_tsk_tol_ratio = 0,
        grace_period_ratio = 0,
        skip_tasks_that_timeout = false,
        minworkers = Distributed.nworkers,
        maxworkers = Distributed.nworkers,
        maxreduceworkers = typemax(Int),
        nworkers = ()->Distributed.nprocs()-1,
        usemaster = false,
        quantum = nothing,
        addprocs = Distributed.addprocs,
        init = epmap_default_init,
        preempt_channel_future = epmap_default_preempt_channel_future,
        checkpoint_task = epmap_default_checkpoint_task,
        restart_task = epmap_default_restart_task,
        reporttasks = true,
        keepcheckpoints = false,
        journalfile = "",
        journal_init_callback = tsks->nothing,
        journal_task_callback = tsk->nothing,
        # reduce specific
        reducer!::Function = default_reducer!,
        zeros = ()->nothing,
        scratch = ["/scratch"],
        id = randstring(6),
        epmapreduce_fetch = fetch,
        save_checkpoint = default_save_checkpoint,
        load_checkpoint = default_load_checkpoint,
        rm_checkpoint = default_rm_checkpoint,
        reduce_trigger = channel->nothing,
        save_partial_reduction = checkpoint->nothing,
        gethostname = gethostname,
        worker_group = nothing,
        demand = nothing,
        reclaim = nothing,
        # streaming reduction
        reduce_streaming = false,
        reduce_fanin = 2,
        reduce_chunkbytes = 64*2^20,
        reduce_depth = 4,
        reducer_chunk! = nothing,
        reduce_partbytes = typemax(Int),
        reduce_partcopies = 1,
        reduce_resplit = false)
    quantum === nothing || @warn "SchedulerOptions: `quantum` is deprecated and ignored; the elastic loop asks for its whole shortfall, up to `maxworkers`, and the cluster manager paces provisioning" maxlog=1
    reduce_fanin >= 2 || throw(ArgumentError("reduce_fanin must be at least 2, got $reduce_fanin"))
    reduce_chunkbytes >= 1 || throw(ArgumentError("reduce_chunkbytes must be positive, got $reduce_chunkbytes"))
    reduce_depth >= 1 || throw(ArgumentError("reduce_depth must be positive, got $reduce_depth"))
    reduce_partbytes >= 1 || throw(ArgumentError("reduce_partbytes must be positive, got $reduce_partbytes"))
    reduce_partcopies >= 1 || throw(ArgumentError("reduce_partcopies must be positive, got $reduce_partcopies"))
    SchedulerOptions(
        retries,
        maxerrors,
        Float64(timeout_multiplier),
        Float64(timeout_function_multiplier),
        Float64(null_tsk_runtime_threshold),
        Float64(skip_tsk_tol_ratio),
        Float64(grace_period_ratio),
        skip_tasks_that_timeout,
        isa(minworkers, Function) ? minworkers : ()->minworkers,
        isa(maxworkers, Function) ? maxworkers : ()->maxworkers,
        isa(maxreduceworkers, Function) ? maxreduceworkers : ()->maxreduceworkers,
        nworkers,
        usemaster,
        isa(quantum, Function) ? quantum : ()->quantum,
        addprocs,
        init,
        preempt_channel_future,
        checkpoint_task,
        restart_task,
        reporttasks,
        keepcheckpoints,
        journalfile,
        journal_init_callback,
        journal_task_callback,
        reducer!,
        zeros,
        isa(scratch, AbstractArray) ? scratch : [scratch],
        id,
        epmapreduce_fetch,
        save_checkpoint,
        load_checkpoint,
        rm_checkpoint,
        reduce_trigger,
        save_partial_reduction,
        gethostname,
        worker_group,
        demand,
        reclaim,
        reduce_streaming,
        reduce_fanin,
        reduce_chunkbytes,
        reduce_depth,
        reducer_chunk!,
        reduce_partbytes,
        reduce_partcopies,
        reduce_resplit)
end

function Base.copy(options::SchedulerOptions)
    SchedulerOptions(
        options.retries,
        options.maxerrors,
        options.timeout_multiplier,
        options.timeout_function_multiplier,
        options.null_tsk_runtime_threshold,
        options.skip_tsk_tol_ratio,
        options.grace_period_ratio,
        options.skip_tasks_that_timeout,
        options.minworkers,
        options.maxworkers,
        options.maxreduceworkers,
        options.nworkers,
        options.usemaster,
        options.quantum,
        options.addprocs,
        options.init,
        options.preempt_channel_future,
        options.checkpoint_task,
        options.restart_task,
        options.reporttasks,
        options.keepcheckpoints,
        options.journalfile,
        options.journal_init_callback,
        options.journal_task_callback,
        options.reducer!,
        options.zeros,
        copy(options.scratch),
        options.id,
        options.epmapreduce_fetch,
        options.save_checkpoint,
        options.load_checkpoint,
        options.rm_checkpoint,
        options.reduce_trigger,
        options.save_partial_reduction,
        options.gethostname,
        options.worker_group,
        options.demand,
        options.reclaim,
        options.reduce_streaming,
        options.reduce_fanin,
        options.reduce_chunkbytes,
        options.reduce_depth,
        options.reducer_chunk!,
        options.reduce_partbytes,
        options.reduce_partcopies,
        options.reduce_resplit)
end

"""
    epmap([options,] f, tasks, args...; kwargs...)

where `f` is the map function, and `tasks` is an iterable collection of tasks.  The function `f`
takes the positional arguments `args`, and the keyword arguments `kwargs`.  `epmap` is parameterized
using `options::SchedulerOptions` and can be built using `options=SchedulerOptions(;epmap_kwargs...)`
and `pmap_kwargs` are as follows.

## epmap_kwargs
* `retries=0` number of times to retry a task on a given machine before removing that machine from the cluster
* `maxerrors=typemax(Int)` the maximum number of errors before we give-up and exit
* `timeout_multiplier=5` if any (miscellaneous) task takes `timeout_multiplier` longer than the median (miscellaneous) task time, then abort that task
* `timeout_function_multiplier=5` if any (actual) task takes `timeout_function_multiplier` longer than the (robust) median (actual) task time, then abort that task
* `null_tsk_runtime_threshold=0` the maximum duration (in seconds) for a task to be considered insignificant or ‘null’ and thus not included in the timeout measurement.
* `skip_tsk_tol_ratio=0` the ratio of the total number of tasks that can be skipped
* `grace_period_ratio=0` the ratio between the "grace period" (when enough number of tasks are done) over the (robust) median task time
* `skip_tasks_that_timeout=false` skip task that exceed the timeout, or retry them on a different machine. When `true`, tasks not started when the grace period ends are skipped, and tasks still running then are timed out and skipped.
* `minworkers=Distributed.nworkers` method (or value) giving the minimum number of workers to elastically shrink to
* `maxworkers=Distributed.nworkers` method (or value) giving the maximum number of workers to elastically expand to
* `usemaster=false` assign tasks to the master process?
* `nworkers=Distributed.nworkers` the number of machines currently provisioned for work[1]
* `quantum` deprecated and ignored: the loop asks for its whole shortfall, up to `maxworkers`
* `addprocs=n->Distributed.addprocs(n)` method for adding n processes (will depend on the cluster manager being used)
* `init=pid->nothing` after starting a worker, this method is run on that worker.
* `preempt_channel_future=pid->nothing` method for retrieving a `Future` that hold a `Channel` through which preemption events are communicated[2].
* `checkpont_task=tsk->nothing` method that will be run if a preemption event is communicated.
* `restart_task=tsk->nothing` method that will be run at the start of a task, and can be used for partially completed tasks that have checkpoint information.
* `reporttasks=true` log task assignment
* `journal_init_callback=tsks->nothing` additional method when initializing the journal
* `journal_task_callback=tsk->nothing` additional method when journaling a task
* `worker_group=nothing` optional `pid->key` mapping; pids with the same key (for example, processes on one VM) are retired together, only once all are idle. A pid that fails is removed on its own; the rest of its group keeps working. Return `nothing` while a pid's group is unknown.
* `demand=nothing` optional [`DemandFeed`](@ref): publish the loop's demand to a resource manager, which admits growth, instead of calling `addprocs`
* `reclaim=nothing` optional method returning the pids the resource manager wants back; they get no new work and are removed once idle (with `worker_group`, their whole group)
# GXTODO: add doc
## Notes
[1] The number of machines provisioned may be greater than the number of workers in the cluster since with
some cluster managers, there may be a delay between the provisioining of a machine, and when it is added to the
Julia cluster.
[2] For example, on Azure Cloud a SPOT instance will be pre-emptied if someone is willing to pay more for it
"""
function epmap(options::SchedulerOptions, f::Function, tasks, args...; kwargs...)
    eloop = ElasticLoop(Nothing, tasks, options; isreduce=false)
    journal = journal_init(tasks, options.journal_init_callback; reduce=false)

    tsk_map = @async epmap_map(options, f, tasks, eloop, journal, args...; kwargs...)
    with_demand(eloop, () -> istaskfailed(tsk_map)) do
        loop(eloop, journal, options.journal_task_callback, tsk_map, @async nothing)
    end
    fetch(tsk_map)
end

function epmap_map(options::SchedulerOptions, f::Function, tasks, eloop::ElasticLoop, journal, args...; kwargs...)
    tsk_times = eloop.tsk_times

    # work loop
    @sync while true
        eloop.interrupted && break
        pid = take!(eloop.pid_channel_map_add)

        @debug "pid=$pid"
        pid == -1 && break # pid=-1 is put onto the channel in the above elastic_loop when tsk_pool_done is full.

        hostname = ""

        local preempt_channel_future
        try
            preempt_channel_future = options.preempt_channel_future(pid)
        catch
            @warn "failed to retrieve preempt_channel_future.  checkpoint/restart functionality disabled."
            preempt_channel_future = nothing
        end

        @async try
            while true
                @debug "map task loop exit condition" pid length(eloop.tsk_pool_todo) eloop.interrupted
                # a worker with nothing left to do leaves before it is looked up
                if length(eloop.tsk_pool_todo) == 0 || eloop.grace_closed || eloop.interrupted || retiring(eloop, pid)
                    @debug "putting $pid onto map_remove channel"
                    put!(eloop.pid_channel_map_remove, (pid,false))
                    break
                end

                if hostname == ""
                    local _hostname
                    try
                        _hostname = map_hostname(()->isempty(eloop.tsk_pool_todo) || eloop.grace_closed || eloop.interrupted || retiring(eloop, pid), options, pid)
                    catch e
                        @warn "unable to determine hostname for pid=$pid within 60 seconds"
                        logerror(e, Logging.Debug)
                        put!(eloop.pid_channel_map_remove, (pid, true))
                        break
                    end
                    # the lookup stops once there is nothing left for the worker to do, and the tasks left can change while it runs
                    _hostname === nothing || (hostname = _hostname)
                    continue
                end
                isempty(eloop.tsk_pool_todo) && (yield(); continue)

                local tsk
                local n_tasks_remaining
                try
                    tsk = popfirst!(eloop.tsk_pool_todo)
                    n_tasks_remaining = length(eloop.tsk_pool_todo)
                catch
                    # just in case another task does popfirst! before us (unlikely)
                    yield()
                    continue
                end

                try
                    options.reporttasks && @info "running task $tsk on process $pid ($hostname); $(nworkers()) julia workers total; $(options.nworkers()) provisioned workers total; $n_tasks_remaining tasks left in task-pool."
                    yield()
                    journal_start!(journal, options.journal_task_callback; stage="tasks", tsk, pid, hostname)
                    remotecall_func_wait_timeout(tsk_times, eloop, options, preempt_channel_future, options.checkpoint_task, options.restart_task, tsk, f, pid, tsk, args...; kwargs...)
                    journal_stop!(journal, options.journal_task_callback; stage="tasks", tsk, pid, fault=false)
                    push!(eloop.tsk_pool_done, tsk)
                    @debug "...pid=$pid,tsk=$tsk,nworkers()=$(nworkers()),options.nworkers()=$(options.nworkers()), tsk_pool_todo=$(eloop.tsk_pool_todo), tsk_pool_done=$(eloop.tsk_pool_done) -!"
                    yield()
                catch e
                    @warn "caught an exception, there have been $(eloop.pid_failures[pid]) failure(s) on process $pid ($hostname)..."
                    journal_stop!(journal, options.journal_task_callback; stage="tasks", tsk, pid, fault=true)
                    if isa(e, TimeoutException) && options.skip_tasks_that_timeout
                        @warn "skipping task '$tsk' that timed out"
                        push!(eloop.tsk_pool_done, tsk)
                        push!(eloop.tsk_pool_timed_out, tsk)
                    else
                        push!(eloop.tsk_pool_todo, tsk)
                    end
                    r = handle_exception(e, pid, hostname, eloop.pid_failures, options.maxerrors, options.retries)
                    if r.do_break || r.do_interrupt
                        put!(eloop.pid_channel_map_remove, (pid,r.bad_pid))
                    end
                    eloop.interrupted = r.do_interrupt
                    eloop.errored = r.do_error
                    r.do_break && break
                end
            end
        catch e
            @warn "uncaught exception in worker loop for pid=$pid"
            logerror(e, Logging.Debug)
            @debug "putting $pid onto remove channel"
            isopen(eloop.pid_channel_map_remove) && put!(eloop.pid_channel_map_remove, (pid,true))
            @debug "done putting $pid onto remove channel"
        end
    end
    @debug "exiting the map loop"

    journal_final(journal)

    journal, eloop.tsk_pool_timed_out
end

epmap(f::Function, tasks, args...; kwargs...) = epmap(SchedulerOptions(), f, tasks, args..., kwargs...)

"""
    epmapreduce!(result, [options], f, tasks, args...; kwargs...) -> result

where `f` is the map function, and `tasks` are an iterable set of tasks to map over.  The
positional arguments `args` and the named arguments `kwargs` are passed to `f` which has
the method signature: `f(localresult, f, task, args; kwargs...)`.  `localresult` is
the associated partial reduction contribution to `result`.  `epmapreduce!` is parameterized
by `options::SchedulerOptions` and can be built using `options=SchedulerOptions(;epmap_kwargs...)`
and `epmap_kwargs` are as follows.

## epmap_kwargs
* `reducer! = default_reducer!` the method used to reduce the result. The default is `(x,y)->(x .+= y)`.  Not used when `reduce_streaming=true`[7]
* `save_checkpoint = default_save_checkpoint` the method used to save checkpoints[1]
* `load_checkpoint = default_load_checkpoint` the method used to load a checkpoint[2]
* `zeros = ()->zeros(eltype(result), size(result))` the method used to initialize partial reductions, called on a worker once it has a task
* `retries=0` number of times to retry a task on a given machine before removing that machine from the cluster
* `maxerrors=Inf` the maximum number of errors before we give-up and exit
* `timeout_multiplier=5` if any (miscellaneous) task takes `timeout_multiplier` longer than the median (miscellaneous) task time, and longer than a minute, then abort that task
* `timeout_function_multiplier=5` if any (actual) task takes `timeout_function_multiplier` longer than the (robust) median (actual) task time, then abort that task; initializing the partial reduction of a worker (`zeros`, or loading its last checkpoint) is not part of the time of a task: it times out like saving a checkpoint, but not in less than a minute
* `null_tsk_runtime_threshold=0` the maximum duration (in seconds) for a task to be considered insignificant or ‘null’ and thus not included in the timeout measurement.
* `skip_tsk_tol_ratio=0` the ratio of the total number of tasks that can be skipped
* `grace_period_ratio=0` the ratio between the "grace period" (when enough number of tasks are done) over the (robust) median task time
* `skip_tasks_that_timeout=false` skip task that exceed the timeout, or retry them on a different machine. When `true`, tasks not started when the grace period ends are skipped, and tasks still running then are timed out and skipped.
* `minworkers=nworkers` method giving the minimum number of workers to elastically shrink to
* `maxworkers=nworkers` method giving the maximum number of workers to elastically expand to
* `maxreduceworkers=typemax(Int)` maximum number of workers that can be used for the reduction step[3]
* `usemaster=false` assign tasks to the master process?
* `nworkers=nworkers` the number of machines currently provisioned for work[4]
* `quantum` deprecated and ignored: the loop asks for its whole shortfall, up to `maxworkers`
* `addprocs=n->addprocs(n)` method for adding n processes (will depend on the cluster manager being used)
* `init=pid->nothing` after starting a worker, this method is run on that worker.
* `preempt_channel_future=pid->nothing` method for retrieving a `Future` that hold a `Channel` through which preemption events are communicated.
* `checkpont_task=tsk->nothing` method that will be run if a preemption event is communicated.
* `restart_task=tsk->nothing` method that will be run at the start of a task, and can be used for partially completed tasks that have checkpoint information.
* `scratch=["/scratch"]` storage location accessible to all cluster machines (e.g NFS, Azure blobstore,...)[5]
* `reporttasks=true` log task assignment
* `journalfile=""` write a journal showing what was computed where to a json file
* `journal_init_callback=tsks->nothing` additional method when initializing the journal
* `journal_task_callback=tsk->nothing` additional method when journaling a task
* `id=randstring(6)` identifier used for the scratch files
* `reduce_trigger=eloop->nothing` condition for triggering a reduction prior to the completion of the map
* `save_partial_reduction=x->nothing` method for saving a partial reduction triggered by `reduce_trigger`
* `worker_group=nothing` optional `pid->key` mapping; pids with the same key are retired together, only once all are idle; a pid that fails is removed on its own
* `demand=nothing` optional [`DemandFeed`](@ref): publish the loop's demand to a resource manager, which admits growth, instead of calling `addprocs`
* `reclaim=nothing` optional method returning the pids the resource manager wants back; they get no new work and are removed once idle (with `worker_group`, their whole group)
* `reduce_streaming=false` stream the reduction: merge up to `reduce_fanin` checkpoints at a time, reading them concurrently, chunk by chunk, and writing each merged chunk as soon as it is ready[6]
* `reduce_fanin=2` number of checkpoints merged at a time when `reduce_streaming=true`; only a last merge, once no more checkpoints can arrive, takes fewer
* `reduce_chunkbytes=64*2^20` chunk size in bytes when `reduce_streaming=true`
* `reduce_depth=4` number of chunks read at once, and of merged chunks written at once, in each merge when `reduce_streaming=true`
* `reducer_chunk! = (x,y)->(x .+= y)` the element-wise reduction applied to chunks when `reduce_streaming=true`[7]
* `reduce_partbytes=typemax(Int)` when `reduce_streaming=true`, the smallest part of a merge, in bytes of the merged checkpoint, that a worker runs: when workers are idle, for example at the end of the reduction, a merge is split into parts of at least this size, which idle workers run at once[8].  The default never splits a merge.
* `reduce_partcopies=1` when merges are split (`reduce_partbytes`), the number of copies of each part that run, on different workers: the first copy of a part to finish is kept, and the other copies are stopped.  Copies past the first only run on workers that would otherwise be idle, once the map is done[9]
* `reduce_resplit=false` when merges are split (`reduce_partbytes`), also split a merge that already runs whole, once the map is done and workers are idle, and run its parts alongside it: whichever finishes first is kept[9]
## Notes
[1] The signature is `my_save_checkpoint(checkpoint_file, x)` where `checkpoint_file` is the file that will be
written to, and `x` is the data that will be written.
[2] The signature is `my_load_checkpoint(checkpoint_file)` where `checkpoint_file` is the file that
data will be loaded from.
[3] This works as a client side throttle for the reduction step and is useful when there are both a large number of workers and a large amount of data.
[4] The number of machines provisioined may be greater than the number of workers in the cluster since with
some cluster managers, there may be a delay between the provisioining of a machine, and when it is added to the
Julia cluster.
[5] If more than one scratch location is selected, then check-point files will be distributed across those locations.
This can be useful if you are, for example, constrained by cloud storage through-put limits.
[6] A streaming checkpoint holds the raw bytes of the arrays of the result (see `Schedulers.checkpoint_arrays`), so
`save_checkpoint` and `load_checkpoint` are not used.  A merge holds about `(reduce_fanin+1)*reduce_depth*reduce_chunkbytes`
bytes, and runs up to `(reduce_fanin+1)*reduce_depth` reads and writes at once on the threads of the worker, so start
the workers with at least that many threads.  The scratch storage must implement the streaming interface (see
`Schedulers.checkpoint_read!`): local paths do, and so do Azure blobs when AzStorage (2.10 or later) is loaded.
[7] `reducer_chunk!(x, y)` reduces `y` into `x`, two vectors holding the same elements of one of the arrays of
the result.  It must be element-wise, and consistent with `reducer!`.  A streaming reduction calls `reducer_chunk!`
instead of `reducer!`, so when a custom `reducer!` is given, `reducer_chunk!` must be given too, or `epmapreduce!`
throws an `ArgumentError`.  It is called from several threads at once, so it must not modify shared state.
[8] A merge is split into as many parts as there are idle workers, after the work that already waits for workers,
and never while map tasks are left, so that merges are only split when workers would otherwise be idle.  Each part
reduces a contiguous range of chunks, and writes them to the merged checkpoint, which the master commits once all
parts are done; if a part fails, and no other copy of it is left, the merge is done again.  With split merges, up to
`maxreduceworkers` workers read and write the scratch storage at once, so set `maxreduceworkers` to bound that load.
[9] Copies of a part, and the parts of a merge that runs whole and its whole run, race each other: once every part has
a copy that finished (a whole run covers every part), the master commits the chunks of those copies, and stops the
other copies.  Copies only take workers that nothing else needs, within `maxreduceworkers`.  A merge that runs whole
is split only if what is left of it is expected to take more than twice as long as a part.  Azure blobs keep the
chunks of each copy apart until the commit; local paths keep one copy of each chunk, which copies overwrite with the
same bytes, so `reducer_chunk!` must give the same bytes for the same inputs.

# Examples
## Example 1
With the assumption that `/scratch` is accessible from all workers:
```
using Distributed
addprocs(2)
@everywhere using Distributed, Schedulers
@everywhere f(x, tsk) = x .+= tsk; nothing)
result,tsks = epmapreduce!(zeros(Float32,10), f, 1:100)
rmprocs(workers())
```

## Example 2
Using Azure blob storage:
```
using Distributed, AzStorage
container = AzContainer("scratch"; storageaccount="mystorageaccount")
mkpath(container)
addprocs(2)
@everywhere using Distributed, Schedulers
@everywhere f(x, tsk) = (x .+= tsk; nothing)
result,tsks = epmapreduce!(zeros(Float32,10), SchedulerOptions(;scratch=container), f, 1:100)
rmprocs(workers())
```

## Example 3
With a reduce trigger every 10 minutes:
```
function my_reduce_trigger(eloop, tic)
    if time() - tic[] > 600
        trigger_reduction!(eloop)
        tic[] = time()
    end
end

my_save(r, filename) = write(filename, r)

tic = Ref(time())
addprocs(2)
@everywhere f(x, tsk) = (x .+= tsk; nothing)
@everywhere using Distributed, Schedulers
result,tsks = epmapreduce!(zeros(Float32,10), SchedulerOptions(;reduce_trigger=eloop->my_reduce_trigger(eloop, tic), save_partial_reduction=r->my_save(r, "partial.bin"), f, 1:100)
```
Note that the methods `complete_tasks`, `pending_tasks`, `reduced_tasks`, and `total_tasks` can be useful when designing the `reduce_trigger` method.
"""
function epmapreduce!(result::T, options::SchedulerOptions, f::Function, tasks, args...; kwargs...) where {T}
    options_init = copy(options)

    local epmap_eloop
    try
        for scratch in options.scratch
            isdir(scratch) || mkpath(scratch)
        end

        if options.zeros() === nothing
            _et = eltype(result)
            _sz = size(result)
            options.zeros = ()->zeros(_et, _sz)::T
        end

        # fail before mapping if the result can not be stored as a streaming checkpoint, or if a custom reducer! would be ignored
        options.reduce_streaming && checkpoint_layout(result)
        check_streaming_reducer(options)
        if options.reducer_chunk! === nothing
            options.reducer_chunk! = default_reducer_chunk!
        end

        epmap_journal = journal_init(tasks, options.journal_init_callback; reduce=true)

        epmap_eloop = ElasticLoop(typeof(next_checkpoint(options.id, options.scratch)), tasks, options; isreduce=true)
        if options.reduce_streaming
            epmap_eloop.load_partial_reduction = checkpoint->load_checkpoint_streaming(options.zeros, checkpoint, T, options.reduce_chunkbytes, options.reduce_depth)
        end

        tsk_map = @async epmapreduce_map(f, result, epmap_eloop, epmap_journal, options, args...; kwargs...)

        tsk_reduce = @async epmapreduce_reduce!(result, epmap_eloop, epmap_journal, options)

        @debug "waiting for tsk_loop"
        with_demand(epmap_eloop, () -> istaskfailed(tsk_map) || istaskfailed(tsk_reduce)) do
            loop(epmap_eloop, epmap_journal, options.journal_task_callback, tsk_map, tsk_reduce)
        end
        @debug "fetching from tsk_reduce"
        result = fetch(tsk_reduce)
        @debug "finished fetching from tsk_reduce"

        journal_final(epmap_journal)
        journal_write(epmap_journal, options.journalfile)
    finally
        for fieldname in fieldnames(SchedulerOptions)
            setfield!(options, fieldname, getfield(options_init, fieldname))
        end
    end
    result, epmap_eloop.tsk_pool_timed_out
end

epmapreduce!(result, f::Function, tasks, args...; kwargs...) = epmapreduce!(result, SchedulerOptions(), f, tasks, args...; kwargs...)

function epmapreduce_fetch_apply(_localresult, ::Type{T}, epmapreduce_fetch, f, itsk, args...; kwargs...) where {T}
    localresult = epmapreduce_fetch(_localresult)::T
    f(localresult, itsk, args...; kwargs...)
    nothing
end

#=
The local result of a map worker, which it reduces its tasks into: zeros, or its last checkpoint after a later
checkpoint failed, since the task that it was saving runs again.
=#
function new_localresult(options, checkpoint, pid, ::Type{T}) where {T}
    if checkpoint === nothing
        remotecall_default_threadpool(options.zeros, pid)
    elseif options.reduce_streaming
        remotecall_default_threadpool(load_checkpoint_streaming, pid, options.zeros, checkpoint, T, options.reduce_chunkbytes, options.reduce_depth)
    else
        remotecall_default_threadpool(load_checkpoint, pid, options.load_checkpoint, checkpoint, T)
    end
end

#=
Make the local result of the map worker `pid`, which has a task, unless it has one, and wait until it is ready.  It is
only made once the worker has a task: workers are given to the map whenever tasks are left, and most find none, for
example when a task that failed is put back, as they all race for it.

Making it is not part of the time of the task: allocating a large local result can take much longer than a task (for
example 30 seconds for 63 GB, with tasks of 5 seconds), and the first task of every new worker would then time out
once the median task time is set by the later tasks of other workers.  It times out like saving a checkpoint, since
loading one takes about as long, but not in less than a minute, since allocating can take longer than saving a small
checkpoint.
=#
function prepare_localresult!(localresults, pid, checkpoint, checkpoint_times, tsk_count, options, ::Type{T}) where {T}
    haskey(localresults, pid) || (localresults[pid] = new_localresult(options, checkpoint, pid, T))
    # waits on the worker, without fetching the local result, and throws if it could not be made
    t = @async wait(localresults[pid])
    tic = time()
    wait_for(t) do
        if time() - tic > maximum_task_time(checkpoint_times, tsk_count, options.timeout_multiplier)
            throw(TimeoutException(pid, time() - tic))
        end
    end
    fetch(t)
    nothing
end

#=
Stop holding the local result of a map worker, so that the worker frees it at its next garbage collection, rather than
once the master's garbage collector collects the reference.  A worker that is given to the map again and again, with
a task each time, would otherwise hold a local result from each time, and can run out of memory.
=#
function drop_localresult!(localresults, pid)
    localresult = pop!(localresults, pid, nothing)
    localresult === nothing || finalize(localresult)
    nothing
end

# the map worker `pid` leaves the map: its last checkpoint goes to the reduction, and its local result is dropped
function leave_map!(epmap_eloop, localresults, pid)
    checkpoint = get(epmap_eloop.checkpoints, pid, nothing)
    checkpoint === nothing || push!(epmap_eloop.reduce_checkpoints, checkpoint)
    drop_localresult!(localresults, pid)
    pop!(epmap_eloop.checkpoints, pid, nothing)
    nothing
end

function epmapreduce_map(f, results::T, epmap_eloop, epmap_journal, options, args...; kwargs...) where {T}
    localresults = Dict{Int, Future}()

    checkpoint_orphans = Any[]

    tsk_times = epmap_eloop.tsk_times
    checkpoint_times = Float64[]
    rm_times = Float64[]

    # work loop
    @sync while true
        @debug "map, interrupted=$(epmap_eloop.interrupted)"
        epmap_eloop.interrupted && break
        pid = take!(epmap_eloop.pid_channel_map_add)

        @debug "map, pid=$pid"
        pid == -1 && break # pid=-1 is put onto the channel in the above elastic_loop when tsk_pool_done is full.

        if haskey(epmap_eloop.checkpoints, pid) # the task loop already runs for this pid
            put!(epmap_eloop.pid_channel_map_remove, (pid,false))
            continue
        end

        hostname = ""

        epmap_eloop.checkpoints[pid] = nothing

        @debug "map, retrieving preempt channel future, pid=$pid"
        local preempt_channel_future
        try
            preempt_channel_future = options.preempt_channel_future(pid)
        catch
            @warn "failed to retrieve preempt_channel_future.  checkpoint/restart functionality disabled."
            preempt_channel_future = nothing
        end
        @debug "map, done retrieving preempt channel future, pid=$pid"

        @async try
            # the local result is made once the worker has a task (see `prepare_localresult!`)
            while true
                @debug "map, pid=$pid, interrupted=$(epmap_eloop.interrupted), isempty(epmap_eloop.tsk_pool_todo)=$(isempty(epmap_eloop.tsk_pool_todo))"
                @debug "epmap_eloop.is_reduce_triggered=$(epmap_eloop.is_reduce_triggered)"
                # a worker with nothing left to do leaves before it is looked up
                if map_worker_done(epmap_eloop, pid)
                    leave_map!(epmap_eloop, localresults, pid)
                    put!(epmap_eloop.pid_channel_map_remove, (pid,false))
                    # once the last map worker is done, reducers can start on spare work right away
                    notify(epmap_eloop.wakeup)
                    break
                end

                if hostname == ""
                    local _hostname
                    try
                        @debug "fetching hostname for pid=$pid with a timeout of 60 seconds"
                        _hostname = map_hostname(()->map_worker_done(epmap_eloop, pid), options, pid)
                    catch e
                        @warn "unable to determine hostname for pid=$pid within 60 seconds."
                        logerror(e, Logging.Debug)
                        leave_map!(epmap_eloop, localresults, pid)
                        put!(epmap_eloop.pid_channel_map_remove, (pid,true))
                        notify(epmap_eloop.wakeup)
                        @debug "...finished cleanup for hostname failure for pid=$pid."
                        break
                    end
                    if _hostname === nothing
                        @debug "stopped fetching the hostname for pid=$pid, since there is nothing left for it to do"
                    else
                        hostname = _hostname
                        @debug "fetched hostname for pid=$pid: $hostname"
                    end
                    # the tasks left can change while the worker is looked up
                    continue
                end

                @debug "map, getting next task for pid=$pid"
                local tsk
                local n_tasks_remaining
                try
                    tsk = popfirst!(epmap_eloop.tsk_pool_todo)
                    n_tasks_remaining = length(epmap_eloop.tsk_pool_todo)
                catch
                    # just in case another task does popfirst! before us (unlikely)
                    yield()
                    continue
                end
                @debug "map, got next task for pid=$pid: $tsk"

                # the local result, which is not part of the time of the task
                try
                    @debug "map, preparing the local result, pid=$pid"
                    prepare_localresult!(localresults, pid, epmap_eloop.checkpoints[pid], checkpoint_times, epmap_eloop.tsk_count, options, T)
                    @debug "map, the local result is ready, pid=$pid"
                catch e
                    @warn "pid=$pid ($hostname), task loop, caught exception while preparing the local result"
                    # the task did not run
                    push!(epmap_eloop.tsk_pool_todo, tsk)
                    # it is made again for the next task
                    drop_localresult!(localresults, pid)
                    r = handle_exception(e, pid, hostname, epmap_eloop.pid_failures, options.maxerrors, options.retries)
                    epmap_eloop.interrupted = r.do_interrupt
                    epmap_eloop.errored = r.do_error
                    if r.do_break || r.do_interrupt
                        leave_map!(epmap_eloop, localresults, pid)
                        put!(epmap_eloop.pid_channel_map_remove, (pid,r.bad_pid))
                        break
                    end
                    continue
                end

                # compute and reduce
                try
                    options.reporttasks && @info "running task $tsk on process $pid ($hostname); $(nworkers()) julia workers total; $(options.nworkers()) provisioned workers total; $n_tasks_remaining tasks left in task-pool."
                    yield()
                    journal_start!(epmap_journal, options.journal_task_callback; stage="tasks", tsk, pid, hostname)
                    remotecall_func_wait_timeout(tsk_times, epmap_eloop, options, preempt_channel_future, options.checkpoint_task, options.restart_task, tsk, epmapreduce_fetch_apply, pid, localresults[pid], T, options.epmapreduce_fetch, f, tsk, args...; kwargs...)
                    journal_stop!(epmap_journal, options.journal_task_callback; stage="tasks", tsk, pid, fault=false)
                    @debug "...pid=$pid ($hostname),tsk=$tsk,nworkers()=$(nworkers()),options.nworkers()=$(options.nworkers()), tsk_pool_todo=$(epmap_eloop.tsk_pool_todo), tsk_pool_done=$(epmap_eloop.tsk_pool_done) -!"
                catch e
                    @warn "pid=$pid ($hostname), task loop, caught exception during f eval"
                    journal_stop!(epmap_journal, options.journal_task_callback; stage="tasks", tsk, pid, fault=true)
                    if isa(e, TimeoutException) && options.skip_tasks_that_timeout
                        @warn "skipping task '$tsk' that timed out, compute/reduce step"
                        push!(epmap_eloop.tsk_pool_done, tsk)
                        push!(epmap_eloop.tsk_pool_timed_out, tsk)
                    else
                        push!(epmap_eloop.tsk_pool_todo, tsk)
                    end
                    r = handle_exception(e, pid, hostname, epmap_eloop.pid_failures, options.maxerrors, options.retries)
                    epmap_eloop.interrupted = r.do_interrupt
                    epmap_eloop.errored = r.do_error
                    if r.do_break || r.do_interrupt
                        leave_map!(epmap_eloop, localresults, pid)
                        put!(epmap_eloop.pid_channel_map_remove, (pid,r.bad_pid))
                        break
                    end
                    continue # no need to checkpoint since the task failed and will be re-run (TODO: or abandoned)
                end

                # checkpoint
                _next_checkpoint = next_checkpoint(options.id, options.scratch)
                try
                    @debug "running checkpoint for task $tsk on process $pid; $(nworkers()) workers total; $(length(epmap_eloop.tsk_pool_todo)) tasks left in task-pool."
                    journal_start!(epmap_journal; stage="checkpoints", tsk, pid, hostname)
                    if options.reduce_streaming
                        remotecall_wait_timeout(checkpoint_times, epmap_eloop.tsk_count, options.timeout_multiplier, nothing, tsk->nothing, tsk->nothing, 0, save_checkpoint_streaming, pid, options.epmapreduce_fetch, _next_checkpoint, localresults[pid], T, options.reduce_chunkbytes, options.reduce_depth)
                    else
                        remotecall_wait_timeout(checkpoint_times, epmap_eloop.tsk_count, options.timeout_multiplier, nothing, tsk->nothing, tsk->nothing, 0, save_checkpoint, pid, options.save_checkpoint, options.epmapreduce_fetch, _next_checkpoint, localresults[pid], T)
                    end
                    journal_stop!(epmap_journal; stage="checkpoints", tsk, pid, fault=false)
                    @debug "... checkpoint, pid=$pid,tsk=$tsk,nworkers()=$(nworkers()), tsk_pool_todo=$(epmap_eloop.tsk_pool_todo) -!"
                    push!(epmap_eloop.tsk_pool_done, tsk)
                catch e
                    @warn "pid=$pid ($hostname), checkpoint=$(epmap_eloop.checkpoints[pid]), task loop, caught exception during save_checkpoint"
                    journal_stop!(epmap_journal; stage="checkpoints", tsk, pid, fault=true)
                    if isa(e, TimeoutException) && options.skip_tasks_that_timeout
                        @warn "skipping task '$tsk' that timed out, checkpoint step"
                        push!(epmap_eloop.tsk_pool_done, tsk)
                        push!(epmap_eloop.tsk_pool_timed_out, tsk)
                    else
                        @debug "pushing task onto tsk_pool_todo list"
                        push!(epmap_eloop.tsk_pool_todo, tsk)
                    end
                    @debug "handling exception"
                    r = handle_exception(e, pid, hostname, epmap_eloop.pid_failures, options.maxerrors, options.retries)
                    @debug "done handling exception"
                    epmap_eloop.interrupted = r.do_interrupt
                    epmap_eloop.errored = r.do_error
                    @debug "caught save checkpoint" r.do_break r.do_interrupt _next_checkpoint
                    # note that `options.rm_checkpoint` should check if the file exists before attempting removal
                    try
                        options.rm_checkpoint(_next_checkpoint)
                        options.reduce_streaming && checkpoint_abort(_next_checkpoint)
                    catch e
                        @warn "unable to delete $(_next_checkpoint), manual clean-up may be required"
                        logerror(e, Logging.Debug)
                    end
                    if r.do_break || r.do_interrupt
                        @debug "epmap_eloop.checkpoints[$pid]", epmap_eloop.checkpoints[pid]
                        leave_map!(epmap_eloop, localresults, pid)
                        @debug "returning pid to elastic loop"
                        put!(epmap_eloop.pid_channel_map_remove, (pid,r.bad_pid))
                        @debug "done returning pid to elastic loop"
                        break
                    end

                    # the task runs again, so the local result starts again from the previous checkpoint, or from zeros, when
                    # it is made for the next task (see `prepare_localresult!`)
                    @debug "dropping the local result of pid=$pid, to make it again from the previous checkpoint ($(epmap_eloop.checkpoints[pid] !== nothing)) or from zeros"
                    drop_localresult!(localresults, pid)

                    continue # there is no new checkpoint, and we need to keep the old checkpoint
                end

                # delete old checkpoint
                old_checkpoint,epmap_eloop.checkpoints[pid] = get(epmap_eloop.checkpoints, pid, nothing),_next_checkpoint
                try
                    if old_checkpoint !== nothing
                        journal_start!(epmap_journal; stage="rmcheckpoints", tsk, pid, hostname)
                        @debug "deleting old checkpoint, pid=$pid, tsk=$tsk, tsk_count=$(epmap_eloop.tsk_count), length(rm_times)=$(length(rm_times)), options.timeout_multiplier=$(options.timeout_multiplier), maximum_task_time=$(maximum_task_time(rm_times, epmap_eloop.tsk_count, options.timeout_multiplier))"
                        options.keepcheckpoints || remotecall_wait_timeout(rm_times, epmap_eloop.tsk_count, options.timeout_multiplier, nothing, tsk->nothing, tsk->nothing, 0, options.rm_checkpoint, pid, old_checkpoint)
                        @debug "...done deleting old checkpoint, pid=$pid, tsk=$tsk"
                        journal_stop!(epmap_journal; stage="rmcheckpoint", tsk, pid, fault=false)
                    end
                catch e
                    @warn "pid=$pid ($hostname), task loop, caught exception during remove checkpoint, there may be stray check-point files that will be deleted later"
                    push!(checkpoint_orphans, old_checkpoint)
                    journal_stop!(epmap_journal; stage="checkpoints", tsk, pid, fault=true)
                    r = handle_exception(e, pid, hostname, epmap_eloop.pid_failures, options.maxerrors, options.retries)
                    epmap_eloop.interrupted = r.do_interrupt
                    epmap_eloop.errored = r.do_error
                    if r.do_break || r.do_interrupt
                        leave_map!(epmap_eloop, localresults, pid)
                        put!(epmap_eloop.pid_channel_map_remove, (pid,r.bad_pid))
                        break
                    end
                end
            end
        catch e
            @warn "map, uncaught exception in worker loop for pid=$pid"
            logerror(e, Logging.Debug)
            leave_map!(epmap_eloop, localresults, pid)
            @debug "map, putting $pid onto remove channel"
            isopen(epmap_eloop.pid_channel_map_remove) && put!(epmap_eloop.pid_channel_map_remove, (pid,true))
            @debug "map, done putting $pid onto remove channel"
        end
    end
    @debug "exited the map worker loop"
    empty!(epmap_eloop.checkpoints)

    @debug "map, emptied the checkpoints"
    for checkpoint in checkpoint_orphans
        try
            options.rm_checkpoint(checkpoint)
        catch e
            @warn "unable to remove checkpoint: $checkpoint, manual clean-up may be required"
            logerror(e, Logging.Debug)
        end
    end
    @debug "map, deleted the orphaned checkpoints"

    nothing
end

function epmapreduce_reduce!(result::T, epmap_eloop, epmap_journal, options) where {T}
    @debug "entered the reduce method"
    orphans_remove = Set{Any}()
    partial_outputs = Any[] # streaming checkpoints from failed reductions that were not committed

    layout = options.reduce_streaming ? checkpoint_layout(result) : nothing
    fanin = options.reduce_streaming ? options.reduce_fanin : 2

    l = ReentrantLock()

    # Seeding with a large value to account for potential throttling of various cloud storage services
    reduce_times = Float64[300.0]
    rm_times = Float64[300.0]

    # when workers are idle, a streaming merge is split into up to `maxparts` parts that run at once (see `merge_parts`)
    chunks = options.reduce_streaming ? checkpoint_chunks(layout, options.reduce_chunkbytes) : CheckpointChunk[]
    maxparts = options.reduce_streaming ? max_merge_parts(chunks, options.reduce_partbytes) : 1
    epmap_eloop.reduce_maxparts = maxparts

    C = eltype(epmap_eloop.reduce_checkpoints)
    merges = Set{Merge{C}}()                          # streaming merges that are not done
    running = Dict{Int,Tuple{MergeCopy{C},Int,Int}}() # by reducer, the copy of a merge that it runs, its number, and its id
    lingering = Dict{C,Merge{C}}()                    # merged checkpoints that copies that lost may still write to

    # give `pid` back to the elastic loop, and wake the loop up so that it can use the worker right away
    function stop_reducer(pid, bad_pid)
        @debug "reduce, popping pid=$pid from dirty list"
        pop!(epmap_eloop.reduce_checkpoints_is_dirty, pid)
        @debug "reduce, putting $pid onto reduce remove channel"
        put!(epmap_eloop.pid_channel_reduce_remove, (pid,bad_pid))
        @debug "reduce, done putting $pid onto reduce remove channel"
        notify(epmap_eloop.wakeup)
    end

    # remove the checkpoints that a merge reduced, concurrently; returns whether the reducer stops, and whether `pid` is bad
    function remove_inputs(inputs, pid, hostname)
        rm_errors = Vector{Any}(nothing, length(inputs))
        @sync for (i, checkpoint) in enumerate(inputs)
            # copies that lost may still write to a merged checkpoint: it is removed once they stop
            if haskey(lingering, checkpoint)
                lingering[checkpoint].remove_output = true
                continue
            end
            @async try
                @debug "removing checkpoint $i, pid=$pid" checkpoint
                journal_start!(epmap_journal; stage="reduce", tsk=0, pid, hostname)
                # We don't have a good way for estimating the number of deletion tasks (due to the dynamic nature of the resources), so we choose an arbibrary number (10).
                remotecall_wait_timeout(rm_times, 10, options.timeout_multiplier, nothing, tsk->nothing, tsk->nothing, 0, options.rm_checkpoint, pid, checkpoint)
                journal_stop!(epmap_journal; stage="reduce", tsk=0, pid, fault=false)
                @debug "removed checkpoint $i, pid=$pid, rm_times_length=$(length(rm_times)), rm_times_extrema=$(length(rm_times) > 0 ? extrema(rm_times) : (0.0,0.0))" checkpoint
            catch e
                rm_errors[i] = e
            end
        end
        do_break, bad_pid = false, false
        for (i, e) in enumerate(rm_errors)
            e === nothing && continue
            @warn "pid=$pid ($hostname), reduce loop, caught exception during remove checkpoint $i"
            r = handle_exception(e, pid, hostname, epmap_eloop.pid_failures, options.maxerrors, options.retries)
            journal_stop!(epmap_journal; stage="reduce", tsk=0, pid, fault=true)
            push!(orphans_remove, inputs[i])
            epmap_eloop.interrupted = r.do_interrupt
            epmap_eloop.errored = r.do_error
            do_break |= r.do_break || r.do_interrupt
            bad_pid |= r.bad_pid
        end
        do_break, bad_pid
    end

    #
    # Copies of streaming merges (see `Merge`).  The functions below run with the lock `l` held, unless noted.
    #

    # is the copy that `pid` runs one that lost: is its merge, or its part, done?
    function is_loser(pid)
        haskey(running, pid) || return false
        c = running[pid][1]
        c.merge.resolved || (c.part > 0 && c.merge.winners[c.part] != 0)
    end

    # the reducers, and copy ids, of the copies of `merge` that run: those of part `part`, or all of them if `part === nothing`
    copies_running(merge, part=nothing) = [(pid, id) for (pid, (c, _, id)) in running if c.merge === merge && (part === nothing || c.part == part)]

    # (without the lock) stop copies, which then return to their reducers
    function cancel_copies(copies)
        for (pid, id) in copies
            try
                remote_do(cancel_copy, pid, id)
            catch e
                @debug "unable to cancel copy $id on pid=$pid"
                logerror(e, Logging.Debug)
            end
        end
    end

    # drop the queued copies of `merge`: those of part `part`, or all of them if `part == 0`
    function drop_queued!(merge, part)
        for queue in (epmap_eloop.reduce_parts, epmap_eloop.reduce_spares)
            filter!(queue) do c
                drop = c.merge === merge && (part == 0 || c.part == part)
                drop && (merge.pending[c.part] -= 1)
                !drop
            end
        end
    end

    # can `merge` still be done: by a whole copy that runs, or by the copies, queued or running, of each part not done yet?
    completable(merge) = merge.whole > 0 || (merge.nparts > 0 && all(p->merge.winners[p] != 0 || merge.pending[p] > 0, 1:merge.nparts))

    # a part that is not done, and that no copy runs, must not wait in the spare queue: queue a copy of it as needed
    function promote_needed!(merge)
        for p in 1:merge.nparts
            merge.winners[p] == 0 || continue
            any(((_, (c, _, _)),)->c.merge === merge && c.part == p, running) && continue
            any(c->c.merge === merge && c.part == p, epmap_eloop.reduce_parts) && continue
            i = findfirst(c->c.merge === merge && c.part == p, epmap_eloop.reduce_spares)
            i === nothing || pushfirst!(epmap_eloop.reduce_parts, popat!(epmap_eloop.reduce_spares, i))
        end
    end

    #=
    Split `merge` into `nparts` parts.  The caller runs a copy of part 1; copies of parts 2 to `nparts` are queued in
    `queue`, and `ncopies - 1` extra copies of every part in the spare queue.
    =#
    function split!(merge, nparts, queue, ncopies)
        merge.nparts = nparts
        merge.winners = zeros(Int, nparts)
        merge.pending = zeros(Int, nparts)
        merge.pending[1] = 1
        for p in 2:nparts
            push!(queue, MergeCopy(merge, p))
            merge.pending[p] += 1
        end
        for p in 1:nparts, _ in 2:ncopies
            push!(epmap_eloop.reduce_spares, MergeCopy(merge, p))
            merge.pending[p] += 1
        end
    end

    # of the merges that run whole, the one most worth splitting: the one that started last, if splitting it is worthwhile
    function resplit_candidate()
        candidates = filter(merge->resplit_worthwhile(epmap_eloop, merge), epmap_eloop.reduce_whole)
        isempty(candidates) ? nothing : argmax(merge->merge.tic, candidates)
    end

    # (without the lock) commit the merged checkpoint: the chunks of the whole copy `wholecopy`, or, if it is 0, those of the copies of each part that finished first
    function commit_merge(merge, wholecopy)
        copies = Vector{Int}(undef, length(chunks))
        if wholecopy > 0
            fill!(copies, wholecopy)
        else
            for p in 1:merge.nparts
                copies[part_chunks(chunks, p, merge.nparts)] .= merge.winners[p]
            end
        end
        try
            checkpoint_commit(merge.output, copies)
            true
        catch e
            @warn "unable to commit checkpoint $(merge.output)"
            logerror(e, Logging.Debug)
            false
        end
    end

    #=
    (without the lock) Once no copy writes to the merged checkpoint of `merge` anymore: discard chunks that copies that
    lost wrote after the commit, and remove the checkpoint if it was merged further in the meantime.
    =#
    function cleanup_output(merge)
        abort_checkpoint(merge.output)
        if merge.remove_output
            try
                options.rm_checkpoint(merge.output)
            catch e
                @warn "unable to remove checkpoint $(merge.output)"
                logerror(e, Logging.Debug)
                push!(orphans_remove, merge.output)
            end
        end
    end

    #=
    Run copy `c` of a merge on `pid`, with the lock held, which it releases.  Returns the result of `handle_exception`
    if the copy failed (`nothing` otherwise), and the inputs of the merge if this copy completed it, so that they can be
    removed.
    =#
    function run_copy!(c, pid, hostname)
        merge = c.merge
        merge.ncopies += 1
        copy = merge.ncopies
        id = next_copy_id()
        merge.running += 1
        running[pid] = (c, copy, id)
        epmap_eloop.reduce_busy += 1
        unlock(l)

        part, nparts = c.part == 0 ? (1, 1) : (c.part, merge.nparts)
        if c.part == 0
            @debug "reducing into checkpoint3, pid=$pid, from $(length(merge.inputs)) checkpoints, copy $copy" checkpoint3=merge.output
        else
            partbytes = sum(ichunk->chunks[ichunk].nbytes, part_chunks(chunks, part, nparts); init=0)
            @debug "reducing part $part of $nparts into checkpoint3, pid=$pid, from $(length(merge.inputs)) checkpoints, $partbytes bytes, copy $copy ($(length(epmap_eloop.used_pids_reduce)) reduce workers)." checkpoint3=merge.output
        end
        status, err = :failed, nothing
        tic = time()
        try
            journal_start!(epmap_journal; stage="reduce", tsk=0, pid, hostname)
            # a copy times out like a whole merge, and is not timed with them (see `PartTimes`)
            # We don't have a good way for estimating the number of reduction tasks (due to the dynamic nature of the resources), so we choose an arbibrary number (10).
            status = remotecall_fetch_timeout(PartTimes(reduce_times), 10, options.timeout_multiplier, nothing, tsk->nothing, tsk->nothing, 0, reduce_streaming_part, pid, options.reducer_chunk!, merge.inputs, merge.output, layout, options.reduce_chunkbytes, options.reduce_depth, part, nparts; copy, id)
            journal_stop!(epmap_journal; stage="reduce", tsk=0, pid, fault=false)
            # whole copies that are done time whole merges, for the timeouts
            c.part == 0 && status === :done && record_time!(reduce_times, tic)
        catch e
            err = e
            journal_stop!(epmap_journal; stage="reduce", tsk=0, pid, fault=true)
        end
        finish_copy!(c, copy, pid, hostname, status, err, time() - tic)
    end

    # (without the lock) after copy number `copy` of a merge returned on `pid`, done (`status`) or failed (`err`): see `run_copy!`
    function finish_copy!(c, copy, pid, hostname, status, err, elapsed)
        merge = c.merge
        what = c.part == 0 ? "the whole merge" : "part $(c.part) of $(merge.nparts)"
        r, tocancel, outcome = nothing, Tuple{Int,Int}[], 0 # outcome: 1 to commit the merge, -1 to give up on it

        lock(l)
        merge.running -= 1
        delete!(running, pid)
        epmap_eloop.reduce_busy -= 1
        c.part == 0 ? (merge.whole -= 1) : (merge.pending[c.part] -= 1)
        if merge.resolved || (c.part > 0 && merge.winners[c.part] != 0)
            @debug "copy $copy of $what into checkpoint3 lost, pid=$pid, $(err === nothing ? status : :failed) after $(round(elapsed; digits=1)) seconds" checkpoint3=merge.output
            # a copy that lost may fail, for example once the inputs of its merge are removed: that only matters if its worker is gone, or stuck
            if err !== nothing && unwrap_exception(err) isa Union{ProcessExitedException,TimeoutException}
                r = handle_exception(err, pid, hostname, epmap_eloop.pid_failures, options.maxerrors, options.retries)
            end
        elseif err === nothing && status === :done
            if c.part == 0
                push!(epmap_eloop.reduce_times_whole, elapsed)
                outcome = 1
            else
                push!(epmap_eloop.reduce_times_part, elapsed)
                @debug "reduced part $(c.part) of $(merge.nparts) into checkpoint3, pid=$pid, copy $copy" checkpoint3=merge.output
                merge.winners[c.part] = copy
                drop_queued!(merge, c.part)
                append!(tocancel, copies_running(merge, c.part))
                all(!=(0), merge.winners) && (outcome = 1)
            end
        else
            @warn "pid=$pid ($hostname), reduce loop, caught exception during $(c.part == 0 ? "reduce" : "$what of a reduce")"
            if err === nothing
                @warn "copy $copy of $what into checkpoint3 stopped before it was done ($status), and before another copy was done" checkpoint3=merge.output
            else
                r = handle_exception(err, pid, hostname, epmap_eloop.pid_failures, options.maxerrors, options.retries)
            end
            completable(merge) ? promote_needed!(merge) : (outcome = -1)
        end
        if r !== nothing
            epmap_eloop.interrupted = r.do_interrupt
            epmap_eloop.errored = r.do_error
        end
        if outcome != 0
            merge.resolved = true
            delete!(merges, merge)
            drop_queued!(merge, 0)
            filter!(m->m !== merge, epmap_eloop.reduce_whole)
            losers = copies_running(merge)
            append!(tocancel, losers)
            # copies that lost do not hold up the end of the reduction
            for (p, _) in losers
                haskey(epmap_eloop.reduce_checkpoints_is_dirty, p) && (epmap_eloop.reduce_checkpoints_is_dirty[p] = false)
            end
        end
        # the last copy that lost cleans up after them, once the merge is committed
        cleanup = outcome == 0 && merge.resolved && merge.running == 0 && haskey(lingering, merge.output)
        cleanup && delete!(lingering, merge.output)
        unlock(l)

        cancel_copies(tocancel)
        cleanup && cleanup_output(merge)

        inputs = nothing
        if outcome != 0
            ok = outcome == 1 && commit_merge(merge, c.part == 0 ? copy : 0)
            lock(l)
            if ok
                push!(epmap_eloop.reduce_checkpoints, merge.output)
                epmap_eloop.is_reduce_triggered && push!(epmap_eloop.reduce_checkpoints_snapshot, merge.output)
                # copies that lost and still run may write to the merged checkpoint: the last of them cleans up after them
                stopped = merge.running == 0
                stopped || (lingering[merge.output] = merge)
                inputs = merge.inputs
            else
                push!(epmap_eloop.reduce_checkpoints, merge.inputs...)
                epmap_eloop.is_reduce_triggered && push!(epmap_eloop.reduce_checkpoints_snapshot, merge.inputs...)
                push!(partial_outputs, merge.output)
            end
            epmap_eloop.reduce_merges_in_flight -= 1
            unlock(l)
            if ok
                stopped && abort_checkpoint(merge.output)
                if c.part == 0
                    @debug "pushed reduced checkpoint3, pid=$pid, reduce_times_length=$(length(reduce_times)), reduce_times_extrema=$(length(reduce_times) > 0 ? extrema(reduce_times) : (0.0,0.0))" checkpoint3=merge.output
                else
                    @debug "pushed merged checkpoint3 from $(merge.nparts) parts, pid=$pid, $(round(time() - merge.tic; digits=1)) seconds after the merge started" checkpoint3=merge.output
                end
            end
            notify(epmap_eloop.wakeup)
        end
        r, inputs
    end

    # after a copy ran on `pid`: stop the reducer if `pid` should not be used anymore, or else remove the inputs of the merge if the copy completed it; returns whether the reducer stops
    function after_copy(r, inputs, pid, hostname)
        if r !== nothing && (r.do_break || r.do_interrupt)
            stop_reducer(pid, r.bad_pid)
            return true
        end
        if inputs !== nothing && !options.keepcheckpoints
            do_break, bad_pid = remove_inputs(inputs, pid, hostname)
            if do_break
                stop_reducer(pid, bad_pid)
                return true
            end
        end
        epmap_eloop.reduce_checkpoints_is_dirty[pid] = false
        false
    end

    reducers = Tuple{Int,Task}[]
    while true
        @debug "reduce, interrupted=$(epmap_eloop.interrupted)"
        epmap_eloop.interrupted && break
        pid = take!(epmap_eloop.pid_channel_reduce_add)

        @debug "reduce, pid=$pid"
        pid == -1 && break # pid=-1 is put onto the channel when the reduction is done

        reducer = @async try
            # look up the hostname in the reducer's own task, so that reducers start in parallel
            hostname = ""
            try
                hostname = remotecall_fetch_timeout(60, 1, 1, nothing, tsk->nothing, tsk->nothing, 0, options.gethostname, pid)
            catch e
                @warn "unable to determine host name for pid=$pid"
                logerror(e, Logging.Debug)
                put!(epmap_eloop.pid_channel_reduce_remove, (pid,true))
                notify(epmap_eloop.wakeup)
                return
            end

            while true
                @debug "reduce, pid=$pid, epmap_eloop.interrupted=$(epmap_eloop.interrupted)"
                epmap_eloop.interrupted && break

                epmap_eloop.reduce_checkpoints_is_dirty[pid] = true

                @debug "reduce, waiting for lock on pid=$pid"
                lock(l)
                @debug "reduce, got lock on pid=$pid"

                # a retiring worker takes no new work
                if retiring(epmap_eloop, pid)
                    unlock(l)
                    stop_reducer(pid, false)
                    break
                end

                # copies of parts that merges need come first, so that those merges finish sooner
                if !isempty(epmap_eloop.reduce_parts)
                    after_copy(run_copy!(popfirst!(epmap_eloop.reduce_parts), pid, hostname)..., pid, hostname) && break
                    continue
                end

                n_checkpoints, more_expected = reduce_queue(epmap_eloop)
                ninputs = reduce_group_size(n_checkpoints, fanin, more_expected)

                @debug "reduce, pid=$pid, at exit condition, n_checkpoints=$n_checkpoints, ninputs=$ninputs"
                if ninputs == 0
                    # spare work, for workers that would otherwise be idle: extra copies, and splitting a merge that runs whole
                    if options.reduce_streaming && spare_work_allowed(epmap_eloop)
                        if !isempty(epmap_eloop.reduce_spares)
                            after_copy(run_copy!(popfirst!(epmap_eloop.reduce_spares), pid, hostname)..., pid, hostname) && break
                            continue
                        end
                        merge = epmap_eloop.reduce_resplit ? resplit_candidate() : nothing
                        nparts = merge === nothing ? 1 : merge_parts(epmap_eloop, maxparts, 0)
                        if nparts > 1
                            filter!(m->m !== merge, epmap_eloop.reduce_whole)
                            split!(merge, nparts, epmap_eloop.reduce_spares, 1)
                            @debug "also splitting the running merge into checkpoint3, from $(length(merge.inputs)) checkpoints, after $(round(time() - merge.tic; digits=1)) seconds, into $nparts parts, pid=$pid" checkpoint3=merge.output
                            # wake the elastic loop up to start reducers for the other parts
                            notify(epmap_eloop.wakeup)
                            after_copy(run_copy!(MergeCopy(merge, 1), pid, hostname)..., pid, hostname) && break
                            continue
                        end
                    end
                    unlock(l)
                    stop_reducer(pid, false)
                    break
                end

                # reduce `ninputs` checkpoints into a new checkpoint
                @info "reducing from $n_checkpoints $(epmap_eloop.is_reduce_triggered ? "snapshot " : "")checkpoints using process $pid ($(nworkers()) julia workers, $(options.nworkers()) provisioned workers, $(length(epmap_eloop.used_pids_reduce)) reduce workers)."
                inputs = similar(epmap_eloop.reduce_checkpoints, 0)
                local checkpoint3
                try
                    for i in 1:ninputs
                        @debug "reduce, popping checkpoint $i, pid=$pid"
                        if epmap_eloop.is_reduce_triggered
                            checkpoint = popfirst!(epmap_eloop.reduce_checkpoints_snapshot)
                            icheckpoint = findfirst(==(checkpoint), epmap_eloop.reduce_checkpoints)
                            icheckpoint === nothing || deleteat!(epmap_eloop.reduce_checkpoints, icheckpoint)
                        else
                            checkpoint = popfirst!(epmap_eloop.reduce_checkpoints)
                        end
                        push!(inputs, checkpoint)
                        @debug "reduce, popped checkpoint $i, pid=$pid" checkpoint
                    end
                    @debug "reduce, make third checkpoint, pid=$pid"
                    checkpoint3 = next_checkpoint(options.id, options.scratch)
                    @debug "reduce, made third checkpoint, pid=$pid" checkpoint3
                catch e
                    @warn "reduce, unable to pop the checkpoints to reduce, or to create the reduced checkpoint"
                    logerror(e, Logging.Debug)
                    push!(epmap_eloop.reduce_checkpoints, inputs...)
                    epmap_eloop.is_reduce_triggered && push!(epmap_eloop.reduce_checkpoints_snapshot, inputs...)
                    epmap_eloop.reduce_checkpoints_is_dirty[pid] = false
                    unlock(l)
                    @debug "reduce, released lock on pid=$pid"
                    continue
                end
                # counted until the merged checkpoint, or the inputs on failure, are back in the queue
                epmap_eloop.reduce_merges_in_flight += 1

                if options.reduce_streaming
                    merge = Merge(inputs, checkpoint3)
                    push!(merges, merge)
                    nparts = merge_parts(epmap_eloop, maxparts, div(n_checkpoints - ninputs, fanin))
                    if nparts > 1
                        split!(merge, nparts, epmap_eloop.reduce_parts, options.reduce_partcopies)
                        @debug "splitting the merge into checkpoint3, from $(length(inputs)) checkpoints, into $nparts parts, pid=$pid" checkpoint3
                        # wake the elastic loop up to start reducers for the other parts
                        notify(epmap_eloop.wakeup)
                        after_copy(run_copy!(MergeCopy(merge, 1), pid, hostname)..., pid, hostname) && break
                    else
                        merge.whole = 1
                        push!(epmap_eloop.reduce_whole, merge)
                        after_copy(run_copy!(MergeCopy(merge, 0), pid, hostname)..., pid, hostname) && break
                    end
                    continue
                end

                epmap_eloop.reduce_busy += 1
                unlock(l)
                @debug "reduce, released lock on pid=$pid"

                try
                    @debug "reducing into checkpoint3, pid=$pid, from $(length(inputs)) checkpoints" checkpoint3
                    journal_start!(epmap_journal; stage="reduce", tsk=0, pid, hostname)
                    # We don't have a good way for estimating the number of reduction tasks (due to the dynamic nature of the resources), so we choose an arbibrary number (10).
                    remotecall_wait_timeout(reduce_times, 10, options.timeout_multiplier, nothing, tsk->nothing, tsk->nothing, 0, reduce, pid, options.reducer!, options.save_checkpoint, options.epmapreduce_fetch, options.load_checkpoint, inputs[1], inputs[2], checkpoint3, T)
                    journal_stop!(epmap_journal; stage="reduce", tsk=0, pid, fault=false)
                    push!(epmap_eloop.reduce_checkpoints, checkpoint3)
                    epmap_eloop.is_reduce_triggered && push!(epmap_eloop.reduce_checkpoints_snapshot, checkpoint3)
                    @debug "pushed reduced checkpoint3, pid=$pid, reduce_times_length=$(length(reduce_times)), reduce_times_extrema=$(length(reduce_times) > 0 ? extrema(reduce_times) : (0.0,0.0))" checkpoint3
                catch e
                    push!(epmap_eloop.reduce_checkpoints, inputs...)
                    epmap_eloop.is_reduce_triggered && push!(epmap_eloop.reduce_checkpoints_snapshot, inputs...)
                    @warn "pid=$pid ($hostname), reduce loop, caught exception during reduce"
                    r = handle_exception(e, pid, hostname, epmap_eloop.pid_failures, options.maxerrors, options.retries)
                    journal_stop!(epmap_journal; stage="reduce", tsk=0, pid, fault=true)
                    epmap_eloop.interrupted = r.do_interrupt
                    epmap_eloop.errored = r.do_error
                    if r.do_break || r.do_interrupt
                        pop!(epmap_eloop.reduce_checkpoints_is_dirty, pid)
                        put!(epmap_eloop.pid_channel_reduce_remove, (pid,r.bad_pid))
                        epmap_eloop.reduce_checkpoints_is_dirty[pid] = false
                        break
                    end
                    epmap_eloop.reduce_checkpoints_is_dirty[pid] = false
                    continue
                finally
                    epmap_eloop.reduce_merges_in_flight -= 1
                    epmap_eloop.reduce_busy -= 1
                    notify(epmap_eloop.wakeup)
                end

                # remove the checkpoints that were reduced, concurrently
                if !options.keepcheckpoints
                    do_break, bad_pid = remove_inputs(inputs, pid, hostname)
                    if do_break
                        stop_reducer(pid, bad_pid)
                        break
                    end
                end

                epmap_eloop.reduce_checkpoints_is_dirty[pid] = false
            end
        catch e
            @warn "reduce, uncaught exception in worker loop for pid=$pid"
            logerror(e, Logging.Debug)
            @debug "reduce, putting $pid onto remove channel"
            isopen(epmap_eloop.pid_channel_reduce_remove) && put!(epmap_eloop.pid_channel_reduce_remove, (pid,true))
            notify(epmap_eloop.wakeup)
            @debug "reduce, done putting $pid onto remove channel"
        end
        push!(reducers, (pid, reducer))
    end
    @debug "reduce, exited the reduce worker loop"

    # wait for the reducers, except those that run copies that lost: the final reduction does not need them
    while any(((pid, reducer),)->!istaskdone(reducer) && !is_loser(pid), reducers)
        sleep(0.05)
    end

    # after an interruption, merges can be left that no copy runs anymore: give up on them, and put their inputs back
    lock(l)
    tocancel = Tuple{Int,Int}[]
    for merge in merges
        merge.resolved = true
        drop_queued!(merge, 0)
        append!(tocancel, copies_running(merge))
        push!(epmap_eloop.reduce_checkpoints, merge.inputs...)
        push!(partial_outputs, merge.output)
        epmap_eloop.reduce_merges_in_flight -= 1
    end
    empty!(merges)
    empty!(epmap_eloop.reduce_whole)
    unlock(l)
    cancel_copies(tocancel)

    length(epmap_eloop.reduce_checkpoints) == 0 && @warn "there are no checkpoints to reduce indicating that no tasks were run"

    # chunks that were reduced into `result` (streaming), so that a retry does not reduce them twice
    done = options.reduce_streaming ? fill(false, length(checkpoint_chunks(layout, options.reduce_chunkbytes))) : nothing
    for i in 1:10
        try
            if length(epmap_eloop.reduce_checkpoints) > 0
                if options.reduce_streaming
                    reduce_into!(options.reducer_chunk!, result, epmap_eloop.reduce_checkpoints[1:1], options.reduce_chunkbytes, options.reduce_depth; done)
                else
                    options.reducer!(result, load_checkpoint(options.load_checkpoint, epmap_eloop.reduce_checkpoints[1], T))
                end
            end
            break
        catch e
            s = min(2.0^(i-1), 60.0) + rand()
            @warn "failed to reduce from checkpoint on master, retry ($i of 10) in $s seconds, epmap_eloop.reduce_checkpoints=$(epmap_eloop.reduce_checkpoints)"
            logerror(e, Logging.Debug)
            if i == 10 || !isfile(epmap_eloop.reduce_checkpoints[1])
                throw(e)
            end
            sleep(s)
        end
    end
    @debug "reduce, finished final reduction on master"

    # copies that lost may still write to checkpoints: wait for them to stop before removing any
    foreach(((_, reducer),)->wait(reducer), reducers)

    @debug "deleting orphaned checkpoints"
    if !(options.keepcheckpoints)
        for checkpoint in epmap_eloop.reduce_checkpoints
            try
                options.rm_checkpoint(checkpoint)
            catch
                @warn "unable to remove final checkpoint $checkpoint"
            end
        end
        for checkpoint in orphans_remove
            try
                options.rm_checkpoint(checkpoint)
            catch
                @warn "unable to remove orphan checkpoint: $checkpoint"
            end
        end
    end
    foreach(abort_checkpoint, partial_outputs)
    @debug "reduce, finished final clean-up on master"

    result
end

let CID::Int = 1
    global next_checkpoint_id
    next_checkpoint_id() = (id = CID; CID += 1; id)
end
let SID::Int = 1
    global next_scratch_index
    next_scratch_index(n) = (id = clamp(SID, 1, n); SID = id == n ? 1 : id+1; id)
end
function next_checkpoint(id, scratch)
    joinpath(scratch[next_scratch_index(length(scratch))], string("checkpoint-", id, "-", next_checkpoint_id()))
end

function reduce(reducer!, save_checkpoint_method, fetch_method, load_checkpoint_method, checkpoint1, checkpoint2, checkpoint3, ::Type{T}) where {T}
    @debug "reduce, load checkpoint 1"
    c1 = load_checkpoint(load_checkpoint_method, checkpoint1, T)
    @debug "reduce, load checkpoint 2"
    c2 = load_checkpoint(load_checkpoint_method, checkpoint2, T)
    @debug "reduce, reducer"
    reducer!(c2, c1)
    @debug "reduce, serialize"
    save_checkpoint(save_checkpoint_method, fetch_method, checkpoint3, c2, T)
    @debug "reduce, done"
    nothing
end

save_checkpoint(save_checkpoint_method, fetch_method, checkpoint, _localresult, ::Type{T}) where {T} = (save_checkpoint_method(checkpoint, fetch_method(_localresult)::T); nothing)
load_checkpoint(load_checkpoint_method, checkpoint, ::Type{T}) where {T} = load_checkpoint_method(checkpoint)::T

default_save_checkpoint(checkpoint, localresult) = serialize(checkpoint, localresult)
default_load_checkpoint(checkpoint) = deserialize(checkpoint)

default_rm_checkpoint(checkpoint) = isfile(checkpoint) && rm(checkpoint)

#
# Streaming reductions (`reduce_streaming=true`)
#
# A streaming checkpoint stores the raw bytes of the result's arrays, back to back. A merge reads the same chunk
# of all of its input checkpoints at once, reduces those pieces, and writes the reduced chunk to the output
# checkpoint right away, with a bounded number of chunks in flight. The output checkpoint only becomes visible
# when it is committed, after all of its chunks are written.
#

default_reducer_chunk!(x, y) = (x .+= y; nothing)

# a streaming reduction never calls reducer!, so a custom reducer! needs a reducer_chunk! that matches it
function check_streaming_reducer(options)
    if options.reduce_streaming && options.reducer! !== default_reducer! && options.reducer_chunk! === nothing
        throw(ArgumentError("a streaming reduction (reduce_streaming=true) never calls `reducer!`: it reduces chunks of the arrays of the result with `reducer_chunk!`.  Since a custom `reducer!` is given, also give the `reducer_chunk!` that matches it, element by element (for example `reducer_chunk! = (x,y)->(x .+= y)` when `reducer!` adds), or set reduce_streaming=false."))
    end
    nothing
end

"""
    arrays = Schedulers.checkpoint_arrays(x)

Return the arrays that make up the reduction result `x`, in a fixed order.  A streaming reduction
(`reduce_streaming=true`) stores a checkpoint as the raw bytes of these arrays, back to back.  Methods are
provided for dense arrays of isbits elements, and for tuples and named tuples of them.  Add a method for
other result types.
"""
checkpoint_arrays(x::DenseArray) = isbitstype(eltype(x)) ? (x,) : error("Schedulers: a streaming reduction needs arrays of isbits elements, got $(typeof(x))")
checkpoint_arrays(x::Union{Tuple,NamedTuple}) = mapreduce(checkpoint_arrays, (a, b)->(a..., b...), values(x); init=())
checkpoint_arrays(x) = error("Schedulers: a streaming reduction does not know how to store a $(typeof(x)); add a method to `Schedulers.checkpoint_arrays`")

# element type and size in bytes of each array of a streaming checkpoint
checkpoint_layout(x) = Tuple{DataType,Int}[(eltype(a), sizeof(a)) for a in checkpoint_arrays(x)]

struct CheckpointChunk
    array::Int       # index into `checkpoint_arrays`
    T::DataType      # element type of that array
    offset::Int      # byte offset in the checkpoint
    arrayoffset::Int # byte offset in the array
    nbytes::Int
end

# a chunk never spans two arrays, and it holds whole elements
function checkpoint_chunks(layout, chunkbytes)
    chunks = CheckpointChunk[]
    offset = 0
    for (iarray, (T, nbytes)) in enumerate(layout)
        step = max(sizeof(T), chunkbytes - chunkbytes % sizeof(T))
        for arrayoffset in 0:step:nbytes-1
            push!(chunks, CheckpointChunk(iarray, T, offset + arrayoffset, arrayoffset, min(step, nbytes - arrayoffset)))
        end
        offset += nbytes
    end
    chunks
end

# run `f(ichunk, chunk)` for every chunk, each on its own task, with at most `depth` chunks in flight
function foreach_chunk(f, chunks, depth)
    failed = Threads.Atomic{Bool}(false)
    firsterror = Ref{Any}(nothing)
    inflight = Base.Semaphore(depth)
    @sync for (ichunk, chunk) in enumerate(chunks)
        Base.acquire(inflight)
        if failed[]
            Base.release(inflight)
            break
        end
        Threads.@spawn try
            f(ichunk, chunk)
        catch e
            Threads.atomic_xchg!(failed, true) || (firsterror[] = CapturedException(e, catch_backtrace()))
        finally
            Base.release(inflight)
        end
    end
    failed[] && throw(firsterror[])
    nothing
end

function buffer_pool(nbuffers, nbytes)
    pool = Channel{Vector{UInt8}}(nbuffers)
    for _ in 1:nbuffers
        put!(pool, Vector{UInt8}(undef, nbytes))
    end
    pool
end

# view the first `nbytes` bytes at `ptr` as a vector of `T`; the caller must keep the memory alive
wrap_bytes(::Type{T}, ptr, nbytes) where {T} = unsafe_wrap(Array, convert(Ptr{T}, ptr), div(nbytes, sizeof(T)))

# read the same chunk of all inputs at once
function read_chunk!(buffers, inputs, chunk)
    @sync for (input, buffer) in zip(inputs, buffers)
        Threads.@spawn checkpoint_read!(input, view(buffer, 1:chunk.nbytes), chunk.offset)
    end
end

function abort_checkpoint(checkpoint)
    try
        checkpoint_abort(checkpoint)
    catch e
        @warn "unable to clean up the partially written checkpoint $checkpoint"
        logerror(e, Logging.Debug)
    end
end

#=
Reduce the chunks `ichunks` of `chunks` (all the chunks of `layout`) of the streaming checkpoints `inputs` into
`output`, as copy `copy` of them, without committing `output`.  Once `cancelled[]` is set, no more chunks are read or
written.  Returns `:done` if all of the chunks were written, and `:cancelled` otherwise.  See `reduce_streaming`.
=#
function reduce_chunks!(reducer_chunk!, inputs, output, layout, chunks, ichunks, depth; copy=1, cancelled=Threads.Atomic{Bool}(false))
    # a copy that starts cancelled does not even look at its inputs
    cancelled[] && return :cancelled
    nbytes = sum(last, layout; init=0)
    for (input, n) in zip(inputs, asyncmap(filesize, inputs))
        n == nbytes || error("Schedulers: checkpoint $input has $n bytes, expected $nbytes for a streaming checkpoint")
    end
    # a chunk being read holds a buffer per input, and a chunk being written holds one
    pool = buffer_pool((length(inputs) + 1)*depth, maximum(ichunk->chunks[ichunk].nbytes, ichunks; init=0))
    reading, writing = Base.Semaphore(depth), Base.Semaphore(depth)
    failed, stopped = Threads.Atomic{Bool}(false), Threads.Atomic{Bool}(false)
    firsterror = Ref{Any}(nothing)
    @sync for ichunk in ichunks
        chunk = chunks[ichunk]
        Base.acquire(reading)
        if failed[] || cancelled[]
            Base.release(reading)
            cancelled[] && (stopped[] = true)
            break
        end
        Threads.@spawn begin
            buffers = Vector{UInt8}[]
            isreading, iswriting = true, false
            try
                for _ in inputs
                    push!(buffers, take!(pool))
                end
                if cancelled[]
                    stopped[] = true
                    return
                end
                read_chunk!(buffers, inputs, chunk)
                GC.@preserve buffers begin
                    x = wrap_bytes(chunk.T, pointer(buffers[1]), chunk.nbytes)
                    for buffer in buffers[2:end]
                        reducer_chunk!(x, wrap_bytes(chunk.T, pointer(buffer), chunk.nbytes))
                    end
                end
                # move to the write stage, keeping only the reduced chunk, so that the next chunk can be read
                while length(buffers) > 1
                    put!(pool, pop!(buffers))
                end
                Base.acquire(writing)
                iswriting = true
                Base.release(reading)
                isreading = false
                failed[] && return
                if cancelled[]
                    stopped[] = true
                    return
                end
                checkpoint_write_chunk(output, ichunk, length(chunks), view(buffers[1], 1:chunk.nbytes), chunk.offset, copy)
            catch e
                Threads.atomic_xchg!(failed, true) || (firsterror[] = CapturedException(e, catch_backtrace()))
            finally
                # buffers go back before slots, so a chunk that gets a slot always finds its buffers in the pool
                foreach(buffer->put!(pool, buffer), buffers)
                iswriting && Base.release(writing)
                isreading && Base.release(reading)
            end
        end
    end
    failed[] && throw(firsterror[])
    stopped[] ? :cancelled : :done
end

"""
    Schedulers.reduce_streaming(reducer_chunk!, inputs, output, layout, chunkbytes, depth)

Reduce the streaming checkpoints `inputs` into the new streaming checkpoint `output`, chunk by chunk.  For
each chunk, all inputs are read at once and reduced with `reducer_chunk!`, and the reduced chunk is written to
`output` right away.  Reading and writing are separate stages: up to `depth` chunks are read at once, and up to
`depth` reduced chunks are written at once, so later chunks are read while earlier ones are written.  Memory use
is bounded by `(length(inputs)+1)*depth*chunkbytes`.  `output` becomes visible only when all of its chunks are
written.
"""
function reduce_streaming(reducer_chunk!, inputs, output, layout, chunkbytes, depth)
    chunks = checkpoint_chunks(layout, chunkbytes)
    nbytes = sum(last, layout; init=0)
    @debug "reduce_streaming, reducing $(length(inputs)) checkpoints of $nbytes bytes in $(length(chunks)) chunks"
    tic = time()
    try
        reduce_chunks!(reducer_chunk!, inputs, output, layout, chunks, eachindex(chunks), depth)
        checkpoint_commit(output, fill(1, length(chunks)))
    catch
        abort_checkpoint(output)
        rethrow()
    end
    elapsed = time() - tic
    @debug "reduce_streaming, done in $(round(elapsed; digits=1)) seconds, reading at $(round(length(inputs)*nbytes/elapsed/1e9; digits=2)) GB/s and writing at $(round(nbytes/elapsed/1e9; digits=2)) GB/s"
    nothing
end

"""
    status = Schedulers.reduce_streaming_part(reducer_chunk!, inputs, output, layout, chunkbytes, depth, part, nparts; copy=1, id=0)

Like `reduce_streaming`, but only reduce part `part` of `nparts` of the chunks (see `Schedulers.part_chunks`), as
copy `copy` of them, and neither commit nor abort `output`.  The parts of a merge, and copies of them, can run on
several workers at once, each writing its own chunks of `output`, which is committed, with `checkpoint_commit`, once a
copy of each part is done.  A copy with an `id` stops once `Schedulers.cancel_copy(id)` runs on its worker, even if that
runs before the copy starts.  Returns `:done` if all of the chunks of the part were written, and `:cancelled` otherwise.
"""
function reduce_streaming_part(reducer_chunk!, inputs, output, layout, chunkbytes, depth, part, nparts; copy=1, id=0)
    chunks = checkpoint_chunks(layout, chunkbytes)
    ichunks = part_chunks(chunks, part, nparts)
    nbytes = sum(ichunk->chunks[ichunk].nbytes, ichunks; init=0)
    # a copy of a whole merge logs like `reduce_streaming`
    what = nparts == 1 ? "reduce_streaming" : "reduce_streaming_part"
    if nparts == 1
        @debug "reduce_streaming, reducing $(length(inputs)) checkpoints of $nbytes bytes in $(length(chunks)) chunks, copy $copy"
    else
        @debug "reduce_streaming_part, reducing part $part of $nparts, chunks $ichunks of $(length(chunks)) ($nbytes bytes), of $(length(inputs)) checkpoints, copy $copy"
    end
    cancelled = Threads.Atomic{Bool}(false)
    if id != 0
        lock(COPIES_LOCK) do
            # the cancel can reach the worker before the copy starts: the copy then starts cancelled
            pop!(CANCELLED_BEFORE_START, id, nothing) === nothing || (cancelled[] = true)
            COPIES[id] = cancelled
        end
    end
    tic = time()
    status = try
        reduce_chunks!(reducer_chunk!, inputs, output, layout, chunks, ichunks, depth; copy, cancelled)
    finally
        id == 0 || lock(()->delete!(COPIES, id), COPIES_LOCK)
    end
    elapsed = time() - tic
    if status === :done
        @debug "$what, done in $(round(elapsed; digits=1)) seconds, reading at $(round(length(inputs)*nbytes/elapsed/1e9; digits=2)) GB/s and writing at $(round(nbytes/elapsed/1e9; digits=2)) GB/s"
    else
        @debug "$what, cancelled after $(round(elapsed; digits=1)) seconds"
    end
    status
end

#=
The copies of parts of merges that run on this worker, by id: a copy stops once it is cancelled, for example when
another copy of the same part finished first (see `reduce_streaming_part`).  A cancel can reach the worker before its
copy starts, since the master sends it as soon as it knows that the copy lost, and the copy starts on a thread of its
own: it is kept in `CANCELLED_BEFORE_START` until the copy starts.  A cancel can also arrive after its copy stopped, and
those are forgotten after an hour.
=#
const COPIES = Dict{Int,Threads.Atomic{Bool}}()
const CANCELLED_BEFORE_START = Dict{Int,Float64}()
const COPIES_LOCK = ReentrantLock()

# stop the copy `id` that runs on this worker, or that starts on it next
function cancel_copy(id)
    lock(COPIES_LOCK) do
        cancelled = get(COPIES, id, nothing)
        if cancelled === nothing
            now = time()
            filter!(((_, t),)->now - t < 3600, CANCELLED_BEFORE_START)
            CANCELLED_BEFORE_START[id] = now
        else
            cancelled[] = true
        end
    end
    nothing
end

#=
Split `chunks` into `nparts` contiguous ranges of about the same number of bytes, none of them empty
(`nparts <= length(chunks)`).
=#
function part_ranges(chunks, nparts)
    n = length(chunks)
    1 <= nparts <= n || throw(ArgumentError("can not split $n chunks into $nparts parts"))
    nbytes = sum(chunk->chunk.nbytes, chunks; init=0)
    offsets = [chunk.offset for chunk in chunks]
    starts = zeros(Int, nparts)
    for p in 1:nparts
        # the chunk boundary nearest to the start of the p-th share of the bytes, leaving at least one chunk to every part
        target = div((p - 1)*nbytes, nparts)
        i = searchsortedfirst(offsets, target)
        if i > 1 && (i > n || target - offsets[i-1] < offsets[i] - target)
            i -= 1
        end
        starts[p] = clamp(i, p == 1 ? 1 : starts[p-1] + 1, n - nparts + p)
    end
    [starts[p]:(p == nparts ? n : starts[p+1] - 1) for p in 1:nparts]
end

"""
    ichunks = Schedulers.part_chunks(chunks, part, nparts)

The indices of the chunks, of all the chunks `chunks` of a streaming checkpoint, that part `part` of `nparts` of a
merge reduces: a contiguous range, with about the same number of bytes in every part.
"""
part_chunks(chunks, part, nparts) = part_ranges(chunks, nparts)[part]

# the largest number of parts that a merge can be split into, each of at least `partbytes` bytes, and of whole chunks
max_merge_parts(chunks, partbytes) = clamp(fld(sum(chunk->chunk.nbytes, chunks; init=0), partbytes), 1, max(1, length(chunks)))

# write the local result of a map worker as a streaming checkpoint, straight from the memory of its arrays
function save_checkpoint_streaming(fetch_method, checkpoint, _localresult, ::Type{T}, chunkbytes, depth) where {T}
    x = fetch_method(_localresult)::T
    arrays = checkpoint_arrays(x)
    chunks = checkpoint_chunks(checkpoint_layout(x), chunkbytes)
    tic = time()
    try
        foreach_chunk(chunks, depth) do ichunk, chunk
            a = arrays[chunk.array]
            GC.@preserve a checkpoint_write_chunk(checkpoint, ichunk, length(chunks), wrap_bytes(UInt8, pointer(a) + chunk.arrayoffset, chunk.nbytes), chunk.offset, 1)
        end
        checkpoint_commit(checkpoint, fill(1, length(chunks)))
    catch
        abort_checkpoint(checkpoint)
        rethrow()
    end
    elapsed = time() - tic
    @debug "save_checkpoint_streaming, wrote $(sum(sizeof, arrays; init=0)) bytes in $(round(elapsed; digits=1)) seconds, $(round(sum(sizeof, arrays; init=0)/elapsed/1e9; digits=2)) GB/s"
    nothing
end

#=
Reduce the streaming checkpoints `inputs` into the arrays of `x`, in place.  If `done` is given, chunks marked
in it are skipped, and chunks are marked once reduced, so that a failed call can be retried without reducing
any chunk twice.
=#
function reduce_into!(reducer_chunk!, x, inputs, chunkbytes, depth; done=nothing)
    arrays = checkpoint_arrays(x)
    chunks = checkpoint_chunks(checkpoint_layout(x), chunkbytes)
    pool = buffer_pool(length(inputs)*depth, maximum(chunk->chunk.nbytes, chunks; init=0))
    foreach_chunk(chunks, depth) do ichunk, chunk
        done !== nothing && done[ichunk] && return
        buffers = [take!(pool) for _ in inputs]
        try
            read_chunk!(buffers, inputs, chunk)
            a = arrays[chunk.array]
            GC.@preserve a buffers begin
                y = wrap_bytes(chunk.T, pointer(a) + chunk.arrayoffset, chunk.nbytes)
                for buffer in buffers
                    reducer_chunk!(y, wrap_bytes(chunk.T, pointer(buffer), chunk.nbytes))
                end
            end
            done !== nothing && (done[ichunk] = true)
        finally
            foreach(buffer->put!(pool, buffer), buffers)
        end
    end
    x
end

load_checkpoint_streaming(zeros, checkpoint, ::Type{T}, chunkbytes, depth) where {T} = reduce_into!(copyto!, zeros()::T, [checkpoint], chunkbytes, depth)

"""
    Schedulers.checkpoint_read!(checkpoint, buffer, offset)

Read `length(buffer)` bytes of the streaming checkpoint `checkpoint` into `buffer`, starting `offset` bytes
into the checkpoint.

Together with `checkpoint_write_chunk`, `checkpoint_commit` and `checkpoint_abort`, this is the storage
interface of streaming reductions (`reduce_streaming=true`).  Methods are provided for local paths (for
example on a shared file system), and for Azure blobs when AzStorage is loaded.  Add methods for other
storage.
"""
function checkpoint_read!(checkpoint::AbstractString, buffer, offset)
    open(checkpoint) do io
        seek(io, offset)
        GC.@preserve buffer unsafe_read(io, pointer(buffer), length(buffer))
    end
    nothing
end
checkpoint_read!(checkpoint, buffer, offset) = streaming_unsupported(checkpoint)

"""
    Schedulers.checkpoint_write_chunk(checkpoint, ichunk, nchunks, buffer, offset, copy)

Write `buffer`, chunk `ichunk` of `nchunks`, to the streaming checkpoint `checkpoint`, at byte `offset`, as copy
`copy` of the chunk.  Chunks are written concurrently and in any order, and must not be visible until
`checkpoint_commit` is called.  Several copies of a chunk can be written at once, by different workers (see
`reduce_partcopies`), and `checkpoint_commit` picks the copy of each chunk to keep.  Azure blobs keep each copy of a
chunk as a block of its own (see `Schedulers.chunk_blockid`); local paths keep one copy of each chunk, which copies
overwrite with the same bytes.
"""
function checkpoint_write_chunk(checkpoint::AbstractString, ichunk, nchunks, buffer, offset, copy)
    # copies of a chunk hold the same bytes, so they share the partial file
    open(partial_checkpoint(checkpoint); write=true, create=true, truncate=false) do io
        seek(io, offset)
        GC.@preserve buffer unsafe_write(io, pointer(buffer), length(buffer))
    end
    nothing
end
checkpoint_write_chunk(checkpoint, ichunk, nchunks, buffer, offset, copy) = streaming_unsupported(checkpoint)

"""
    Schedulers.checkpoint_commit(checkpoint, copies)

Make the chunks written with `checkpoint_write_chunk` visible as the streaming checkpoint `checkpoint`, in a single
step, keeping copy `copies[i]` of chunk `i`.
"""
function checkpoint_commit(checkpoint::AbstractString, copies)
    partial = partial_checkpoint(checkpoint)
    isfile(partial) || touch(partial) # a result without any data
    mv(partial, checkpoint; force=true)
    nothing
end
checkpoint_commit(checkpoint, copies) = streaming_unsupported(checkpoint)

"""
    Schedulers.checkpoint_abort(checkpoint)

Discard the chunks of a streaming checkpoint that are not part of it: all of its chunks if it was not committed, and
those that copies wrote after it was committed.
"""
checkpoint_abort(checkpoint::AbstractString) = (rm(partial_checkpoint(checkpoint); force=true); nothing)
checkpoint_abort(checkpoint) = streaming_unsupported(checkpoint)

partial_checkpoint(checkpoint::AbstractString) = checkpoint * ".partial"

"""
    id = Schedulers.chunk_blockid(ichunk, copy)

The id of copy `copy` of chunk `ichunk` of a streaming checkpoint, for storage that keeps copies of a chunk apart by
id, as Azure blobs keep blocks: 16 letters and digits, so a valid base64 string, and of the same length for every
chunk and copy, as Azure requires of the blocks of a blob.
"""
function chunk_blockid(ichunk, copy)
    (1 <= ichunk <= 10^8 && 1 <= copy < 10^6) || throw(ArgumentError("no block id for copy $copy of chunk $ichunk"))
    string("c", lpad(copy, 6, '0'), "k", lpad(ichunk - 1, 8, '0'))
end

streaming_unsupported(checkpoint) = error("Schedulers: streaming reductions do not support checkpoints of type $(typeof(checkpoint)); add methods to `Schedulers.checkpoint_read!`, `checkpoint_write_chunk`, `checkpoint_commit` and `checkpoint_abort`")

export SchedulerOptions, epmap, epmapreduce!, trigger_reduction!, total_tasks, pending_tasks, complete_tasks
export DemandFeed, DemandObservation, request_evaluation

end
