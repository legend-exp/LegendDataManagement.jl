# This file is a part of LegendDataManagement.jl, licensed under the MIT License (MIT).

"""
    dataprod_config(data::LegendData)

Returns the Julia data production configuration for `data`.

The configuration is the `config` entry of the metadata `jldataprod` (or
`dataprod`, if the metadata has no `jldataprod`). Use
`dataprod_config(data)(valsel::AnyValiditySelection)` to also set the
time/category validity selection for the configuration.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
filekey = FileKey("l200-p02-r006-cal-20221226T200846Z")
dataprod_config(l200)(filekey)
```

or

```julia
l200 = LegendData(:l200)
vsel = ValiditySelection("20221226T200846Z", :cal)
dataprod_config(l200)(vsel)
```

See also [`pydataprod_config`](@ref).
"""
function dataprod_config(data::LegendData)
    metadata = data.metadata
    # ToDo: Remove fallback to `data.dataprod` when no longer required.
    dataprod_metadata = hasproperty(metadata, :jldataprod) ? metadata.jldataprod : metadata.dataprod
    dataprod_metadata.config
end
export dataprod_config


"""
    dataprod_parameters(data::LegendData)

Returns the data production parameters of `data`, i.e. `data.par`.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
dataprod_parameters(l200)
```

See also [`pydataprod_parameters`](@ref).
"""
function dataprod_parameters(data::LegendData)
    data.par
end
export dataprod_parameters


"""
    pydataprod_config(data::LegendData)

Returns the Python data production configuration for `data`.

The configuration is the `config` entry of the metadata `pydataprod` (or
`dataprod`, if the metadata has no `pydataprod`). Use
`pydataprod_config(data)(valsel::AnyValiditySelection)` to also set the
time/category validity selection for the configuration.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
filekey = FileKey("l200-p02-r006-cal-20221226T200846Z")
pydataprod_config(l200)(filekey)
```

or

```julia
l200 = LegendData(:l200)
vsel = ValiditySelection("20221226T200846Z", :cal)
pydataprod_config(l200)(vsel)
```

See also [`dataprod_config`](@ref).
"""
function pydataprod_config(data::LegendData)
    metadata = data.metadata
    # ToDo: Remove fallback to `data.dataprod` when no longer required.
    dataprod_metadata = hasproperty(metadata, :pydataprod) ? metadata.pydataprod : metadata.dataprod
    dataprod_metadata.config
end
export pydataprod_config


"""
    pydataprod_parameters(data::LegendData)

Returns the data production parameters of `data`, i.e. `data.par`.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
pydataprod_parameters(l200)
```

See also [`dataprod_parameters`](@ref).
"""
function pydataprod_parameters(data::LegendData)
    data.par
end
export pydataprod_parameters


const _cached_partitioninfo = LRU{Tuple{UInt, Symbol, Symbol}, IdDict{DataPartition, Table}}(maxsize = 300)
function _get_partitions(data::LegendData, label::Symbol, category::DataCategoryLike)
    category = Symbol(category)
    rinfo = runinfo(data)
    pd = IdDict{Symbol, Vector{Tuple{DataPeriod, DataRun}}}()

    # Merge default and Detector-specific partitions
    if !haskey(data.metadata.datasets, Symbol("$(category)_groupings"))
        throw(ArgumentError("Groupings for category \"$category\" not found"))
    end
    partitions = merge(
        (v1, v2) -> v2,
        data.metadata.datasets[Symbol("$(category)_groupings")].default,
        get(data.metadata.datasets[Symbol("$(category)_groupings")], label, PropDict()),
    )

    # Convert partition definitions into a mapping from detector name to (period, run) tuples
    for (n, pr) in partitions
        pd[n] = Tuple{DataPeriod, DataRun}[]
        for (p, r) in pr
            append!(pd[n], tuple.(Ref(DataPeriod(p)), parse_runs(r)))
        end
    end

    # Keep only period, run, and the selected category. The runs are selected first, so that a
    # partition without analysis runs in the run information (e.g. of a dataset) gets an empty
    # table of the same type.
    IdDict(DataPartition.(keys(pd)) .=> [
        let sel = filter(row -> (row.period, row.run) in pr && getproperty(row, category).is_analysis_run, rinfo)
            Table(NamedTuple{(:period, :run, category)}((sel.period, sel.run, getproperty(sel, category))))
        end
        for pr in values(pd)
    ])
end


"""
    partitioninfo(data::LegendData, det::DetectorIdLike, cat::DataCategoryLike)
    partitioninfo(data::LegendData, det::DetectorIdLike, part::DataPartition)
    partitioninfo(data::LegendData, det::DetectorIdLike, cat::DataCategoryLike, period::DataPeriod)
    partitioninfo(data::LegendData, det::DetectorIdLike, cat::DataCategoryLike, period::DataPeriodLike, run::DataRunLike)
    partitioninfo(data::LegendData, ch::ChannelId, args...)

Returns the cross-period data partitions of a detector, as defined in the
metadata `datasets/<category>_groupings`.

The partitions of a detector are the entries of the groupings that are
specific to the detector, merged over the `default` entries. The methods
return

* `IdDict{DataPartition, Table}` for `(det, cat)`: a dictionary that maps each partition to a table with the columns `period`, `run` and a column named like the category that holds the run information of the category (see [`runinfo`](@ref)). Only analysis runs are included.
* `Table` for `(det, part)`: the table of the partition `part`.
* `Vector{DataPartition}` for `(det, cat, period)`: the sorted partitions that contain the period.
* `Vector{DataPartition}` for `(det, cat, period, run)`: the sorted partitions that contain the run.

A [`ChannelId`](@ref) in place of the detector is converted to the detector
of the first calibration run. A `Symbol` or `String` in place of `cat` in the
form `(det, p, cat)` is interpreted as a partition or a period.

## Arguments
* `data::LegendData`: The data that holds the metadata.
* `det::DetectorIdLike`: The detector.
* `cat::DataCategoryLike`: Analysis category to select the groupings, e.g. `:cal` or `:phy`. An `ArgumentError` is thrown if the metadata has no groupings for the category.
* `part::DataPartition`: Partition to select.
* `period`, `run`: Period and run to select the partitions of.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
partitioninfo(l200, :V00000A, :cal)
partitioninfo(l200, :V00000A, :cal, DataPeriod(3))
partitioninfo(l200, :V00000A, DataPartition(1))
```

See also [`get_partition_combined_periods`](@ref).
"""
function partitioninfo end
export partitioninfo

partitioninfo(data::LegendData, det::DetectorIdLike, cat::DataCategoryLike) = _get_partitions(data, Symbol(DetectorId(det)), cat)
partitioninfo(data::LegendData, det::DetectorIdLike, part::DataPartition) = partitioninfo(data, det, part.cat)[part]
partitioninfo(data::LegendData, det::DetectorIdLike, cat::DataCategoryLike, period::DataPeriod) = sort(Vector{DataPartition}([p for (p, pinfo) in partitioninfo(data, det, cat) if period in pinfo.period]))
function partitioninfo(data, det, p::Union{Symbol, AbstractString}, cat::DataCategoryLike)
    if _can_convert_to(DataPartition, p)
        partitioninfo(data, det, DataPartition(p))
    elseif _can_convert_to(DataPeriod, p)
        partitioninfo(data, det, cat, DataPeriod(p))
    else 
        throw(ArgumentError("Invalid specification \"$p\". Must be of type DataPartition or DataPeriod"))
    end
end
partitioninfo(data, det, cat, period::DataPeriodLike, run::DataRunLike) = sort(Vector{DataPartition}([p for (p, pinfo) in partitioninfo(data, det, cat) if any(map(row -> row.period == DataPeriod(period) && row.run == DataRun(run), pinfo))]))

Base.Broadcast.broadcasted(f::typeof(partitioninfo), data::LegendData, det::DetectorId, p::Vector{<:DataPeriod}, cat::DataCategoryLike) = unique(vcat(f.(Ref(data), Ref(det), Ref(cat), p)...))
Base.Broadcast.broadcasted(f::typeof(partitioninfo), data::LegendData, det::DetectorId, p::Vector{<:DataPartition}) = vcat(f.(Ref(data), Ref(det), p)...)
Base.Broadcast.broadcasted(f::typeof(partitioninfo), data::LegendData, det::Vector{DetectorId}, p::DataPeriod, cat::DataCategoryLike) = f.(Ref(data), det, Ref(cat), Ref(p))

# support old method where the ChannelId was passed
function partitioninfo(data::LegendData, ch::ChannelId, args...)
    det = channelinfo(data, first(filter(!ismissing, runinfo(data).cal.startkey)), ch).detector
    partitioninfo(data, det, args...)
end

Base.Broadcast.broadcasted(f::typeof(partitioninfo), data::LegendData, ch::ChannelId, p::Vector{<:DataPeriod}, cat::DataCategoryLike) = unique(vcat(f.(Ref(data), Ref(ch), Ref(cat), p)...))
Base.Broadcast.broadcasted(f::typeof(partitioninfo), data::LegendData, ch::ChannelId, p::Vector{<:DataPartition}) = vcat(f.(Ref(data), Ref(ch), p)...)
Base.Broadcast.broadcasted(f::typeof(partitioninfo), data::LegendData, ch::Vector{ChannelId}, p::DataPeriod, cat::DataCategoryLike) = f.(Ref(data), ch, Ref(cat), Ref(p))


"""
    get_partition_combined_periods(data::LegendData, period::DataPeriodLike; dets::Vector{<:DetectorIdLike} = DetectorIdLike[], chs::Vector{<:ChannelIdLike} = ChannelIdLike[])

Returns the periods that are combined with `period` in any calibration
partition of the given detectors.

## Keywords
* `dets::Vector{<:DetectorIdLike} = DetectorIdLike[]`: Detectors to consider. All detectors of the metadata `datasets/cal_groupings` are considered if the vector is empty.
* `chs::Vector{<:ChannelIdLike} = ChannelIdLike[]`: Channels to consider, in place of `dets`. Prints a deprecation warning and is converted to detectors with the channel information of the first calibration run of `period`. An `ArgumentError` is thrown if `dets` is not empty as well.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
get_partition_combined_periods(l200, :p03; dets = [:V00000A])
```

See also [`partitioninfo`](@ref).
"""
function get_partition_combined_periods(data::LegendData, period::DataPeriodLike; chs::Vector{<:ChannelIdLike}=ChannelIdLike[], dets::Vector{<:DetectorIdLike}=DetectorIdLike[])
    if !isempty(chs) && !isempty(dets) 
        throw(ArgumentError("The keyword argument `chs` is deprecated, please pass a `Vector{<:DetectorIdLike}` using the keyword argument `dets`."))
    elseif !isempty(chs)
        @warn "The keyword argument `chs` is deprecated, please pass a `Vector{<:DetectorIdLike}` using the keyword argument `dets`."
        rinfo = runinfo(data, period)
        chinfo = channelinfo(data, first(rinfo.cal.startkey))
        dets = chinfo.detector[broadcast(ch -> findfirst(r -> r.channel == ch, chinfo), chs)]
    end
    _get_partition_combined_periods(data, period, dets)
end
export get_partition_combined_periods

const _cached_combined_partitions = LRU{Tuple{UInt, Symbol, Vector{Symbol}}, Vector{DataPeriod}}(maxsize = 300)
function _get_partition_combined_periods(data::LegendData, period::DataPeriodLike, dets::Vector{<:DetectorIdLike})
    period = Symbol(DataPeriod(period))
    dets   = Symbol[Symbol(DetectorId(d)) for d in dets]
    get!(_cached_combined_partitions, (objectid(data), period, dets)) do
        # load partition information
        parts = data.metadata.datasets.cal_groupings
        # if chs is empty, check for all keys
        if isempty(dets)
            dets = collect(keys(parts))
        end
        # add default
        push!(dets, :default)
        # get all combined periods
        result::Vector{DataPeriod} = unique([DataPeriod(p) for (det, det_parts) in parts if det in dets for (_, detp) in det_parts if period in keys(detp) for p in keys(detp) if period != p])
        result
    end
end

@deprecate data_partitions(data::LegendData, label::Symbol = :default) IdDict([k.no => v for (k, v) in partitioninfo(data, label)])
export data_partitions

"""
    data_partitions(data::LegendData, label::Symbol = :default)

Deprecated. Use [`partitioninfo`](@ref) instead.
"""
data_partitions

"""
    parse_runs(runs::AbstractVector)::Vector{DataRun}
    parse_runs(run::AbstractString)::Vector{DataRun}

Parses a string or a vector of strings of runs in the format `"rXXX"` (single
run) or `"rXXX..rYYY"` (range of runs). The elements of `runs` are converted
with `String`; an empty vector (an empty YAML list) gives no runs.

Throws an `ArgumentError` for other syntax.

## Examples
```julia
using LegendDataManagement

LegendDataManagement.parse_runs(["r000", "r003..r005"])
```
"""
function parse_runs(rs::AbstractVector)::Vector{DataRun}
    runs::Vector{DataRun} = DataRun[]
    for r in (strip(String(r)) for r in rs)
        m = match(r"^r(\d{3})..r(\d{3})$", r) # format "rXXX..rYYY"
        if !isnothing(m)
            append!(runs, DataRun.(range(parse.(Int, m.captures)...)))
            continue
        end
        m = match(r"^(r\d{3})$", r) # format "rXXX"
        if !isnothing(m)
            push!(runs, DataRun(Symbol(first(m.captures))))
            continue
        end
        throw(ArgumentError("Invalid syntax to describe run ranges: $(r)"))   
    end
    runs
end
@inline parse_runs(s::AbstractString) = parse_runs([s])


const _cached_analysis_runs = LRU{Tuple{UInt, DataCategoryLike}, StructVector{@NamedTuple{period::DataPeriod, run::DataRun}}}(maxsize = 100)

"""
    analysis_runs(data::LegendData, cat::DataCategoryLike)

Returns the analysis runs of the category `cat` across all periods as a
`Table` with the columns `period` and `run`, sorted.

The runs are those listed in the metadata `datasets/runlists` for the dataset
`data.dataset`; the dataset `:valid` is used for `:default`. Throws an error if
the dataset is not in the run lists. The result is cached per `data` object.

`analysis_runs(data)` is deprecated, use `analysis_runs(data, :phy)`.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
analysis_runs(l200, :cal)
```

See also [`runinfo`](@ref), [`is_analysis_run`](@ref).
"""
function analysis_runs(data::LegendData, cat::DataCategoryLike)
    Table(sort(get!(_cached_analysis_runs, (objectid(data), cat)) do
        # `:default` names no run list of its own, and the analysis runs are then those of `valid`.
        dataset = data.dataset == :default ? :valid : Symbol(data.dataset)
        haskey(data.metadata.datasets.runlists, dataset) || error("Requested dataset '$dataset' not found in runlists.")
        aruns::PropDict = get(getproperty(data.metadata.datasets.runlists, dataset), Symbol(cat), PropDict())
        periods_and_runs = Vector{@NamedTuple{period::DataPeriod, run::DataRun}}[
            map(run -> (period = DataPeriod(p), run = run), parse_runs(rs))
            for (p, rs) in aruns
        ]
        flat_pr = collect(Iterators.flatten(periods_and_runs))::Vector{@NamedTuple{period::DataPeriod, run::DataRun}}
        StructArray(flat_pr)
    end))
end
export analysis_runs

@deprecate analysis_runs(data::LegendData) analysis_runs(data, :phy)



const _cached_part_groupings = LRU{Tuple{UInt, DataCategoryLike}, StructVector{@NamedTuple{period::DataPeriod, run::DataRun}}}(maxsize = 100)
function _groupings_runs(data::LegendData, group_category::DataCategoryLike)
    Table(sort(get!(_cached_part_groupings, (objectid(data), group_category)) do
        groupings = data.metadata.datasets[Symbol("$(group_category)_groupings")].default

        flat_pr = Vector{@NamedTuple{period::DataPeriod, run::DataRun}}()
        for group in values(groupings)  
            for (p, rs) in group       
                for r in parse_runs(rs) 
                    push!(flat_pr, (period = DataPeriod(p), run = r))
                end
            end
        end

        StructArray(flat_pr)
    end))
end

"""
    phy_groupings_default(data::LegendData)

Returns the runs of all default groupings of the metadata
`datasets/phy_groupings` as a sorted `Table` with the columns `period` and
`run`.

See also [`cal_groupings_default`](@ref), [`partitioninfo`](@ref).
"""
phy_groupings_default(data::LegendData) = _groupings_runs(data, :phy)
export phy_groupings_default


"""
    cal_groupings_default(data::LegendData)

Returns the runs of all default groupings of the metadata
`datasets/cal_groupings` as a sorted `Table` with the columns `period` and
`run`.

See also [`phy_groupings_default`](@ref), [`partitioninfo`](@ref).
"""
cal_groupings_default(data::LegendData) = _groupings_runs(data, :cal)
export cal_groupings_default


const MaybeFileKey = Union{FileKey, Missing}
const _cached_runinfo = LRU{UInt, Table}(maxsize = 300)

"""
    runinfo(data::LegendData)::Table
    runinfo(data::LegendData, period::DataPeriodLike)::Table
    runinfo(data::LegendData, runsel::RunSelLike)::Table
    runinfo(data::LegendData, runsel::RunCategorySelLike)::Table
    runinfo(data::LegendData, filekey::FileKey)::Table

Returns the run information of `data`, optionally restricted to a period, a
run, or the data of one category of a run.

For the dataset `:default` the table holds every run and category of the
metadata `datasets/runinfo`. Another dataset holds what its run lists in
`datasets/runlists` name: the categories listed there, and of each category the
runs listed for it. A run is a row if the dataset lists at least one of its
categories. The result is cached per `data` object.

`runinfo(data)` has one row per run with the columns `period`, `run`, `keys`
and one column per category (e.g. `cal`, `phy`). `keys` is a
[`DataSet`](@ref) with the DAQ cycle keys of all categories of the run, sorted
by time. Each category column is a `Table` with the columns `startkey`,
`endkey`, `livetime`, `runtime`, `is_analysis_run` and `keys` (a `DataSet` of
all DAQ cycle keys of that category, sorted by time, from `datasets/filekeys`).
`runtime` is the time from the first to the last event of the run, `NaN` seconds
if `datasets/runinfo` lacks one of the two timestamps.
`startkey` and `endkey` are `missing` if `datasets/runinfo` records none. Every
set is named after `data.dataset`. A run that has no entry for a category, or
whose category the dataset does not list for it, has `missing` `startkey` and
`endkey`, an empty `keys` set, a livetime and runtime of `NaN` seconds and
`is_analysis_run = false` there.

Every category entry of a run that the table holds must have a non-empty list
of DAQ cycle keys in `datasets/filekeys`. Selecting a category that the
dataset does not have throws an `ArgumentError`.

The selections return the rows of the period or run, or, with a category or a
`FileKey`, the one-row table of that category.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
runinfo(l200)                                   # table of all runs of the dataset
runinfo(l200, :p03)                             # all runs in period p03
runinfo(l200, (:p03, :r005))                    # table with the one row of that run
runinfo(l200, (:p03, :r005, :phy))              # only the :phy entry of that run
runinfo(l200, FileKey("l200-p03-r005-phy-20230312T043356Z"))  # same, via a file key
```

See also [`start_filekey`](@ref), [`is_analysis_run`](@ref), [`livetime`](@ref).
"""
function runinfo(data::LegendData)
    get!(_cached_runinfo, objectid(data)) do
        rinfo = PropDict(data.metadata.datasets.runinfo)
        fkdb = data.metadata.datasets.filekeys
        fkdb isa NoSuchPropsDBEntry && throw(ArgumentError("No DAQ cycle key lists found in metadata datasets/filekeys"))

        # Detect categories dynamically (as Symbols)
        categories = unique(Symbol.(reduce(vcat, (collect(keys(ri)) for (_, runs) in rinfo for (_, ri) in runs))))
        invalid = filter(cat -> !_can_convert_to(DataCategory, cat), categories)
        if !isempty(invalid)
            # TODO: throw an ArgumentError once datasets/runinfo names only valid data categories.
            @warn "Ignoring $(join(invalid, ", ")) in datasets/runinfo: not a valid data category name"
            categories = setdiff(categories, invalid)
        end
        nttype = @NamedTuple{startkey::MaybeFileKey, endkey::MaybeFileKey, livetime::typeof(1.0u"s"), runtime::typeof(1.0u"s"), is_analysis_run::Bool, keys::DataSet}

        # A dataset has the categories that its run lists in datasets/runlists name, and of each
        # category the runs listed there; `:default` has every category and run of datasets/runinfo.
        listed = if data.dataset == :default
            nothing
        else
            runlists = data.metadata.datasets.runlists
            haskey(runlists, data.dataset) || throw(ArgumentError("Dataset $(data.dataset) not found in metadata datasets/runlists"))
            Dict(cat => Set((row.period, row.run) for row in analysis_runs(data, cat))
                 for cat in categories if haskey(runlists[data.dataset], cat))
        end
        isnothing(listed) || (categories = filter(in(keys(listed)), categories))

        function make_row(p, r, ri)
            period, run = DataPeriod(p), DataRun(r)
            fkeys = fkdb[period, run]
            function get_cat_entry(cat)
                if haskey(ri, cat) && (isnothing(listed) || (period, run) in listed[cat])
                    runkey(k) = haskey(ri[cat], k) ? FileKey(data.name, period, run, cat, Timestamp(ri[cat][k])) : missing
                    startkey, endkey = runkey(:start_key), runkey(:end_key)
                    livetime = get(ri[cat], :livetime_in_s, NaN) * u"s"
                    runtime = (get(ri[cat], :end_timestamp, NaN) - get(ri[cat], :start_timestamp, NaN)) * u"s"
                    is_ana_run::Bool = !ismissing(startkey) && (!(cat in (:phy, :cal)) || any(row.period == period && row.run == run for row in analysis_runs(data, cat)))
                    fkeys[cat] isa AbstractVector && !isempty(fkeys[cat]) || throw(ArgumentError("No DAQ cycle keys listed for period $period run $run category $cat in metadata datasets/filekeys"))
                    cat_keys = DataSet(sort(FileKey[FileKey(data.name, period, run, cat, Timestamp(ts)) for ts in fkeys[cat]]; by = Timestamp), data.dataset)
                    # A run spans its DAQ cycles, so both metadata sources name the same first and last key.
                    # TODO: throw once the key lists in datasets/filekeys agree with datasets/runinfo everywhere.
                    ismissing(startkey) || first(cat_keys) == startkey || @warn "Start key $startkey in datasets/runinfo is not the first DAQ cycle key $(first(cat_keys)) in datasets/filekeys"
                    ismissing(endkey) || last(cat_keys) == endkey || @warn "End key $endkey in datasets/runinfo is not the last DAQ cycle key $(last(cat_keys)) in datasets/filekeys"
                    nttype((startkey, endkey, livetime, runtime, is_ana_run, cat_keys))
                else
                    nttype((missing, missing, NaN*u"s", NaN*u"s", false, DataSet(FileKey[], data.dataset)))
                end
            end
            cats = NamedTuple{Tuple(categories)}(Tuple(get_cat_entry(cat) for cat in categories))
            (; period, run, keys = DataSet(sort(reduce(vcat, [c.keys for c in cats]); by = Timestamp), data.dataset), cats...)
        end

        # The table holds the runs with at least one category in the dataset.
        selected = isnothing(listed) ? nothing : union(Set{Tuple{DataPeriod,DataRun}}(), values(listed)...)

        # Build rows
        rows = [make_row(p, r, ri) for (p, rs) in rinfo for (r, ri) in rs
                if isnothing(selected) || (DataPeriod(p), DataRun(r)) in selected]
        isempty(rows) && throw(ArgumentError("No run information found for dataset $(data.dataset)"))
        flat_pr = sort(StructArray(rows))
        merged_cols = merge(columns(flat_pr), (; [(cat => Table(StructArray(getproperty(flat_pr, cat)))) for cat in categories]...))
        Table(merged_cols)
    end
end
export runinfo


runinfo(data::LegendData, period::DataPeriodLike) = runinfo(data) |> filterby(@pf $period == DataPeriod(period))

function runinfo(data::LegendData, runsel::RunSelLike)
    period, run = runsel
    period, run = DataPeriod(period), DataRun(run)
    t = runinfo(data) |> filterby(@pf $period == period && $run == run)
    if isempty(t)
        throw(ArgumentError("No run information found for period $period run $run"))
    else
        Table(t)
    end
end

function runinfo(data::LegendData, runsel::RunCategorySelLike)
    period, run, category = runsel
    period, run, category = DataPeriod(period), DataRun(run), DataCategory(category)
    rinfo = runinfo(data, (period, run))
    hasproperty(rinfo, Symbol(category)) || throw(ArgumentError("Dataset $(data.dataset) has no category $category"))
    getproperty(rinfo, Symbol(category))
end
runinfo(data, fk::FileKey) = runinfo(data, (fk.period, fk.run, fk.category))
runinfo(data, selectors...) = runinfo(data, selectors)

"""
    start_filekey(data::LegendData, runsel::RunCategorySelLike)
    start_filekey(data::LegendData, filekey::FileKey)

Returns the first file key of the run `(period, run, category)` of `data`, or
`missing` if the metadata records none.

For a `FileKey` the run is that of the file key.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
start_filekey(l200, (:p03, :r005, :phy))
```

See also [`runinfo`](@ref).
"""
function start_filekey end
export start_filekey
start_filekey(data::LegendData, runsel::RunCategorySelLike) = only(runinfo(data, runsel).startkey)
start_filekey(data::LegendData, fk::FileKey) = start_filekey(data, (fk.period, fk.run, fk.category))
start_filekey(data::LegendData, selectors...) = start_filekey(data, selectors)


"""
    livetime(data::LegendData, runsel::RunCategorySelLike)

Returns the livetime of `data` in the run `(period, run, category)`, in
seconds. The livetime is `NaN` seconds if the metadata records none.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
livetime(l200, (:p03, :r005, :phy))
```

See also [`runinfo`](@ref), [`get_exposure`](@ref).
"""
function livetime end
export livetime
livetime(data::LegendData, runsel::RunCategorySelLike) = only(runinfo(data, runsel).livetime)
livetime(data, selectors...) = livetime(data, selectors)

"""
    is_lrun(data::LegendData, runsel::RunCategorySelLike)
    is_lrun(data::LegendData, filekey::FileKey)

Returns `true` if `runsel` is a valid run `(period, run, category)` for `data`
that appears in the metadata with a start file key and, for a dataset other than
`:default`, whose category the run list of the dataset names for the run.

Throws an `ArgumentError` for a run of `runinfo(data)` if the dataset has no
such category.

See also [`runinfo`](@ref), [`is_analysis_run`](@ref).
"""
function is_lrun(data::LegendData, runsel::RunCategorySelLike)::Bool
    period, run, category = runsel
    !isempty(runinfo(data) |> filterby(@pf $period == DataPeriod(period) && $run == DataRun(run))) && !ismissing(start_filekey(data, runsel))
end
is_lrun(data::LegendData, fk::FileKey) = is_lrun(data, (fk.period, fk.run, fk.category))
is_lrun(data::LegendData, selectors...) = is_lrun(data, selectors)
export is_lrun

"""
    LegendDataManagement.is_analysis_phy_run(data::LegendData, runsel::RunSelLike)

Returns `true` if the run `(period, run)` is an analysis run for `data` in the
`phy` category.

See also [`is_analysis_run`](@ref).
"""
is_analysis_phy_run(data::LegendData, runsel::RunSelLike) = only(runinfo(data, runsel).phy.is_analysis_run)

"""
    LegendDataManagement.is_analysis_cal_run(data::LegendData, runsel::RunSelLike)

Returns `true` if the run `(period, run)` is an analysis run for `data` in the
`cal` category.

See also [`is_analysis_run`](@ref).
"""
is_analysis_cal_run(data::LegendData, runsel::RunSelLike) = only(runinfo(data, runsel).cal.is_analysis_run)

"""
    is_analysis_run(data::LegendData, runsel::RunCategorySelLike)
    is_analysis_run(data::LegendData, filekey::FileKey)

Returns `true` if the run `(period, run, category)` is an analysis run of that
category for `data`.

Returns `false` if [`is_lrun`](@ref) is `false` for the run. Throws an
`ArgumentError` if the run information has no such category.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
is_analysis_run(l200, (:p03, :r005, :phy))
is_analysis_run(l200, :p03, :r005, :phy)
```

See also [`analysis_runs`](@ref), [`runinfo`](@ref).
"""
function is_analysis_run end
export is_analysis_run
function is_analysis_run(data::LegendData, runsel::RunCategorySelLike)
    is_lrun(data, runsel) || return false
    only(runinfo(data, runsel).is_analysis_run)
end
is_analysis_run(data::LegendData, fk::FileKey) = is_analysis_run(data, (fk.period, fk.run, fk.category))
is_analysis_run(data::LegendData, selectors...) = is_analysis_run(data, selectors)

const _cached_bad_filekeys = LRU{Tuple{UInt, Vector{Symbol}}, Set{FileKey}}(maxsize = 10^3)

"""
    bad_filekeys(data::LegendData; load_key::Symbol = :all)

Returns the set of file keys to ignore for `data`: those listed under
`load_key` in the metadata `datasets/ignored_daq_cycles`, or under any of its
keys for `:all`.

Throws an `ArgumentError` if `load_key` is neither `:all` nor a key of
`datasets/ignored_daq_cycles`.

## Examples
```julia
using LegendDataManagement

l200 = LegendData(:l200)
bad_filekeys(l200)
```
"""
function bad_filekeys(data::LegendData; load_key::Symbol = :all)
    ignored_keys = Symbol.(keys(PropDict(data.metadata.datasets.ignored_daq_cycles)))
    load_key == :all || load_key in ignored_keys ||
        throw(ArgumentError("No key $load_key in datasets/ignored_daq_cycles, which has $(join(ignored_keys, ", "))"))
    load_keys = load_key == :all ? ignored_keys : [load_key]
    get!(_cached_bad_filekeys, (objectid(data), load_keys)) do
        ignored_data = PropDict(data.metadata.datasets.ignored_daq_cycles)
        Set(vcat([FileKey.(ignored_data[k]) for k in load_keys]...))
    end
end
export bad_filekeys
