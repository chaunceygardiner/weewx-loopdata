---
title: How LoopData works
layout: default
nav_order: 14
---

# How LoopData works

[weewx-loopdata manual](https://chaunceygardiner.github.io/weewx-loopdata/) · [weewx-loopdata on GitHub](https://github.com/chaunceygardiner/weewx-loopdata) · [Report an issue](https://github.com/chaunceygardiner/weewx-loopdata/issues)

---

You don't need this page to use LoopData — it's here for the curious, and
for anyone weighing what a big declaration costs.

## Two threads, one queue

LoopData is a WeeWX `StdService`.  On the engine thread it does its setup:
parse the `[LoopData]` configuration, build every enabled report's merged
configuration and collect the fields each
[declares](declaring-fields.html), and keep, per declaring report, what
it renders with — its Formatter and Converter, its `[Texts]` and
`[Almanac]` names, its `$station`, its trend window and windrose bands.
(The old station-wide fields line, where present, is one more such
context, rendered through `target_report`.)  It then spawns a separate
daemon thread — the loop processor — and the two are joined by a simple
queue.  Every arriving loop packet is put on the queue; all per-packet
work (accumulation, rendering, writing, rsync) happens on the processor
thread, off the WeeWX engine thread.

## Accumulate once, render per report

The accumulators are shared.  Their unit system is the database's, and
the observation types and periods they track are the union of what every
report declared, so a packet is added to each accumulator exactly once
however many reports there are.  Rendering is then per report: each
report's fields are read off the same accumulators through that report's
own converter, formatter and texts, and land under its name in the file.
The almanac and station evaluators are per report too, because what they
cache is a rendered value.

Two report settings reach the accumulators rather than the renderers.  A
trend is the change across a window of the report's `time_delta`, so a
trend accumulator is sized to it — and a short trend cannot be read off a
long accumulator, whose endpoints are the whole window.  A windrose bands
every sample as it arrives, so its accumulators are built with the
report's edges.  LoopData keys both by the resolved value rather than by
the report: reports that agree share one accumulator, and only a report
that differs gets a second.  On a station whose reports inherit their
settings from `[StdReport] [[Defaults]]` — most stations — the accumulator
set is exactly what it would be for one report.

Once the thread starts and the accumulators are built, LoopData reads the
database only one more time, shortly
[after a restart](#after-a-restart), and never consults WeeWX's
accumulators.  Its
connection to the WeeWX main thread is the queue: `NEW_LOOP_PACKET` is
bound to queue each loop packet, and when weewxd stops — or rebuilds its
engine after a driver error — the service queues a stop signal and waits
for the thread to finish the packet in hand, so the thread removes its
temp file on the way out rather than being killed mid-write.  Should the
thread ever die, its traceback is logged and packets are no longer queued
to it; the file simply stops updating, and the log says so once.

One more thing travels that same queue.  `NEW_ARCHIVE_RECORD` is bound so
that the earliest record the archive holds — the start of the
[`alltime` span](field-reference.html#span-properties) — stays current on
a station whose archive was still empty when LoopData started.  The
archive record carries its own timestamp, so this costs no database
access, and because it rides the queue the processor applies it *between*
packets: no file can carry an `alltime.start` that disagrees with the
`alltime.length` written beside it.

## After a restart

When weewxd restarts, the archive interval it interrupts is not in the
database yet, so the totals LoopData builds on the first loop packet lack
whatever fell since the last archive record.  A console with archive memory
measured it all the same, and hands over its record when the interval ends.

LoopData waits for that record, the first one that is no older than its own
first packet, and for WeeWX to finish saving any others that came with it.
Then the processor thread builds `hour`, `day` and the longer periods from
the database once more, adds the packets newer than the record, and carries
on with the result.  Rain, gusts and highs from the time weewxd was down
appear at that moment.  Until then, one archive interval plus
`archive_delay` as a rule, the totals are short by what was missed.  The log
says when it is done
(`Rebuilt the live totals at the ... archive record`).

A rolling window is not rebuilt.  Its totals — rain, ET, lightning strikes —
are given what the record holds and the packets did not: if weewxd came back
with four minutes of the interval left and saw two bucket tips, and the
record says 0.03, then 0.01 was missed.  It is dated to the middle of the
time missed, and leaves each window when that moment does.  If several
records arrive at once, each is treated this way.  The averages,
highs, lows and wind in a rolling window lack the time weewxd was down until
it is older than the window.

For the archive interval of the restart, `hour`, `day` and the longer periods
have what the record has, as WeeWX's reports do; an observation the record
lacks is without that interval.  Highs and lows the packets saw are kept.

The join between the record and the packets after it is good to a few
seconds.  Most drivers report rain as the change since the packet before, so
a bucket tip between the last packet before the record's time and that time is
in the record and in the next packet too, and is counted twice; if packets
stop for a while just then, so is the rain of that while.  And the console
times its records by its own clock where most drivers stamp packets with the
computer's, so rain within the difference between the two (WeeWX lets it
reach `max_drift`, 5 seconds by default) can be counted twice or missed.

With software record generation WeeWX makes each record from the packets it
saw, so the database has the same hole and there is nothing to recover.

## Only what you ask for

LoopData gathers at startup only what is needed to prime its accumulators
for the fields the reports declared.  For example, if any report declares
a week field (`week.rain.sum`), daily summaries for the week are read to
prime the week accumulator.  If no week field is included, no work is done —
ditto for `alltime`, `rainyear`, `year`, `month`, `hour`, `1h`–`24h` and
`1m`–`1440m` accumulators.  They are populated only if they are used.

Likewise, only the necessary observation types are tracked: if no report
declares any form of `month.barometer`, the month accumulator does not
accumulate barometer readings.  Packets are pruned to the needed
obstypes before accumulation.

Accumulator priming happens on the first loop packet, not earlier — day
accumulators come from the database's daily summary, the longer spans from
day summaries plus archive records, and one continuous accumulator per
rolling/trend period.  A rolling window takes the archive records that fall
in it, except one that covers more time than the window itself: with
5-minute records, `1m` to `4m` start from loop packets alone.

A period's [span properties](field-reference.html#span-properties) are free
of all this: `week.start` is a property of the week itself, not of anything
the week accumulated, so it is computed from the packet's own time and
needs no accumulator at all.  A report may declare `week.start.raw` and no
other week field, and still get it on every packet.

## Continuous accumulators

The rolling windows (`1m`–`1440m`, `1h`–`24h`, and `trend`, which is just a
rolling window sized by the report's `time_delta`) are backed by LoopData's
core invention: continuous accumulators.  Each keeps running sums plus a
minimal homegrown min/max-tracking mapping (`MinMaxDict` — two heaps with
lazy deletion, mapping value → timestamps).  As entries age out of the
window, their contributions are subtracted and min/max stay O(log n)
amortized — values are never recomputed from scratch, no matter how large
the window.  (Versions 3.0–3.9 used the `sortedcontainers` package for
this; 4.0 replaced it with `MinMaxDict`, which is faster at every key count
and dropped the extension's last third-party dependency.)

`wind` is a composite observation assembled from
windSpeed/windDir/windGust/windGustDir, which is what gives the extra
aggregates `gustdir`, `rms`, `vecavg` and `vecdir`.

## Almanac and station fields

[Almanac fields](almanac-fields.html) follow the same
stay-off-the-engine-thread pattern: they touch no accumulators and are
evaluated on the processor thread, with per-field caching so only values
that actually change (positions, distances, phase) are recomputed on every
loop packet — see
[the caching table](almanac-fields.html#cost-is-managed-automatically).
[Station fields](station-fields.html) similarly compute the constant
attributes once, and recompute only `uptime`/`os_uptime` per packet.

## Atomic writes

The json file is written as a temp file in the same directory and then
renamed over the target, so a reader can never see a partial file.  The
temp file exists only for the duration of a write; when the thread stops it
removes the name it was using, so a stop leaves nothing behind.  If
rsync is enabled, the upload happens after the write, with time bounds that
keep a dead remote from stalling the processor thread and a staleness check
(`skip_if_older_than`) that drops old packets rather than shipping them
late — see [Syncing to a remote server](rsync.html).
