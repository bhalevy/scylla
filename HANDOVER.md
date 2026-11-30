# Handover: min_sstable_size defaults via cluster config

**Drop this file (the top commit) before opening or updating a pull request.**

Written 2026-11-30. Continues https://github.com/scylladb/scylladb/pull/31043
(SCYLLADB-3657), which is still on its old branch and old approach.

## What this branch is

A restart of PR 31043 with a different approach, following Avi's comment there
("probably enough just to reduce the default"). Instead of computing the default of
the `min_sstable_size` compaction option from an expected memtable size, the default
is configurable through the cluster config subsystem:

- `vnodes_min_sstable_size`, default 50 MiB (unchanged behavior)
- `tablets_min_sstable_size`, default 4 MiB

Both are integer options, in bytes, at the CLUSTER, KEYSPACE and TABLE scopes. A table
uses the one that matches `uses_tablets()`, and only when `min_sstable_size` isn't set
in its compaction options.

Based on origin/master 3c4cd266ef. Two patches, plus this file:

1. `compaction,test: let the caller provide the min_sstable_size default` -
   `strategy_options_defaults{min_sstable_size}` threaded through
   `make_compaction_strategy()` and the ICS options (TWCS and LCS use them too).
   No behavior change.
2. `db,replica,docs,test: configure the min_sstable_size default per table kind` -
   the two registry options, `table::set_default_min_sstable_size()`, the callbacks
   in `main.cc` (same pattern as `auto_scrub_period_seconds`), user docs, and a
   cluster test.

## Verified (dev mode, dbuild)

- Each patch builds `scylla`, `combined_tests` and `incremental_compaction_test`.
- At the tip: `sstable_compaction_test.cc`, `incremental_compaction_test.cc`,
  `cluster_config_manager_test.cc`, `database_test.cc`,
  `cqlpy/test_compaction_strategy_validation.py`, `cluster/test_cluster_config.py`:
  428 passed.
- The two new tests with `--repeat 100 --max-failures 1`: 200 passed. The cluster
  test takes about 5 seconds.
- After that run, patch 2 was amended to make `set_default_min_sstable_size()`
  exception-safe (see Qodo below). Only `scylla` was rebuilt and
  `test/cluster/test_cluster_config.py` re-run (passed). `combined_tests` was not
  rebuilt after the amend, and the bots were not re-run on it.

## Review findings and their status

CodeRabbit (local CLI):
- Major: `set_compaction_strategy()` can replace the strategy while
  `estimated_pending_compactions()` of the old one is suspended; the caller
  (`replica/table.cc`, `compaction_group_view::estimated_pending_compactions`) goes
  through a reference and doesn't keep the implementation alive. Not fixed: the same
  exposure exists today through `set_schema()` on any ALTER TABLE. This series adds
  one more trigger. Worth its own issue and fix; decide whether it must precede
  this series.
- Unverified: rebuilding the strategy scans all sstables of every compaction group
  without yielding. Not fixed: same as the existing schema-change path.

Qodo (local CLI):
- "New tables miss inherited defaults": declined. CREATE TABLE triggers a config
  refresh, and the cluster test covers a table created after the value was stored.
- "Failed size updates survive retries": fixed in patch 2 (restore the stored value
  if the rebuild throws).
- "Unchanged tables incur strategy rebuilds" (a table that sets `min_sstable_size`
  explicitly is rebuilt anyway when the default changes): not done. It would need
  the table to know the option name. Cheap to add if a reviewer asks.
- Informational: the `= {}` default arguments let a caller silently get 50 MiB.
  Kept, for the tools and tests that build a strategy without a table.

## Open decisions

1. **System keyspaces.** The idea was to give them a much smaller default. That
   isn't reachable through CQL: `ALTER KEYSPACE system` is rejected
   (`alter_keyspace_statement.cc`, "Cannot alter system keyspace"), and ALTER TABLE
   on a system table only allows `memtable_flush_period`. As is, system tables use
   `vnodes_min_sstable_size`, so they keep 50 MiB. Options: a third option for the
   system tables, a built-in constant for tables on the system dirty memory
   manager, or leave as is.
2. **The 4 MiB default.** Rationale: on an 8 GiB shard flushing starts at about
   1.2 GiB of unspooled dirty memory (`threshold * soft_limit / 2`,
   `dirty_memory_manager.cc`); 100 to 200 tablet replicas per shard gives memtables
   of about 6 to 12 MiB under even load. The flusher picks the largest memtable, so
   in steady state the flushed one is about twice the average. 4 MiB is on the
   conservative side of both.
3. **Upgrade effect.** Tablet tables that don't set `min_sstable_size` move from
   50 MiB to 4 MiB as each node is upgraded. Documented in the commit message and
   the draft description.
4. **PR handling.** Either force-push this over `default_min_sstable_size_for_tablets`
   (PR 31043 keeps its history and reviewers) or open a new PR and close the old
   one. The old title ("calculate the default...") no longer fits.
5. **Follow-up idea (not started):** adapt the default over time from the sizes of
   the sstables actually flushed from memtables. Needs research and experiments.
6. Avi's 2026-08-25 comment and Raphael's reply on PR 31043 are still unanswered
   there.

## The previous approach

Local tags in the `~/dev/scylla` checkout (not pushed):

- `default_min_sstable_size_for_tablets-pre-rebase-20261130` - PR 31043 as pushed
  (89ef2fcedf).
- `default_min_sstable_size_for_tablets-expected-memtable-size-20261130` - the same
  series rebased onto 3c4cd266ef and re-reviewed (eaee828e4f). Findings from that
  review, in case the computed approach is revisited:
  - `flush_threshold()` there returns the unspooled soft limit; whether the right
    estimate is that or twice as much depends on the load model (burst vs steady
    state, see decision 2).
  - `tablets_per_shard_goal` is a soft cap that may be exceeded by 2x, not a range
    of "goal to twice the goal" as that series' docs say.
  - About 19 internal tables (`system_distributed.*`, `system.paxos`,
    `system.batchlog*`) share the user memtable memory, so the per-table divisor
    for vnode tables never left the 50 MiB default in place.

## Notes for the next session

- `qodo review` uploads untracked files too; pass pathspecs
  (`$(git diff --name-only origin/master HEAD)`).
- Don't run the bots while a script has another commit checked out: they review
  the checked-out state.
- `cluster_config_manager_test.cc` is part of `combined_tests`.

## Draft PR description

Proposed title: `compaction: make the default min_sstable_size configurable, with a smaller default for tablets`

---

The `min_sstable_size` compaction option should capture the sstables that are too small to be tiered by their size, and stay below the size of the sstables a full memtable is flushed into. Its default is a constant, 50M, shared by all tables.

That fits a table that uses vnodes, which has a single memtable per shard. A table that uses tablets has a memtable per tablet replica, each getting a fraction of the shard's memtable memory, so its memtables are flushed into sstables much smaller than 50M. The strategy then considers all of them tiny, and compacts sstables of widely different sizes together, increasing write amplification.

The right value depends on the memory per shard, the number of tablet replicas per shard and the workload. Rather than computing it, this series makes the default configurable, with two cluster config options that can be set at the cluster, keyspace and table scopes:

- `vnodes_min_sstable_size`: 50 MiB by default, as before.
- `tablets_min_sstable_size`: 4 MiB by default.

A table uses the option that matches the way its data is distributed, and only when `min_sstable_size` isn't set in its compaction options, so an explicitly configured value still wins.

```cql
ALTER CLUSTER WITH tablets_min_sstable_size = 8388608;
ALTER KEYSPACE ks WITH tablets_min_sstable_size = 2097152;
ALTER TABLE ks.t WITH tablets_min_sstable_size = NULL;  -- back to the keyspace's value
```

The 4 MiB default is an estimate for the default configuration. On a shard with 8 GiB of memory, flushing starts when the memtables hold about 1.2 GiB. The default `tablets_per_shard_goal` of 100, which may be exceeded by up to 2x, divides that into memtables of about 8 MiB, and half of that leaves a margin.

Compatibility:

- On upgrade, tables that use tablets and don't set `min_sstable_size` switch from 50 MiB to 4 MiB, on each node as it is upgraded. To keep the previous behavior, set `tablets_min_sstable_size = 52428800` once the whole cluster is upgraded.
- The change affects only how a node buckets its own sstables for compaction. There is no change to the on-disk format or to the inter-node protocol, so nodes of different versions can coexist and a node can be rolled back.
- Each option can be set once every node knows it; it is gated by its own cluster feature, like every cluster config option.
- The tables of the system keyspaces use `vnodes_min_sstable_size`, so they aren't affected.

Deriving the default from the sizes of the sstables actually flushed from memtables is left for a follow-up.

The new tests passed 100 out of 100 runs (`--repeat 100 --max-failures 1`); the cluster test takes about 5 seconds in dev mode.

Fixes https://scylladb.atlassian.net/browse/SCYLLADB-3657

This is an enhancement, therefore no backport is required.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
