# 2026-11-28: Snowflake pruning paper (Zimmerer et al., arXiv:2504.11540) and where it comes from (WAND)

Written by the desktop Project. A reading session; no design decisions and no change to Baleen.

## What the paper does

Four techniques, all at micro-partition level, all using only per-column min/max metadata. Order: filter, then
LIMIT (both at compile time), then join, then top-k (both at runtime).

- **Filter** (99% for eligible queries). Functions map min/max ranges through expressions; predicates are
  loosened for pruning only (`LIKE 'Marked-%-Ridge'` pruned as `STARTSWITH('Marked-')`). The AND/OR pruning
  tree is reordered while it runs, and filters can be dropped from pruning, but only under an AND.
- **LIMIT** (70% mean). "Fully-matching" partitions, found with a second pass on the negated predicate. Rarely
  applies: 64% of LIMIT queries already scan one partition, and 36% of those with a predicate have an
  unsupported shape.
- **Top-k** (77% mean). The heap's smallest value is the boundary, tested against each partition's max.
  Partitions are visited in descending order of max; the boundary can be set at compile time from
  fully-matching partitions. Shapes: TopK above a scan, above a join's probe side, copied onto an outer join's
  build side, and over GROUP BY when the ORDER BY columns are a subset of the group keys.
- **Join** (79% mean). A summary of build-side keys is tested against probe-side min/max. Hash joins only; the
  summary is fixed once the build finishes.
- TPC-H SF100 clustered on the date columns: 28.7% mean pruning, 8.3% median, no top-k or LIMIT pruning.

## What it means for Baleen

- Snowflake's only advancing bound is the top-k boundary, and it covers one table feeding one TopK with no
  pipeline breaker in between. The join summary is a static ceiling source, and LIMIT pruning is compile time
  only. Bounds that advance and cross operators are what Baleen adds.
- Snowflake's top-k pruning is Block-Max WAND (Ding & Suel, SIGIR 2011; Chakrabarti et al., ICDE 2011) with one
  column in place of the posting lists: block max becomes partition max, θ becomes the heap boundary. The
  original WAND adds scores across several lists, so its bound check combines several independent sources.
  Baleen's cross-table expression bound (`PLAQUE_TOPK_CROSS_TABLE_EXPRESSION.md`) is closer to multi-list WAND
  than to Snowflake, and should be cited that way in related work.

## Rejected

Nothing.
