---
displayed_sidebar: docs
description: "Merges serialized Datadog DDSketch VARBINARY values across rows into a single combined sketch with deterministic accuracy."
products: [oss, enterprise, cloud, anywhere]
---

# ddsketch_combine

Aggregate function that deterministically merges serialized Datadog DDSketch payloads (`VARBINARY`) across rows and returns a single combined sketch in canonical `ddsketch.proto` format as `VARBINARY`.

Input sketches can be produced by [`ddsketch_accumulate`](./ddsketch_accumulate.md), [`ddsketch_accumulate_weighted`](./ddsketch_accumulate.md), [`ddsketch_union`](../scalar-functions/ddsketch_union.md), [`ddsketch_empty`](../scalar-functions/ddsketch_quantile.md), or loaded externally from Parquet or Iceberg in `ddsketch.proto` format.

:::note
- All merged sketches must share the same `IndexMapping` (`gamma` / `relative_accuracy` in `[0.001, 0.5]`, default `0.01`, `index_offset`, and `interpolation` mode: `NONE` logarithmic or `CUBIC`). Merging sketches with incompatible mappings (including an empty sketch created with a different accuracy via `ddsketch_empty(0.02)`, or mixing `NONE` and `CUBIC` sketches) returns an error, regardless of row arrival order.
- Each positive or negative store enforces a canonical `max_bins` capacity derived from the mapping (`2048` for `relative_accuracy >= 0.01`, scaling up to `20480` at `0.001`, capped at `32768`, covering a dynamic range of roughly $6 \times 10^{17}$) via deterministic lowest-bin collapsing, ensuring 100% order-independent results across distributed execution. The relative-error guarantee applies to non-collapsed bins.
- `NULL` values and 0-byte `VARBINARY` slices are ignored. Returns `NULL` if all inputs in a group are `NULL` or 0-byte slices.
:::

## Syntax

```Haskell
VARBINARY ddsketch_combine(VARBINARY sketch)
```

- `sketch`: a `VARBINARY` column containing serialized DDSketches.

## Examples

```SQL
-- Roll up minute-level sketches to service-level percentiles and SLO compliance
SELECT
    service,
    ddsketch_count(ddsketch_combine(latency_sketch)) AS total_requests,
    ddsketch_quantile(ddsketch_combine(latency_sketch), [0.50, 0.95, 0.99]) AS latency_quantiles,
    ddsketch_cdf(ddsketch_combine(latency_sketch), 200.0) AS slo_under_200ms_ratio
FROM mv_service_latency
GROUP BY service;
```

## Keywords

DDSKETCH_COMBINE, DDSKETCH_ACCUMULATE, DDSKETCH_UNION, DDSKETCH_QUANTILE, DDSKETCH_PERCENTILE
