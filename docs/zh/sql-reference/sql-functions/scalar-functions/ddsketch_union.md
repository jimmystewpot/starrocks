---
displayed_sidebar: docs
description: "对两个序列化的 Datadog DDSketch VARBINARY 草图执行标量两两合并，返回合并后的单个草图。"
products: [oss, enterprise, cloud, anywhere]
---

# ddsketch_union

对两个序列化的 Datadog DDSketch 草图（`VARBINARY`）执行标量两两并集运算。确定性地合并 `sketch_a` 和 `sketch_b`，并以 `VARBINARY` 格式返回标准 `ddsketch.proto` 格式的合并草图。

如需跨行对多个草图执行聚合合并，请使用 [`ddsketch_combine`](../aggregate-functions/ddsketch_combine.md)。

:::note
- 两个输入草图必须具有兼容的 `IndexMapping` 参数（`gamma` / `relative_accuracy` 位于 `[0.001, 0.5]`，默认 `0.01`，以及 `index_offset` 和 `interpolation` 模式：`NONE` 对数映射或 `CUBIC` 三次插值映射）。合并映射不兼容的两个草图（包括通过 `ddsketch_empty(0.02)` 创建的不同精度空草图，或混用 `NONE` 与 `CUBIC` 草图）在任意参数顺序下都会报错。
- 合并后的草图通过确定性最低桶折叠执行规范的每存储区 `max_bins` 容量（`relative_accuracy >= 0.01` 时为 `2048`，`0.001` 时扩展至 `20480`，上限 `32768`，覆盖约 $6 \times 10^{17}$ 的动态范围）；相对误差保证适用于未折叠的桶。
- 若 `sketch_a` 或 `sketch_b` 任一为 `NULL`，则返回 `NULL`。
:::

## 语法

```Haskell
VARBINARY ddsketch_union(VARBINARY sketch_a, VARBINARY sketch_b)
```

- `sketch_a`、`sketch_b`：包含序列化 DDSketch 草图的 `VARBINARY` 值。

## 示例

```SQL
-- 合并同一行两个列中的读延迟草图与写延迟草图
SELECT
    host,
    ddsketch_quantile(ddsketch_union(read_latency_sk, write_latency_sk), 0.99) AS combined_p99_ms
FROM storage_node_sketches;
```

## 关键词

DDSKETCH_UNION, DDSKETCH_COMBINE, DDSKETCH_ACCUMULATE, DDSKETCH_QUANTILE
