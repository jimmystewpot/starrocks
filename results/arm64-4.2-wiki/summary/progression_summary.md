# ARM64 StarRocks Performance Progression: 4.0.18 → 4.1.8 → HEAD → 4.2 Candidate

## Suite 1: ClickBench Native OLAP

| Variant | Cold Total (s) | Hot Uncached Total (s) | Hot Uncached GeoMean (s) | Hot Cached Total (s) | Hot Cached GeoMean (s) | PageCache Speedup |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `4.0.18` | 104.860 | 24.725 | 0.1840 | 21.194 | 0.1224 | 1.17x |
| `4.1.8` | 78.455 | 22.670 | 0.1728 | 16.768 | 0.1110 | 1.35x |
| `head-unpatched` | 78.680 | 21.434 | 0.1685 | 15.723 | 0.1148 | 1.36x |
| `head-4.2-candidate` | 71.146 | 19.868 | 0.1691 | 14.163 | 0.1079 | 1.40x |

**Regression Gate (Uncached, `head-unpatched` → `head-4.2-candidate`):** 2 Hot regressions (>3% & >10ms), 4 Cold warnings (>10%).
- REGRESSION (Uncached) `Q35`: 0.2962s → 0.3314s (+35.2ms / +11.89%)
- REGRESSION (Uncached) `Q4`: 0.2077s → 0.2264s (+18.76ms / +9.03%)
- Cold Warning (Uncached) `Q19`: 0.0118s → 0.0132s (+11.81%)
- Cold Warning (Uncached) `Q24`: 0.3999s → 0.4556s (+13.92%)
- Cold Warning (Uncached) `Q4`: 0.9120s → 1.0695s (+17.27%)
- Cold Warning (Uncached) `Q5`: 0.7391s → 0.8608s (+16.47%)

**Regression Gate (Cached, `head-unpatched` → `head-4.2-candidate`):** 1 Hot regressions (>3% & >10ms), 0 Cold warnings (>10%).
- REGRESSION (Cached) `Q35`: 0.3022s → 0.3274s (+25.17ms / +8.33%)

## Suite 2: ClickBench Parquet + Extensions

| Variant | Cold Total (s) | Hot Uncached Total (s) | Hot Uncached GeoMean (s) | Hot Cached Total (s) | Hot Cached GeoMean (s) | PageCache Speedup |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `4.0.18` | 177.194 | 81.806 | 0.9093 | 81.202 | 0.9113 | 1.01x |
| `4.1.8` | 169.467 | 80.130 | 0.9097 | 79.986 | 0.9094 | 1.00x |
| `head-unpatched` | 170.881 | 81.123 | 0.9164 | 80.822 | 0.9159 | 1.00x |
| `head-4.2-candidate` | 169.378 | 78.848 | 0.8952 | 78.815 | 0.8958 | 1.00x |

**Regression Gate (Uncached, `head-unpatched` → `head-4.2-candidate`):** 3 Hot regressions (>3% & >10ms), 0 Cold warnings (>10%).
- REGRESSION (Uncached) `Q17`: 1.1010s → 1.1379s (+36.88ms / +3.35%)
- REGRESSION (Uncached) `Q2`: 0.3188s → 0.3430s (+24.21ms / +7.6%)
- REGRESSION (Uncached) `Q3`: 0.2539s → 0.2699s (+15.99ms / +6.3%)

**Regression Gate (Cached, `head-unpatched` → `head-4.2-candidate`):** 0 Hot regressions (>3% & >10ms), 0 Cold warnings (>10%).

## Suite 3: Extended SQL (Q43-Q62)

| Variant | Cold Total (s) | Hot Uncached Total (s) | Hot Uncached GeoMean (s) | Hot Cached Total (s) | Hot Cached GeoMean (s) | PageCache Speedup |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `4.0.18` | 67.236 | 20.484 | 0.4231 | 16.419 | 0.2675 | 1.25x |
| `4.1.8` | 64.326 | 19.552 | 0.4185 | 15.531 | 0.2643 | 1.26x |
| `head-unpatched` | 60.373 | 17.663 | 0.3790 | 14.972 | 0.2546 | 1.18x |
| `head-4.2-candidate` | 60.481 | 15.550 | 0.3550 | 12.445 | 0.2096 | 1.25x |

**Regression Gate (Uncached, `head-unpatched` → `head-4.2-candidate`):** 1 Hot regressions (>3% & >10ms), 1 Cold warnings (>10%).
- REGRESSION (Uncached) `Q60`: 0.0405s → 0.1040s (+63.47ms / +156.62%)
- Cold Warning (Uncached) `Q60`: 0.3544s → 0.5119s (+44.44%)

**Regression Gate (Cached, `head-unpatched` → `head-4.2-candidate`):** 1 Hot regressions (>3% & >10ms), 0 Cold warnings (>10%).
- REGRESSION (Cached) `Q55`: 0.8398s → 0.8685s (+28.64ms / +3.41%)

## Suite 4A: Multi-Byte CSV Stream Load

| Variant | Best Wall (s) | Rows/s | MB/s |
| :--- | ---: | ---: | ---: |
| `4.0.18` | 6.75 | 1481157 | 271.0 |
| `4.1.8` | 6.77 | 1476395 | 270.1 |
| `head-unpatched` | 6.53 | 1530669 | 280.1 |
| `head-4.2-candidate` | 6.11 | 1636776 | 299.5 |

## Suite 4B: Primary Key Bulk Load, Compaction & Point Lookups

| Variant | 80M Load (rows/s) | PK Index (GB) | Compaction (ms) | Lookup p99 (ms) |
| :--- | ---: | ---: | ---: | ---: |
| `4.0.18` | 2011533 | 3.05 | 0.0 | 10.71 |
| `4.1.8` | 2082548 | 3.05 | 0.0 | 5.27 |
| `head-unpatched` | 2069777 | 3.05 | 0.0 | 5.65 |
| `head-4.2-candidate` | 2098836 | 9.47 | 0.0 | 5.82 |

## Suite 5: Apache Arrow IPC Stream Load (4.2 Technology Preview)

| Variant | Best Wall (s) | Rows/s | MB/s |
| :--- | ---: | ---: | ---: |
| `head-unpatched` | 4.19 | 2388803 | 409.5 |
| `head-4.2-candidate` | 4.15 | 2407660 | 412.7 |

