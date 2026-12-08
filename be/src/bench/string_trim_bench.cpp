// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <benchmark/benchmark.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#if defined(__x86_64__)
#include <immintrin.h>
#endif

#include "base/container/raw_container.h"
#include "base/string/byte_set.h"
#include "base/string/trim.h"

namespace starrocks {

static constexpr size_t kBatch = 4096;

// =====================================================================
// String TRIM / LTRIM / RTRIM and trim_spaces microbenchmarks
// =====================================================================
//
// Parameterized by (str_len, pad_len) over a 4,096-slice batch:
//   * (24, 0)   : short strings, 0 leading/trailing trim chars (fast-reject path)
//   * (64, 2)   : medium strings, 2 leading + 2 trailing trim chars
//   * (64, 24)  : medium strings, 24 leading + 24 trailing trim chars
//   * (256, 96) : long strings, 96 leading + 96 trailing trim chars

static inline std::string_view legacy_trim_spaces(std::string_view str) {
    size_t begin = 0;
    size_t end = str.size();
    while (begin < end && str[begin] == ' ') {
        ++begin;
    }
    while (end > begin && str[end - 1] == ' ') {
        --end;
    }
    return str.substr(begin, end - begin);
}

static inline const char* legacy_skip_leading_single(const char* begin, const char* end, char c) {
    auto p = begin;
#if defined(__SSE2__)
    const auto size = end - begin;
    const auto SSE2_BYTES = sizeof(__m128i);
    const auto sse2_end = begin + (size & ~(SSE2_BYTES - 1));
    const auto spaces = _mm_set1_epi8(c);
    for (; p < sse2_end; p += SSE2_BYTES) {
        uint32_t masks =
                _mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(p)), spaces));
        int pos = __builtin_ctz((1u << SSE2_BYTES) | ~masks);
        if (pos < static_cast<int>(SSE2_BYTES)) {
            return p + pos;
        }
    }
#endif
    if (c == ' ') {
        for (; p < end && *p == ' '; ++p) {
        }
    } else {
        for (; p < end && *p == c; ++p) {
        }
    }
    return p;
}

static inline const char* legacy_skip_trailing_single(const char* begin, const char* end, char c) {
    if (begin == nullptr || begin >= end) {
        return end;
    }
    auto p = end;
#if defined(__SSE2__)
    constexpr size_t SSE2_BYTES = sizeof(__m128i);
    if (static_cast<size_t>(end - begin) >= SSE2_BYTES) {
        const auto spaces = _mm_set1_epi8(c);
        do {
            const char* chunk = p - SSE2_BYTES;
            uint32_t masks =
                    _mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(chunk)), spaces));
            int pos = __builtin_clz(~(masks << SSE2_BYTES));
            if (pos < static_cast<int>(SSE2_BYTES)) {
                return p - pos;
            }
            p = chunk;
        } while (static_cast<size_t>(p - begin) >= SSE2_BYTES);
    }
#endif
    if (c == ' ') {
        while (p > begin && *(p - 1) == ' ') {
            --p;
        }
    } else {
        while (p > begin && *(p - 1) == c) {
            --p;
        }
    }
    return p;
}

static inline const char* legacy_skip_leading_multi(const char* begin, const char* end, std::string_view remove) {
    auto p = begin;
    for (; p < end && remove.find(*p) != std::string_view::npos; ++p) {
    }
    return p;
}

static inline const char* legacy_skip_trailing_multi(const char* begin, const char* end, std::string_view remove) {
    if (begin == nullptr || begin >= end) {
        return end;
    }
    auto p = end;
    while (p > begin && remove.find(*(p - 1)) != std::string_view::npos) {
        --p;
    }
    return p;
}

struct TrimBenchBatch {
    std::string arena;
    std::vector<std::string_view> slices;
    std::vector<uint32_t> offsets;
};

static TrimBenchBatch BuildTrimBenchBatch(size_t str_len, size_t lead_pad, size_t trail_pad,
                                          std::string_view pad_alphabet) {
    TrimBenchBatch batch;
    batch.arena.resize(kBatch * str_len);
    batch.slices.resize(kBatch);
    batch.offsets.resize(kBatch + 1, 0);
    lead_pad = std::min(lead_pad, str_len);
    trail_pad = std::min(trail_pad, str_len - lead_pad);
    const size_t body_len = str_len - lead_pad - trail_pad;
    for (size_t i = 0; i < kBatch; ++i) {
        char* dst = batch.arena.data() + i * str_len;
        for (size_t j = 0; j < lead_pad; ++j) {
            dst[j] = pad_alphabet[(i + j) % pad_alphabet.size()];
        }
        for (size_t j = 0; j < body_len; ++j) {
            dst[lead_pad + j] = static_cast<char>('a' + ((i + j) % 26));
        }
        for (size_t j = 0; j < trail_pad; ++j) {
            dst[lead_pad + body_len + j] = pad_alphabet[(i + j + 3) % pad_alphabet.size()];
        }
        batch.slices[i] = std::string_view(dst, str_len);
        batch.offsets[i + 1] = static_cast<uint32_t>((i + 1) * str_len);
    }
    return batch;
}

static TrimBenchBatch BuildTrimBenchBatch(size_t str_len, size_t pad_len, std::string_view pad_alphabet) {
    return BuildTrimBenchBatch(str_len, pad_len, pad_len, pad_alphabet);
}

static void GenerateTrimBenchArgs(benchmark::Benchmark* b) {
    // a) Zero whitespace across short (<16B), medium (16-64B), and long (>128B)
    b->Args({12, 0});
    b->Args({24, 0});
    b->Args({48, 0});
    b->Args({192, 0});
    // b) 1 leading + 1 trailing space across short (<16B), medium (16-64B), and long (>128B)
    b->Args({12, 1});
    b->Args({48, 1});
    b->Args({192, 1});
    // c) Multi-space padding (2 spaces, 24 spaces, 96 spaces)
    b->Args({64, 2});
    b->Args({64, 24});
    b->Args({256, 96});
}

static void GenerateTrimAsymmetricBenchArgs(benchmark::Benchmark* b) {
    // (str_len, lead_pad, trail_pad): 1 leading space only vs 1 trailing space only across short/medium/long
    b->Args({12, 1, 0});
    b->Args({12, 0, 1});
    b->Args({48, 1, 0});
    b->Args({48, 0, 1});
    b->Args({192, 1, 0});
    b->Args({192, 0, 1});
}

static void BM_TrimSpaces_LegacyScalar(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t pad_len = static_cast<size_t>(state.range(1));
    const auto batch = BuildTrimBenchBatch(str_len, pad_len, " ");
    for (auto _ : state) {
        size_t total_remaining = 0;
        for (size_t i = 0; i < kBatch; ++i) {
            std::string_view res = legacy_trim_spaces(batch.slices[i]);
            total_remaining += res.size();
        }
        benchmark::DoNotOptimize(total_remaining);
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

static void BM_TrimSpaces_Current(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t pad_len = static_cast<size_t>(state.range(1));
    const auto batch = BuildTrimBenchBatch(str_len, pad_len, " ");
    for (auto _ : state) {
        size_t total_remaining = 0;
        for (size_t i = 0; i < kBatch; ++i) {
            std::string_view res = trim_spaces(batch.slices[i]);
            total_remaining += res.size();
        }
        benchmark::DoNotOptimize(total_remaining);
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

static void BM_TrimSingleChar_Scalar(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t pad_len = static_cast<size_t>(state.range(1));
    const auto batch = BuildTrimBenchBatch(str_len, pad_len, " ");
    for (auto _ : state) {
        size_t total_remaining = 0;
        for (size_t i = 0; i < kBatch; ++i) {
            const char* b = batch.slices[i].data();
            const char* e = b + batch.slices[i].size();
            b = skip_leading_char<false>(b, e, ' ');
            e = skip_trailing_char<false>(b, e, ' ');
            total_remaining += static_cast<size_t>(e - b);
        }
        benchmark::DoNotOptimize(total_remaining);
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

static void BM_TrimSingleChar_LegacySSE2(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t pad_len = static_cast<size_t>(state.range(1));
    const auto batch = BuildTrimBenchBatch(str_len, pad_len, " ");
    for (auto _ : state) {
        size_t total_remaining = 0;
        for (size_t i = 0; i < kBatch; ++i) {
            const char* b = batch.slices[i].data();
            const char* e = b + batch.slices[i].size();
            b = legacy_skip_leading_single(b, e, ' ');
            e = legacy_skip_trailing_single(b, e, ' ');
            total_remaining += static_cast<size_t>(e - b);
        }
        benchmark::DoNotOptimize(total_remaining);
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

static void BM_TrimSingleChar_Current(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t pad_len = static_cast<size_t>(state.range(1));
    const auto batch = BuildTrimBenchBatch(str_len, pad_len, " ");
    for (auto _ : state) {
        size_t total_remaining = 0;
        for (size_t i = 0; i < kBatch; ++i) {
            const char* b = batch.slices[i].data();
            const char* e = b + batch.slices[i].size();
            b = skip_leading_char<true>(b, e, ' ');
            e = skip_trailing_char<true>(b, e, ' ');
            total_remaining += static_cast<size_t>(e - b);
        }
        benchmark::DoNotOptimize(total_remaining);
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

static void BM_TrimAsymmetric_Scalar(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t lead_pad = static_cast<size_t>(state.range(1));
    const size_t trail_pad = static_cast<size_t>(state.range(2));
    const auto batch = BuildTrimBenchBatch(str_len, lead_pad, trail_pad, " ");
    for (auto _ : state) {
        size_t total_remaining = 0;
        for (size_t i = 0; i < kBatch; ++i) {
            const char* b = batch.slices[i].data();
            const char* e = b + batch.slices[i].size();
            b = skip_leading_char<false>(b, e, ' ');
            e = skip_trailing_char<false>(b, e, ' ');
            total_remaining += static_cast<size_t>(e - b);
        }
        benchmark::DoNotOptimize(total_remaining);
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

static void BM_TrimAsymmetric_Current(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t lead_pad = static_cast<size_t>(state.range(1));
    const size_t trail_pad = static_cast<size_t>(state.range(2));
    const auto batch = BuildTrimBenchBatch(str_len, lead_pad, trail_pad, " ");
    for (auto _ : state) {
        size_t total_remaining = 0;
        for (size_t i = 0; i < kBatch; ++i) {
            const char* b = batch.slices[i].data();
            const char* e = b + batch.slices[i].size();
            b = skip_leading_char<true>(b, e, ' ');
            e = skip_trailing_char<true>(b, e, ' ');
            total_remaining += static_cast<size_t>(e - b);
        }
        benchmark::DoNotOptimize(total_remaining);
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

static void BM_TrimMultiChar_LegacyFind(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t pad_len = static_cast<size_t>(state.range(1));
    constexpr std::string_view kRemove = " \t\r\n\v\f";
    const auto batch = BuildTrimBenchBatch(str_len, pad_len, kRemove);
    for (auto _ : state) {
        size_t total_remaining = 0;
        for (size_t i = 0; i < kBatch; ++i) {
            const char* b = batch.slices[i].data();
            const char* e = b + batch.slices[i].size();
            b = legacy_skip_leading_multi(b, e, kRemove);
            e = legacy_skip_trailing_multi(b, e, kRemove);
            total_remaining += static_cast<size_t>(e - b);
        }
        benchmark::DoNotOptimize(total_remaining);
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

static void BM_TrimMultiChar_ByteSetScalar(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t pad_len = static_cast<size_t>(state.range(1));
    constexpr std::string_view kRemove = " \t\r\n\v\f";
    const ByteSet set = ByteSet::from_bytes(kRemove);
    const auto batch = BuildTrimBenchBatch(str_len, pad_len, kRemove);
    for (auto _ : state) {
        size_t total_remaining = 0;
        for (size_t i = 0; i < kBatch; ++i) {
            const char* b = batch.slices[i].data();
            const char* e = b + batch.slices[i].size();
            b = skip_leading_byteset<false>(b, e, set);
            e = skip_trailing_byteset<false>(b, e, set);
            total_remaining += static_cast<size_t>(e - b);
        }
        benchmark::DoNotOptimize(total_remaining);
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

static void BM_TrimMultiChar_Current(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t pad_len = static_cast<size_t>(state.range(1));
    constexpr std::string_view kRemove = " \t\r\n\v\f";
    const ByteSet set = ByteSet::from_bytes(kRemove);
    const auto batch = BuildTrimBenchBatch(str_len, pad_len, kRemove);
    for (auto _ : state) {
        size_t total_remaining = 0;
        for (size_t i = 0; i < kBatch; ++i) {
            const char* b = batch.slices[i].data();
            const char* e = b + batch.slices[i].size();
            b = skip_leading_byteset<true>(b, e, set);
            e = skip_trailing_byteset<true>(b, e, set);
            total_remaining += static_cast<size_t>(e - b);
        }
        benchmark::DoNotOptimize(total_remaining);
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

// Simulates the legacy AdaptiveTrimFunction::evaluate loop (unconditional per-row vector::insert + offset store).
static void BM_ColumnTrim_Legacy(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t pad_len = static_cast<size_t>(state.range(1));
    const auto batch = BuildTrimBenchBatch(str_len, pad_len, " ");
    const char* const src_base = batch.arena.data();
    const uint32_t* const src_offsets = batch.offsets.data();
    const size_t src_bytes_size = batch.arena.size();
    const bool use_simd = pad_len > 8;
    for (auto _ : state) {
        std::vector<uint32_t> dst_offsets;
        raw::make_room(&dst_offsets, kBatch + 1);
        std::vector<uint8_t> dst_bytes;
        dst_bytes.reserve(src_bytes_size);
        dst_offsets[0] = 0;
        for (size_t i = 0; i < kBatch; ++i) {
            const char* from_ptr = src_base + src_offsets[i];
            const char* to_ptr = src_base + src_offsets[i + 1];
            if (use_simd && i >= 100) {
                from_ptr = legacy_skip_leading_single(from_ptr, to_ptr, ' ');
                to_ptr = legacy_skip_trailing_single(from_ptr, to_ptr, ' ');
            } else {
                for (; from_ptr < to_ptr && *from_ptr == ' '; ++from_ptr) {
                }
                for (; to_ptr > from_ptr && *(to_ptr - 1) == ' '; --to_ptr) {
                }
            }
            dst_bytes.insert(dst_bytes.end(), reinterpret_cast<const uint8_t*>(from_ptr),
                             reinterpret_cast<const uint8_t*>(to_ptr));
            dst_offsets[i + 1] = static_cast<uint32_t>(dst_bytes.size());
        }
        benchmark::DoNotOptimize(dst_offsets.data());
        benchmark::DoNotOptimize(dst_bytes.data());
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

// Simulates the optimized AdaptiveTrimFunction::evaluate loop (clean-column fast-path + pre-sized memcpy).
static void BM_ColumnTrim_Current(benchmark::State& state) {
    const size_t str_len = static_cast<size_t>(state.range(0));
    const size_t pad_len = static_cast<size_t>(state.range(1));
    const auto batch = BuildTrimBenchBatch(str_len, pad_len, " ");
    const char* const src_base = batch.arena.data();
    const uint32_t* const src_offsets = batch.offsets.data();
    const size_t src_bytes_size = batch.arena.size();
    const char remove_char = ' ';
    for (auto _ : state) {
        size_t first_trimmed_row = kBatch;
        for (size_t r = 0; r < kBatch; ++r) {
            const uint32_t start_off = src_offsets[r];
            const uint32_t end_off = src_offsets[r + 1];
            if (start_off < end_off) {
                const char* b = src_base + start_off;
                const char* e = src_base + end_off;
                if (*b == remove_char || *(e - 1) == remove_char) {
                    first_trimmed_row = r;
                    break;
                }
            }
        }
        if (first_trimmed_row == kBatch) {
            uint64_t unmodified_rows = first_trimmed_row;
            benchmark::DoNotOptimize(unmodified_rows);
            continue;
        }
        std::vector<uint32_t> dst_offsets;
        raw::make_room(&dst_offsets, kBatch + 1);
        std::vector<uint8_t> dst_bytes;
        raw::make_room(&dst_bytes, src_bytes_size);
        uint32_t* const dst_off_ptr = dst_offsets.data();
        uint8_t* const dst_byte_ptr = dst_bytes.data();
        const size_t prefix_bytes = src_offsets[first_trimmed_row];
        if (first_trimmed_row > 0) {
            std::memcpy(dst_off_ptr, src_offsets, (first_trimmed_row + 1) * sizeof(uint32_t));
            if (prefix_bytes > 0) {
                std::memcpy(dst_byte_ptr, src_base, prefix_bytes);
            }
        } else {
            dst_off_ptr[0] = 0;
        }
        size_t dst_byte_offset = prefix_bytes;
        size_t leading_spaces_num = 0;
        size_t trailing_spaces_num = 0;
        const size_t sample_end = std::min(kBatch, first_trimmed_row + 100ul);
        for (size_t i = first_trimmed_row; i < sample_end; ++i) {
            const char* const begin = src_base + src_offsets[i];
            const char* const end = src_base + src_offsets[i + 1];
            const char* from_ptr = skip_leading_char<false>(begin, end, remove_char);
            leading_spaces_num += static_cast<size_t>(from_ptr - begin);
            const char* to_ptr = skip_trailing_char<false>(from_ptr, end, remove_char);
            trailing_spaces_num += static_cast<size_t>(end - to_ptr);
            const size_t kept_len = static_cast<size_t>(to_ptr - from_ptr);
            if (kept_len > 0) {
                std::memcpy(dst_byte_ptr + dst_byte_offset, from_ptr, kept_len);
                dst_byte_offset += kept_len;
            }
            dst_off_ptr[i + 1] = static_cast<uint32_t>(dst_byte_offset);
        }
        if (sample_end < kBatch) {
            const size_t sample_count = sample_end - first_trimmed_row;
            const bool leading_simd = leading_spaces_num > 8 * sample_count;
            const bool trailing_simd = trailing_spaces_num > 8 * sample_count;
            auto run_rest = [&]<bool l_simd, bool r_simd>() {
                for (size_t i = sample_end; i < kBatch; ++i) {
                    const char* from_ptr = src_base + src_offsets[i];
                    const char* to_ptr = src_base + src_offsets[i + 1];
                    from_ptr = skip_leading_char<l_simd>(from_ptr, to_ptr, remove_char);
                    to_ptr = skip_trailing_char<r_simd>(from_ptr, to_ptr, remove_char);
                    const size_t kept_len = static_cast<size_t>(to_ptr - from_ptr);
                    if (kept_len > 0) {
                        std::memcpy(dst_byte_ptr + dst_byte_offset, from_ptr, kept_len);
                        dst_byte_offset += kept_len;
                    }
                    dst_off_ptr[i + 1] = static_cast<uint32_t>(dst_byte_offset);
                }
            };
            if (leading_simd && trailing_simd) {
                run_rest.template operator()<true, true>();
            } else if (leading_simd && !trailing_simd) {
                run_rest.template operator()<true, false>();
            } else if (!leading_simd && trailing_simd) {
                run_rest.template operator()<false, true>();
            } else {
                run_rest.template operator()<false, false>();
            }
        }
        dst_bytes.resize(dst_byte_offset);
        benchmark::DoNotOptimize(dst_offsets.data());
        benchmark::DoNotOptimize(dst_bytes.data());
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch * str_len));
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(kBatch));
}

BENCHMARK(BM_TrimSpaces_LegacyScalar)->Apply(GenerateTrimBenchArgs);
BENCHMARK(BM_TrimSpaces_Current)->Apply(GenerateTrimBenchArgs);
BENCHMARK(BM_TrimSingleChar_Scalar)->Apply(GenerateTrimBenchArgs);
BENCHMARK(BM_TrimSingleChar_LegacySSE2)->Apply(GenerateTrimBenchArgs);
BENCHMARK(BM_TrimSingleChar_Current)->Apply(GenerateTrimBenchArgs);
BENCHMARK(BM_TrimAsymmetric_Scalar)->Apply(GenerateTrimAsymmetricBenchArgs);
BENCHMARK(BM_TrimAsymmetric_Current)->Apply(GenerateTrimAsymmetricBenchArgs);
BENCHMARK(BM_TrimMultiChar_LegacyFind)->Apply(GenerateTrimBenchArgs);
BENCHMARK(BM_TrimMultiChar_ByteSetScalar)->Apply(GenerateTrimBenchArgs);
BENCHMARK(BM_TrimMultiChar_Current)->Apply(GenerateTrimBenchArgs);
BENCHMARK(BM_ColumnTrim_Legacy)->Apply(GenerateTrimBenchArgs);
BENCHMARK(BM_ColumnTrim_Current)->Apply(GenerateTrimBenchArgs);

} // namespace starrocks

BENCHMARK_MAIN();
