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

#include "base/simd/gather.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <ostream>
#include <random>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "base/testutil/parallel_test.h"

namespace starrocks {

namespace {

constexpr size_t kPoolSize = 200003;
// Written past the end of every destination to catch out-of-bounds stores.
constexpr size_t kGuard = 64;

template <typename T>
T make_value(size_t i) {
    return static_cast<T>(i * 2654435761ULL + 7);
}

template <typename T>
const std::vector<T>& cached_source() {
    static const std::vector<T> src = []() {
        std::vector<T> v(kPoolSize);
        for (size_t i = 0; i < kPoolSize; ++i) {
            v[i] = make_value<T>(i);
        }
        return v;
    }();
    return src;
}

// The returned vector has exactly `n` elements so ASAN flags any read past the end.
template <typename IndexType>
std::vector<IndexType> make_indexes(size_t n, uint32_t seed, size_t max_index = kPoolSize) {
    std::mt19937 rng(seed);
    std::uniform_int_distribution<uint32_t> dist(0, static_cast<uint32_t>(max_index - 1));
    std::vector<IndexType> indexes(n);
    for (auto& index : indexes) {
        index = static_cast<IndexType>(dist(rng));
    }
    return indexes;
}

enum class FilterPattern { ModuloMix, Alternating, Random, AllZeros, AllOnes };

template <typename CondType = uint8_t>
std::vector<CondType> make_filter(size_t num_rows, FilterPattern pattern, uint32_t seed = 777) {
    std::vector<CondType> is_filtered(num_rows);
    switch (pattern) {
    case FilterPattern::ModuloMix:
        for (size_t i = 0; i < num_rows; ++i) {
            const size_t pick = (i * 7 + num_rows) % 5;
            is_filtered[i] = static_cast<CondType>(pick == 0 ? 1 : (pick == 1 ? 2 : 0));
        }
        break;
    case FilterPattern::Alternating:
        for (size_t i = 0; i < num_rows; ++i) {
            is_filtered[i] = static_cast<CondType>(i % 2);
        }
        break;
    case FilterPattern::Random: {
        std::mt19937 rng(seed + num_rows);
        std::bernoulli_distribution dist(0.5);
        for (size_t i = 0; i < num_rows; ++i) {
            is_filtered[i] = static_cast<CondType>(dist(rng) ? 1 : 0);
        }
        break;
    }
    case FilterPattern::AllZeros:
        std::fill(is_filtered.begin(), is_filtered.end(), static_cast<CondType>(0));
        break;
    case FilterPattern::AllOnes:
        std::fill(is_filtered.begin(), is_filtered.end(), static_cast<CondType>(1));
        break;
    }
    return is_filtered;
}

template <typename T, typename IndexType>
void verify_gather(const std::vector<T>& src, const std::vector<IndexType>& indexes, const T& sentinel,
                   std::optional<SourcePoolSize> pool_hint = std::nullopt) {
    const size_t n = indexes.size();
    std::vector<T> dest(n + kGuard, sentinel);
    if (pool_hint.has_value()) {
        SIMDGather::gather(dest.data(), src.data(), indexes.data(), n, *pool_hint);
    } else {
        SIMDGather::gather(dest.data(), src.data(), indexes.data(), n);
    }
    for (size_t i = 0; i < n; ++i) {
        ASSERT_EQ(src[indexes[i]], dest[i]) << "n=" << n << " i=" << i;
    }
    for (size_t i = n; i < dest.size(); ++i) {
        ASSERT_EQ(sentinel, dest[i]) << "write past end, n=" << n << " i=" << i;
    }
}

template <typename T, typename IndexType, typename CondType = uint8_t>
void verify_filtered_gather(const std::vector<T>& src, std::vector<IndexType> indexes,
                            const std::vector<CondType>& is_filtered, const T& sentinel, const T& filtered_expected,
                            std::optional<SourcePoolSize> pool_hint = std::nullopt,
                            bool poison_filtered_indices = false) {
    const size_t n = indexes.size();
    if (poison_filtered_indices) {
        for (size_t i = 0; i < n; ++i) {
            if (is_filtered[i] != 0) {
                // Out-of-bounds index: filtered rows must never dereference src[indexes[i]].
                indexes[i] = static_cast<IndexType>(src.size() + 50000 + i);
            }
        }
    }
    std::vector<T> dest(n + kGuard, sentinel);
    if (pool_hint.has_value()) {
        SIMDGather::gather(dest.data(), src.data(), indexes.data(), is_filtered.data(), n, *pool_hint);
    } else {
        SIMDGather::gather(dest.data(), src.data(), indexes.data(), is_filtered.data(), n);
    }
    for (size_t i = 0; i < n; ++i) {
        const T expected = (is_filtered[i] == 0) ? src[indexes[i]] : filtered_expected;
        ASSERT_EQ(expected, dest[i]) << "n=" << n << " i=" << i << " poison=" << poison_filtered_indices;
    }
    for (size_t i = n; i < dest.size(); ++i) {
        ASSERT_EQ(sentinel, dest[i]) << "write past end, n=" << n << " i=" << i;
    }
}

template <typename T, typename IndexType>
void check_gather(size_t num_rows, std::optional<SourcePoolSize> pool_hint = std::nullopt) {
    verify_gather(cached_source<T>(), make_indexes<IndexType>(num_rows, 12345 + num_rows), make_value<T>(999983),
                  pool_hint);
}

template <typename T, typename IndexType, typename CondType = uint8_t>
void check_filtered(size_t num_rows, FilterPattern pattern = FilterPattern::ModuloMix,
                    std::optional<SourcePoolSize> pool_hint = std::nullopt, bool poison_filtered_indices = false) {
    verify_filtered_gather(cached_source<T>(), make_indexes<IndexType>(num_rows, 777 + num_rows),
                           make_filter<CondType>(num_rows, pattern, 777 + num_rows), make_value<T>(999983), T(0),
                           pool_hint, poison_filtered_indices);
}

std::vector<uint32_t> make_palette_indexes(size_t n, size_t unique_keys, uint32_t stride, uint32_t seed,
                                           bool cyclic = false) {
    std::vector<uint32_t> palette(unique_keys);
    for (size_t k = 0; k < unique_keys; ++k) {
        palette[k] = static_cast<uint32_t>(k * stride);
    }
    std::vector<uint32_t> indexes(n);
    if (cyclic) {
        for (size_t i = 0; i < n; ++i) {
            indexes[i] = palette[i % unique_keys];
        }
    } else {
        std::mt19937 rng(seed);
        std::uniform_int_distribution<size_t> dist(0, unique_keys - 1);
        for (size_t i = 0; i < n; ++i) {
            indexes[i] = palette[dist(rng)];
        }
    }
    return indexes;
}

struct TestPOD {
    int64_t x{0};
    int64_t y{0};
    TestPOD() = default;
    TestPOD(int64_t x_, int64_t y_) : x(x_), y(y_) {}
    bool operator==(const TestPOD& o) const = default;
};
static_assert(std::is_trivially_copyable_v<TestPOD> && !std::is_constructible_v<TestPOD, int>);
inline std::ostream& operator<<(std::ostream& os, const TestPOD& p) {
    return os << "{" << p.x << ", " << p.y << "}";
}

struct NonZeroDefaultIntWrapper {
    int32_t value{7};
    constexpr NonZeroDefaultIntWrapper() = default;
    constexpr explicit NonZeroDefaultIntWrapper(int v) : value(v) {}
    bool operator==(const NonZeroDefaultIntWrapper& o) const = default;
};
static_assert(std::is_trivially_copyable_v<NonZeroDefaultIntWrapper> &&
              std::is_constructible_v<NonZeroDefaultIntWrapper, int>);
inline std::ostream& operator<<(std::ostream& os, const NonZeroDefaultIntWrapper& w) {
    return os << "Wrapper(" << w.value << ")";
}

template <typename... Args>
using gather_call_t = decltype(SIMDGather::gather(std::declval<Args>()...));

template <typename Void, typename... Args>
struct IsGatherCallable : std::false_type {};

template <typename... Args>
struct IsGatherCallable<std::void_t<gather_call_t<Args...>>, Args...> : std::true_type {};

template <typename... Args>
constexpr bool is_gather_callable_v = IsGatherCallable<void, Args...>::value;

template <typename T>
void check_prefetch_gate_boundaries() {
    const std::vector<size_t> row_counts = {0,   1,   7,   8,   15,  16,   17,   511, 512,
                                            513, 519, 520, 527, 528, 1000, 4095, 4096};
    const size_t threshold = SIMDGather::kPrefetchPoolBytes / sizeof(T);
    for (size_t pool : {threshold - 1, threshold, threshold + 1}) {
        const SourcePoolSize hint{pool};
        for (size_t n : row_counts) {
            check_gather<T, uint32_t>(n, hint);
            check_gather<T, int32_t>(n, hint);
            for (FilterPattern pattern : {FilterPattern::Alternating, FilterPattern::ModuloMix, FilterPattern::AllOnes,
                                          FilterPattern::AllZeros}) {
                check_filtered<T, uint32_t, uint8_t>(n, pattern, hint, false);
                check_filtered<T, int32_t, uint8_t>(n, pattern, hint, true);
            }
        }
    }
}

} // namespace

PARALLEL_TEST(SIMDGatherTest, default_unfiltered_and_filtered) {
    const std::vector<size_t> row_counts = {0,   1,   7,   8,    9,    15,   16,   17,   31,    32,    33,    100,
                                            511, 512, 513, 4095, 4096, 8191, 8192, 8193, 16384, 65535, 65536, 65537};
    for (size_t n : row_counts) {
        check_gather<int8_t, int32_t>(n);
        check_gather<int16_t, uint32_t>(n);
        check_gather<uint32_t, uint32_t>(n);
        check_gather<int32_t, uint32_t>(n);
        check_gather<int32_t, int32_t>(n);
        check_gather<int64_t, uint32_t>(n);
        check_gather<int64_t, int32_t>(n);

        check_filtered<uint32_t, uint32_t, uint8_t>(n);
        check_filtered<int32_t, uint32_t>(n);
        check_filtered<int32_t, int32_t>(n);
        check_filtered<int64_t, uint32_t>(n);
        check_filtered<int64_t, int32_t>(n);
    }

    for (FilterPattern pattern : {FilterPattern::AllZeros, FilterPattern::AllOnes, FilterPattern::Alternating,
                                  FilterPattern::Random, FilterPattern::ModuloMix}) {
        for (size_t n : {size_t(0), size_t(1), size_t(7), size_t(8), size_t(16), size_t(512), size_t(4096)}) {
            check_filtered<uint32_t, uint32_t, uint8_t>(n, pattern, std::nullopt, false);
            check_filtered<uint32_t, uint32_t, uint8_t>(n, pattern, std::nullopt, true);
        }
    }

    // Non-trivially copyable std::string (SSO + heap-allocated), both 4-arg and caller-informed large pool.
    std::vector<std::string> str_src(5000);
    for (size_t i = 0; i < str_src.size(); ++i) {
        str_src[i] = std::string(i % 40, static_cast<char>('a' + (i % 26))) + std::to_string(i);
    }
    const std::vector<std::string> str_src_copy = str_src;
    const std::string str_sentinel = "GUARD_SENTINEL";
    for (size_t n : {size_t(0), size_t(1), size_t(511), size_t(512), size_t(520), size_t(4096)}) {
        const auto indexes = make_indexes<uint32_t>(n, 99 + n, str_src.size());
        verify_gather(str_src, indexes, str_sentinel);
        verify_gather(str_src, indexes, str_sentinel, SourcePoolSize{0});
        // Exercises the non-trivially-copyable branch of gather_8_unrolled via the prefetch loop.
        verify_gather(str_src, indexes, str_sentinel, SourcePoolSize{16 * 1024 * 1024});
    }
    ASSERT_EQ(str_src_copy, str_src);
}

TEST(SIMDGatherTest, caller_informed_and_prefetch_gate_boundaries) {
    check_prefetch_gate_boundaries<int8_t>();
    check_prefetch_gate_boundaries<int16_t>();
    check_prefetch_gate_boundaries<uint32_t>();
    check_prefetch_gate_boundaries<int32_t>();
    check_prefetch_gate_boundaries<int64_t>();

    // Cover uint64_t and zero/sub-threshold/large pools with poisoned filtered indices.
    for (size_t pool : {size_t(0), size_t(1024), size_t(4 * 1024 * 1024), size_t(64 * 1024 * 1024)}) {
        const SourcePoolSize hint{pool};
        for (size_t n : {size_t(0), size_t(1), size_t(8), size_t(511), size_t(512), size_t(520), size_t(4096)}) {
            check_gather<uint64_t, uint32_t>(n, hint);
            for (FilterPattern pattern : {FilterPattern::AllZeros, FilterPattern::AllOnes, FilterPattern::Alternating,
                                          FilterPattern::Random, FilterPattern::ModuloMix}) {
                check_filtered<uint32_t, uint32_t, uint8_t>(n, pattern, hint, true);
                check_filtered<int32_t, uint32_t, uint8_t>(n, pattern, hint, true);
                check_filtered<uint64_t, int32_t, uint8_t>(n, pattern, hint, true);
            }
        }
    }
}

TEST(SIMDGatherTest, custom_types_and_filtered_defaults) {
    constexpr size_t kCustomPool = 1024;
    const std::vector<size_t> row_counts = {0, 1, 7, 8, 15, 16, 511, 512, 513, 520, 4096};
    const std::vector<FilterPattern> patterns = {FilterPattern::AllZeros, FilterPattern::AllOnes,
                                                 FilterPattern::Alternating, FilterPattern::ModuloMix};

    // 1. Non-int-constructible POD: filtered_default_value<TestPOD>() uses TestPOD{}.
    // 2. Non-zero-default int-constructible wrapper: filtered_default_value uses DataType(0), not DataType{}.
    std::vector<TestPOD> pod_src(kCustomPool);
    std::vector<NonZeroDefaultIntWrapper> wrap_src(kCustomPool);
    for (size_t i = 0; i < kCustomPool; ++i) {
        pod_src[i] = TestPOD{static_cast<int64_t>(i * 3 + 1), static_cast<int64_t>(i * 7 + 2)};
        wrap_src[i] = NonZeroDefaultIntWrapper(static_cast<int>(i * 5 + 11));
    }
    const TestPOD pod_sentinel{-1, -1};
    const NonZeroDefaultIntWrapper wrap_sentinel(999983);

    for (size_t n : row_counts) {
        const auto indexes = make_indexes<uint32_t>(n, 12345 + n, kCustomPool);
        verify_gather(pod_src, indexes, pod_sentinel);
        verify_gather(pod_src, indexes, pod_sentinel, SourcePoolSize{0});
        verify_gather(pod_src, indexes, pod_sentinel, SourcePoolSize{16 * 1024 * 1024});

        for (FilterPattern pattern : patterns) {
            const auto flt = make_filter<uint8_t>(n, pattern, 42 + n);
            for (bool poison : {false, true}) {
                verify_filtered_gather(pod_src, indexes, flt, pod_sentinel, TestPOD{}, std::nullopt, poison);
                verify_filtered_gather(pod_src, indexes, flt, pod_sentinel, TestPOD{}, SourcePoolSize{16 * 1024 * 1024},
                                       poison);
                verify_filtered_gather(wrap_src, indexes, flt, wrap_sentinel, NonZeroDefaultIntWrapper(0), std::nullopt,
                                       poison);
                verify_filtered_gather(wrap_src, indexes, flt, wrap_sentinel, NonZeroDefaultIntWrapper(0),
                                       SourcePoolSize{0}, poison);
                verify_filtered_gather(wrap_src, indexes, flt, wrap_sentinel, NonZeroDefaultIntWrapper(0),
                                       SourcePoolSize{16 * 1024 * 1024}, poison);
            }
        }
    }
}

TEST(SIMDGatherTest, pool_size_hint_rejects_raw_size_t) {
    // A raw (size_t, size_t) tail must never be accepted: it would silently swap the
    // legacy (buckets, num_rows) arguments into the pool-size hint overload.
    static_assert(!is_gather_callable_v<int16_t*, const int16_t*, const uint32_t*, size_t, size_t>);
    static_assert(!is_gather_callable_v<int16_t*, const int16_t*, const uint32_t*, const uint8_t*, size_t, size_t>);

    static_assert(is_gather_callable_v<int16_t*, const int16_t*, const uint32_t*, size_t, SourcePoolSize>);
    static_assert(
            is_gather_callable_v<int16_t*, const int16_t*, const uint32_t*, const uint8_t*, size_t, SourcePoolSize>);
    static_assert(is_gather_callable_v<int32_t*, const int16_t*, const uint32_t*, size_t, int>);
    static_assert(!std::is_convertible_v<size_t, SourcePoolSize>);
    static_assert(SourcePoolSize{7}.elements == 7);
}

TEST(SIMDGatherTest, prefetch_constants_pinned) {
    static_assert(SIMDGather::kPrefetchMinRows == 512);
    static_assert(SIMDGather::kPrefetchPoolBytes == 16 * 1024 * 1024);
    static_assert(SIMDGather::kPrefetchLookahead == 8);
    static_assert(SIMDGather::kPrefetchEarlySampleRows == 32);
    static_assert(SIMDGather::kPrefetchEarlyMaxUniqueBits == 12);
    static_assert(SIMDGather::kPrefetchMidSampleRows == 64);
    static_assert(SIMDGather::kPrefetchMidMaxUniqueBits == 46);
    static_assert(SIMDGather::kPrefetchLocalitySampleRows == 128);
    static_assert(SIMDGather::kPrefetchMinUniqueSampleBits == 72);
    EXPECT_EQ(512u, SIMDGather::kPrefetchMinRows);
    EXPECT_EQ(128u, SIMDGather::kPrefetchLocalitySampleRows);
    EXPECT_EQ(72, SIMDGather::kPrefetchMinUniqueSampleBits);
}

TEST(SIMDGatherTest, locality_gate_stages_and_end_to_end) {
    constexpr size_t kSampleRows = SIMDGather::kPrefetchLocalitySampleRows;

    // Stage 0: Uniform (1-key) rejects immediately in O(1).
    for (uint32_t val : {0u, 1u, 1024u, 4194304u}) {
        std::vector<uint32_t> uniform(kSampleRows, val);
        EXPECT_FALSE(SIMDGather::should_prefetch_indexes<uint32_t>(uniform.data()));
        EXPECT_FALSE(SIMDGather::should_prefetch_indexes<int64_t>(uniform.data()));
        EXPECT_FALSE(SIMDGather::should_prefetch_indexes(uniform.data(), sizeof(uint32_t)));
    }

    // Stage 1 (2..16 keys) & Stage 2 (32, 64 keys): both cyclic and random draws must reject.
    for (size_t unique_keys : {size_t(2), size_t(4), size_t(8), size_t(16), size_t(32), size_t(64)}) {
        for (bool cyclic : {true, false}) {
            const auto indexes = make_palette_indexes(kSampleRows, unique_keys, 2048, 54321 + unique_keys, cyclic);
            EXPECT_FALSE(SIMDGather::should_prefetch_indexes<uint32_t>(indexes.data()))
                    << "unique_keys=" << unique_keys << " cyclic=" << cyclic;
            EXPECT_FALSE(SIMDGather::should_prefetch_indexes<int64_t>(indexes.data()))
                    << "unique_keys=" << unique_keys << " cyclic=" << cyclic;
        }
    }

    // Sequential contiguous indices (8 or 16 cache lines in 128 rows) reject in Stage 1.
    std::vector<uint32_t> seq(kSampleRows);
    for (size_t i = 0; i < kSampleRows; ++i) {
        seq[i] = static_cast<uint32_t>(i);
    }
    EXPECT_FALSE(SIMDGather::should_prefetch_indexes<uint32_t>(seq.data()));
    EXPECT_FALSE(SIMDGather::should_prefetch_indexes<int64_t>(seq.data()));

    // Stage 3 false branch: 64 distinct cache lines in rows 0..63 (passes Stage 1 & 2) repeated in 64..127 (< 72 bits).
    std::vector<uint32_t> stage3_reject(kSampleRows);
    for (size_t i = 0; i < kSampleRows; ++i) {
        stage3_reject[i] = static_cast<uint32_t>((i % 64) * 1024);
    }
    EXPECT_FALSE(SIMDGather::should_prefetch_indexes<uint32_t>(stage3_reject.data()));

    // Stage 3 true branch: High cardinality (4096, 16M scattered keys) enables prefetching.
    for (size_t unique_keys : {size_t(4096), size_t(16 * 1024 * 1024)}) {
        std::mt19937 rng(static_cast<uint32_t>(100 + unique_keys));
        std::uniform_int_distribution<size_t> dist(0, unique_keys - 1);
        std::vector<uint32_t> high_card(kSampleRows);
        std::vector<int32_t> high_card_i32(kSampleRows);
        for (size_t i = 0; i < kSampleRows; ++i) {
            const uint32_t idx = static_cast<uint32_t>(dist(rng) * 37);
            high_card[i] = idx;
            high_card_i32[i] = static_cast<int32_t>(idx & 0x7FFFFFFFu);
        }
        EXPECT_TRUE(SIMDGather::should_prefetch_indexes<uint32_t>(high_card.data()));
        EXPECT_TRUE(SIMDGather::should_prefetch_indexes<int64_t>(high_card.data()));
        EXPECT_TRUE(SIMDGather::should_prefetch_indexes<int64_t>(high_card_i32.data()));
    }

    // End-to-end gather verification for low-cardinality (64 keys) and high-cardinality (4096 keys).
    constexpr size_t kEndToEndPool = 4096 * 37 + 64;
    std::vector<int32_t> src32(kEndToEndPool);
    std::vector<int64_t> src64(kEndToEndPool);
    for (size_t i = 0; i < kEndToEndPool; ++i) {
        src32[i] = static_cast<int32_t>(i * 7 + 3);
        src64[i] = static_cast<int64_t>(i * 13 + 5);
    }
    for (size_t unique_keys : {size_t(64), size_t(4096)}) {
        for (size_t n : {size_t(511), size_t(512), size_t(513), size_t(520), size_t(4096)}) {
            const auto indexes = make_palette_indexes(n, unique_keys, 37, 200 + unique_keys + n, false);
            verify_gather(src32, indexes, int32_t{-123456789}, SourcePoolSize{16 * 1024 * 1024});
            verify_gather(src64, indexes, int64_t{-123456789012345LL}, SourcePoolSize{16 * 1024 * 1024});
        }
    }
}

TEST(SIMDGatherTest, gather_helpers_and_out_of_line_overloads) {
    std::vector<int32_t> src(16);
    std::vector<uint32_t> usrc(16);
    std::vector<std::string> str_src(16);
    for (size_t i = 0; i < 16; ++i) {
        src[i] = static_cast<int32_t>(i * 10 + 1);
        usrc[i] = static_cast<uint32_t>(i * 10 + 1);
        str_src[i] = "item_" + std::to_string(i);
    }
    std::vector<uint32_t> indexes = {15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0};

    // gather_8_unrolled (trivially copyable + non-trivially copyable std::string)
    std::vector<int32_t> dest(16, 0);
    std::vector<std::string> str_dest(16);
    SIMDGather::gather_8_unrolled(dest.data(), src.data(), indexes.data(), 0);
    SIMDGather::gather_8_unrolled(str_dest.data(), str_src.data(), indexes.data(), 0);
    for (size_t i = 0; i < 8; ++i) {
        EXPECT_EQ(dest[i], src[indexes[i]]);
        EXPECT_EQ(str_dest[i], str_src[indexes[i]]);
    }

    // gather_scalar (trivially copyable + non-trivially copyable std::string)
    size_t offset = 8;
    size_t str_offset = 8;
    SIMDGather::gather_scalar(dest.data(), src.data(), indexes.data(), 16, offset);
    SIMDGather::gather_scalar(str_dest.data(), str_src.data(), indexes.data(), 16, str_offset);
    EXPECT_EQ(offset, 16u);
    EXPECT_EQ(str_offset, 16u);
    for (size_t i = 8; i < 16; ++i) {
        EXPECT_EQ(dest[i], src[indexes[i]]);
        EXPECT_EQ(str_dest[i], str_src[indexes[i]]);
    }

    // gather_filtered_scalar
    std::vector<uint8_t> is_filtered = {0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1};
    std::vector<int32_t> filtered_dest(16, -1);
    size_t filtered_offset = 0;
    SIMDGather::gather_filtered_scalar(filtered_dest.data(), src.data(), indexes.data(), is_filtered.data(), 16,
                                       filtered_offset);
    EXPECT_EQ(filtered_offset, 16u);
    for (size_t i = 0; i < 16; ++i) {
        EXPECT_EQ(filtered_dest[i], is_filtered[i] != 0 ? 0 : src[indexes[i]]);
    }

    // Explicit template-dispatched forwarding to out-of-line uint32_t & int32_t overloads in gather.cpp
    std::vector<uint32_t> udest(16, 0);
    std::vector<int32_t> idest(16, 0);
    SIMDGather::gather<uint32_t, uint32_t>(udest.data(), usrc.data(), indexes.data(), 16, SourcePoolSize{16});
    SIMDGather::gather<int32_t, uint32_t>(idest.data(), src.data(), indexes.data(), 16, SourcePoolSize{16});
    for (size_t i = 0; i < 16; ++i) {
        EXPECT_EQ(udest[i], usrc[indexes[i]]);
        EXPECT_EQ(idest[i], src[indexes[i]]);
    }
    SIMDGather::gather<uint32_t, uint32_t, uint8_t>(udest.data(), usrc.data(), indexes.data(), is_filtered.data(), 16,
                                                    SourcePoolSize{16});
    SIMDGather::gather<int32_t, uint32_t, uint8_t>(idest.data(), src.data(), indexes.data(), is_filtered.data(), 16,
                                                   SourcePoolSize{16});
    for (size_t i = 0; i < 16; ++i) {
        EXPECT_EQ(udest[i], is_filtered[i] != 0 ? 0u : usrc[indexes[i]]);
        EXPECT_EQ(idest[i], is_filtered[i] != 0 ? 0 : src[indexes[i]]);
    }
}

} // namespace starrocks
