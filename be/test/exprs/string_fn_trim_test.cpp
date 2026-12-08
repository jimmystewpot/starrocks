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

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <limits>

#include "base/string/byte_set.h"
#include "base/testutil/assert.h"
#include "column/const_column.h"
#include "column/nullable_column.h"
#include "exprs/mock_vectorized_expr.h" // NOLINT
#include "exprs/string_functions.h"
#include "testutil/column_test_helper.h"

namespace starrocks {

class StringFunctionTrimTest : public ::testing::Test {
public:
    void SetUp() override {
        expr_node.opcode = TExprOpcode::ADD;
        expr_node.child_type = TPrimitiveType::INT;
        expr_node.node_type = TExprNodeType::BINARY_PRED;
        expr_node.num_children = 2;
        expr_node.__isset.opcode = true;
        expr_node.__isset.child_type = true;
        expr_node.type = gen_type_desc(TPrimitiveType::BOOLEAN);
    }

public:
    TExprNode expr_node;
};
TEST_F(StringFunctionTrimTest, trimTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    for (int j = 0; j < 4096; ++j) {
        std::string spaces(j, ' ');
        str->append(spaces + "abcd" + std::to_string(j) + spaces);
    }

    columns.emplace_back(str);

    ctx->set_constant_columns(columns);
    ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    ColumnPtr result = StringFunctions::trim(ctx.get(), columns).value();
    ASSERT_EQ(4096, result->size());

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int k = 0; k < 4096; ++k) {
        ASSERT_EQ("abcd" + std::to_string(k), v->get_slice(k).to_string());
    }
    ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
}

TEST_F(StringFunctionTrimTest, trimCharTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    // string column
    auto str_col = BinaryColumn::create();
    for (int j = 0; j < 4096; ++j) {
        std::string spaces(j, ' ');
        str_col->append(spaces + "abcd" + std::to_string(j) + spaces);
    }

    // remove character column
    ColumnPtr remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(" ab", 4096);

    Columns columns{str_col, remove_col};
    ctx->set_constant_columns(columns);
    ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    ColumnPtr result = StringFunctions::trim(ctx.get(), columns).value();
    ASSERT_EQ(4096, result->size());
    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int k = 0; k < 4096; ++k) {
        ASSERT_EQ("cd" + std::to_string(k), v->get_slice(k).to_string());
    }

    ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    {
        // Trim utf-8 characters
        for (int i = 0; i < 10; i++) {
            auto remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>("🙂🐶e", 1);
            auto str_col = BinaryColumn::create();
            std::string str = "abc🐱🐷";
            for (int j = 0; j < i; j++) {
                str += "e🙂🐶";
                str = "🙂🐶e" + str;
            }
            str_col->append(str);
            Columns columns{std::move(str_col), std::move(remove_col)};
            ctx->set_constant_columns(columns);
            ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
            auto maybe_result = StringFunctions::trim(ctx.get(), columns);
            ASSERT_OK(maybe_result.status());
            Slice result = ColumnHelper::cast_to_raw<TYPE_VARCHAR>(maybe_result.value())->get_slice(0);
            ASSERT_EQ("abc🐱🐷", std::string(result));
            ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
        }
    }

    {
        // The 2rd parameter must be const
        auto remove_col = ColumnTestHelper::build_column<Slice>({"ab"});
        ctx->set_constant_columns({nullptr, std::move(remove_col)});
        Status st = StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL);
        EXPECT_TRUE(st.is_invalid_argument());
        EXPECT_EQ("Invalid argument: The second parameter of trim only accept literal value", st.to_string());
    }

    {
        // The 2rd parameter must not be empty
        auto remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>("", 4096);
        ctx->set_constant_columns({nullptr, std::move(remove_col)});
        Status st = StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL);
        EXPECT_TRUE(st.is_invalid_argument());
        EXPECT_EQ("Invalid argument: The second parameter should not be empty string", st.to_string());
    }
    {
        // The 2rd parameter must not be null
        auto remove_col = ColumnHelper::create_const_null_column(4096);
        ctx->set_constant_columns({nullptr, std::move(remove_col)});
        Status st = StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL);
        EXPECT_TRUE(st.is_invalid_argument());
        EXPECT_EQ("Invalid argument: The second parameter should not be null", st.to_string());
    }
}

TEST_F(StringFunctionTrimTest, trimOrphanEmptyStringTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    str->append(Slice((const char*)nullptr, 0));

    columns.emplace_back(std::move(str));

    ctx->set_constant_columns(columns);
    ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    ColumnPtr result = StringFunctions::trim(ctx.get(), columns).value();
    ASSERT_EQ(1, result->size());
    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
    ASSERT_EQ(v->get_slice(0).size, 0);

    result = StringFunctions::rtrim(ctx.get(), columns).value();
    ASSERT_EQ(1, result->size());
    v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
    ASSERT_EQ(v->get_slice(0).size, 0);

    result = StringFunctions::ltrim(ctx.get(), columns).value();
    ASSERT_EQ(1, result->size());
    v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);
    ASSERT_EQ(v->get_slice(0).size, 0);
    ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
}

TEST_F(StringFunctionTrimTest, ltrimTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    for (int j = 0; j < 4096; ++j) {
        std::string spaces(j, ' ');
        str->append(spaces + "abcd" + std::to_string(j) + spaces);
    }

    columns.emplace_back(std::move(str));

    ctx->set_constant_columns(columns);
    ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    ColumnPtr result = StringFunctions::ltrim(ctx.get(), columns).value();
    ASSERT_EQ(4096, result->size());

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int k = 0; k < 4096; ++k) {
        std::string spaces(k, ' ');
        ASSERT_EQ("abcd" + std::to_string(k) + spaces, v->get_slice(k).to_string());
    }
    ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
}

TEST_F(StringFunctionTrimTest, rtrimTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    for (int j = 0; j < 4096; ++j) {
        std::string spaces(j, ' ');
        str->append(spaces + "abcd" + std::to_string(j) + spaces);
    }

    columns.emplace_back(std::move(str));

    ctx->set_constant_columns(columns);
    ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    ColumnPtr result = StringFunctions::rtrim(ctx.get(), columns).value();
    ASSERT_EQ(4096, result->size());

    auto v = ColumnHelper::cast_to<TYPE_VARCHAR>(result);

    for (int k = 0; k < 4096; ++k) {
        std::string spaces(k, ' ');
        ASSERT_EQ(spaces + "abcd" + std::to_string(k), v->get_slice(k).to_string());
    }
    ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
}

TEST_F(StringFunctionTrimTest, trimSpacesTest) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns columns;
    auto str = BinaryColumn::create();
    auto nulls = NullColumn::create();
    for (int j = 0; j < 4096; ++j) {
        std::string spaces(j, ' ');
        str->append(spaces);
        if (j % 3 == 0) {
            nulls->append(1);
        } else {
            nulls->append(0);
        }
    }

    columns.emplace_back(NullableColumn::create(std::move(str), std::move(nulls)));

    ctx->set_constant_columns(columns);
    ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    ColumnPtr rtrim_result = StringFunctions::rtrim(ctx.get(), columns).value();
    ColumnPtr ltrim_result = StringFunctions::ltrim(ctx.get(), columns).value();
    ColumnPtr trim_result = StringFunctions::trim(ctx.get(), columns).value();
    ASSERT_EQ(4096, rtrim_result->size());
    ASSERT_EQ(4096, ltrim_result->size());
    ASSERT_EQ(4096, trim_result->size());

    for (int k = 0; k < 4096; ++k) {
        if (k % 3 == 0) {
            ASSERT_TRUE(rtrim_result->is_null(k));
            ASSERT_TRUE(ltrim_result->is_null(k));
            ASSERT_TRUE(trim_result->is_null(k));
        } else {
            ASSERT_FALSE(rtrim_result->is_null(k));
            ASSERT_FALSE(ltrim_result->is_null(k));
            ASSERT_FALSE(trim_result->is_null(k));
            ASSERT_FALSE(rtrim_result->get(k).is_null());
            ASSERT_FALSE(ltrim_result->get(k).is_null());
            ASSERT_FALSE(trim_result->get(k).is_null());
            ASSERT_EQ(std::string(), ltrim_result->get(k).get_slice().to_string());
            ASSERT_EQ(std::string(), rtrim_result->get(k).get_slice().to_string());
            ASSERT_EQ(std::string(), trim_result->get(k).get_slice().to_string());
        }
    }
    ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
}

struct TrimCase {
    std::string input;
    std::string remove;
    std::string expected;
};

static const std::string kOghamSpace = std::string(
        "\xE1\x9A"
        "\x80"); // U+1680
static const std::string kHairSpace = std::string(
        "\xE2\x80"
        "\x89"); // U+2009

class StringFunctionTrimParamTest : public ::testing::TestWithParam<TrimCase> {};

TEST_P(StringFunctionTrimParamTest, TrimUtf8Whitespace) {
    const auto& c = GetParam();
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    auto str_col = BinaryColumn::create();
    str_col->append(c.input);

    auto remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(c.remove, 1);
    Columns columns{std::move(str_col), std::move(remove_col)};
    ctx->set_constant_columns(columns);

    ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    auto maybe_result = StringFunctions::trim(ctx.get(), columns);
    ASSERT_OK(maybe_result.status());
    auto result = ColumnHelper::cast_to<TYPE_VARCHAR>(maybe_result.value());

    ASSERT_EQ(1, result->size());
    ASSERT_EQ(c.expected, result->get_slice(0).to_string());

    ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
}

INSTANTIATE_TEST_SUITE_P(UnicodeWhitespace, StringFunctionTrimParamTest,
                         ::testing::Values(
                                 // Single ASCII space trimmed by ASCII+U+1680 (original reported case)
                                 TrimCase{" ", " " + kOghamSpace, ""},
                                 // Only U+1680 gets trimmed
                                 TrimCase{kOghamSpace, " " + kOghamSpace, ""},
                                 // Mixed leading/trailing UTF-8 whitespace should be removed
                                 TrimCase{kOghamSpace + "abc" + kHairSpace, " " + kOghamSpace + kHairSpace, "abc"},
                                 // Internal characters should stay intact
                                 TrimCase{kOghamSpace + "ab" + kHairSpace + "c" + kHairSpace,
                                          " " + kOghamSpace + kHairSpace, "ab" + kHairSpace + "c"},
                                 // No matching trim characters leaves string unchanged
                                 TrimCase{"abc", " " + kOghamSpace + kHairSpace, "abc"}));

TEST_F(StringFunctionTrimTest, trimStringSubstrTest) {
    using TrimFn = StatusOr<ColumnPtr> (*)(FunctionContext*, const starrocks::Columns&);

    auto run = [](TrimFn fn, const std::string& input, const std::string& remstr) -> std::string {
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto str_col = BinaryColumn::create();
        str_col->append(input);
        ColumnPtr remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(remstr, 1);
        Columns columns{std::move(str_col), std::move(remove_col)};
        ctx->set_constant_columns(columns);
        CHECK(StringFunctions::trim_string_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());
        auto res = fn(ctx.get(), columns);
        CHECK(res.ok());
        std::string out = ColumnHelper::cast_to_raw<TYPE_VARCHAR>(res.value())->get_slice(0).to_string();
        CHECK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());
        return out;
    };

    // Single-char remstr (substring == char-set here)
    EXPECT_EQ("barxxx", run(&StringFunctions::ltrim_string, "xxxbarxxx", "x"));
    EXPECT_EQ("bar", run(&StringFunctions::trim_string, "xxxbarxxx", "x"));
    EXPECT_EQ("xxxbar", run(&StringFunctions::rtrim_string, "xxxbarxxx", "x"));

    // Multi-char remstr: removed as a whole unit, repeatedly (the discriminators)
    EXPECT_EQ("barx", run(&StringFunctions::rtrim_string, "barxxyz", "xyz"));
    EXPECT_EQ("barx", run(&StringFunctions::rtrim_string, "barxxyzxyz", "xyz"));
    EXPECT_EQ("foo", run(&StringFunctions::ltrim_string, "ababfoo", "ab"));
    EXPECT_EQ("foo", run(&StringFunctions::trim_string, "abfooab", "ab"));

    // Empty remstr: no-op
    EXPECT_EQ("abc", run(&StringFunctions::trim_string, "abc", ""));

    // remstr longer than input / no match
    EXPECT_EQ("ab", run(&StringFunctions::ltrim_string, "ab", "abc"));
    EXPECT_EQ("bar", run(&StringFunctions::trim_string, "bar", "x"));

    // UTF-8 substring removed as a unit
    EXPECT_EQ("abc", run(&StringFunctions::ltrim_string, "🙂🐶abc", "🙂🐶"));
    EXPECT_EQ("abc", run(&StringFunctions::rtrim_string, "abc🙂🐶", "🙂🐶"));
}

TEST_F(StringFunctionTrimTest, trimStringPrepareErrorTest) {
    {
        // The 2nd parameter must be a constant literal
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto remove_col = ColumnTestHelper::build_column<Slice>({"ab"});
        ctx->set_constant_columns({nullptr, std::move(remove_col)});
        Status st = StringFunctions::trim_string_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL);
        EXPECT_TRUE(st.is_invalid_argument());
        EXPECT_EQ(
                "Invalid argument: The second parameter of trim_string/ltrim_string/rtrim_string only accepts a "
                "literal value",
                st.to_string());
    }
    {
        // The 2nd parameter must not be null
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        auto remove_col = ColumnHelper::create_const_null_column(1);
        ctx->set_constant_columns({nullptr, std::move(remove_col)});
        Status st = StringFunctions::trim_string_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL);
        EXPECT_TRUE(st.is_invalid_argument());
        EXPECT_EQ("Invalid argument: The second parameter should not be null", st.to_string());
    }
}

TEST_F(StringFunctionTrimTest, trimMultiCharSimdBoundaryLengthsAndUtf8Interior) {
    const std::string kWs = " \t\r\n\v\f";
    auto make_ws = [&](size_t len, size_t seed) {
        std::string out(len, ' ');
        for (size_t i = 0; i < len; ++i) {
            out[i] = kWs[(seed + i) % kWs.size()];
        }
        return out;
    };

    auto str_col = BinaryColumn::create();
    std::vector<std::string> expected_trim;
    std::vector<std::string> expected_ltrim;
    std::vector<std::string> expected_rtrim;

    for (int j = 0; j < 512; ++j) {
        size_t lead_len = static_cast<size_t>(j % 96);
        size_t trail_len = static_cast<size_t>((j * 7) % 96);
        std::string lead = make_ws(lead_len, static_cast<size_t>(j));
        std::string trail = make_ws(trail_len, static_cast<size_t>(j * 13));
        std::string payload = "你好_abc_" + std::to_string(j) + "_🙂🐶";
        str_col->append(lead + payload + trail);
        expected_trim.push_back(payload);
        expected_ltrim.push_back(payload + trail);
        expected_rtrim.push_back(lead + payload);
    }

    const size_t boundary_ws_lengths[] = {0, 1, 15, 16, 17, 31, 32, 33, 64};
    for (size_t idx = 0; idx < sizeof(boundary_ws_lengths) / sizeof(boundary_ws_lengths[0]); ++idx) {
        size_t len = boundary_ws_lengths[idx];
        str_col->append(make_ws(len, idx * 17));
        expected_trim.emplace_back();
        expected_ltrim.emplace_back();
        expected_rtrim.emplace_back();
    }

    const size_t total_rows = str_col->size();
    ColumnPtr remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(kWs), total_rows);
    Columns columns{str_col, remove_col};

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    ctx->set_constant_columns(columns);
    ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

    ColumnPtr trim_res = StringFunctions::trim(ctx.get(), columns).value();
    ColumnPtr ltrim_res = StringFunctions::ltrim(ctx.get(), columns).value();
    ColumnPtr rtrim_res = StringFunctions::rtrim(ctx.get(), columns).value();
    ASSERT_EQ(total_rows, trim_res->size());
    ASSERT_EQ(total_rows, ltrim_res->size());
    ASSERT_EQ(total_rows, rtrim_res->size());

    auto trim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(trim_res);
    auto ltrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(ltrim_res);
    auto rtrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(rtrim_res);
    for (size_t i = 0; i < total_rows; ++i) {
        ASSERT_EQ(expected_trim[i], trim_col->get_slice(i).to_string()) << "row " << i;
        ASSERT_EQ(expected_ltrim[i], ltrim_col->get_slice(i).to_string()) << "row " << i;
        ASSERT_EQ(expected_rtrim[i], rtrim_col->get_slice(i).to_string()) << "row " << i;
    }

    ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
}

TEST_F(StringFunctionTrimTest, trimMultiCharLargeAsciiSetAndEmbeddedNul) {
    const std::string kLargeSet = "+-*/=_0123456789@#$%";
    ASSERT_EQ(20u, kLargeSet.size());
    auto make_pad = [&](size_t len, size_t seed) {
        std::string out(len, '+');
        for (size_t i = 0; i < len; ++i) {
            out[i] = kLargeSet[(seed + i) % kLargeSet.size()];
        }
        return out;
    };

    auto verify_batch = [&](bool simd_batch) {
        constexpr size_t kRows = 256;
        auto str_col = BinaryColumn::create();
        std::vector<std::string> expected_trim;
        std::vector<std::string> expected_ltrim;
        std::vector<std::string> expected_rtrim;

        for (size_t j = 0; j < kRows; ++j) {
            size_t lead_len = simd_batch ? (21 + (j % 48)) : (j % 6);
            size_t trail_len = simd_batch ? (21 + ((j * 5) % 48)) : ((j * 3) % 6);
            std::string lead = make_pad(lead_len, j);
            std::string trail = make_pad(trail_len, j * 11);
            std::string payload =
                    "core_123_+-*/_" + std::to_string(j) + "_" + std::string(1, static_cast<char>('a' + (j % 26)));
            str_col->append(lead + payload + trail);
            expected_trim.push_back(payload);
            expected_ltrim.push_back(payload + trail);
            expected_rtrim.push_back(lead + payload);
        }

        ColumnPtr remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(kLargeSet), kRows);
        Columns columns{str_col, remove_col};

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(columns);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        auto trim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::trim(ctx.get(), columns).value());
        auto ltrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::ltrim(ctx.get(), columns).value());
        auto rtrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::rtrim(ctx.get(), columns).value());
        for (size_t i = 0; i < kRows; ++i) {
            ASSERT_EQ(expected_trim[i], trim_col->get_slice(i).to_string()) << "simd=" << simd_batch << " row=" << i;
            ASSERT_EQ(expected_ltrim[i], ltrim_col->get_slice(i).to_string()) << "simd=" << simd_batch << " row=" << i;
            ASSERT_EQ(expected_rtrim[i], rtrim_col->get_slice(i).to_string()) << "simd=" << simd_batch << " row=" << i;
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    };

    // Scalar ByteSet path (< 8 trimmed chars/row) and SIMD nibble-LUT path (> 20 trimmed chars/row)
    verify_batch(false);
    verify_batch(true);

    // Embedded NUL in both remove_col and input strings (exercising both scalar and SIMD paths)
    {
        constexpr size_t kRows = 128;
        const std::string nul_space("\0 ", 2);
        const std::string payload("a\0b", 3);
        auto str_col = BinaryColumn::create();
        std::vector<std::string> expected_trim;
        std::vector<std::string> expected_ltrim;
        std::vector<std::string> expected_rtrim;

        for (size_t j = 0; j < kRows; ++j) {
            size_t lead_len = (j == 0) ? 3 : (16 + (j % 32));
            size_t trail_len = (j == 0) ? 3 : (16 + ((j * 3) % 32));
            std::string lead(lead_len, '\0');
            for (size_t i = 0; i < lead_len; ++i) {
                lead[i] = ((i + j) & 1) ? ' ' : '\0';
            }
            std::string trail(trail_len, '\0');
            for (size_t i = 0; i < trail_len; ++i) {
                trail[i] = ((i + j) & 1) ? '\0' : ' ';
            }
            str_col->append(Slice(lead + payload + trail));
            expected_trim.push_back(payload);
            expected_ltrim.push_back(payload + trail);
            expected_rtrim.push_back(lead + payload);
        }

        ColumnPtr remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(nul_space), kRows);
        Columns columns{str_col, remove_col};

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(columns);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        auto trim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::trim(ctx.get(), columns).value());
        auto ltrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::ltrim(ctx.get(), columns).value());
        auto rtrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::rtrim(ctx.get(), columns).value());
        for (size_t i = 0; i < kRows; ++i) {
            ASSERT_EQ(expected_trim[i], trim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_ltrim[i], ltrim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_rtrim[i], rtrim_col->get_slice(i).to_string()) << "row " << i;
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }
}

TEST_F(StringFunctionTrimTest, trimCleanAndMixedColumnFastPathTest) {
    // 1. 100% clean column (including empty string, single-char string, and internal spaces)
    {
        auto str_col = BinaryColumn::create();
        std::vector<std::string> expected;
        for (int i = 0; i < 4096; ++i) {
            std::string s;
            if (i % 64 == 0) {
                s = "";
            } else if (i % 64 == 1) {
                s = "x";
            } else {
                s = "ClickBench Title " + std::to_string(i) + " with internal spaces";
            }
            str_col->append(s);
            expected.push_back(s);
        }
        Columns single_cols{str_col};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(single_cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        ColumnPtr trim_res = StringFunctions::trim(ctx.get(), single_cols).value();
        ColumnPtr ltrim_res = StringFunctions::ltrim(ctx.get(), single_cols).value();
        ColumnPtr rtrim_res = StringFunctions::rtrim(ctx.get(), single_cols).value();
        // Clean column fast-path should return the unmodified column directly without copying.
        EXPECT_EQ(str_col.get(), trim_res.get());
        EXPECT_EQ(str_col.get(), ltrim_res.get());
        EXPECT_EQ(str_col.get(), rtrim_res.get());
        auto trim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(trim_res);
        for (int i = 0; i < 4096; ++i) {
            ASSERT_EQ(expected[i], trim_col->get_slice(i).to_string()) << "row " << i;
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }

    // 2. Mixed column: first 500 rows clean, followed by 1-space, 2-space, all-space, and 32-space rows
    {
        auto str_col = BinaryColumn::create();
        std::vector<std::string> expected_trim;
        std::vector<std::string> expected_ltrim;
        std::vector<std::string> expected_rtrim;
        for (int i = 0; i < 1024; ++i) {
            std::string body = "Title_" + std::to_string(i) + "_internal space";
            if (i < 500) {
                str_col->append(body);
                expected_trim.push_back(body);
                expected_ltrim.push_back(body);
                expected_rtrim.push_back(body);
            } else if (i % 4 == 0) {
                str_col->append(" " + body);
                expected_trim.push_back(body);
                expected_ltrim.push_back(body);
                expected_rtrim.push_back(" " + body);
            } else if (i % 4 == 1) {
                str_col->append(body + " ");
                expected_trim.push_back(body);
                expected_ltrim.push_back(body + " ");
                expected_rtrim.push_back(body);
            } else if (i % 4 == 2) {
                str_col->append("   ");
                expected_trim.emplace_back("");
                expected_ltrim.emplace_back("");
                expected_rtrim.emplace_back("");
            } else {
                std::string pad(32, ' ');
                str_col->append(pad + body + pad);
                expected_trim.push_back(body);
                expected_ltrim.push_back(body + pad);
                expected_rtrim.push_back(pad + body);
            }
        }
        Columns cols{str_col};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        auto trim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::trim(ctx.get(), cols).value());
        auto ltrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::ltrim(ctx.get(), cols).value());
        auto rtrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::rtrim(ctx.get(), cols).value());
        for (size_t i = 0; i < 1024; ++i) {
            ASSERT_EQ(expected_trim[i], trim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_ltrim[i], ltrim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_rtrim[i], rtrim_col->get_slice(i).to_string()) << "row " << i;
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }
}

TEST_F(StringFunctionTrimTest, trimNullableAndConstCleanFastPathTest) {
    // 1. NullableColumn: clean non-null rows + clean null slots exercises zero-copy data_column return
    {
        auto data_col = BinaryColumn::create();
        auto null_col = NullColumn::create();
        std::vector<std::string> expected;
        for (int i = 0; i < 256; ++i) {
            std::string s = (i % 16 == 0) ? "" : ("clean_val_" + std::to_string(i) + "_inner space");
            data_col->append(s);
            null_col->append((i % 3 == 0) ? 1 : 0);
            expected.push_back(s);
        }
        const Column* orig_data_ptr = data_col.get();
        ColumnPtr nullable = NullableColumn::create(std::move(data_col), std::move(null_col));
        Columns cols{nullable};

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        ColumnPtr trim_res = StringFunctions::trim(ctx.get(), cols).value();
        ColumnPtr ltrim_res = StringFunctions::ltrim(ctx.get(), cols).value();
        ColumnPtr rtrim_res = StringFunctions::rtrim(ctx.get(), cols).value();

        for (const ColumnPtr& res : {trim_res, ltrim_res, rtrim_res}) {
            ASSERT_TRUE(res->is_nullable());
            ASSERT_EQ(256u, res->size());
            const auto* res_nullable = down_cast<const NullableColumn*>(res.get());
            EXPECT_EQ(orig_data_ptr, res_nullable->data_column().get());
            for (int i = 0; i < 256; ++i) {
                if (i % 3 == 0) {
                    ASSERT_TRUE(res->is_null(i)) << "row " << i;
                } else {
                    ASSERT_FALSE(res->is_null(i)) << "row " << i;
                    ASSERT_EQ(expected[i], res->get(i).get_slice().to_string()) << "row " << i;
                }
            }
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }

    // 2. NullableColumn: clean non-null rows, dirty data inside null slots
    {
        auto data_col = BinaryColumn::create();
        auto null_col = NullColumn::create();
        std::vector<std::string> expected;
        for (int i = 0; i < 128; ++i) {
            if (i % 4 == 0) {
                data_col->append("   dirty_null_slot_" + std::to_string(i) + "   ");
                null_col->append(1);
                expected.emplace_back("");
            } else {
                std::string s = "clean_" + std::to_string(i);
                data_col->append(s);
                null_col->append(0);
                expected.push_back(s);
            }
        }
        ColumnPtr nullable = NullableColumn::create(std::move(data_col), std::move(null_col));
        Columns cols{nullable};

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        ColumnPtr trim_res = StringFunctions::trim(ctx.get(), cols).value();
        ColumnPtr ltrim_res = StringFunctions::ltrim(ctx.get(), cols).value();
        ColumnPtr rtrim_res = StringFunctions::rtrim(ctx.get(), cols).value();

        for (const ColumnPtr& res : {trim_res, ltrim_res, rtrim_res}) {
            ASSERT_TRUE(res->is_nullable());
            ASSERT_EQ(128u, res->size());
            for (int i = 0; i < 128; ++i) {
                if (i % 4 == 0) {
                    ASSERT_TRUE(res->is_null(i)) << "row " << i;
                } else {
                    ASSERT_FALSE(res->is_null(i)) << "row " << i;
                    ASSERT_EQ(expected[i], res->get(i).get_slice().to_string()) << "row " << i;
                }
            }
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }

    // 3. NullableColumn: all-null column
    {
        auto data_col = BinaryColumn::create();
        auto null_col = NullColumn::create();
        for (int i = 0; i < 64; ++i) {
            data_col->append((i % 2 == 0) ? "" : "   ");
            null_col->append(1);
        }
        ColumnPtr nullable = NullableColumn::create(std::move(data_col), std::move(null_col));
        Columns cols{nullable};

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        for (auto fn : {&StringFunctions::trim, &StringFunctions::ltrim, &StringFunctions::rtrim}) {
            ColumnPtr res = fn(ctx.get(), cols).value();
            ASSERT_TRUE(res->is_nullable());
            ASSERT_EQ(64u, res->size());
            for (int i = 0; i < 64; ++i) {
                ASSERT_TRUE(res->is_null(i)) << "row " << i;
            }
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }

    // 4. ConstColumn: clean const (zero-copy data_column) and dirty const
    {
        ColumnPtr clean_const = ColumnHelper::create_const_column<TYPE_VARCHAR>("clean const value", 128);
        const Column* clean_inner_ptr = down_cast<const ConstColumn*>(clean_const.get())->data_column().get();
        Columns clean_cols{clean_const};

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(clean_cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        for (auto fn : {&StringFunctions::trim, &StringFunctions::ltrim, &StringFunctions::rtrim}) {
            ColumnPtr res = fn(ctx.get(), clean_cols).value();
            ASSERT_TRUE(res->is_constant());
            ASSERT_EQ(128u, res->size());
            EXPECT_EQ(clean_inner_ptr, down_cast<const ConstColumn*>(res.get())->data_column().get());
            EXPECT_EQ("clean const value", res->get(0).get_slice().to_string());
            EXPECT_EQ("clean const value", res->get(127).get_slice().to_string());
        }

        ColumnPtr dirty_const = ColumnHelper::create_const_column<TYPE_VARCHAR>("   padded const   ", 128);
        Columns dirty_cols{dirty_const};
        ColumnPtr trim_res = StringFunctions::trim(ctx.get(), dirty_cols).value();
        ColumnPtr ltrim_res = StringFunctions::ltrim(ctx.get(), dirty_cols).value();
        ColumnPtr rtrim_res = StringFunctions::rtrim(ctx.get(), dirty_cols).value();
        ASSERT_TRUE(trim_res->is_constant());
        ASSERT_TRUE(ltrim_res->is_constant());
        ASSERT_TRUE(rtrim_res->is_constant());
        ASSERT_EQ(128u, trim_res->size());
        EXPECT_EQ("padded const", trim_res->get(0).get_slice().to_string());
        EXPECT_EQ("padded const   ", ltrim_res->get(0).get_slice().to_string());
        EXPECT_EQ("   padded const", rtrim_res->get(0).get_slice().to_string());

        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }
}

TEST_F(StringFunctionTrimTest, trimMultiCharByteSetCleanAndMixedFastPathTest) {
    const std::string kWs = " \t\r\n";

    // 1. 100% clean column with multi-char ByteSet (trim_single = false) returns input directly
    {
        auto str_col = BinaryColumn::create();
        std::vector<std::string> expected;
        for (int i = 0; i < 1024; ++i) {
            std::string s;
            if (i % 64 == 0) {
                s = "";
            } else if (i % 64 == 1) {
                s = "z";
            } else {
                s = "multi\tchar " + std::to_string(i) + "\r\ninternal";
            }
            str_col->append(s);
            expected.push_back(s);
        }
        ColumnPtr remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(kWs), str_col->size());
        Columns cols{str_col, remove_col};

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        ColumnPtr trim_res = StringFunctions::trim(ctx.get(), cols).value();
        ColumnPtr ltrim_res = StringFunctions::ltrim(ctx.get(), cols).value();
        ColumnPtr rtrim_res = StringFunctions::rtrim(ctx.get(), cols).value();
        EXPECT_EQ(str_col.get(), trim_res.get());
        EXPECT_EQ(str_col.get(), ltrim_res.get());
        EXPECT_EQ(str_col.get(), rtrim_res.get());
        auto trim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(trim_res);
        for (int i = 0; i < 1024; ++i) {
            ASSERT_EQ(expected[i], trim_col->get_slice(i).to_string()) << "row " << i;
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }

    // 2. Mixed clean-prefix + dirty rows (both short scalar and long SIMD ByteSet runs)
    {
        auto str_col = BinaryColumn::create();
        std::vector<std::string> expected_trim;
        std::vector<std::string> expected_ltrim;
        std::vector<std::string> expected_rtrim;
        const std::string long_pad = " \t\r\n \t\r\n \t\r\n \t\r\n \t\r\n \t\r\n \t\r\n \t\r\n"; // 32 bytes

        for (int i = 0; i < 1024; ++i) {
            std::string body = "row_" + std::to_string(i) + "\tbody\r\nval";
            if (i < 400) {
                str_col->append(body);
                expected_trim.push_back(body);
                expected_ltrim.push_back(body);
                expected_rtrim.push_back(body);
            } else if (i % 4 == 0) {
                str_col->append("\t " + body);
                expected_trim.push_back(body);
                expected_ltrim.push_back(body);
                expected_rtrim.push_back("\t " + body);
            } else if (i % 4 == 1) {
                str_col->append(body + "\r\n");
                expected_trim.push_back(body);
                expected_ltrim.push_back(body + "\r\n");
                expected_rtrim.push_back(body);
            } else if (i % 4 == 2) {
                str_col->append(" \t\r\n");
                expected_trim.emplace_back("");
                expected_ltrim.emplace_back("");
                expected_rtrim.emplace_back("");
            } else {
                str_col->append(long_pad + body + long_pad);
                expected_trim.push_back(body);
                expected_ltrim.push_back(body + long_pad);
                expected_rtrim.push_back(long_pad + body);
            }
        }
        ColumnPtr remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(kWs), str_col->size());
        Columns cols{str_col, remove_col};

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        auto trim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::trim(ctx.get(), cols).value());
        auto ltrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::ltrim(ctx.get(), cols).value());
        auto rtrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::rtrim(ctx.get(), cols).value());
        for (size_t i = 0; i < 1024; ++i) {
            ASSERT_EQ(expected_trim[i], trim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_ltrim[i], ltrim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_rtrim[i], rtrim_col->get_slice(i).to_string()) << "row " << i;
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }

    // 3. Asymmetric clean-for-rtrim column (only leading whitespace) takes zero-copy fast path for rtrim only
    {
        auto str_col = BinaryColumn::create();
        for (int i = 0; i < 128; ++i) {
            str_col->append("\t\r\nbody_" + std::to_string(i));
        }
        ColumnPtr remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(kWs), str_col->size());
        Columns cols{str_col, remove_col};

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        ColumnPtr rtrim_res = StringFunctions::rtrim(ctx.get(), cols).value();
        ColumnPtr ltrim_res = StringFunctions::ltrim(ctx.get(), cols).value();
        EXPECT_EQ(str_col.get(), rtrim_res.get());
        EXPECT_NE(str_col.get(), ltrim_res.get());
        auto ltrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(ltrim_res);
        for (int i = 0; i < 128; ++i) {
            ASSERT_EQ("body_" + std::to_string(i), ltrim_col->get_slice(i).to_string()) << "row " << i;
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }
}

TEST_F(StringFunctionTrimTest, trimLargeAdaptiveOffsetsNarrowingCopyTest) {
    // 1. Clean 64-bit Large AdaptiveOffsets column returns input directly
    {
        auto str_col = BinaryColumn::create();
        str_col->get_offset().ensure_width_for_value(static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()) + 1);
        ASSERT_TRUE(str_col->get_offset().is_large());
        for (int i = 0; i < 128; ++i) {
            str_col->append("large_clean_" + std::to_string(i));
        }
        ASSERT_TRUE(str_col->get_offset().is_large());

        Columns cols{str_col};
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        EXPECT_EQ(str_col.get(), StringFunctions::trim(ctx.get(), cols).value().get());
        EXPECT_EQ(str_col.get(), StringFunctions::ltrim(ctx.get(), cols).value().get());
        EXPECT_EQ(str_col.get(), StringFunctions::rtrim(ctx.get(), cols).value().get());
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }

    // 2. Mixed clean-prefix + dirty 64-bit Large source column with src_bytes_size <= UINT32_MAX:
    // exercises visit_storage 64-bit instantiation and narrowing static_cast<uint32_t>(src_offsets[r]) prefix copy
    auto verify_large_mixed = [](const std::string& remove_chars) {
        auto str_col = BinaryColumn::create();
        str_col->get_offset().ensure_width_for_value(static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()) + 1);
        ASSERT_TRUE(str_col->get_offset().is_large());

        std::vector<std::string> expected_trim;
        std::vector<std::string> expected_ltrim;
        std::vector<std::string> expected_rtrim;
        const std::string pad_long(32, remove_chars[0]);
        for (int i = 0; i < 600; ++i) {
            if (i < 300) {
                std::string s = (i % 32 == 0) ? "" : ("prefix_row_" + std::to_string(i));
                str_col->append(s);
                expected_trim.push_back(s);
                expected_ltrim.push_back(s);
                expected_rtrim.push_back(s);
            } else if (i % 3 == 0) {
                std::string body = "trimmed_" + std::to_string(i);
                str_col->append(remove_chars + body + remove_chars);
                expected_trim.push_back(body);
                expected_ltrim.push_back(body + remove_chars);
                expected_rtrim.push_back(remove_chars + body);
            } else if (i % 3 == 1) {
                str_col->append(pad_long);
                expected_trim.emplace_back("");
                expected_ltrim.emplace_back("");
                expected_rtrim.emplace_back("");
            } else {
                std::string body = "long_trimmed_" + std::to_string(i);
                str_col->append(pad_long + body + pad_long);
                expected_trim.push_back(body);
                expected_ltrim.push_back(body + pad_long);
                expected_rtrim.push_back(pad_long + body);
            }
        }
        ASSERT_TRUE(str_col->get_offset().is_large());

        Columns cols;
        if (remove_chars == " ") {
            cols = {str_col};
        } else {
            ColumnPtr remove_col =
                    ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(remove_chars), str_col->size());
            cols = {str_col, remove_col};
        }

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        auto trim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::trim(ctx.get(), cols).value());
        auto ltrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::ltrim(ctx.get(), cols).value());
        auto rtrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::rtrim(ctx.get(), cols).value());

        EXPECT_FALSE(trim_col->get_offset().is_large());
        EXPECT_FALSE(ltrim_col->get_offset().is_large());
        EXPECT_FALSE(rtrim_col->get_offset().is_large());

        for (size_t i = 0; i < 600; ++i) {
            ASSERT_EQ(expected_trim[i], trim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_ltrim[i], ltrim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_rtrim[i], rtrim_col->get_slice(i).to_string()) << "row " << i;
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    };

    verify_large_mixed(" ");
    verify_large_mixed(" \t");
}

TEST_F(StringFunctionTrimTest, trimNonAsciiFoldedLutAndDuplicateRemoveTest) {
    // 1. Non-ASCII single-byte / invalid UTF-8 remove pattern with 10 distinct high-nibble equivalence classes
    //    (all bytes have UTF8_BYTE_LENGTH_TABLE[b] == 1, so state->is_utf8 == false while exact_nibble_lut == false).
    {
        std::string remove_bytes;
        for (int h = 0; h < 9; ++h) {
            remove_bytes.push_back(static_cast<char>(16 * h + h)); // 0x00, 0x11, ..., 0x77, 0x88
        }
        remove_bytes.push_back(static_cast<char>(0xF9)); // invalid UTF-8 byte (h=15, l=9)

        const ByteSet check_set = ByteSet::from_bytes(remove_bytes);
        ASSERT_FALSE(check_set.exact_nibble_lut);
        // 0x78 (h=7, l=8) and 0x79 (h=7, l=9) share bit 7 with 0x88 and 0xF9 in the folded nibble LUT.
        const auto fp_lead = static_cast<char>(0x78);
        const auto fp_trail = static_cast<char>(0x79);
        ASSERT_FALSE(check_set.contains(static_cast<uint8_t>(fp_lead)));
        ASSERT_TRUE(check_set.nibble_matches(static_cast<uint8_t>(fp_lead)));
        ASSERT_FALSE(check_set.contains(static_cast<uint8_t>(fp_trail)));
        ASSERT_TRUE(check_set.nibble_matches(static_cast<uint8_t>(fp_trail)));

        auto make_pad = [&](size_t len, size_t seed) {
            std::string out(len, '\0');
            for (size_t i = 0; i < len; ++i) {
                out[i] = remove_bytes[(seed + i) % remove_bytes.size()];
            }
            return out;
        };

        constexpr size_t kRows = 256;
        auto str_col = BinaryColumn::create();
        std::vector<std::string> expected_trim;
        std::vector<std::string> expected_ltrim;
        std::vector<std::string> expected_rtrim;

        for (size_t i = 0; i < kRows; ++i) {
            std::string body = std::string(1, fp_lead) + "payload_" + std::to_string(i) + std::string(1, fp_trail);
            if (i < 32) {
                // Clean prefix starting/ending with folded-LUT false-positive bytes
                str_col->append(Slice(body));
                expected_trim.push_back(body);
                expected_ltrim.push_back(body);
                expected_rtrim.push_back(body);
            } else {
                // Long padding (>16B) so the 100-row sample enables SIMD ByteSet path with exact_nibble_lut == false
                std::string lead = make_pad(20 + (i % 32), i);
                std::string trail = make_pad(20 + ((i * 5) % 32), i * 7);
                str_col->append(Slice(lead + body + trail));
                expected_trim.push_back(body);
                expected_ltrim.push_back(body + trail);
                expected_rtrim.push_back(lead + body);
            }
        }

        ColumnPtr remove_col = ColumnHelper::create_const_column<TYPE_VARCHAR>(Slice(remove_bytes), kRows);
        Columns cols{str_col, remove_col};

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        auto trim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::trim(ctx.get(), cols).value());
        auto ltrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::ltrim(ctx.get(), cols).value());
        auto rtrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::rtrim(ctx.get(), cols).value());
        for (size_t i = 0; i < kRows; ++i) {
            ASSERT_EQ(expected_trim[i], trim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_ltrim[i], ltrim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_rtrim[i], rtrim_col->get_slice(i).to_string()) << "row " << i;
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }

    // 2. Duplicate-character remove pattern ("  ") routes to trim_single = false (ByteSet) path
    {
        constexpr size_t kRows = 256;
        auto clean_col = BinaryColumn::create();
        auto mixed_col = BinaryColumn::create();
        std::vector<std::string> expected_trim;
        std::vector<std::string> expected_ltrim;
        std::vector<std::string> expected_rtrim;

        for (size_t i = 0; i < kRows; ++i) {
            std::string body = "dup_body_" + std::to_string(i);
            clean_col->append(body);
            if (i < 64) {
                mixed_col->append(body);
                expected_trim.push_back(body);
                expected_ltrim.push_back(body);
                expected_rtrim.push_back(body);
            } else {
                std::string pad(16 + (i % 32), ' ');
                mixed_col->append(pad + body + pad);
                expected_trim.push_back(body);
                expected_ltrim.push_back(body + pad);
                expected_rtrim.push_back(pad + body);
            }
        }

        ColumnPtr dup_remove = ColumnHelper::create_const_column<TYPE_VARCHAR>("  ", kRows);
        Columns clean_cols{clean_col, dup_remove};
        Columns mixed_cols{mixed_col, dup_remove};

        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
        ctx->set_constant_columns(clean_cols);
        ASSERT_OK(StringFunctions::trim_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL));

        EXPECT_EQ(clean_col.get(), StringFunctions::trim(ctx.get(), clean_cols).value().get());
        EXPECT_EQ(clean_col.get(), StringFunctions::ltrim(ctx.get(), clean_cols).value().get());
        EXPECT_EQ(clean_col.get(), StringFunctions::rtrim(ctx.get(), clean_cols).value().get());

        auto trim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::trim(ctx.get(), mixed_cols).value());
        auto ltrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::ltrim(ctx.get(), mixed_cols).value());
        auto rtrim_col = ColumnHelper::cast_to<TYPE_VARCHAR>(StringFunctions::rtrim(ctx.get(), mixed_cols).value());
        for (size_t i = 0; i < kRows; ++i) {
            ASSERT_EQ(expected_trim[i], trim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_ltrim[i], ltrim_col->get_slice(i).to_string()) << "row " << i;
            ASSERT_EQ(expected_rtrim[i], rtrim_col->get_slice(i).to_string()) << "row " << i;
        }
        ASSERT_OK(StringFunctions::trim_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL));
    }
}
} // namespace starrocks
