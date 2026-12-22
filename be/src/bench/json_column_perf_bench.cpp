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

// Exploratory benchmark matrix for StarRocks JSON / Flat JSON write and query paths.
// Models exact key-overlap regimes (100%, 80%, 50%, 10% overlapping keys) and a realistic
// JSONBench-style Bluesky Jetstream event stream with StarRocks' production Flat JSON defaults
// (sparsity_factor=0.3, null_factor=0.3, column_max=100, enable_lazy_dynamic_flat_json=true).

#include <benchmark/benchmark.h>

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "column/column_builder.h"
#include "column/column_helper.h"
#include "column/flat_json/flat_json_internal.h"
#include "column/flat_json/json_flattener.h"
#include "column/flat_json/json_merger.h"
#include "column/json_column.h"
#include "common/config_json_flat_fwd.h"
#include "exprs/function_context.h"
#include "exprs/json_functions.h"
#include "simdjson.h"
#include "storage/json_path_deriver.h"
#include "storage_primitive/flat_json_config.h"
#include "types/json_value.h"
#include "types/json_value_converter.h"
#include "types/logical_type.h"

namespace starrocks {
namespace {

constexpr size_t kChunkSize = 4096;
constexpr size_t kNumChunks = 4;
constexpr size_t kTotalRows = kChunkSize * kNumChunks;

enum DatasetKind : int64_t {
    kOverlap100 = 0,
    kOverlap80 = 1,
    kOverlap50 = 2,
    kOverlap10 = 3,
    kBluesky = 4,
};

struct Dataset {
    std::string name;
    std::vector<std::string> raw_ndjson;
    std::vector<ColumnPtr> whole_chunks;
    std::vector<std::string> flat_paths;
    std::vector<LogicalType> flat_types;
    bool has_remain = false;
    std::vector<ColumnPtr> flat_chunks;
    std::vector<Columns> flat_fields_per_chunk;

    std::string flat_string_query_path;
    std::string flat_int_query_path;
    std::string remain_sparse_query_path;
    std::string nested_full_query_path;
    std::string array_full_query_path;
    std::string subobject_merge_root;
};

void init_flat_json_defaults() {
    static bool initialized = false;
    if (!initialized) {
        config::enable_json_flat = true;
        config::enable_lazy_dynamic_flat_json = true;
        config::enable_json_flat_remain_filter = true;
        config::enable_json_flat_complex_type = false;
        config::json_flat_complex_type_factor = 0.3;
        config::json_flat_null_factor = 0.3;
        config::json_flat_sparsity_factor = 0.3;
        config::json_flat_column_max = 100;
        config::json_flat_remain_filter_max_bytes = 1024;
        config::json_max_parse_nesting_depth = 1024;
        initialized = true;
    }
}

uint64_t next_rand(uint64_t& state) {
    state = state * 6364136223846793005ULL + 1442695040888963407ULL;
    return state;
}

// Builds a JSON document with exact leaf-key overlap:
//   total_shared_leaves = (include_commit ? 2 : 0) + scalar_shared_count
//   sparse_per_row keys drawn from sparse_pool (each key appears << 30% of rows -> remain).
std::string build_overlap_doc(size_t row, int scalar_shared_count, bool include_commit, int sparse_per_row,
                              int sparse_pool, uint64_t& rng) {
    std::string doc;
    doc.reserve(640);
    doc += '{';
    bool first = true;
    auto sep = [&]() {
        if (!first) doc += ',';
        first = false;
    };

    if (include_commit) {
        sep();
        static constexpr const char* kCols[] = {"post", "like", "repost", "follow"};
        doc += "\"commit\":{\"collection_identifier\":\"app.bsky.feed.";
        doc += kCols[row % 4];
        doc += "\",\"operation\":\"create\"}";
    }

    for (int i = 0; i < scalar_shared_count; ++i) {
        sep();
        if (i % 3 == 0) {
            doc += "\"shared_int_" + std::to_string(i) +
                   "\":" + std::to_string(1730000000000000LL + static_cast<int64_t>(row * 13 + i));
        } else if (i % 3 == 1) {
            doc += "\"shared_str_" + std::to_string(i) + "\":\"did:plc:user_" + std::to_string((row * 7 + i) % 50000) +
                   "\"";
        } else {
            doc += "\"shared_dbl_" + std::to_string(i) +
                   "\":" + std::to_string(static_cast<double>(row % 1000) * 0.25 + i);
        }
    }

    if (sparse_per_row > 0 && sparse_pool > 0) {
        // Inject a deterministic 5%-sparsity target key (well below 0.30 sparsity_factor -> stays in remain).
        int remaining_sparse = sparse_per_row;
        if (row % 20 == 0) {
            sep();
            doc += "\"rare_target_field\":\"hit_" + std::to_string(row) + "\"";
            --remaining_sparse;
        }
        // Inject an array in 10% of rows for array-path extraction benchmarks on overlap datasets.
        if (row % 10 == 0 && remaining_sparse > 0) {
            sep();
            doc += "\"tags\":[{\"label_description\":\"tag_" + std::to_string(row % 64) + "\"}]";
            --remaining_sparse;
        }
        int base = static_cast<int>(next_rand(rng) % static_cast<uint64_t>(sparse_pool));
        for (int s = 0; s < remaining_sparse; ++s) {
            int key_id = (base + s * 7) % sparse_pool;
            sep();
            if (s % 2 == 0) {
                doc += "\"sparse_attr_key_" + std::to_string(key_id) + "\":\"payload_val_" +
                       std::to_string(row + key_id) + "\"";
            } else {
                doc += "\"sparse_metric_" + std::to_string(key_id) +
                       "\":" + std::to_string(static_cast<int64_t>(row + key_id));
            }
        }
    }

    doc += '}';
    return doc;
}

std::string build_bluesky_doc(size_t row, uint64_t& rng) {
    std::string doc;
    doc.reserve(640);
    uint64_t r = next_rand(rng) % 100;
    const char* collection = nullptr;
    if (r < 40) {
        collection = "app.bsky.feed.like";
    } else if (r < 75) {
        collection = "app.bsky.feed.post";
    } else if (r < 90) {
        collection = "app.bsky.feed.repost";
    } else {
        collection = "app.bsky.graph.follow";
    }

    doc += "{\"did\":\"did:plc:bskyuser";
    doc += std::to_string((row * 2654435761ULL) % 100000);
    doc += "\",\"time_us\":";
    doc += std::to_string(1730000000000000LL + static_cast<int64_t>(row) * 1000LL);
    doc += ",\"kind\":\"commit\",\"commit\":{\"rev\":\"3l";
    doc += std::to_string(1000000000ULL + row);
    doc += "\",\"operation\":\"create\",\"collection\":\"";
    doc += collection;
    doc += "\",\"rkey\":\"3k";
    doc += std::to_string(500000000ULL + row);
    doc += "\",\"cid\":\"bafyreih";
    doc += std::to_string(row);
    doc += "\",\"record\":{\"$type\":\"";
    doc += collection;
    doc += "\",\"createdAt\":\"2025-01-15T12:34:56.789Z\"";

    if (r < 40) {
        doc += ",\"subject\":{\"cid\":\"bafyreilike";
        doc += std::to_string(row % 50000);
        doc += "\",\"uri\":\"at://did:plc:author";
        doc += std::to_string(row % 20000);
        doc += "/app.bsky.feed.post/3k";
        doc += std::to_string(row % 100000);
        doc += "\"}";
    } else if (r < 75) {
        doc += ",\"text\":\"Hello Bluesky world post number ";
        doc += std::to_string(row);
        doc += " testing flat json performance\"";
        doc += ",\"langs\":[\"en\"]";
        if (row % 3 == 0) {
            doc += ",\"facets\":[{\"features\":[{\"$type\":\"app.bsky.richtext.facet#tag\",\"tag\":\"starrocks_";
            doc += std::to_string(row % 32);
            doc += "\"}],\"index\":{\"byteEnd\":20,\"byteStart\":10}}]";
        }
        if (row % 5 == 0) {
            doc += ",\"reply\":{\"parent\":{\"uri\":\"at://did:plc:parent";
            doc += std::to_string(row % 10000);
            doc += "/app.bsky.feed.post/3p1\"}}";
        }
        if (row % 20 == 0) {
            doc += ",\"rare_embed_alt_text\":\"image_alt_" + std::to_string(row) + "\"";
        }
    } else if (r < 90) {
        doc += ",\"subject\":{\"cid\":\"bafyreirepost";
        doc += std::to_string(row % 30000);
        doc += "\",\"uri\":\"at://did:plc:orig";
        doc += std::to_string(row % 15000);
        doc += "/app.bsky.feed.post/3r";
        doc += std::to_string(row % 90000);
        doc += "\"}";
    } else {
        doc += ",\"subject\":\"did:plc:followed";
        doc += std::to_string(row % 40000);
        doc += "\"";
    }

    doc += "}}}";
    return doc;
}

const Dataset& get_dataset(DatasetKind kind) {
    init_flat_json_defaults();
    static std::vector<std::unique_ptr<Dataset>> cache(5);
    if (cache[kind] != nullptr) {
        return *cache[kind];
    }

    auto ds = std::make_unique<Dataset>();
    uint64_t rng = 0x9e3779b97f4a7c15ULL ^ static_cast<uint64_t>(kind + 1);
    ds->raw_ndjson.reserve(kTotalRows);

    switch (kind) {
    case kOverlap100:
        // 16 shared keys (2 in commit + 14 scalar), 0 sparse -> 100% overlap, has_remain=0.
        ds->name = "Overlap100";
        for (size_t i = 0; i < kTotalRows; ++i) {
            ds->raw_ndjson.emplace_back(build_overlap_doc(i, 14, true, 0, 0, rng));
        }
        ds->flat_string_query_path = "$.shared_str_1";
        ds->flat_int_query_path = "$.shared_int_0";
        ds->remain_sparse_query_path = "$.rare_target_field";
        ds->nested_full_query_path = "$.commit.collection_identifier";
        ds->array_full_query_path = "$.tags[0].label_description";
        ds->subobject_merge_root = "commit";
        break;
    case kOverlap80:
        // 16 shared keys (2 in commit + 14 scalar), 4 sparse/row from 200-key pool -> 80% overlap.
        ds->name = "Overlap80";
        for (size_t i = 0; i < kTotalRows; ++i) {
            ds->raw_ndjson.emplace_back(build_overlap_doc(i, 14, true, 4, 200, rng));
        }
        ds->flat_string_query_path = "$.shared_str_1";
        ds->flat_int_query_path = "$.shared_int_0";
        ds->remain_sparse_query_path = "$.rare_target_field";
        ds->nested_full_query_path = "$.commit.collection_identifier";
        ds->array_full_query_path = "$.tags[0].label_description";
        ds->subobject_merge_root = "commit";
        break;
    case kOverlap50:
        // 10 shared keys (2 in commit + 8 scalar), 10 sparse/row from 200-key pool -> 50% overlap.
        ds->name = "Overlap50";
        for (size_t i = 0; i < kTotalRows; ++i) {
            ds->raw_ndjson.emplace_back(build_overlap_doc(i, 8, true, 10, 200, rng));
        }
        ds->flat_string_query_path = "$.shared_str_1";
        ds->flat_int_query_path = "$.shared_int_0";
        ds->remain_sparse_query_path = "$.rare_target_field";
        ds->nested_full_query_path = "$.commit.collection_identifier";
        ds->array_full_query_path = "$.tags[0].label_description";
        ds->subobject_merge_root = "commit";
        break;
    case kOverlap10:
        // 2 shared keys (shared_int_0, shared_str_1), 18 sparse/row from 400-key pool -> 10% overlap.
        ds->name = "Overlap10";
        for (size_t i = 0; i < kTotalRows; ++i) {
            ds->raw_ndjson.emplace_back(build_overlap_doc(i, 2, false, 18, 400, rng));
        }
        ds->flat_string_query_path = "$.shared_str_1";
        ds->flat_int_query_path = "$.shared_int_0";
        ds->remain_sparse_query_path = "$.rare_target_field";
        ds->nested_full_query_path = "$.rare_target_field";
        ds->array_full_query_path = "$.tags[0].label_description";
        ds->subobject_merge_root = "";
        break;
    case kBluesky:
        ds->name = "BlueskyJSONBench";
        for (size_t i = 0; i < kTotalRows; ++i) {
            ds->raw_ndjson.emplace_back(build_bluesky_doc(i, rng));
        }
        ds->flat_string_query_path = "$.commit.collection";
        ds->flat_int_query_path = "$.time_us";
        ds->remain_sparse_query_path = "$.commit.record.rare_embed_alt_text";
        ds->nested_full_query_path = "$.commit.collection";
        ds->array_full_query_path = "$.commit.record.facets[0].features[0].tag";
        ds->subobject_merge_root = "commit";
        break;
    }

    for (size_t c = 0; c < kNumChunks; ++c) {
        auto col = JsonColumn::create();
        col->reserve(kChunkSize);
        for (size_t r = 0; r < kChunkSize; ++r) {
            auto parsed = JsonValue::parse(ds->raw_ndjson[c * kChunkSize + r]);
            CHECK(parsed.ok()) << parsed.status();
            col->append(std::move(parsed.value()));
        }
        ds->whole_chunks.emplace_back(std::move(col));
    }

    std::vector<const Column*> raw_ptrs;
    raw_ptrs.reserve(ds->whole_chunks.size());
    for (const auto& c : ds->whole_chunks) {
        raw_ptrs.emplace_back(c.get());
    }
    auto cfg = std::make_shared<FlatJsonConfig>(true, 0.3, 0.3, 100);
    JsonPathDeriver deriver;
    deriver.init_flat_json_config(cfg.get());
    deriver.set_generate_filter(true);
    deriver.derived(raw_ptrs);
    ds->flat_paths = deriver.flat_paths();
    ds->flat_types = deriver.flat_types();
    ds->has_remain = deriver.has_remain_json();

    JsonFlattener flattener(ds->flat_paths, ds->flat_types, ds->has_remain);
    for (size_t c = 0; c < kNumChunks; ++c) {
        flattener.flatten(ds->whole_chunks[c].get());
        auto mutable_fields = flattener.mutable_result();
        Columns fields_copy;
        fields_copy.reserve(mutable_fields.size());
        for (const auto& f : mutable_fields) {
            fields_copy.emplace_back(f->clone());
        }
        ds->flat_fields_per_chunk.emplace_back(std::move(fields_copy));

        auto flat_col = JsonColumn::create();
        flat_col->set_flat_columns(ds->flat_paths, ds->flat_types, std::move(mutable_fields));
        ds->flat_chunks.emplace_back(std::move(flat_col));
    }

    cache[kind] = std::move(ds);
    return *cache[kind];
}

void attach_dataset_counters(benchmark::State& state, const Dataset& ds, size_t rows_per_iter) {
    state.SetLabel(ds.name);
    state.counters["flat_cols"] = static_cast<double>(ds.flat_paths.size());
    state.counters["has_remain"] = ds.has_remain ? 1.0 : 0.0;
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(rows_per_iter));
}

// ======================= WRITE PATH BENCHMARKS =======================

void BM_Write_ParseVPack(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    size_t bytes_per_iter = 0;
    for (size_t i = 0; i < kChunkSize; ++i) bytes_per_iter += ds.raw_ndjson[i].size();

    for (auto _ : state) {
        auto col = JsonColumn::create();
        col->reserve(kChunkSize);
        for (size_t i = 0; i < kChunkSize; ++i) {
            auto parsed = JsonValue::parse_json_or_string(Slice(ds.raw_ndjson[i]));
            col->append(std::move(parsed.value()));
        }
        benchmark::DoNotOptimize(col->size());
    }
    attach_dataset_counters(state, ds, kChunkSize);
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(bytes_per_iter));
}

void BM_Write_ParseSimdJson(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    std::string ndjson_buf;
    for (size_t i = 0; i < kChunkSize; ++i) {
        ndjson_buf.append(ds.raw_ndjson[i]);
        ndjson_buf.push_back('\n');
    }
    const size_t raw_size = ndjson_buf.size();
    ndjson_buf.resize(raw_size + simdjson::SIMDJSON_PADDING, ' ');

    simdjson::ondemand::parser parser;
    for (auto _ : state) {
        auto col = JsonColumn::create();
        col->reserve(kChunkSize);
        simdjson::ondemand::document_stream stream;
        auto err = parser.iterate_many(ndjson_buf.data(), raw_size, raw_size).get(stream);
        CHECK(err == simdjson::SUCCESS) << simdjson::error_message(err);
        for (auto doc : stream) {
            auto obj = doc.get_object().value();
            auto jv = convert_from_simdjson(obj);
            col->append(std::move(jv.value()));
        }
        benchmark::DoNotOptimize(col->size());
    }
    attach_dataset_counters(state, ds, kChunkSize);
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(raw_size));
}

void BM_Write_Derive(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    std::vector<const Column*> cols;
    cols.reserve(ds.whole_chunks.size());
    for (const auto& c : ds.whole_chunks) cols.emplace_back(c.get());
    auto cfg = std::make_shared<FlatJsonConfig>(true, 0.3, 0.3, 100);

    for (auto _ : state) {
        JsonPathDeriver deriver;
        deriver.init_flat_json_config(cfg.get());
        deriver.set_generate_filter(true);
        deriver.derived(cols);
        benchmark::DoNotOptimize(deriver.flat_paths().size());
    }
    attach_dataset_counters(state, ds, kTotalRows);
}

void BM_Write_Flatten(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    for (auto _ : state) {
        JsonFlattener flattener(ds.flat_paths, ds.flat_types, ds.has_remain);
        for (const auto& chunk : ds.whole_chunks) {
            flattener.flatten(chunk.get());
            auto res = flattener.mutable_result();
            benchmark::DoNotOptimize(res.data());
        }
    }
    attach_dataset_counters(state, ds, kTotalRows);
}

// ======================= QUERY PATH BENCHMARKS =======================

ColumnPtr make_const_path_col(const std::string& path, size_t rows) {
    ColumnBuilder<TYPE_VARCHAR> b(1);
    b.append(path);
    auto col = b.build(true);
    col->as_mutable_raw_ptr()->resize(rows);
    return col;
}

void BM_Query_FlatString_Hyper(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    config::enable_lazy_dynamic_flat_json = true;
    auto path_col = make_const_path_col(ds.flat_string_query_path, kChunkSize);

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns init_cols{ds.flat_chunks[0], path_col};
    ctx->set_constant_columns(init_cols);
    CHECK(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());

    for (auto _ : state) {
        for (const auto& chunk : ds.flat_chunks) {
            Columns cols{chunk, path_col};
            auto res = JsonFunctions::get_native_json_string(ctx.get(), cols);
            benchmark::DoNotOptimize(res.value().get());
        }
    }
    CHECK(JsonFunctions::native_json_path_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());
    attach_dataset_counters(state, ds, kTotalRows);
}

void BM_Query_FlatBigint_Hyper(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    config::enable_lazy_dynamic_flat_json = true;
    auto path_col = make_const_path_col(ds.flat_int_query_path, kChunkSize);

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns init_cols{ds.flat_chunks[0], path_col};
    ctx->set_constant_columns(init_cols);
    CHECK(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());

    for (auto _ : state) {
        for (const auto& chunk : ds.flat_chunks) {
            Columns cols{chunk, path_col};
            auto res = JsonFunctions::get_native_json_bigint(ctx.get(), cols);
            benchmark::DoNotOptimize(res.value().get());
        }
    }
    CHECK(JsonFunctions::native_json_path_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());
    attach_dataset_counters(state, ds, kTotalRows);
}

void BM_Query_RemainSparse_Hyper(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    config::enable_lazy_dynamic_flat_json = true;
    auto path_col = make_const_path_col(ds.remain_sparse_query_path, kChunkSize);

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns init_cols{ds.flat_chunks[0], path_col};
    ctx->set_constant_columns(init_cols);
    CHECK(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());

    for (auto _ : state) {
        for (const auto& chunk : ds.flat_chunks) {
            Columns cols{chunk, path_col};
            auto res = JsonFunctions::get_native_json_string(ctx.get(), cols);
            benchmark::DoNotOptimize(res.value().get());
        }
    }
    CHECK(JsonFunctions::native_json_path_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());
    attach_dataset_counters(state, ds, kTotalRows);
}

void BM_Query_WholeMerge(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    JsonMerger merger(ds.flat_paths, ds.flat_types, ds.has_remain);
    for (auto _ : state) {
        for (const auto& fields : ds.flat_fields_per_chunk) {
            auto merged = merger.merge(fields);
            benchmark::DoNotOptimize(merged.get());
        }
    }
    attach_dataset_counters(state, ds, kTotalRows);
}

void BM_Query_SubObjectMerge(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    JsonMerger merger(ds.flat_paths, ds.flat_types, ds.has_remain);
    if (!ds.subobject_merge_root.empty()) {
        merger.set_root_path(ds.subobject_merge_root);
    }
    merger.set_output_nullable(true);
    for (auto _ : state) {
        for (const auto& fields : ds.flat_fields_per_chunk) {
            auto merged = merger.merge(fields);
            benchmark::DoNotOptimize(merged.get());
        }
    }
    attach_dataset_counters(state, ds, kTotalRows);
}

void BM_Query_FullJsonPath_Nested(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    auto path_col = make_const_path_col(ds.nested_full_query_path, kChunkSize);

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns init_cols{ds.whole_chunks[0], path_col};
    ctx->set_constant_columns(init_cols);
    CHECK(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());

    for (auto _ : state) {
        for (const auto& chunk : ds.whole_chunks) {
            Columns cols{chunk, path_col};
            auto res = JsonFunctions::get_native_json_string(ctx.get(), cols);
            benchmark::DoNotOptimize(res.value().get());
        }
    }
    CHECK(JsonFunctions::native_json_path_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());
    attach_dataset_counters(state, ds, kTotalRows);
}

void BM_Query_FullJsonPath_Array(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    auto path_col = make_const_path_col(ds.array_full_query_path, kChunkSize);

    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());
    Columns init_cols{ds.whole_chunks[0], path_col};
    ctx->set_constant_columns(init_cols);
    CHECK(JsonFunctions::native_json_path_prepare(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());

    for (auto _ : state) {
        for (const auto& chunk : ds.whole_chunks) {
            Columns cols{chunk, path_col};
            auto res = JsonFunctions::get_native_json_string(ctx.get(), cols);
            benchmark::DoNotOptimize(res.value().get());
        }
    }
    CHECK(JsonFunctions::native_json_path_close(ctx.get(), FunctionContext::FRAGMENT_LOCAL).ok());
    attach_dataset_counters(state, ds, kTotalRows);
}

void BM_Query_FlatToJson(benchmark::State& state) {
    const auto& ds = get_dataset(static_cast<DatasetKind>(state.range(0)));
    size_t str_idx = 0;
    for (size_t i = 0; i < ds.flat_types.size(); ++i) {
        if (ds.flat_types[i] == LogicalType::TYPE_VARCHAR) {
            str_idx = i;
            break;
        }
    }
    for (auto _ : state) {
        for (const auto& fields : ds.flat_fields_per_chunk) {
            auto res = flat_json::flat_column_to_json(fields[str_idx], ds.flat_types[str_idx]);
            benchmark::DoNotOptimize(res.get());
        }
    }
    attach_dataset_counters(state, ds, kTotalRows);
}

void all_datasets(benchmark::Benchmark* b) {
    b->Arg(kOverlap100)->Arg(kOverlap80)->Arg(kOverlap50)->Arg(kOverlap10)->Arg(kBluesky);
}

BENCHMARK(BM_Write_ParseVPack)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_Write_ParseSimdJson)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_Write_Derive)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_Write_Flatten)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_Query_FlatString_Hyper)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_Query_FlatBigint_Hyper)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_Query_RemainSparse_Hyper)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_Query_WholeMerge)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_Query_SubObjectMerge)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_Query_FullJsonPath_Nested)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_Query_FullJsonPath_Array)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_Query_FlatToJson)->Apply(all_datasets)->Unit(benchmark::kMicrosecond);

} // namespace
} // namespace starrocks
