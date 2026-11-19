// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package array_test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func TestBufferedRecordJSON(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "items", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true},
	}, nil)
	rows := []string{
		"{\"items\":[1,2],\"ignored\":{\"nested\":[{\"k\":123}]},\"id\":9223372036854775807,\"label\":\"snowman \\u2603\"}",
		"{\"label\":null,\"items\":[]}",
		"{\"id\":-9223372036854775808,\"items\":null,\"label\":\"last\"}",
	}
	doc := "[" + strings.Join(rows, ",") + "]"
	ndjson := strings.Join(rows, "\n") + "\n"

	check := func(t *testing.T, record arrow.RecordBatch) {
		t.Helper()
		require.EqualValues(t, 3, record.NumRows())
		ids := record.Column(0).(*array.Int64)
		require.Equal(t, int64(9223372036854775807), ids.Value(0))
		require.True(t, ids.IsNull(1))
		require.Equal(t, int64(-9223372036854775808), ids.Value(2))

		labels := record.Column(1).(*array.String)
		require.Equal(t, "snowman ☃", labels.Value(0))
		require.True(t, labels.IsNull(1))
		require.Equal(t, "last", labels.Value(2))

		items := record.Column(2).(*array.List)
		require.False(t, items.IsNull(0))
		require.False(t, items.IsNull(1))
		require.True(t, items.IsNull(2))
	}

	for _, tc := range []struct {
		name string
		data string
		opts []array.FromJSONOption
	}{
		{name: "array", data: doc},
		{name: "multiple documents", data: ndjson, opts: []array.FromJSONOption{array.WithMultipleDocs()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			record, offset, err := array.RecordFromJSON(mem, schema, strings.NewReader(tc.data), tc.opts...)
			require.NoError(t, err)
			require.Positive(t, offset)
			defer record.Release()
			check(t, record)
		})
	}

	for _, chunk := range []int{-1, 1, 2, 3} {
		t.Run(fmt.Sprintf("JSONReader chunk %d", chunk), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			r := array.NewJSONReader(strings.NewReader(ndjson), schema,
				array.WithAllocator(mem), array.WithChunk(chunk))
			defer r.Release()

			var total int64
			for r.Next() {
				rec := r.RecordBatch()
				require.Positive(t, rec.NumRows())
				total += rec.NumRows()
			}
			require.NoError(t, r.Err())
			require.EqualValues(t, 3, total)
			require.False(t, r.Next())
		})
	}
}

func TestBufferedRecordJSONErrors(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)

	for _, tc := range []struct {
		name      string
		row       string
		errorText string
	}{
		{name: "duplicate keys", row: "{\"id\":1,\"id\":2}", errorText: "twice"},
		{name: "wrong type", row: "{\"id\":{}}"},
		{name: "truncated object", row: "{\"id\":"},
		{name: "non object", row: "[]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, input := range []struct {
				data    string
				options []array.FromJSONOption
			}{
				{data: "[" + tc.row + "]"},
				{data: tc.row, options: []array.FromJSONOption{array.WithMultipleDocs()}},
			} {
				rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema,
					strings.NewReader(input.data), input.options...)
				if rec != nil {
					rec.Release()
				}
				require.Error(t, err)
				if tc.errorText != "" {
					require.ErrorContains(t, err, tc.errorText)
				}
			}

			reader := array.NewJSONReader(strings.NewReader(tc.row), schema)
			defer reader.Release()
			require.False(t, reader.Next())
			require.Error(t, reader.Err())
			if tc.errorText != "" {
				require.ErrorContains(t, reader.Err(), tc.errorText)
			}
		})
	}
}

// BenchmarkRecordFromJSONNullableBuffered covers the all-nullable schema that
// still takes the slow streaming token path before row buffering.
func BenchmarkRecordFromJSONNullableBuffered(b *testing.B) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "value", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "active", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "metadata", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	for _, rows := range []int{100, 1000} {
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			data := generateJSONData(rows)
			var input bytes.Reader
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				input.Reset(data)
				rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, &input)
				if err != nil {
					b.Fatal(err)
				}
				if rec.NumRows() != int64(rows) {
					b.Fatalf("got %d rows, want %d", rec.NumRows(), rows)
				}
				rec.Release()
			}
		})
	}
}
