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
	"github.com/apache/arrow-go/v18/internal/json"
	"github.com/stretchr/testify/require"
)

func TestBufferedRecordJSON(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
	}, nil)
	rows := []string{
		"{\"id\":9223372036854775807,\"name\":\"snow \\u2603\",\"tags\":[\"go\",null,\"arrow\"],\"ignored\":{\"nested\":[1,2]}}",
		"{\"id\":-9223372036854775808,\"name\":\"quote \\\"x\\\"\",\"tags\":null}",
		"{\"name\":null,\"tags\":[]}",
	}
	document := "[" + strings.Join(rows, ",") + "]"
	stream := strings.Join(rows, "\n") + "\n"

	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	want, offset, err := array.RecordFromJSON(mem, schema, strings.NewReader(document))
	require.NoError(t, err)
	defer want.Release()
	require.Equal(t, int64(len(document)), offset)
	require.Equal(t, int64(len(rows)), want.NumRows())
	ids := want.Column(0).(*array.Int64)
	require.Equal(t, int64(9223372036854775807), ids.Value(0))
	require.Equal(t, int64(-9223372036854775808), ids.Value(1))
	require.True(t, ids.IsNull(2))
	names := want.Column(1).(*array.String)
	require.Equal(t, "snow ☃", names.Value(0))
	require.Equal(t, "quote \"x\"", names.Value(1))
	require.True(t, names.IsNull(2))

	multi, _, err := array.RecordFromJSON(mem, schema, strings.NewReader(stream), array.WithMultipleDocs())
	require.NoError(t, err)
	defer multi.Release()
	require.True(t, array.RecordEqual(want, multi))

	for _, chunk := range []int{-1, 1, 2, 3} {
		t.Run(fmt.Sprintf("chunk_%d", chunk), func(t *testing.T) {
			reader := array.NewJSONReader(strings.NewReader(stream), schema,
				array.WithAllocator(mem), array.WithChunk(chunk))
			defer reader.Release()
			var count int64
			for reader.Next() {
				rec := reader.RecordBatch()
				require.NotNil(t, rec)
				for c := 0; c < schema.NumFields(); c++ {
					expected := array.NewSlice(want.Column(c), count, count+rec.NumRows())
					require.True(t, array.Equal(expected, rec.Column(c)), "column %d at row %d", c, count)
					expected.Release()
				}
				count += rec.NumRows()
			}
			require.NoError(t, reader.Err())
			require.Equal(t, int64(len(rows)), count)
		})
	}
}

func TestBufferedRecordJSONErrors(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	tests := []struct {
		name string
		data string
	}{
		{"duplicate known key", "[{\"id\":1,\"id\":2}]"},
		{"duplicate unknown key", "[{\"other\":1,\"other\":2}]"},
		{"invalid value", "[{\"id\":\"bad\"}]"},
		{"truncated object", "[{\"id\":1"},
		{"non-object row", "[42]"},
		{"truncated array", "[{\"id\":1}"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			rec, _, err := array.RecordFromJSON(mem, schema, strings.NewReader(tt.data))
			if rec != nil {
				rec.Release()
			}
			require.Error(t, err)
		})
	}

	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	reader := array.NewJSONReader(strings.NewReader("{\"id\":1}\n{\"id\":2,\"id\":3}\n"),
		schema, array.WithAllocator(mem), array.WithChunk(2))
	require.True(t, reader.Next())
	require.Equal(t, int64(1), reader.RecordBatch().NumRows())
	require.Error(t, reader.Err())
	require.False(t, reader.Next())
	reader.Release()
}

func TestBufferedRecordJSONTypeErrorOffset(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "name", Type: arrow.BinaryTypes.String},
	}, nil)
	document := "[{\"name\":\"ok\"},{\"name\":123}]"
	rec, _, err := array.RecordFromJSON(memory.NewGoAllocator(), schema, strings.NewReader(document))
	if rec != nil {
		rec.Release()
	}
	var typeErr *json.UnmarshalTypeError
	require.ErrorAs(t, err, &typeErr)
	require.Equal(t, int64(strings.Index(document, "123")+len("123")), typeErr.Offset)
}

// The token-stream case captures the prior decoding behavior while the
// buffered case uses the public API. Run both with -benchmem to compare
// scaling and allocation costs as the input document grows.
func BenchmarkRecordJSONRowBuffering(b *testing.B) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "name", Type: arrow.BinaryTypes.String},
		{Name: "value", Type: arrow.PrimitiveTypes.Float64},
		{Name: "active", Type: arrow.FixedWidthTypes.Boolean},
		{Name: "metadata", Type: arrow.BinaryTypes.String},
	}, nil)
	mem := memory.NewGoAllocator()
	for _, n := range []int{100, 1000} {
		data := generateJSONData(n)
		b.Run(fmt.Sprintf("rows_%d/buffered", n), func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for range b.N {
				rec, _, err := array.RecordFromJSON(mem, schema, bytes.NewReader(data))
				if err != nil {
					b.Fatal(err)
				}
				if rec.NumRows() != int64(n) {
					b.Fatalf("got %d rows, want %d", rec.NumRows(), n)
				}
				rec.Release()
			}
		})
		b.Run(fmt.Sprintf("rows_%d/token_stream", n), func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for range b.N {
				dec := json.NewDecoder(bytes.NewReader(data))
				dec.UseNumber()
				if _, err := dec.Token(); err != nil {
					b.Fatal(err)
				}
				builder := array.NewRecordBuilder(mem, schema)
				for dec.More() {
					if err := builder.UnmarshalOne(dec); err != nil {
						builder.Release()
						b.Fatal(err)
					}
				}
				if _, err := dec.Token(); err != nil {
					builder.Release()
					b.Fatal(err)
				}
				rec := builder.NewRecordBatch()
				if rec.NumRows() != int64(n) {
					b.Fatalf("got %d rows, want %d", rec.NumRows(), n)
				}
				rec.Release()
				builder.Release()
			}
		})
	}
}
