package neo4j_tracing

import (
	"context"
	"errors"
	"testing"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestNewResultTracer(t *testing.T) {
	t.Run("should create a new result tracer", func(t *testing.T) {
		tracer := noop.NewTracerProvider().Tracer(tracerName)
		resultTracer := NewResultTracer(t.Context(), &mockResult{}, tracer)
		assert.NotNil(t, resultTracer)
	})
}

func newMetricsReader(t *testing.T) (*metrics, *sdkmetric.ManualReader) {
	t.Helper()

	reader := sdkmetric.NewManualReader()

	return newMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))), reader
}

func summaryRecordCount(t *testing.T, reader *sdkmetric.ManualReader) uint64 {
	t.Helper()

	var resourceMetrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &resourceMetrics))

	histogram, ok := collectMetricsByName(resourceMetrics)["db.client.result.available_after"]
	if !ok {
		return 0
	}

	var count uint64
	for _, dataPoint := range histogram.Data.(metricdata.Histogram[float64]).DataPoints {
		count += dataPoint.Count
	}

	return count
}

func TestResultTracer_Next_doesNotCreateSpans(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder)).Tracer(tracerName)
	remainingRecords := 3
	result := NewResultTracer(t.Context(), &mockResult{nextFunc: func(context.Context) bool {
		remainingRecords--
		return remainingRecords >= 0
	}}, tracer)

	for result.Next(t.Context()) {
	}

	assert.Empty(t, spanRecorder.Ended())
}

func TestResultTracer_NextRecord_doesNotCreateSpans(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder)).Tracer(tracerName)
	result := NewResultTracer(t.Context(), &mockResult{nextRecordFunc: func(context.Context, **neo4j.Record) bool { return true }}, tracer)

	var record *neo4j.Record

	assert.True(t, result.NextRecord(t.Context(), &record))
	assert.Empty(t, spanRecorder.Ended())
}

func TestResultTracer_Next_recordsSummaryOnceWhenExhausted(t *testing.T) {
	metrics, reader := newMetricsReader(t)
	remainingRecords := 2
	result := NewResultTracer(t.Context(), &mockResult{nextFunc: func(context.Context) bool {
		remainingRecords--
		return remainingRecords >= 0
	}}, noopTracer(), WithResultMetrics(metrics))

	for result.Next(t.Context()) {
	}

	assert.False(t, result.Next(t.Context()))
	assert.Equal(t, uint64(1), summaryRecordCount(t, reader))
}

func TestResultTracer_Next_doesNotRecordSummaryBeforeExhaustion(t *testing.T) {
	metrics, reader := newMetricsReader(t)
	result := NewResultTracer(t.Context(), &mockResult{nextFunc: func(context.Context) bool { return true }}, noopTracer(), WithResultMetrics(metrics))

	assert.True(t, result.Next(t.Context()))
	assert.Equal(t, uint64(0), summaryRecordCount(t, reader))
}

func TestResultTracer_Next_skipsSummaryWhenConsumeFails(t *testing.T) {
	metrics, reader := newMetricsReader(t)
	result := NewResultTracer(t.Context(), &mockResult{
		consumeFunc: func(context.Context) (neo4j.ResultSummary, error) { return nil, errors.New("stream failed") },
	}, noopTracer(), WithResultMetrics(metrics))

	assert.False(t, result.Next(t.Context()))
	assert.Equal(t, uint64(0), summaryRecordCount(t, reader))
}

func TestResultTracer_NextRecord_recordsSummaryWhenExhausted(t *testing.T) {
	metrics, reader := newMetricsReader(t)
	result := NewResultTracer(t.Context(), &mockResult{}, noopTracer(), WithResultMetrics(metrics))

	var record *neo4j.Record

	assert.False(t, result.NextRecord(t.Context(), &record))
	assert.Equal(t, uint64(1), summaryRecordCount(t, reader))
}

func TestResultTracer_Consume_afterExhaustionRecordsSummaryOnce(t *testing.T) {
	metrics, reader := newMetricsReader(t)
	result := NewResultTracer(t.Context(), &mockResult{}, noopTracer(), WithResultMetrics(metrics))

	assert.False(t, result.Next(t.Context()))
	_, err := result.Consume(t.Context())
	require.NoError(t, err)

	assert.Equal(t, uint64(1), summaryRecordCount(t, reader))
}

func TestResultTracer_Collect_recordsSummary(t *testing.T) {
	metrics, reader := newMetricsReader(t)
	result := NewResultTracer(t.Context(), &mockResult{}, noopTracer(), WithResultMetrics(metrics))

	_, err := result.Collect(t.Context())
	require.NoError(t, err)

	assert.Equal(t, uint64(1), summaryRecordCount(t, reader))
}

func TestResultTracer_Collect_skipsSummaryOnError(t *testing.T) {
	metrics, reader := newMetricsReader(t)
	result := NewResultTracer(t.Context(), &mockResult{
		collectFunc: func(context.Context) ([]*neo4j.Record, error) { return nil, errors.New("collect failed") },
	}, noopTracer(), WithResultMetrics(metrics))

	_, err := result.Collect(t.Context())
	require.Error(t, err)

	assert.Equal(t, uint64(0), summaryRecordCount(t, reader))
}

func TestResultTracer_Single_recordsSummary(t *testing.T) {
	metrics, reader := newMetricsReader(t)
	result := NewResultTracer(t.Context(), &mockResult{}, noopTracer(), WithResultMetrics(metrics))

	_, err := result.Single(t.Context())
	require.NoError(t, err)

	assert.Equal(t, uint64(1), summaryRecordCount(t, reader))
}

func TestResultTracer_Records_recordsSummaryWhenFullyIterated(t *testing.T) {
	metrics, reader := newMetricsReader(t)
	result := NewResultTracer(t.Context(), &mockResult{recordsFunc: recordsYielding(2)}, noopTracer(), WithResultMetrics(metrics))

	records := result.Records(t.Context())
	iterated := 0

	for _, err := range records {
		require.NoError(t, err)

		iterated++
	}

	assert.Equal(t, 2, iterated)
	assert.Equal(t, uint64(1), summaryRecordCount(t, reader))
}

func TestResultTracer_Records_doesNotRecordSummaryWhenCallerBreaks(t *testing.T) {
	metrics, reader := newMetricsReader(t)
	result := NewResultTracer(t.Context(), &mockResult{recordsFunc: recordsYielding(2)}, noopTracer(), WithResultMetrics(metrics))

	records := result.Records(t.Context())

	for _, err := range records {
		require.NoError(t, err)

		break
	}

	assert.Equal(t, uint64(0), summaryRecordCount(t, reader))
}

func recordsYielding(count int) func(context.Context) func(func(*neo4j.Record, error) bool) {
	return func(context.Context) func(func(*neo4j.Record, error) bool) {
		return func(yield func(*neo4j.Record, error) bool) {
			for range count {
				if !yield(&neo4j.Record{}, nil) {
					return
				}
			}
		}
	}
}

func TestResultTracer_Collect(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func() neo4j.Result
		expectedError error
	}{
		{
			name: "should trace call and return records",
			setupMock: func() neo4j.Result {
				return &mockResult{
					collectFunc: func(ctx context.Context) ([]*neo4j.Record, error) {
						return []*neo4j.Record{}, nil
					},
				}
			},
			expectedError: nil,
		},
		{
			name: "should trace call and return error",
			setupMock: func() neo4j.Result {
				return &mockResult{
					collectFunc: func(ctx context.Context) ([]*neo4j.Record, error) {
						return nil, errors.New("collect error")
					},
				}
			},
			expectedError: errors.New("collect error"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			tracer := provider.Tracer(tracerName)

			resultTracer := NewResultTracer(t.Context(), tt.setupMock(), tracer)
			_, err := resultTracer.Collect(t.Context())

			assert.Equal(t, tt.expectedError, err)

			spans := sr.Ended()
			assert.Len(t, spans, 1)
			assert.Equal(t, "neo4j.Record.Collect", spans[0].Name())

			if tt.expectedError != nil {
				assert.Equal(t, tt.expectedError.Error(), spans[0].Events()[0].Attributes[1].Value.AsString())
			}
		})
	}
}

func TestResultTracer_Single(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func() neo4j.Result
		expectedError error
	}{
		{
			name: "should trace call and return single record",
			setupMock: func() neo4j.Result {
				return &mockResult{
					singleFunc: func(ctx context.Context) (*neo4j.Record, error) {
						return &neo4j.Record{}, nil
					},
				}
			},
			expectedError: nil,
		},
		{
			name: "should trace call and return error",
			setupMock: func() neo4j.Result {
				return &mockResult{
					singleFunc: func(ctx context.Context) (*neo4j.Record, error) {
						return nil, errors.New("single error")
					},
				}
			},
			expectedError: errors.New("single error"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			tracer := provider.Tracer(tracerName)

			resultTracer := NewResultTracer(t.Context(), tt.setupMock(), tracer)
			_, err := resultTracer.Single(t.Context())

			assert.Equal(t, tt.expectedError, err)

			spans := sr.Ended()
			assert.Len(t, spans, 1)
			assert.Equal(t, "neo4j.Record.Single", spans[0].Name())

			if tt.expectedError != nil {
				assert.Equal(t, tt.expectedError.Error(), spans[0].Events()[0].Attributes[1].Value.AsString())
			}
		})
	}
}

func TestResultTracer_Consume(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func() neo4j.Result
		expectedError error
	}{
		{
			name: "should trace call and return summary",
			setupMock: func() neo4j.Result {
				return &mockResult{
					consumeFunc: func(ctx context.Context) (neo4j.ResultSummary, error) {
						return &mockResultSummary{}, nil
					},
				}
			},
			expectedError: nil,
		},
		{
			name: "should trace call and return error",
			setupMock: func() neo4j.Result {
				return &mockResult{
					consumeFunc: func(ctx context.Context) (neo4j.ResultSummary, error) {
						return nil, errors.New("consume error")
					},
				}
			},
			expectedError: errors.New("consume error"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			tracer := provider.Tracer(tracerName)

			resultTracer := NewResultTracer(t.Context(), tt.setupMock(), tracer)
			_, err := resultTracer.Consume(t.Context())

			assert.Equal(t, tt.expectedError, err)

			spans := sr.Ended()
			assert.Len(t, spans, 1)
			assert.Equal(t, "neo4j.Record.Consume", spans[0].Name())

			if tt.expectedError != nil {
				assert.Equal(t, tt.expectedError.Error(), spans[0].Events()[0].Attributes[1].Value.AsString())
			}
		})
	}
}
