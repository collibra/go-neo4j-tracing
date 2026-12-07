package neo4j_tracing

import (
	"context"
	"errors"
	"testing"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestNewManagedTransactionTracer(t *testing.T) {
	t.Run("should create a new managed transaction tracer", func(t *testing.T) {
		tracer := noop.NewTracerProvider().Tracer(tracerName)
		txTracer := NewManagedTransactionTracer(t.Context(), &mockManagedTransaction{}, tracer)
		assert.NotNil(t, txTracer)
	})
}

func TestManagedTransactionTracer_Run(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func() neo4j.ManagedTransaction
		expectedError error
	}{
		{
			name: "success",
			setupMock: func() neo4j.ManagedTransaction {
				return &mockManagedTransaction{
					runFunc: func(ctx context.Context, cypher string, params map[string]any) (neo4j.Result, error) {
						return &mockResult{}, nil
					},
				}
			},
			expectedError: nil,
		},
		{
			name: "failure",
			setupMock: func() neo4j.ManagedTransaction {
				return &mockManagedTransaction{
					runFunc: func(ctx context.Context, cypher string, params map[string]any) (neo4j.Result, error) {
						return nil, errors.New("run error")
					},
				}
			},
			expectedError: errors.New("run error"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			tracer := provider.Tracer(tracerName)

			txTracer := NewManagedTransactionTracer(t.Context(), tt.setupMock(), tracer)
			result, err := txTracer.Run(t.Context(), "RETURN 1", nil)

			assert.Equal(t, tt.expectedError, err)

			if tt.expectedError != nil {
				spans := sr.Ended()
				require.Len(t, spans, 1)
				assert.Equal(t, "neo4j.Run", spans[0].Name())
				assert.Equal(t, tt.expectedError.Error(), spans[0].Events()[0].Attributes[1].Value.AsString())
				assert.Nil(t, result)

				return
			}

			assert.IsType(t, &ResultTracer{}, result)
			assert.Empty(t, sr.Ended(), "the query span stays open until the result is finished")

			_, err = result.Consume(t.Context())
			require.NoError(t, err)

			assert.NotNil(t, spanNamed(t, sr, "neo4j.Run"))
		})
	}
}

func TestNewExplicitTransactionTracer(t *testing.T) {
	t.Run("should create a new explicit transaction tracer", func(t *testing.T) {
		tracer := noop.NewTracerProvider().Tracer(tracerName)
		_, span := tracer.Start(t.Context(), "test")
		txTracer := NewExplicitTransactionTracer(t.Context(), &mockExplicitTransaction{}, span, tracer)
		assert.NotNil(t, txTracer)
	})
}

func TestExplicitTransactionTracer_Run(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func() neo4j.ExplicitTransaction
		expectedError error
	}{
		{
			name: "success",
			setupMock: func() neo4j.ExplicitTransaction {
				return &mockExplicitTransaction{
					runFunc: func(ctx context.Context, cypher string, params map[string]any) (neo4j.Result, error) {
						return &mockResult{}, nil
					},
				}
			},
			expectedError: nil,
		},
		{
			name: "failure",
			setupMock: func() neo4j.ExplicitTransaction {
				return &mockExplicitTransaction{
					runFunc: func(ctx context.Context, cypher string, params map[string]any) (neo4j.Result, error) {
						return nil, errors.New("run error")
					},
				}
			},
			expectedError: errors.New("run error"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			tracer := provider.Tracer(tracerName)
			_, span := tracer.Start(t.Context(), "test")

			txTracer := NewExplicitTransactionTracer(t.Context(), tt.setupMock(), span, tracer)
			result, err := txTracer.Run(t.Context(), "RETURN 1", nil)

			assert.Equal(t, tt.expectedError, err)

			if tt.expectedError != nil {
				spans := sr.Ended()
				require.Len(t, spans, 1)
				assert.Equal(t, "neo4j.Run", spans[0].Name())
				assert.Equal(t, tt.expectedError.Error(), spans[0].Events()[0].Attributes[1].Value.AsString())
				assert.Nil(t, result)

				return
			}

			assert.IsType(t, &ResultTracer{}, result)
			assert.Empty(t, sr.Ended(), "the query span stays open until the result is finished")

			_, err = result.Consume(t.Context())
			require.NoError(t, err)

			assert.NotNil(t, spanNamed(t, sr, "neo4j.Run"))
		})
	}
}

func TestExplicitTransactionTracer_Commit(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func() neo4j.ExplicitTransaction
		expectedError error
	}{
		{
			name: "success",
			setupMock: func() neo4j.ExplicitTransaction {
				return &mockExplicitTransaction{
					commitFunc: func(ctx context.Context) error {
						return nil
					},
				}
			},
			expectedError: nil,
		},
		{
			name: "failure",
			setupMock: func() neo4j.ExplicitTransaction {
				return &mockExplicitTransaction{
					commitFunc: func(ctx context.Context) error {
						return errors.New("commit error")
					},
				}
			},
			expectedError: errors.New("commit error"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			tracer := provider.Tracer(tracerName)
			_, span := tracer.Start(t.Context(), "test")

			txTracer := NewExplicitTransactionTracer(t.Context(), tt.setupMock(), span, tracer)
			err := txTracer.Commit(t.Context())

			assert.Equal(t, tt.expectedError, err)

			spans := sr.Ended()
			require.Len(t, spans, 2)
			assert.Equal(t, "neo4j.Commit", spans[0].Name())
			assert.Equal(t, "test", spans[1].Name())

			if tt.expectedError != nil {
				assert.Equal(t, tt.expectedError.Error(), spans[0].Events()[0].Attributes[1].Value.AsString())
				assert.Equal(t, tt.expectedError.Error(), spans[1].Events()[0].Attributes[1].Value.AsString())
			}
		})
	}
}

func TestExplicitTransactionTracer_Rollback(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func() neo4j.ExplicitTransaction
		expectedError error
	}{
		{
			name: "success",
			setupMock: func() neo4j.ExplicitTransaction {
				return &mockExplicitTransaction{
					rollbackFunc: func(ctx context.Context) error {
						return nil
					},
				}
			},
			expectedError: nil,
		},
		{
			name: "failure",
			setupMock: func() neo4j.ExplicitTransaction {
				return &mockExplicitTransaction{
					rollbackFunc: func(ctx context.Context) error {
						return errors.New("rollback error")
					},
				}
			},
			expectedError: errors.New("rollback error"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			tracer := provider.Tracer(tracerName)
			_, span := tracer.Start(t.Context(), "test")

			txTracer := NewExplicitTransactionTracer(t.Context(), tt.setupMock(), span, tracer)
			err := txTracer.Rollback(t.Context())

			assert.Equal(t, tt.expectedError, err)

			spans := sr.Ended()
			require.Len(t, spans, 2)
			assert.Equal(t, "neo4j.Rollback", spans[0].Name())
			assert.Equal(t, "test", spans[1].Name())

			if tt.expectedError != nil {
				assert.Equal(t, tt.expectedError.Error(), spans[0].Events()[0].Attributes[1].Value.AsString())
				assert.Equal(t, tt.expectedError.Error(), spans[1].Events()[0].Attributes[1].Value.AsString())
			}
		})
	}
}

func TestExplicitTransactionTracer_Close(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func() neo4j.ExplicitTransaction
		expectedError error
	}{
		{
			name: "success",
			setupMock: func() neo4j.ExplicitTransaction {
				return &mockExplicitTransaction{
					closeFunc: func(ctx context.Context) error {
						return nil
					},
				}
			},
			expectedError: nil,
		},
		{
			name: "failure",
			setupMock: func() neo4j.ExplicitTransaction {
				return &mockExplicitTransaction{
					closeFunc: func(ctx context.Context) error {
						return errors.New("close error")
					},
				}
			},
			expectedError: errors.New("close error"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			tracer := provider.Tracer(tracerName)
			_, span := tracer.Start(t.Context(), "test")

			txTracer := NewExplicitTransactionTracer(t.Context(), tt.setupMock(), span, tracer)
			err := txTracer.Close(t.Context())

			assert.Equal(t, tt.expectedError, err)

			spans := sr.Ended()
			assert.Len(t, spans, 1)
			assert.Equal(t, "test", spans[0].Name())

			if tt.expectedError != nil {
				assert.Equal(t, tt.expectedError.Error(), spans[0].Events()[0].Attributes[1].Value.AsString())
			}
		})
	}
}

func TestExplicitTransactionTracer_Commit_recordsEndBookmarksOnTransactionSpan(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder)).Tracer(tracerName)
	_, transactionSpan := tracer.Start(t.Context(), "transaction")

	transactionTracer := NewExplicitTransactionTracer(t.Context(), &mockExplicitTransaction{}, transactionSpan, tracer)
	transactionTracer.lastBookmarks = func() neo4j.Bookmarks { return neo4j.Bookmarks{"after-commit"} }

	require.NoError(t, transactionTracer.Commit(t.Context()))

	spans := spanRecorder.Ended()
	require.Len(t, spans, 2)
	assert.Contains(t, spans[1].Attributes(), attribute.StringSlice(bookmarksEndAttrKey, []string{"after-commit"}))
}

func TestExplicitTransactionTracer_Close_afterCommitDoesNotEndSpanAgain(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder)).Tracer(tracerName)
	_, transactionSpan := tracer.Start(t.Context(), "transaction")

	transactionTracer := NewExplicitTransactionTracer(t.Context(), &mockExplicitTransaction{}, transactionSpan, tracer)

	require.NoError(t, transactionTracer.Commit(t.Context()))
	require.NoError(t, transactionTracer.Close(t.Context()))

	assert.Len(t, spanRecorder.Ended(), 2)
}

func TestManagedTransactionTracer_Run_returnsNilResultOnError(t *testing.T) {
	transactionTracer := NewManagedTransactionTracer(t.Context(), &mockManagedTransaction{
		runFunc: func(context.Context, string, map[string]any) (neo4j.Result, error) {
			return nil, errors.New("run failed")
		},
	}, noopTracer())

	result, err := transactionTracer.Run(t.Context(), "RETURN 1", nil)

	require.Error(t, err)
	assert.Nil(t, result)
}

func TestExplicitTransactionTracer_Run_returnsNilResultOnError(t *testing.T) {
	transactionTracer := NewExplicitTransactionTracer(t.Context(), &mockExplicitTransaction{
		runFunc: func(context.Context, string, map[string]any) (neo4j.Result, error) {
			return nil, errors.New("run failed")
		},
	}, noopSpan(t), noopTracer())

	result, err := transactionTracer.Run(t.Context(), "RETURN 1", nil)

	require.Error(t, err)
	assert.Nil(t, result)
}

func noopSpan(t *testing.T) trace.Span {
	t.Helper()

	_, span := noopTracer().Start(t.Context(), "transaction")

	return span
}

func TestManagedTransactionTracer_Run_setsSemanticConventionAttributes(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	transactionTracer := NewManagedTransactionTracer(t.Context(), &mockManagedTransaction{}, tracer,
		WithTransactionDBNamespace("orders"), WithTransactionServerAddress(testServerAddress))

	result, err := transactionTracer.Run(t.Context(), "RETURN 1", nil)
	require.NoError(t, err)
	finishResult(t, result)

	assertClientSpanAttributes(t, spanNamed(t, spanRecorder, "neo4j.Run"), "Run", "orders")
}
