package neo4j_tracing

import (
	"context"
	"errors"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"testing"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestSessionAttributes_SetAttributes(t *testing.T) {
	tests := []struct {
		name       string
		attributes SessionAttributes
		expected   []attribute.KeyValue
	}{
		{
			name: "read access mode",
			attributes: SessionAttributes{
				AccessMode:   neo4j.AccessModeRead,
				Bookmarks:    neo4j.Bookmarks{"b1", "b2"},
				DatabaseName: "testdb",
				FetchSize:    100,
			},
			expected: []attribute.KeyValue{
				attribute.StringSlice(bookmarksStartAttrKey, []string{"b1", "b2"}),
				attribute.Int(fetchAttrKey, 100),
				attribute.String(accessModeAttrKey, "READ"),
			},
		},
		{
			name: "write access mode",
			attributes: SessionAttributes{
				AccessMode:   neo4j.AccessModeWrite,
				Bookmarks:    neo4j.Bookmarks{"b3"},
				DatabaseName: "writedb",
				FetchSize:    -1,
			},
			expected: []attribute.KeyValue{
				attribute.StringSlice(bookmarksStartAttrKey, []string{"b3"}),
				attribute.Int(fetchAttrKey, -1),
				attribute.String(accessModeAttrKey, "WRITE"),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			_, span := provider.Tracer(tracerName).Start(t.Context(), "test")

			tt.attributes.SetAttributes(span)
			span.End()

			spans := sr.Ended()
			assert.Len(t, spans, 1)
			assert.ElementsMatch(t, tt.expected, spans[0].Attributes())
		})
	}
}

func TestSessionTracer_BeginTransaction(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func() neo4j.Session
		expectedError error
	}{
		{
			name: "success",
			setupMock: func() neo4j.Session {
				return &mockSession{
					beginTransactionFunc: func(ctx context.Context, configurers ...func(config *neo4j.TransactionConfig)) (neo4j.ExplicitTransaction, error) {
						return &mockExplicitTransaction{}, nil
					},
					lastBookmarksFunc: func() neo4j.Bookmarks {
						return neo4j.Bookmarks{"new-bookmark"}
					},
				}
			},
			expectedError: nil,
		},
		{
			name: "failure",
			setupMock: func() neo4j.Session {
				return &mockSession{
					beginTransactionFunc: func(ctx context.Context, configurers ...func(config *neo4j.TransactionConfig)) (neo4j.ExplicitTransaction, error) {
						return nil, errors.New("tx error")
					},
					lastBookmarksFunc: func() neo4j.Bookmarks {
						return neo4j.Bookmarks{"new-bookmark"}
					},
				}
			},
			expectedError: errors.New("tx error"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			tracer := provider.Tracer(tracerName)

			sessionTracer := &SessionTracer{
				Session: tt.setupMock(),
				tracer:  tracer,
				attributes: SessionAttributes{
					Bookmarks: neo4j.Bookmarks{"start-bookmark"},
				},
			}

			tx, err := sessionTracer.BeginTransaction(t.Context())

			if tt.expectedError != nil {
				assert.Equal(t, tt.expectedError, err)
				assert.Nil(t, tx)

				spans := sr.Ended()
				assert.Len(t, spans, 1)
				assert.Equal(t, "neo4j.BeginTransaction", spans[0].Name())
				assert.Equal(t, tt.expectedError.Error(), spans[0].Events()[0].Attributes[1].Value.AsString())
			} else {
				require.NoError(t, err)
				assert.NotNil(t, tx)
				require.NoError(t, tx.Commit(t.Context()))

				spans := sr.Ended()
				require.Len(t, spans, 2)
				assert.Equal(t, "neo4j.BeginTransaction", spans[1].Name())
				assert.Contains(t, spans[1].Attributes(), attribute.StringSlice(bookmarksEndAttrKey, []string{"new-bookmark"}))
			}
		})
	}
}

func TestSessionTracer_ExecuteRead(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func(work neo4j.ManagedTransactionWork) neo4j.Session
		expectedError error
		expectedValue any
	}{
		{
			name: "success",
			setupMock: func(work neo4j.ManagedTransactionWork) neo4j.Session {
				return &mockSession{
					executeReadFunc: func(ctx context.Context, actualWork neo4j.ManagedTransactionWork, configurers ...func(config *neo4j.TransactionConfig)) (any, error) {
						return actualWork(&mockManagedTransaction{})
					},
				}
			},
			expectedError: nil,
			expectedValue: "read-result",
		},
		{
			name: "failure",
			setupMock: func(work neo4j.ManagedTransactionWork) neo4j.Session {
				return &mockSession{
					executeReadFunc: func(ctx context.Context, actualWork neo4j.ManagedTransactionWork, configurers ...func(config *neo4j.TransactionConfig)) (any, error) {
						return nil, errors.New("read error")
					},
				}
			},
			expectedError: errors.New("read error"),
			expectedValue: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			tracer := provider.Tracer(tracerName)

			work := func(tx neo4j.ManagedTransaction) (any, error) {
				assert.IsType(t, &ManagedTransactionTracer{}, tx)
				return "read-result", nil
			}

			sessionTracer := &SessionTracer{
				Session: tt.setupMock(work),
				tracer:  tracer,
			}

			val, err := sessionTracer.ExecuteRead(t.Context(), work)

			assert.Equal(t, tt.expectedError, err)

			if tt.expectedError == nil {
				assert.Equal(t, tt.expectedValue, val)
			}

			spans := sr.Ended()
			assert.Len(t, spans, 1)
			assert.Equal(t, "neo4j.ExecuteRead", spans[0].Name())

			if tt.expectedError != nil {
				assert.Equal(t, tt.expectedError.Error(), spans[0].Events()[0].Attributes[1].Value.AsString())
			}
		})
	}
}

func TestSessionTracer_ExecuteWrite(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func(work neo4j.ManagedTransactionWork) neo4j.Session
		expectedError error
		expectedValue any
	}{
		{
			name: "success",
			setupMock: func(work neo4j.ManagedTransactionWork) neo4j.Session {
				return &mockSession{
					executeWriteFunc: func(ctx context.Context, actualWork neo4j.ManagedTransactionWork, configurers ...func(config *neo4j.TransactionConfig)) (any, error) {
						return actualWork(&mockManagedTransaction{})
					},
				}
			},
			expectedError: nil,
			expectedValue: "write-result",
		},
		{
			name: "failure",
			setupMock: func(work neo4j.ManagedTransactionWork) neo4j.Session {
				return &mockSession{
					executeWriteFunc: func(ctx context.Context, actualWork neo4j.ManagedTransactionWork, configurers ...func(config *neo4j.TransactionConfig)) (any, error) {
						return nil, errors.New("write error")
					},
				}
			},
			expectedError: errors.New("write error"),
			expectedValue: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
			tracer := provider.Tracer(tracerName)

			work := func(tx neo4j.ManagedTransaction) (any, error) {
				assert.IsType(t, &ManagedTransactionTracer{}, tx)
				return "write-result", nil
			}

			sessionTracer := &SessionTracer{
				Session: tt.setupMock(work),
				tracer:  tracer,
			}

			val, err := sessionTracer.ExecuteWrite(t.Context(), work)

			assert.Equal(t, tt.expectedError, err)

			if tt.expectedError == nil {
				assert.Equal(t, tt.expectedValue, val)
			}

			spans := sr.Ended()
			assert.Len(t, spans, 1)
			assert.Equal(t, "neo4j.ExecuteWrite", spans[0].Name())

			if tt.expectedError != nil {
				assert.Equal(t, tt.expectedError.Error(), spans[0].Events()[0].Attributes[1].Value.AsString())
			}
		})
	}
}

func TestSessionTracer_Run(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func() neo4j.Session
		expectedError error
	}{
		{
			name: "success",
			setupMock: func() neo4j.Session {
				return &mockSession{
					runFunc: func(ctx context.Context, cypher string, params map[string]any, configurers ...func(config *neo4j.TransactionConfig)) (neo4j.Result, error) {
						return &mockResult{}, nil
					},
				}
			},
			expectedError: nil,
		},
		{
			name: "failure",
			setupMock: func() neo4j.Session {
				return &mockSession{
					runFunc: func(ctx context.Context, cypher string, params map[string]any, configurers ...func(config *neo4j.TransactionConfig)) (neo4j.Result, error) {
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

			sessionTracer := &SessionTracer{
				Session: tt.setupMock(),
				tracer:  tracer,
			}

			result, err := sessionTracer.Run(t.Context(), "RETURN 1", nil)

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

type countingBookmarkManager struct {
	neo4j.BookmarkManager

	getCalls  int
	bookmarks neo4j.Bookmarks
	err       error
}

func (m *countingBookmarkManager) GetBookmarks(context.Context) (neo4j.Bookmarks, error) {
	m.getCalls++

	return m.bookmarks, m.err
}

func TestSessionTracer_Run_doesNotFetchManagedBookmarksWhenSpanIsNotRecorded(t *testing.T) {
	bookmarkManager := &countingBookmarkManager{bookmarks: neo4j.Bookmarks{"managed"}}
	sessionTracer := &SessionTracer{Session: &mockSession{}, tracer: noopTracer(), bookmarkManager: bookmarkManager}

	result, err := sessionTracer.Run(t.Context(), "RETURN 1", nil)

	require.NoError(t, err)
	finishResult(t, result)
	assert.Zero(t, bookmarkManager.getCalls)
}

func TestSessionTracer_Run_recordsManagedBookmarksWhenSpanIsRecorded(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder)).Tracer(tracerName)
	bookmarkManager := &countingBookmarkManager{bookmarks: neo4j.Bookmarks{"managed"}}
	sessionTracer := &SessionTracer{
		Session:         &mockSession{},
		tracer:          tracer,
		bookmarkManager: bookmarkManager,
		attributes:      SessionAttributes{Bookmarks: neo4j.Bookmarks{"explicit"}},
	}

	result, err := sessionTracer.Run(t.Context(), "RETURN 1", nil)

	require.NoError(t, err)
	finishResult(t, result)

	assert.Contains(t, spanNamed(t, spanRecorder, "neo4j.Run").Attributes(), attribute.StringSlice(bookmarksStartAttrKey, []string{"explicit", "managed"}))
}

func TestSessionTracer_Run_recordsBookmarkManagerFailureOnSpan(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder)).Tracer(tracerName)
	sessionTracer := &SessionTracer{
		Session:         &mockSession{},
		tracer:          tracer,
		bookmarkManager: &countingBookmarkManager{err: errors.New("bookmarks unavailable")},
	}

	result, err := sessionTracer.Run(t.Context(), "RETURN 1", nil)

	require.NoError(t, err)
	finishResult(t, result)

	events := spanNamed(t, spanRecorder, "neo4j.Run").Events()
	require.Len(t, events, 1)
	assert.Equal(t, "reading bookmarks from the bookmark manager: bookmarks unavailable", events[0].Attributes[1].Value.AsString())
}

func TestSessionTracer_Run_returnsNilResultOnError(t *testing.T) {
	sessionTracer := &SessionTracer{
		Session: &mockSession{runFunc: func(context.Context, string, map[string]any, ...func(*neo4j.TransactionConfig)) (neo4j.Result, error) {
			return nil, errors.New("run failed")
		}},
		tracer: noopTracer(),
	}

	result, err := sessionTracer.Run(t.Context(), "RETURN 1", nil)

	require.Error(t, err)
	assert.Nil(t, result)
}

func TestSessionTracer_ExecuteWrite_recordsRetryEventForEachRetriedAttempt(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder)).Tracer(tracerName)
	sessionTracer := &SessionTracer{
		Session: &mockSession{executeWriteFunc: func(_ context.Context, work neo4j.ManagedTransactionWork, _ ...func(*neo4j.TransactionConfig)) (any, error) {
			for range 3 {
				if _, err := work(&mockManagedTransaction{}); err != nil {
					return nil, err
				}
			}

			return nil, nil
		}},
		tracer: tracer,
	}

	_, err := sessionTracer.ExecuteWrite(t.Context(), func(neo4j.ManagedTransaction) (any, error) { return nil, nil })

	require.NoError(t, err)

	spans := spanRecorder.Ended()
	require.Len(t, spans, 1)
	require.Len(t, spans[0].Events(), 2)

	for index, event := range spans[0].Events() {
		assert.Equal(t, retryEventName, event.Name)
		assert.Contains(t, event.Attributes, attribute.Int(attemptAttrKey, index+2))
	}
}

func TestSessionTracer_ExecuteWrite_recordsNoRetryEventOnFirstAttempt(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder)).Tracer(tracerName)
	sessionTracer := &SessionTracer{
		Session: &mockSession{executeWriteFunc: func(_ context.Context, work neo4j.ManagedTransactionWork, _ ...func(*neo4j.TransactionConfig)) (any, error) {
			return work(&mockManagedTransaction{})
		}},
		tracer: tracer,
	}

	_, err := sessionTracer.ExecuteWrite(t.Context(), func(neo4j.ManagedTransaction) (any, error) { return nil, nil })

	require.NoError(t, err)
	assert.Empty(t, spanRecorder.Ended()[0].Events())
}

func TestSessionTracer_Close_recordsSessionCloseMetricOnce(t *testing.T) {
	metrics, reader := newMetricsReader(t)
	sessionTracer := &SessionTracer{Session: &mockSession{}, tracer: noopTracer(), metrics: metrics}

	metrics.recordSessionOpen(t.Context(), "")
	require.NoError(t, sessionTracer.Close(t.Context()))
	require.NoError(t, sessionTracer.Close(t.Context()))

	var resourceMetrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &resourceMetrics))
	activeSessions := collectMetricsByName(resourceMetrics)["db.client.session.active"]
	assertCounterValue(t, activeSessions, 0)
}

func TestSessionTracer_Run_doesNotRecordEndBookmarks(t *testing.T) {
	spanRecorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder)).Tracer(tracerName)
	sessionTracer := &SessionTracer{
		Session: &mockSession{lastBookmarksFunc: func() neo4j.Bookmarks { return neo4j.Bookmarks{"stale"} }},
		tracer:  tracer,
	}

	result, err := sessionTracer.Run(t.Context(), "RETURN 1", nil)

	require.NoError(t, err)
	finishResult(t, result)

	for _, keyValue := range spanNamed(t, spanRecorder, "neo4j.Run").Attributes() {
		assert.NotEqual(t, bookmarksEndAttrKey, string(keyValue.Key))
	}
}

func TestSessionTracer_Run_setsSemanticConventionAttributes(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	sessionTracer := &SessionTracer{
		Session: &mockSession{}, tracer: tracer, serverAddress: testServerAddress,
		attributes: SessionAttributes{DatabaseName: "orders"},
	}

	result, err := sessionTracer.Run(t.Context(), "RETURN 1", nil)
	require.NoError(t, err)
	finishResult(t, result)

	span := spanNamed(t, spanRecorder, "neo4j.Run")
	assertClientSpanAttributes(t, span, "Run", "orders")
	assert.Contains(t, span.Attributes(), semconv.DBQueryText("RETURN 1"))
}

func TestSessionTracer_ExecuteRead_setsSemanticConventionAttributes(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	sessionTracer := &SessionTracer{
		Session: &mockSession{}, tracer: tracer, serverAddress: testServerAddress,
		attributes: SessionAttributes{DatabaseName: "orders"},
	}

	_, err := sessionTracer.ExecuteRead(t.Context(), func(neo4j.ManagedTransaction) (any, error) { return nil, nil })
	require.NoError(t, err)

	assertClientSpanAttributes(t, spanNamed(t, spanRecorder, "neo4j.ExecuteRead"), "ExecuteRead", "orders")
}

func TestExplicitTransactionTracer_spans_setSemanticConventionAttributes(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	sessionTracer := &SessionTracer{
		Session: &mockSession{}, tracer: tracer, serverAddress: testServerAddress,
		attributes: SessionAttributes{DatabaseName: "orders"},
	}

	transaction, err := sessionTracer.BeginTransaction(t.Context())
	require.NoError(t, err)

	_, err = transaction.Run(t.Context(), "RETURN 1", nil)
	require.NoError(t, err)
	require.NoError(t, transaction.Commit(t.Context()))
	require.NoError(t, transaction.Rollback(t.Context()))

	for _, operation := range []string{"BeginTransaction", "Run", "Commit", "Rollback"} {
		assertClientSpanAttributes(t, spanNamed(t, spanRecorder, "neo4j."+operation), operation, "orders")
	}
}
