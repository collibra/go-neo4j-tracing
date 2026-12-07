package neo4j_tracing

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
)

type staticServerInfo struct {
	neo4j.ServerInfo

	address string
}

func (s staticServerInfo) Address() string { return s.address }

type staticDatabaseInfo struct {
	neo4j.DatabaseInfo

	name string
}

func (d staticDatabaseInfo) Name() string { return d.name }

type staticGqlStatus struct {
	neo4j.GqlStatusObject

	status         string
	severity       string
	classification string
	description    string
	isNotification bool
}

func (g staticGqlStatus) IsNotification() bool      { return g.isNotification }
func (g staticGqlStatus) GqlStatus() string         { return g.status }
func (g staticGqlStatus) RawSeverity() string       { return g.severity }
func (g staticGqlStatus) RawClassification() string { return g.classification }
func (g staticGqlStatus) StatusDescription() string { return g.description }

type detailedSummary struct {
	mockResultSummary

	databaseName    string
	serverAddress   string
	queryType       neo4j.QueryType
	availableAfter  time.Duration
	consumedAfter   time.Duration
	gqlStatusObject []neo4j.GqlStatusObject
}

func (s *detailedSummary) Database() neo4j.DatabaseInfo {
	return staticDatabaseInfo{name: s.databaseName}
}
func (s *detailedSummary) Server() neo4j.ServerInfo {
	return staticServerInfo{address: s.serverAddress}
}
func (s *detailedSummary) QueryType() neo4j.QueryType { return s.queryType }
func (s *detailedSummary) ResultAvailableAfter() time.Duration {
	return s.availableAfter
}
func (s *detailedSummary) ResultConsumedAfter() time.Duration { return s.consumedAfter }
func (s *detailedSummary) GqlStatusObjects() []neo4j.GqlStatusObject {
	return s.gqlStatusObject
}

func newTrackedResult(t *testing.T, inner *mockResult) (*ResultTracer, *tracetest.SpanRecorder) {
	t.Helper()

	spanRecorder, tracer := newRecordingTracer(t)
	spanCtx, querySpan := tracer.Start(t.Context(), "neo4j.Run")

	return NewResultTracer(spanCtx, inner, tracer, WithResultQuerySpan(querySpan)), spanRecorder
}

func nextReturning(rowCount int) func(context.Context) bool {
	remaining := rowCount

	return func(context.Context) bool {
		remaining--

		return remaining >= 0
	}
}

func drain(t *testing.T, result neo4j.Result) {
	t.Helper()

	for result.Next(t.Context()) {
	}
}

func TestResultTracer_QuerySpan_endsWhenStreamIsDrained(t *testing.T) {
	result, spanRecorder := newTrackedResult(t, &mockResult{nextFunc: nextReturning(3)})

	assert.True(t, result.Next(t.Context()))
	assert.Empty(t, spanRecorder.Ended())

	drain(t, result)

	querySpan := spanNamed(t, spanRecorder, "neo4j.Run")
	assert.Contains(t, querySpan.Attributes(), semconv.DBResponseReturnedRows(3))
}

func TestResultTracer_QuerySpan_endsOnlyOnce(t *testing.T) {
	result, spanRecorder := newTrackedResult(t, &mockResult{nextFunc: nextReturning(1)})

	drain(t, result)
	_, err := result.Consume(t.Context())
	require.NoError(t, err)
	result.abandon()

	assert.Len(t, spanRecorder.Ended(), 2, "the query span and the Consume span")
}

func TestResultTracer_QuerySpan_endsWithErrorWhenStreamFails(t *testing.T) {
	result, spanRecorder := newTrackedResult(t, &mockResult{errFunc: func() error { return errors.New("stream broke") }})

	assert.False(t, result.Next(t.Context()))

	querySpan := spanNamed(t, spanRecorder, "neo4j.Run")
	assert.Equal(t, "stream broke", querySpan.Events()[0].Attributes[1].Value.AsString())
	assertNoAttribute(t, querySpan, semconv.DBResponseReturnedRowsKey)
}

func TestResultTracer_QuerySpan_endsWithErrorWhenCollectFails(t *testing.T) {
	result, spanRecorder := newTrackedResult(t, &mockResult{
		collectFunc: func(context.Context) ([]*neo4j.Record, error) { return nil, errors.New("collect failed") },
	})

	_, err := result.Collect(t.Context())

	require.Error(t, err)
	assert.Equal(t, "collect failed", spanNamed(t, spanRecorder, "neo4j.Run").Events()[0].Attributes[1].Value.AsString())
}

func TestResultTracer_QuerySpan_countsCollectedRows(t *testing.T) {
	result, spanRecorder := newTrackedResult(t, &mockResult{
		collectFunc: func(context.Context) ([]*neo4j.Record, error) { return make([]*neo4j.Record, 4), nil },
	})

	_, err := result.Collect(t.Context())
	require.NoError(t, err)

	assert.Contains(t, spanNamed(t, spanRecorder, "neo4j.Run").Attributes(), semconv.DBResponseReturnedRows(4))
}

func TestResultTracer_QuerySpan_countsSingleRecord(t *testing.T) {
	result, spanRecorder := newTrackedResult(t, &mockResult{})

	_, err := result.Single(t.Context())
	require.NoError(t, err)

	assert.Contains(t, spanNamed(t, spanRecorder, "neo4j.Run").Attributes(), semconv.DBResponseReturnedRows(1))
}

func TestResultTracer_QuerySpan_endsWhenRecordsIterationCompletes(t *testing.T) {
	result, spanRecorder := newTrackedResult(t, &mockResult{recordsFunc: recordsYielding(2)})

	records := result.Records(t.Context())
	for _, err := range records {
		require.NoError(t, err)
	}

	assert.Contains(t, spanNamed(t, spanRecorder, "neo4j.Run").Attributes(), semconv.DBResponseReturnedRows(2))
}

func TestResultTracer_QuerySpan_endsWithErrorWhenRecordsYieldsAnError(t *testing.T) {
	result, spanRecorder := newTrackedResult(t, &mockResult{
		recordsFunc: func(context.Context) func(func(*neo4j.Record, error) bool) {
			return func(yield func(*neo4j.Record, error) bool) { yield(nil, errors.New("iteration failed")) }
		},
	})

	records := result.Records(t.Context())
	for _, err := range records {
		require.Error(t, err)
	}

	assert.Equal(t, "iteration failed", spanNamed(t, spanRecorder, "neo4j.Run").Events()[0].Attributes[1].Value.AsString())
}

func TestResultTracer_QuerySpan_staysOpenWhenCallerStopsEarly(t *testing.T) {
	result, spanRecorder := newTrackedResult(t, &mockResult{recordsFunc: recordsYielding(3)})

	records := result.Records(t.Context())
	for _, err := range records {
		require.NoError(t, err)

		break
	}

	assert.Empty(t, spanRecorder.Ended())
}

func TestResultTracer_abandon_marksSpanWithRowsReadSoFar(t *testing.T) {
	result, spanRecorder := newTrackedResult(t, &mockResult{nextFunc: nextReturning(5)})
	assert.True(t, result.Next(t.Context()))
	assert.True(t, result.Next(t.Context()))

	result.abandon()

	querySpan := spanNamed(t, spanRecorder, "neo4j.Run")
	assert.Contains(t, querySpan.Attributes(), attribute.Bool(resultAbandonedAttrKey, true))
	assert.Contains(t, querySpan.Attributes(), semconv.DBResponseReturnedRows(2))
}

func TestResultTracer_QuerySpan_recordsSummaryAttributes(t *testing.T) {
	summary := &detailedSummary{
		databaseName:   "orders",
		serverAddress:  "member-2.example:7688",
		queryType:      neo4j.QueryTypeReadWrite,
		availableAfter: 12 * time.Millisecond,
		consumedAfter:  34 * time.Millisecond,
	}
	result, spanRecorder := newTrackedResult(t, &mockResult{
		consumeFunc: func(context.Context) (neo4j.ResultSummary, error) { return summary, nil },
	})

	_, err := result.Consume(t.Context())
	require.NoError(t, err)

	attributes := spanNamed(t, spanRecorder, "neo4j.Run").Attributes()
	assert.Contains(t, attributes, semconv.DBNamespace("orders"))
	assert.Contains(t, attributes, semconv.ServerAddress("member-2.example"))
	assert.Contains(t, attributes, semconv.ServerPort(7688))
	assert.Contains(t, attributes, attribute.String(queryTypeAttrKey, "rw"))
	assert.Contains(t, attributes, attribute.Int64(availableAfterAttrKey, 12))
	assert.Contains(t, attributes, attribute.Int64(consumedAfterAttrKey, 34))
}

func TestResultTracer_QuerySpan_omitsNamespaceAndServerWhenSummaryHasNone(t *testing.T) {
	result, spanRecorder := newTrackedResult(t, &mockResult{
		consumeFunc: func(context.Context) (neo4j.ResultSummary, error) { return &detailedSummary{}, nil },
	})

	_, err := result.Consume(t.Context())
	require.NoError(t, err)

	querySpan := spanNamed(t, spanRecorder, "neo4j.Run")
	assertNoAttribute(t, querySpan, semconv.DBNamespaceKey)
	assertNoAttribute(t, querySpan, semconv.ServerAddressKey)
}

func TestResultTracer_QuerySpan_recordsNotificationsAsEvents(t *testing.T) {
	summary := &detailedSummary{gqlStatusObject: []neo4j.GqlStatusObject{
		staticGqlStatus{status: "00000", isNotification: false},
		staticGqlStatus{status: "03N90", severity: "WARNING", classification: "PERFORMANCE", description: "cartesian product", isNotification: true},
	}}
	result, spanRecorder := newTrackedResult(t, &mockResult{
		consumeFunc: func(context.Context) (neo4j.ResultSummary, error) { return summary, nil },
	})

	_, err := result.Consume(t.Context())
	require.NoError(t, err)

	events := spanNamed(t, spanRecorder, "neo4j.Run").Events()
	require.Len(t, events, 1)
	assert.Equal(t, notificationEventName, events[0].Name)
	assert.ElementsMatch(t, []attribute.KeyValue{
		attribute.String(notificationStatusAttrKey, "03N90"),
		attribute.String(notificationSeverityAttrKey, "WARNING"),
		attribute.String(notificationClassificationAttrKey, "PERFORMANCE"),
		attribute.String(notificationDescriptionAttrKey, "cartesian product"),
	}, events[0].Attributes)
}

func TestResultTracer_complete_skipsSummaryWhenNothingNeedsIt(t *testing.T) {
	consumeCalls := 0
	unsampledTracer := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample())).Tracer(tracerName)
	spanCtx, unsampledSpan := unsampledTracer.Start(t.Context(), "neo4j.Run")
	result := NewResultTracer(spanCtx, &mockResult{
		consumeFunc: func(context.Context) (neo4j.ResultSummary, error) {
			consumeCalls++

			return &mockResultSummary{}, nil
		},
	}, unsampledTracer, WithResultQuerySpan(unsampledSpan))

	assert.False(t, result.Next(t.Context()))

	assert.Zero(t, consumeCalls)
}

func TestServerAttributes(t *testing.T) {
	tests := []struct {
		name     string
		address  string
		expected []attribute.KeyValue
	}{
		{name: "host and port", address: "db.example:7687", expected: []attribute.KeyValue{semconv.ServerAddress("db.example"), semconv.ServerPort(7687)}},
		{name: "host only", address: "db.example", expected: []attribute.KeyValue{semconv.ServerAddress("db.example")}},
		{name: "non numeric port", address: "db.example:bolt", expected: []attribute.KeyValue{semconv.ServerAddress("db.example")}},
		{name: "empty", address: "", expected: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, serverAttributes(tt.address))
		})
	}
}

func TestSessionTracer_Close_abandonsUnfinishedResults(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	sessionTracer := &SessionTracer{Session: &mockSession{}, tracer: tracer}

	_, err := sessionTracer.Run(t.Context(), "RETURN 1", nil)
	require.NoError(t, err)
	assert.Empty(t, spanRecorder.Ended())

	require.NoError(t, sessionTracer.Close(t.Context()))

	assert.Contains(t, spanNamed(t, spanRecorder, "neo4j.Run").Attributes(), attribute.Bool(resultAbandonedAttrKey, true))
}

func TestExplicitTransactionTracer_Commit_abandonsUnfinishedResults(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	_, transactionSpan := tracer.Start(t.Context(), "transaction")
	transactionTracer := NewExplicitTransactionTracer(t.Context(), &mockExplicitTransaction{}, transactionSpan, tracer)

	_, err := transactionTracer.Run(t.Context(), "RETURN 1", nil)
	require.NoError(t, err)
	require.NoError(t, transactionTracer.Commit(t.Context()))

	assert.Contains(t, spanNamed(t, spanRecorder, "neo4j.Run").Attributes(), attribute.Bool(resultAbandonedAttrKey, true))
}

func TestSessionTracer_ExecuteRead_abandonsResultsLeftUnreadByTheWorkFunction(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	sessionTracer := &SessionTracer{
		Session: &mockSession{executeReadFunc: func(_ context.Context, work neo4j.ManagedTransactionWork, _ ...func(*neo4j.TransactionConfig)) (any, error) {
			return work(&mockManagedTransaction{})
		}},
		tracer: tracer,
	}

	_, err := sessionTracer.ExecuteRead(t.Context(), func(transaction neo4j.ManagedTransaction) (any, error) {
		_, runErr := transaction.Run(t.Context(), "RETURN 1", nil)

		return nil, runErr
	})
	require.NoError(t, err)

	assert.Contains(t, spanNamed(t, spanRecorder, "neo4j.Run").Attributes(), attribute.Bool(resultAbandonedAttrKey, true))
}

func TestSessionTracer_Run_abandonsThePreviousUnfinishedResult(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	sessionTracer := &SessionTracer{Session: &mockSession{}, tracer: tracer}

	_, err := sessionTracer.Run(t.Context(), "RETURN 1", nil)
	require.NoError(t, err)
	assert.Empty(t, spanRecorder.Ended())

	_, err = sessionTracer.Run(t.Context(), "RETURN 2", nil)
	require.NoError(t, err)

	ended := spanRecorder.Ended()
	require.Len(t, ended, 1)
	assert.Contains(t, ended[0].Attributes(), attribute.Bool(resultAbandonedAttrKey, true))
	assert.Contains(t, ended[0].Attributes(), semconv.DBQueryText("RETURN 1"))
}

func TestSessionTracer_Run_doesNotAbandonAFinishedResult(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	sessionTracer := &SessionTracer{Session: &mockSession{}, tracer: tracer}

	result, err := sessionTracer.Run(t.Context(), "RETURN 1", nil)
	require.NoError(t, err)
	finishResult(t, result)

	_, err = sessionTracer.Run(t.Context(), "RETURN 2", nil)
	require.NoError(t, err)

	for _, span := range spanRecorder.Ended() {
		assertNoAttribute(t, span, attribute.Key(resultAbandonedAttrKey))
	}
}

func TestSessionTracer_Close_endsTheSpansOfAnOpenExplicitTransaction(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	sessionTracer := &SessionTracer{Session: &mockSession{}, tracer: tracer}

	transaction, err := sessionTracer.BeginTransaction(t.Context())
	require.NoError(t, err)

	_, err = transaction.Run(t.Context(), "RETURN 1", nil)
	require.NoError(t, err)
	require.NoError(t, sessionTracer.Close(t.Context()))

	assert.Contains(t, spanNamed(t, spanRecorder, "neo4j.Run").Attributes(), attribute.Bool(resultAbandonedAttrKey, true))
	spanNamed(t, spanRecorder, "neo4j.BeginTransaction")
}

func TestSessionTracer_Close_recordsTheCloseErrorOnTheOpenTransactionSpan(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	sessionTracer := &SessionTracer{
		Session: &mockSession{closeFunc: func(context.Context) error { return errors.New("close failed") }},
		tracer:  tracer,
	}

	_, err := sessionTracer.BeginTransaction(t.Context())
	require.NoError(t, err)
	require.Error(t, sessionTracer.Close(t.Context()))

	events := spanNamed(t, spanRecorder, "neo4j.BeginTransaction").Events()
	require.Len(t, events, 1)
	assert.Equal(t, "close failed", events[0].Attributes[1].Value.AsString())
}

func TestResultTracer_Single_keepsReturningTheRecordFromRecord(t *testing.T) {
	singleRecord := &neo4j.Record{}
	metrics, _ := newMetricsReader(t)
	result, _ := newTrackedResult(t, &mockResult{
		singleFunc: func(context.Context) (*neo4j.Record, error) { return singleRecord, nil },
		recordFunc: func() *neo4j.Record { return nil },
	})
	result.metrics = metrics

	_, err := result.Single(t.Context())
	require.NoError(t, err)

	assert.Same(t, singleRecord, result.Record())
}

func TestResultTracer_Consume_clearsTheRecordOfAPreviousSingle(t *testing.T) {
	result, _ := newTrackedResult(t, &mockResult{
		singleFunc: func(context.Context) (*neo4j.Record, error) { return &neo4j.Record{}, nil },
		recordFunc: func() *neo4j.Record { return nil },
	})

	_, err := result.Single(t.Context())
	require.NoError(t, err)
	_, err = result.Consume(t.Context())
	require.NoError(t, err)

	assert.Nil(t, result.Record())
}

func TestResultTracer_childSpansEndBeforeTheQuerySpan(t *testing.T) {
	operations := map[string]func(*ResultTracer) error{
		"neo4j.Record.Collect": func(result *ResultTracer) error { _, err := result.Collect(t.Context()); return err },
		"neo4j.Record.Single":  func(result *ResultTracer) error { _, err := result.Single(t.Context()); return err },
		"neo4j.Record.Consume": func(result *ResultTracer) error { _, err := result.Consume(t.Context()); return err },
	}

	for childName, operation := range operations {
		t.Run(childName, func(t *testing.T) {
			result, spanRecorder := newTrackedResult(t, &mockResult{})

			require.NoError(t, operation(result))

			child := spanNamed(t, spanRecorder, childName)
			parent := spanNamed(t, spanRecorder, "neo4j.Run")
			assert.False(t, child.EndTime().After(parent.EndTime()), "the child span must not outlive the query span")
		})
	}
}

func TestResultTracer_QuerySpan_omitsUnknownQueryTypeAndMissingTimings(t *testing.T) {
	summary := &detailedSummary{queryType: neo4j.QueryTypeUnknown, availableAfter: -time.Millisecond, consumedAfter: -time.Millisecond}
	result, spanRecorder := newTrackedResult(t, &mockResult{
		consumeFunc: func(context.Context) (neo4j.ResultSummary, error) { return summary, nil },
	})

	_, err := result.Consume(t.Context())
	require.NoError(t, err)

	querySpan := spanNamed(t, spanRecorder, "neo4j.Run")
	assertNoAttribute(t, querySpan, attribute.Key(queryTypeAttrKey))
	assertNoAttribute(t, querySpan, attribute.Key(availableAfterAttrKey))
	assertNoAttribute(t, querySpan, attribute.Key(consumedAfterAttrKey))
}
