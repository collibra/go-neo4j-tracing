package neo4j_tracing

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"
)

const (
	accessModeAttrKey     = "db.neo4j.access_mode"
	bookmarksAttrKey      = "db.neo4j.bookmarks"
	bookmarksStartAttrKey = bookmarksAttrKey + ".start"
	bookmarksEndAttrKey   = bookmarksAttrKey + ".end"
	fetchAttrKey          = "db.neo4j.fetch"
	attemptAttrKey        = "db.neo4j.attempt"
	retryEventName        = "neo4j.transaction.retry"
)

type SessionAttributes struct {
	AccessMode   neo4j.AccessMode
	Bookmarks    neo4j.Bookmarks
	DatabaseName string
	FetchSize    int
}

// SessionTracer wraps a neo4j.SessionWithContext object so the calls can be traced with open telemetry distributed tracing
type SessionTracer struct {
	neo4j.Session

	tracer        trace.Tracer
	metrics       *metrics
	attributes    SessionAttributes
	serverAddress string

	bookmarkManager neo4j.BookmarkManager
	isClosed        atomic.Bool
	latestResult    latestResult
	transaction     *ExplicitTransactionTracer
}

// Close calls neo4j.Session.Close and records the session close metric once, however often Close is called.
func (s *SessionTracer) Close(ctx context.Context) error {
	if s.isClosed.CompareAndSwap(false, true) {
		s.metrics.recordSessionClose(ctx, s.serverAddress)
	}

	err := s.Session.Close(ctx)

	s.latestResult.abandon()

	if s.transaction != nil {
		s.transaction.endTransactionSpan(err)
	}

	return err
}

// BeginTransaction calls neo4j.SessionWithContext.BeginTransaction and trace the call
func (s *SessionTracer) BeginTransaction(ctx context.Context, configurers ...func(config *neo4j.TransactionConfig)) (neo4j.ExplicitTransaction, error) {
	s.latestResult.abandon()

	start := time.Now()
	spanCtx, span := s.tracer.Start(ctx, spanName("BeginTransaction"), trace.WithSpanKind(trace.SpanKindClient))

	s.setStartAttributes(ctx, span, "BeginTransaction")

	tx, err := s.Session.BeginTransaction(spanCtx, configurers...)
	if err != nil {
		endSpan(span, err)
		s.metrics.recordOperation(ctx, start, "BeginTransaction", s.attributes.DatabaseName, s.serverAddress, err)

		return nil, err
	}

	s.metrics.recordOperation(ctx, start, "BeginTransaction", s.attributes.DatabaseName, s.serverAddress, nil)
	s.metrics.recordTransactionStart(ctx, s.attributes.DatabaseName, s.serverAddress)

	transactionTracer := NewExplicitTransactionTracer(spanCtx, tx, span, s.tracer,
		WithTransactionMetrics(s.metrics),
		WithTransactionServerAddress(s.serverAddress),
		WithTransactionDBNamespace(s.attributes.DatabaseName),
	)
	transactionTracer.lastBookmarks = s.LastBookmarks
	s.transaction = transactionTracer

	return transactionTracer, nil
}

// ExecuteRead calls neo4j.SessionWithContext.ExecuteRead and trace the call.
// The neo4j.ManagedTransaction object that is passed to the work function will be wrapped with a tracer.
func (s *SessionTracer) ExecuteRead(ctx context.Context, work neo4j.ManagedTransactionWork, configurers ...func(config *neo4j.TransactionConfig)) (any, error) {
	return s.execute(ctx, "ExecuteRead", s.Session.ExecuteRead, work, configurers...)
}

// ExecuteWrite calls neo4j.SessionWithContext.ExecuteWrite and trace the call.
// The neo4j.ManagedTransaction object that is passed to the work function will be wrapped with a tracer.
func (s *SessionTracer) ExecuteWrite(ctx context.Context, work neo4j.ManagedTransactionWork, configurers ...func(config *neo4j.TransactionConfig)) (any, error) {
	return s.execute(ctx, "ExecuteWrite", s.Session.ExecuteWrite, work, configurers...)
}

func (s *SessionTracer) execute(ctx context.Context,
	spanOperation string, f func(ctx context.Context, work neo4j.ManagedTransactionWork, configurers ...func(config *neo4j.TransactionConfig)) (any, error),
	work neo4j.ManagedTransactionWork, configurers ...func(config *neo4j.TransactionConfig),
) (_ any, err error) {
	s.latestResult.abandon()

	start := time.Now()
	spanCtx, span := s.tracer.Start(ctx, spanName(spanOperation), trace.WithSpanKind(trace.SpanKindClient))

	defer func() {
		s.setEndBookmarks(span)
		endSpan(span, err)
		s.metrics.recordOperation(ctx, start, spanOperation, s.attributes.DatabaseName, s.serverAddress, err)
	}()

	s.setStartAttributes(ctx, span, spanOperation)

	attempt := 0

	return f(spanCtx, func(tx neo4j.ManagedTransaction) (any, error) {
		attempt++
		if attempt > 1 {
			span.AddEvent(retryEventName, trace.WithAttributes(attribute.Int(attemptAttrKey, attempt)))
		}

		txTracing := NewManagedTransactionTracer(spanCtx, tx, s.tracer,
			WithTransactionMetrics(s.metrics),
			WithTransactionServerAddress(s.serverAddress),
			WithTransactionDBNamespace(s.attributes.DatabaseName),
		)

		defer txTracing.latestResult.abandon()

		return work(txTracing)
	}, configurers...)
}

// Run calls neo4j.SessionWithContext.Run and trace the call.
// The span stays open until the result is read to the end, consumed, or the session is closed.
func (s *SessionTracer) Run(ctx context.Context, cypher string, params map[string]any, configurers ...func(config *neo4j.TransactionConfig)) (neo4j.Result, error) {
	start := time.Now()
	spanCtx, span := s.tracer.Start(ctx, spanName("Run"), trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(semconv.DBQueryText(cypher)))

	s.setStartAttributes(ctx, span, "Run")

	result, err := s.Session.Run(spanCtx, cypher, params, configurers...)
	s.metrics.recordOperation(ctx, start, "Run", s.attributes.DatabaseName, s.serverAddress, err)

	if err != nil {
		endSpan(span, err)

		return nil, err
	}

	resultTracer := NewResultTracer(spanCtx, result, s.tracer,
		WithResultMetrics(s.metrics),
		WithResultServerAddress(s.serverAddress),
		WithResultDBNamespace(s.attributes.DatabaseName),
		WithResultQuerySpan(span),
	)
	s.latestResult.replaceWith(resultTracer)

	return resultTracer, nil
}

// setStartAttributes resolves the bookmark manager lazily because fetching bookmarks is wasted work for unsampled spans.
func (s *SessionTracer) setStartAttributes(ctx context.Context, span trace.Span, operation string) {
	if !span.IsRecording() {
		return
	}

	setClientSpanAttributes(span, operation, s.attributes.DatabaseName, s.serverAddress)

	attributes := s.attributes

	bookmarks, err := s.startBookmarks(ctx)
	if err != nil {
		span.RecordError(err)
	}

	attributes.Bookmarks = bookmarks
	attributes.SetAttributes(span)
}

func (s *SessionTracer) startBookmarks(ctx context.Context) (neo4j.Bookmarks, error) {
	if s.bookmarkManager == nil {
		return s.attributes.Bookmarks, nil
	}

	managedBookmarks, err := s.bookmarkManager.GetBookmarks(ctx)
	if err != nil {
		return s.attributes.Bookmarks, fmt.Errorf("reading bookmarks from the bookmark manager: %w", err)
	}

	return neo4j.CombineBookmarks(s.attributes.Bookmarks, managedBookmarks), nil
}

func (s *SessionTracer) setEndBookmarks(span trace.Span) {
	if span.IsRecording() {
		span.SetAttributes(attribute.StringSlice(bookmarksEndAttrKey, s.LastBookmarks()))
	}
}

func (a SessionAttributes) SetAttributes(span trace.Span) {
	accessMode := "READ"
	if a.AccessMode == neo4j.AccessModeWrite {
		accessMode = "WRITE"
	}

	span.SetAttributes(
		attribute.StringSlice(bookmarksStartAttrKey, a.Bookmarks),
		attribute.Int(fetchAttrKey, a.FetchSize),
		attribute.String(accessModeAttrKey, accessMode),
	)
}
