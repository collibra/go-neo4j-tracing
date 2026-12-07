package neo4j_tracing

import (
	"context"
	"time"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"
)

type transactionTracerConfig struct {
	metrics       *metrics
	serverAddress string
	dbNamespace   string
}

// TransactionTracerOption configures optional fields for transaction tracers.
type TransactionTracerOption func(*transactionTracerConfig)

// WithTransactionMetrics sets the metrics recorder for the transaction tracer.
func WithTransactionMetrics(m *metrics) TransactionTracerOption {
	return func(c *transactionTracerConfig) {
		c.metrics = m
	}
}

// WithTransactionServerAddress sets the server address attribute for metrics.
func WithTransactionServerAddress(addr string) TransactionTracerOption {
	return func(c *transactionTracerConfig) {
		c.serverAddress = addr
	}
}

// WithTransactionDBNamespace sets the database namespace attribute for metrics.
func WithTransactionDBNamespace(ns string) TransactionTracerOption {
	return func(c *transactionTracerConfig) {
		c.dbNamespace = ns
	}
}

// ManagedTransactionTracer wraps a neo4j.ManagedTransaction object so the calls can be traced with open telemetry distributed tracing
type ManagedTransactionTracer struct {
	neo4j.ManagedTransaction

	ctx           context.Context
	tracer        trace.Tracer
	metrics       *metrics
	serverAddress string
	dbNamespace   string
	latestResult  latestResult
}

// NewManagedTransactionTracer returns a new ManagedTransactionTracer that wraps a neo4j.ManagedTransaction with correct tracing details
func NewManagedTransactionTracer(ctx context.Context, tx neo4j.ManagedTransaction, tracer trace.Tracer, opts ...TransactionTracerOption) *ManagedTransactionTracer {
	cfg := transactionTracerConfig{}
	for _, o := range opts {
		o(&cfg)
	}

	return &ManagedTransactionTracer{
		ManagedTransaction: tx,
		ctx:                ctx,
		tracer:             tracer,
		metrics:            cfg.metrics,
		serverAddress:      cfg.serverAddress,
		dbNamespace:        cfg.dbNamespace,
	}
}

// Run calls neo4j.ManagedTransaction.Run and trace the call.
// The span stays open until the result is read to the end, consumed, or the transaction ends.
func (t *ManagedTransactionTracer) Run(ctx context.Context, cypher string, params map[string]any) (neo4j.Result, error) { //nolint:dupl
	start := time.Now()
	spanCtx, span := t.tracer.Start(t.ctx, spanName("Run"), trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(semconv.DBQueryText(cypher)))

	setClientSpanAttributes(span, "Run", t.dbNamespace, t.serverAddress)

	result, err := t.ManagedTransaction.Run(ctx, cypher, params)
	t.metrics.recordOperation(ctx, start, "Run", t.dbNamespace, t.serverAddress, err)

	if err != nil {
		endSpan(span, err)

		return nil, err
	}

	resultTracer := NewResultTracer(spanCtx, result, t.tracer,
		WithResultMetrics(t.metrics),
		WithResultServerAddress(t.serverAddress),
		WithResultDBNamespace(t.dbNamespace),
		WithResultQuerySpan(span),
	)
	t.latestResult.replaceWith(resultTracer)

	return resultTracer, nil
}

// ExplicitTransactionTracer wraps a neo4j.ExplicitTransaction object so the calls can be traced with open telemetry distributed tracing
type ExplicitTransactionTracer struct {
	neo4j.ExplicitTransaction

	ctx           context.Context
	txSpan        trace.Span
	tracer        trace.Tracer
	metrics       *metrics
	serverAddress string
	dbNamespace   string

	lastBookmarks          func() neo4j.Bookmarks
	latestResult           latestResult
	isTransactionSpanEnded bool
}

// NewExplicitTransactionTracer returns a new ExplicitTransactionTracer that wraps a neo4j.ExplicitTransaction with correct tracing details
func NewExplicitTransactionTracer(ctx context.Context, tx neo4j.ExplicitTransaction, txSpan trace.Span, tracer trace.Tracer, opts ...TransactionTracerOption) *ExplicitTransactionTracer {
	cfg := transactionTracerConfig{}
	for _, o := range opts {
		o(&cfg)
	}

	return &ExplicitTransactionTracer{
		ExplicitTransaction: tx,
		ctx:                 ctx,
		txSpan:              txSpan,
		tracer:              tracer,
		metrics:             cfg.metrics,
		serverAddress:       cfg.serverAddress,
		dbNamespace:         cfg.dbNamespace,
	}
}

// Run calls neo4j.ExplicitTransaction.Run and trace the call.
// The span stays open until the result is read to the end, consumed, or the transaction ends.
func (t *ExplicitTransactionTracer) Run(ctx context.Context, cypher string, params map[string]any) (neo4j.Result, error) { //nolint:dupl
	start := time.Now()
	spanCtx, span := t.tracer.Start(t.ctx, spanName("Run"), trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(semconv.DBQueryText(cypher)))

	setClientSpanAttributes(span, "Run", t.dbNamespace, t.serverAddress)

	result, err := t.ExplicitTransaction.Run(ctx, cypher, params)
	t.metrics.recordOperation(ctx, start, "Run", t.dbNamespace, t.serverAddress, err)

	if err != nil {
		endSpan(span, err)

		return nil, err
	}

	resultTracer := NewResultTracer(spanCtx, result, t.tracer,
		WithResultMetrics(t.metrics),
		WithResultServerAddress(t.serverAddress),
		WithResultDBNamespace(t.dbNamespace),
		WithResultQuerySpan(span),
	)
	t.latestResult.replaceWith(resultTracer)

	return resultTracer, nil
}

// Commit calls neo4j.ExplicitTransaction.Commit and trace the call
func (t *ExplicitTransactionTracer) Commit(ctx context.Context) (err error) {
	start := time.Now()
	_, span := t.tracer.Start(t.ctx, spanName("Commit"), trace.WithSpanKind(trace.SpanKindClient))

	setClientSpanAttributes(span, "Commit", t.dbNamespace, t.serverAddress)

	defer func() {
		endSpan(span, err)
		t.metrics.recordOperation(ctx, start, "Commit", t.dbNamespace, t.serverAddress, err)

		if err == nil {
			t.metrics.recordTransactionCommit(ctx, t.dbNamespace, t.serverAddress)
			t.setEndBookmarks()
		}

		t.endTransactionSpan(err)
	}()

	return t.ExplicitTransaction.Commit(ctx)
}

// Rollback calls neo4j.ExplicitTransaction.Rollback and trace the call
func (t *ExplicitTransactionTracer) Rollback(ctx context.Context) (err error) {
	start := time.Now()
	_, span := t.tracer.Start(t.ctx, spanName("Rollback"), trace.WithSpanKind(trace.SpanKindClient))

	setClientSpanAttributes(span, "Rollback", t.dbNamespace, t.serverAddress)

	defer func() {
		endSpan(span, err)
		t.metrics.recordOperation(ctx, start, "Rollback", t.dbNamespace, t.serverAddress, err)

		if err == nil {
			t.metrics.recordTransactionRollback(ctx, t.dbNamespace, t.serverAddress)
		}

		t.endTransactionSpan(err)
	}()

	return t.ExplicitTransaction.Rollback(ctx)
}

// Close calls neo4j.ExplicitTransaction.Close and ends the transaction span if Commit or Rollback has not done so.
func (t *ExplicitTransactionTracer) Close(ctx context.Context) (err error) {
	defer func() { t.endTransactionSpan(err) }()

	return t.ExplicitTransaction.Close(ctx)
}

func (t *ExplicitTransactionTracer) setEndBookmarks() {
	if t.lastBookmarks != nil && t.txSpan.IsRecording() {
		t.txSpan.SetAttributes(attribute.StringSlice(bookmarksEndAttrKey, t.lastBookmarks()))
	}
}

func (t *ExplicitTransactionTracer) endTransactionSpan(err error) {
	t.latestResult.abandon()

	if t.isTransactionSpanEnded {
		return
	}

	t.isTransactionSpanEnded = true
	endSpan(t.txSpan, err)
}
