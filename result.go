package neo4j_tracing

import (
	"context"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"go.opentelemetry.io/otel/trace"
)

type resultTracerConfig struct {
	metrics       *metrics
	serverAddress string
	dbNamespace   string
}

// ResultTracerOption configures optional fields for the result tracer.
type ResultTracerOption func(*resultTracerConfig)

// WithResultMetrics sets the metrics recorder for the result tracer.
func WithResultMetrics(m *metrics) ResultTracerOption {
	return func(c *resultTracerConfig) {
		c.metrics = m
	}
}

// WithResultServerAddress sets the server address attribute for metrics.
func WithResultServerAddress(addr string) ResultTracerOption {
	return func(c *resultTracerConfig) {
		c.serverAddress = addr
	}
}

// WithResultDBNamespace sets the database namespace attribute for metrics.
func WithResultDBNamespace(ns string) ResultTracerOption {
	return func(c *resultTracerConfig) {
		c.dbNamespace = ns
	}
}

type ResultTracer struct {
	neo4j.Result

	ctx           context.Context
	tracer        trace.Tracer
	metrics       *metrics
	serverAddress string
	dbNamespace   string

	isSummaryRecorded bool
}

func NewResultTracer(ctx context.Context, result neo4j.Result, tracer trace.Tracer, opts ...ResultTracerOption) neo4j.Result {
	cfg := resultTracerConfig{}
	for _, o := range opts {
		o(&cfg)
	}

	return &ResultTracer{
		Result:        result,
		ctx:           ctx,
		tracer:        tracer,
		metrics:       cfg.metrics,
		serverAddress: cfg.serverAddress,
		dbNamespace:   cfg.dbNamespace,
	}
}

func (r *ResultTracer) NextRecord(ctx context.Context, record **neo4j.Record) bool {
	if r.Result.NextRecord(ctx, record) {
		return true
	}

	r.consumeAndRecordSummary(ctx)

	return false
}

func (r *ResultTracer) Next(ctx context.Context) bool {
	if r.Result.Next(ctx) {
		return true
	}

	r.consumeAndRecordSummary(ctx)

	return false
}

func (r *ResultTracer) Records(ctx context.Context) func(yield func(*neo4j.Record, error) bool) {
	records := r.Result.Records(ctx)

	return func(yield func(*neo4j.Record, error) bool) {
		isStoppedByCaller := false

		records(func(record *neo4j.Record, err error) bool {
			if yield(record, err) {
				return true
			}

			isStoppedByCaller = true

			return false
		})

		if !isStoppedByCaller {
			r.consumeAndRecordSummary(ctx)
		}
	}
}

func (r *ResultTracer) Collect(ctx context.Context) (records []*neo4j.Record, err error) {
	_, span := r.tracer.Start(r.ctx, spanName("Record.Collect"), trace.WithSpanKind(trace.SpanKindInternal))

	defer func() { endSpan(span, err) }()

	records, err = r.Result.Collect(ctx)
	if err == nil {
		r.consumeAndRecordSummary(ctx)
	}

	return records, err
}

func (r *ResultTracer) Single(ctx context.Context) (record *neo4j.Record, err error) {
	_, span := r.tracer.Start(r.ctx, spanName("Record.Single"), trace.WithSpanKind(trace.SpanKindInternal))

	defer func() { endSpan(span, err) }()

	record, err = r.Result.Single(ctx)
	if err == nil {
		r.consumeAndRecordSummary(ctx)
	}

	return record, err
}

func (r *ResultTracer) Consume(ctx context.Context) (summary neo4j.ResultSummary, err error) {
	_, span := r.tracer.Start(r.ctx, spanName("Record.Consume"), trace.WithSpanKind(trace.SpanKindInternal))

	defer func() { endSpan(span, err) }()

	summary, err = r.Result.Consume(ctx)
	if err == nil {
		r.recordSummary(ctx, summary)
	}

	return summary, err
}

func (r *ResultTracer) consumeAndRecordSummary(ctx context.Context) {
	if r.metrics == nil || r.isSummaryRecorded {
		return
	}

	summary, err := r.Result.Consume(ctx)
	if err != nil {
		// The caller sees the same failure through Result.Err().
		return
	}

	r.recordSummary(ctx, summary)
}

func (r *ResultTracer) recordSummary(ctx context.Context, summary neo4j.ResultSummary) {
	if r.isSummaryRecorded {
		return
	}

	r.isSummaryRecorded = true
	r.metrics.recordResultSummary(ctx, summary, r.dbNamespace, r.serverAddress)
}
