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
	querySpan     trace.Span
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

// WithResultQuerySpan hands the query span to the result tracer, which ends it when the result is finished
// instead of when the query call returns.
func WithResultQuerySpan(span trace.Span) ResultTracerOption {
	return func(c *resultTracerConfig) {
		c.querySpan = span
	}
}

type ResultTracer struct {
	neo4j.Result

	ctx           context.Context
	tracer        trace.Tracer
	metrics       *metrics
	serverAddress string
	dbNamespace   string
	querySpan     trace.Span

	rowCount          int
	singleRecord      *neo4j.Record
	isFinished        bool
	isSummaryRecorded bool
}

func NewResultTracer(ctx context.Context, result neo4j.Result, tracer trace.Tracer, opts ...ResultTracerOption) *ResultTracer {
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
		querySpan:     cfg.querySpan,
	}
}

func (r *ResultTracer) NextRecord(ctx context.Context, record **neo4j.Record) bool {
	if r.Result.NextRecord(ctx, record) {
		r.rowCount++

		return true
	}

	r.finishExhaustedStream(ctx)

	return false
}

func (r *ResultTracer) Next(ctx context.Context) bool {
	if r.Result.Next(ctx) {
		r.rowCount++

		return true
	}

	r.finishExhaustedStream(ctx)

	return false
}

// Record keeps returning the record of a Single call, which the driver does until the next read,
// even though finishing the span consumes the result.
func (r *ResultTracer) Record() *neo4j.Record {
	if r.singleRecord != nil {
		return r.singleRecord
	}

	return r.Result.Record()
}

func (r *ResultTracer) Records(ctx context.Context) func(yield func(*neo4j.Record, error) bool) {
	records := r.Result.Records(ctx)

	return func(yield func(*neo4j.Record, error) bool) {
		isStoppedByCaller := false

		records(func(record *neo4j.Record, err error) bool {
			if err != nil {
				r.endQuerySpan(nil, err)
			} else if record != nil {
				r.rowCount++
			}

			if yield(record, err) {
				return true
			}

			isStoppedByCaller = true

			return false
		})

		if !isStoppedByCaller {
			r.finishExhaustedStream(ctx)
		}
	}
}

func (r *ResultTracer) Collect(ctx context.Context) ([]*neo4j.Record, error) {
	_, span := r.tracer.Start(r.ctx, spanName("Record.Collect"), trace.WithSpanKind(trace.SpanKindInternal))

	records, err := r.Result.Collect(ctx)

	endSpan(span, err)

	if err != nil {
		r.endQuerySpan(nil, err)

		return records, err
	}

	r.rowCount += len(records)
	r.finishExhaustedStream(ctx)

	return records, nil
}

func (r *ResultTracer) Single(ctx context.Context) (*neo4j.Record, error) {
	_, span := r.tracer.Start(r.ctx, spanName("Record.Single"), trace.WithSpanKind(trace.SpanKindInternal))

	record, err := r.Result.Single(ctx)

	endSpan(span, err)

	if err != nil {
		r.endQuerySpan(nil, err)

		return record, err
	}

	r.rowCount++
	r.finishExhaustedStream(ctx)
	r.singleRecord = record

	return record, nil
}

func (r *ResultTracer) Consume(ctx context.Context) (neo4j.ResultSummary, error) {
	_, span := r.tracer.Start(r.ctx, spanName("Record.Consume"), trace.WithSpanKind(trace.SpanKindInternal))

	summary, err := r.Result.Consume(ctx)

	endSpan(span, err)

	if err != nil {
		r.endQuerySpan(nil, err)

		return summary, err
	}

	r.singleRecord = nil
	r.finishWithSummary(ctx, summary)

	return summary, nil
}

func (r *ResultTracer) finishExhaustedStream(ctx context.Context) {
	if r.isFinished {
		return
	}

	r.singleRecord = nil

	if err := r.Err(); err != nil {
		r.endQuerySpan(nil, err)

		return
	}

	if r.metrics == nil && !r.isQuerySpanRecording() {
		r.endQuerySpan(nil, nil)

		return
	}

	summary, err := r.Result.Consume(ctx)
	if err != nil {
		r.endQuerySpan(nil, err)

		return
	}

	r.finishWithSummary(ctx, summary)
}

func (r *ResultTracer) finishWithSummary(ctx context.Context, summary neo4j.ResultSummary) {
	if !r.isSummaryRecorded {
		r.isSummaryRecorded = true
		r.metrics.recordResultSummary(ctx, summary, r.dbNamespace, r.serverAddress)
	}

	r.endQuerySpan(summary, nil)
}
