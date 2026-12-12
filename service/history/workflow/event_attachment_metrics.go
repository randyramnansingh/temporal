package workflow

import (
	"context"
)

type attachmentMetricsContextKey struct{}

// attachmentMetrics queues emissions by the snapshot or mutation returned from transaction close.
// One operation can prepare several writes, and each write consumes only its own emissions.
type attachmentMetrics struct {
	pending map[any]func()
}

// WithAttachmentMetrics scopes pending attachment observations to a History operation.
func WithAttachmentMetrics(ctx context.Context) context.Context {
	return context.WithValue(ctx, attachmentMetricsContextKey{}, &attachmentMetrics{})
}

func recordCommittedAttachmentMetrics(ctx context.Context, writes ...any) {
	scope, ok := ctx.Value(attachmentMetricsContextKey{}).(*attachmentMetrics)
	if !ok {
		return
	}
	for _, write := range writes {
		if emit, ok := scope.pending[write]; ok {
			delete(scope.pending, write)
			emit()
		}
	}
}
