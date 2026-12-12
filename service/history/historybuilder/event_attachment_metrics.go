package historybuilder

import (
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/common/metrics"
)

// EmitAttachmentMetrics records one observation for each persisted fresh attachment event.
func EmitAttachmentMetrics(handler metrics.Handler, namespaceTag metrics.Tag, events []*historypb.HistoryEvent) {
	for _, event := range events {
		emitEventAttachmentMetrics(handler, namespaceTag, event)
	}
}

func emitEventAttachmentMetrics(handler metrics.Handler, namespaceTag metrics.Tag, event *historypb.HistoryEvent) {
	links := event.GetLinks()
	callbackCount := completionCallbackCount(event)

	eventTypeTag := metrics.EventTypeTag(enumspb.EventType_name[int32(event.GetEventType())])
	if len(links) > 0 {
		linkCounter := metrics.HistoryEventLinksAttached.With(handler)
		countByVariant := make(map[string]int64, len(links))
		for _, link := range links {
			countByVariant[linkVariant(link)]++
		}
		for variant, count := range countByVariant {
			linkCounter.Record(count, namespaceTag, eventTypeTag, metrics.Tag{Key: "link_variant", Value: variant})
		}
		metrics.HistoryEventLinksPerEvent.With(handler).Record(
			int64(len(links)),
			namespaceTag,
			eventTypeTag,
		)
	}
	if callbackCount > 0 {
		metrics.HistoryEventCompletionCallbacksAttached.With(handler).Record(
			int64(callbackCount),
			namespaceTag,
			eventTypeTag,
		)
	}
}

// linkVariant maps a link to a closed set of tag values. Keep in sync with the variants handled by
// common/links.validateFields.
func linkVariant(link *commonpb.Link) string {
	switch link.GetVariant().(type) {
	case *commonpb.Link_WorkflowEvent_:
		return "workflow_event"
	case *commonpb.Link_Callback_:
		return "callback"
	case *commonpb.Link_BatchJob_:
		return "batch_job"
	case *commonpb.Link_NexusOperation_:
		return "nexus_operation"
	case *commonpb.Link_Activity_:
		return "activity"
	case *commonpb.Link_Workflow_:
		return "workflow"
	default:
		return "unknown"
	}
}

// completionCallbackCount returns the number of completion callbacks on a start event.
func completionCallbackCount(event *historypb.HistoryEvent) int {
	return len(event.GetWorkflowExecutionStartedEventAttributes().GetCompletionCallbacks())
}
