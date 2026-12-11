package temporal

import (
	"context"
	"fmt"

	enumspb "go.temporal.io/api/enums/v1"
	sdkclient "go.temporal.io/sdk/client"
)

// Client starts + signals BackfillWorkflows.
type Client struct {
	c         sdkclient.Client
	taskQueue string
}

// Dial connects to a Temporal server.
func Dial(hostPort, namespace string) (sdkclient.Client, error) {
	if hostPort == "" {
		hostPort = "localhost:7233"
	}
	if namespace == "" {
		namespace = "default"
	}
	c, err := sdkclient.Dial(sdkclient.Options{HostPort: hostPort, Namespace: namespace})
	if err != nil {
		return nil, fmt.Errorf("temporal dial %s: %w", hostPort, err)
	}
	return c, nil
}

// NewClient wraps a Temporal client.
func NewClient(c sdkclient.Client, taskQueue string) *Client {
	if taskQueue == "" {
		taskQueue = TaskQueueDefault
	}
	return &Client{c: c, taskQueue: taskQueue}
}

// StartBackfill starts a BackfillWorkflow with a stable workflow ID. Duplicate
// starts for the same workflow ID are rejected.
func (t *Client) StartBackfill(ctx context.Context, in BackfillInput, workflowID string) (string, error) {
	opts := sdkclient.StartWorkflowOptions{
		ID:                    workflowID,
		TaskQueue:             t.taskQueue,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}
	run, err := t.c.ExecuteWorkflow(ctx, opts, BackfillWorkflowName, in)
	if err != nil {
		return "", fmt.Errorf("start workflow %s: %w", workflowID, err)
	}
	return run.GetRunID(), nil
}

func (t *Client) signal(ctx context.Context, workflowID, runID, signalName string) error {
	if runID == "" {
		runID = "" // latest run
	}
	if err := t.c.SignalWorkflow(ctx, workflowID, runID, signalName, nil); err != nil {
		return fmt.Errorf("signal %s workflow %s: %w", signalName, workflowID, err)
	}
	return nil
}

// SignalPause requests pause at the next batch boundary.
func (t *Client) SignalPause(ctx context.Context, workflowID, runID string) error {
	return t.signal(ctx, workflowID, runID, SignalPause)
}

// SignalResume resumes a paused run.
func (t *Client) SignalResume(ctx context.Context, workflowID, runID string) error {
	return t.signal(ctx, workflowID, runID, SignalResume)
}

// SignalCancel requests cancellation at the next batch boundary.
func (t *Client) SignalCancel(ctx context.Context, workflowID, runID string) error {
	return t.signal(ctx, workflowID, runID, SignalCancel)
}
