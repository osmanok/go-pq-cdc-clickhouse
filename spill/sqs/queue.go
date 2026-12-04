// Package sqs is the Amazon SQS transport for go-pq-cdc-clickhouse's spill.
// It is a separate module so that the library does not depend on the AWS SDK.
//
// Credentials come only from the AWS default credential chain.
package sqs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/osmanok/go-pq-cdc-clickhouse/spill"
)

// SQS limits for one SendMessageBatch call.
const (
	maxBatchEntries = 10
	maxBatchBytes   = 1024 * 1024
)

// API is the part of the SQS client the queue uses.
type API interface {
	SendMessageBatch(context.Context, *awssqs.SendMessageBatchInput, ...func(*awssqs.Options)) (*awssqs.SendMessageBatchOutput, error)
	ReceiveMessage(context.Context, *awssqs.ReceiveMessageInput, ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error)
	DeleteMessage(context.Context, *awssqs.DeleteMessageInput, ...func(*awssqs.Options)) (*awssqs.DeleteMessageOutput, error)
	GetQueueAttributes(context.Context, *awssqs.GetQueueAttributesInput, ...func(*awssqs.Options)) (*awssqs.GetQueueAttributesOutput, error)
}

// Queue implements spill.Queue on a standard SQS queue.
type Queue struct {
	api API
	url string
}

// New loads the AWS default configuration, creates the client and checks the
// queue with Verify. optFns can set the region or other load options.
func New(ctx context.Context, queueURL string, optFns ...func(*config.LoadOptions) error) (*Queue, error) {
	awsCfg, err := config.LoadDefaultConfig(ctx, optFns...)
	if err != nil {
		return nil, fmt.Errorf("spill/sqs: load AWS config: %w", err)
	}
	q := NewWithAPI(awssqs.NewFromConfig(awsCfg), queueURL)
	if err := q.Verify(ctx); err != nil {
		return nil, err
	}
	return q, nil
}

// NewWithAPI creates a Queue on an existing client.
func NewWithAPI(api API, queueURL string) *Queue {
	return &Queue{api: api, url: queueURL}
}

// Verify refuses a queue the spill must not use: a FIFO queue, one without
// SSE-KMS encryption (the messages hold customer data), and one without a
// redrive policy (a poison message would otherwise be received forever).
func (q *Queue) Verify(ctx context.Context) error {
	out, err := q.api.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{
		QueueUrl:       aws.String(q.url),
		AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameAll},
	})
	if err != nil {
		return fmt.Errorf("spill/sqs: read queue attributes: %w", err)
	}
	a := out.Attributes
	var errs []error
	if a["FifoQueue"] == "true" {
		errs = append(errs, errors.New("FIFO queues are not supported; use a standard queue"))
	}
	if a["KmsMasterKeyId"] == "" {
		errs = append(errs, errors.New("the queue must be encrypted with SSE-KMS (KmsMasterKeyId)"))
	}
	if a["RedrivePolicy"] == "" {
		errs = append(errs, errors.New("the queue needs a RedrivePolicy with a dead-letter queue"))
	}
	if len(errs) > 0 {
		return fmt.Errorf("spill/sqs: unusable queue: %w", errors.Join(errs...))
	}
	return nil
}

// Send sends msgs in as few SendMessageBatch calls as the SQS limits allow.
// It returns nil only if every message was accepted. Errors carry entry ids
// and error codes, never message bodies.
func (q *Queue) Send(ctx context.Context, msgs []spill.OutMessage) error {
	for start := 0; start < len(msgs); {
		end, size := start, 0
		for end < len(msgs) && end-start < maxBatchEntries && (end == start || size+len(msgs[end].Body) <= maxBatchBytes) {
			size += len(msgs[end].Body)
			end++
		}
		entries := make([]types.SendMessageBatchRequestEntry, 0, end-start)
		for _, m := range msgs[start:end] {
			entries = append(entries, types.SendMessageBatchRequestEntry{Id: aws.String(m.ID), MessageBody: aws.String(string(m.Body))})
		}
		out, err := q.api.SendMessageBatch(ctx, &awssqs.SendMessageBatchInput{QueueUrl: aws.String(q.url), Entries: entries})
		if err != nil {
			return fmt.Errorf("spill/sqs: send: %w", err)
		}
		if len(out.Failed) > 0 {
			codes := make([]string, 0, len(out.Failed))
			for _, f := range out.Failed {
				codes = append(codes, aws.ToString(f.Id)+":"+aws.ToString(f.Code))
			}
			return fmt.Errorf("spill/sqs: %d of %d messages not accepted (%s)", len(out.Failed), len(entries), strings.Join(codes, ", "))
		}
		start = end
	}
	return nil
}

// Receive long-polls for up to max (at most 10) messages.
func (q *Queue) Receive(ctx context.Context, max int, wait, visibility time.Duration) ([]spill.InMessage, error) {
	out, err := q.api.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{
		QueueUrl:            aws.String(q.url),
		MaxNumberOfMessages: int32(min(max, maxBatchEntries)),
		WaitTimeSeconds:     int32(wait / time.Second),
		VisibilityTimeout:   int32(visibility / time.Second),
	})
	if err != nil {
		return nil, fmt.Errorf("spill/sqs: receive: %w", err)
	}
	msgs := make([]spill.InMessage, 0, len(out.Messages))
	for _, m := range out.Messages {
		msgs = append(msgs, spill.InMessage{
			MessageID:     aws.ToString(m.MessageId),
			ReceiptHandle: aws.ToString(m.ReceiptHandle),
			Body:          []byte(aws.ToString(m.Body)),
		})
	}
	return msgs, nil
}

// Delete removes a received message.
func (q *Queue) Delete(ctx context.Context, receiptHandle string) error {
	_, err := q.api.DeleteMessage(ctx, &awssqs.DeleteMessageInput{QueueUrl: aws.String(q.url), ReceiptHandle: aws.String(receiptHandle)})
	if err != nil {
		return fmt.Errorf("spill/sqs: delete: %w", err)
	}
	return nil
}

// Depth returns the approximate message counts.
func (q *Queue) Depth(ctx context.Context) (spill.Depth, error) {
	out, err := q.api.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{
		QueueUrl: aws.String(q.url),
		AttributeNames: []types.QueueAttributeName{
			types.QueueAttributeNameApproximateNumberOfMessages,
			types.QueueAttributeNameApproximateNumberOfMessagesNotVisible,
			types.QueueAttributeNameApproximateNumberOfMessagesDelayed,
		},
	})
	if err != nil {
		return spill.Depth{}, fmt.Errorf("spill/sqs: read queue depth: %w", err)
	}
	var d spill.Depth
	for name, dst := range map[string]*int64{
		"ApproximateNumberOfMessages":           &d.Visible,
		"ApproximateNumberOfMessagesNotVisible": &d.NotVisible,
		"ApproximateNumberOfMessagesDelayed":    &d.Delayed,
	} {
		if *dst, err = strconv.ParseInt(out.Attributes[name], 10, 64); err != nil {
			return spill.Depth{}, fmt.Errorf("spill/sqs: attribute %s is not a number", name)
		}
	}
	return d, nil
}
