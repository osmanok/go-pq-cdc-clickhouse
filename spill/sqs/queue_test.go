package sqs

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/osmanok/go-pq-cdc-clickhouse/spill"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testURL = "https://sqs.eu-west-1.amazonaws.com/123456789012/cdc-spill"

type fakeAPI struct {
	sends    []*awssqs.SendMessageBatchInput
	failed   []types.BatchResultErrorEntry
	sendErr  error
	receive  *awssqs.ReceiveMessageInput
	deleted  []string
	attrs    map[string]string
	attrsErr error
}

func (f *fakeAPI) SendMessageBatch(_ context.Context, in *awssqs.SendMessageBatchInput, _ ...func(*awssqs.Options)) (*awssqs.SendMessageBatchOutput, error) {
	f.sends = append(f.sends, in)
	if f.sendErr != nil {
		return nil, f.sendErr
	}
	return &awssqs.SendMessageBatchOutput{Failed: f.failed}, nil
}

func (f *fakeAPI) ReceiveMessage(_ context.Context, in *awssqs.ReceiveMessageInput, _ ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error) {
	f.receive = in
	return &awssqs.ReceiveMessageOutput{Messages: []types.Message{
		{MessageId: aws.String("id-1"), ReceiptHandle: aws.String("rh-1"), Body: aws.String(`{"v":1}`)},
	}}, nil
}

func (f *fakeAPI) DeleteMessage(_ context.Context, in *awssqs.DeleteMessageInput, _ ...func(*awssqs.Options)) (*awssqs.DeleteMessageOutput, error) {
	f.deleted = append(f.deleted, aws.ToString(in.ReceiptHandle))
	return &awssqs.DeleteMessageOutput{}, nil
}

func (f *fakeAPI) GetQueueAttributes(_ context.Context, _ *awssqs.GetQueueAttributesInput, _ ...func(*awssqs.Options)) (*awssqs.GetQueueAttributesOutput, error) {
	if f.attrsErr != nil {
		return nil, f.attrsErr
	}
	return &awssqs.GetQueueAttributesOutput{Attributes: f.attrs}, nil
}

func msgs(n, size int) []spill.OutMessage {
	out := make([]spill.OutMessage, n)
	for i := range out {
		out[i] = spill.OutMessage{ID: string(rune('a' + i%26)), Body: bytes.Repeat([]byte("x"), size)}
	}
	return out
}

func TestSend_GroupsByCountAndSize(t *testing.T) {
	f := &fakeAPI{}
	q := NewWithAPI(f, testURL)

	require.NoError(t, q.Send(context.Background(), msgs(25, 10)))
	require.Len(t, f.sends, 3, "at most 10 entries per call")
	assert.Len(t, f.sends[0].Entries, 10)
	assert.Len(t, f.sends[2].Entries, 5)
	assert.Equal(t, testURL, aws.ToString(f.sends[0].QueueUrl))

	f.sends = nil
	require.NoError(t, q.Send(context.Background(), msgs(4, 300*1024)))
	require.Len(t, f.sends, 2, "at most 1 MiB per call")
	assert.Len(t, f.sends[0].Entries, 3)
	assert.Len(t, f.sends[1].Entries, 1)
}

func TestSend_PartialFailureIsAnErrorWithoutPayload(t *testing.T) {
	f := &fakeAPI{failed: []types.BatchResultErrorEntry{{Id: aws.String("a"), Code: aws.String("InternalError"), SenderFault: false}}}
	q := NewWithAPI(f, testURL)
	body := []spill.OutMessage{{ID: "a", Body: []byte("card=4111111111111111")}}

	err := q.Send(context.Background(), body)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "InternalError")
	assert.NotContains(t, err.Error(), "4111111111111111")

	f.failed = nil
	f.sendErr = errors.New("throttled")
	assert.Error(t, q.Send(context.Background(), body))
}

func TestReceive_MapsParametersAndMessages(t *testing.T) {
	f := &fakeAPI{}
	q := NewWithAPI(f, testURL)
	got, err := q.Receive(context.Background(), 25, 20*time.Second, 5*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, int32(10), f.receive.MaxNumberOfMessages, "capped at the SQS limit")
	assert.Equal(t, int32(20), f.receive.WaitTimeSeconds)
	assert.Equal(t, int32(300), f.receive.VisibilityTimeout)
	require.Len(t, got, 1)
	assert.Equal(t, spill.InMessage{MessageID: "id-1", ReceiptHandle: "rh-1", Body: []byte(`{"v":1}`)}, got[0])

	require.NoError(t, q.Delete(context.Background(), "rh-1"))
	assert.Equal(t, []string{"rh-1"}, f.deleted)
}

func TestDepth(t *testing.T) {
	f := &fakeAPI{attrs: map[string]string{
		"ApproximateNumberOfMessages":           "3",
		"ApproximateNumberOfMessagesNotVisible": "2",
		"ApproximateNumberOfMessagesDelayed":    "1",
	}}
	d, err := NewWithAPI(f, testURL).Depth(context.Background())
	require.NoError(t, err)
	assert.Equal(t, spill.Depth{Visible: 3, NotVisible: 2, Delayed: 1}, d)

	f.attrs["ApproximateNumberOfMessages"] = "x"
	_, err = NewWithAPI(f, testURL).Depth(context.Background())
	assert.Error(t, err)
}

func TestVerify(t *testing.T) {
	good := map[string]string{"KmsMasterKeyId": "alias/cdc-spill", "RedrivePolicy": `{"maxReceiveCount":"10"}`}
	tests := map[string]struct {
		attrs   map[string]string
		wantErr string
	}{
		"ok":               {good, ""},
		"FIFO queue":       {map[string]string{"KmsMasterKeyId": "k", "RedrivePolicy": "{}", "FifoQueue": "true"}, "FIFO"},
		"no SSE-KMS":       {map[string]string{"RedrivePolicy": "{}", "SqsManagedSseEnabled": "true"}, "SSE-KMS"},
		"no redrive":       {map[string]string{"KmsMasterKeyId": "k"}, "RedrivePolicy"},
		"attributes error": {nil, "denied"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := &fakeAPI{attrs: tt.attrs}
			if tt.attrs == nil {
				f.attrsErr = errors.New("access denied")
			}
			err := NewWithAPI(f, testURL).Verify(context.Background())
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

var _ spill.Queue = (*Queue)(nil)
