package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/google/uuid"
	"github.com/sindhoora-17/taskforge/internal/job"
)

const (
	DefaultStream           = "taskforge:jobs"
	DefaultConsumerGroup    = "taskforge-workers"
	DefaultRetrySet         = "taskforge:retries"
	DefaultDeadLetterStream = "taskforge:dead-letter"
)

var ErrNoMessage = errors.New("no message available")

type Message struct {
	ID             string          `json:"message_id"`
	JobID          string          `json:"job_id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	MaxAttempts    int             `json:"max_attempts"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	Consumer       string          `json:"-"`
	Recovered      bool            `json:"-"`
}

type retryEntry struct {
	JobID          string `json:"job_id"`
	Type           string `json:"type"`
	Payload        string `json:"payload"`
	MaxAttempts    int    `json:"max_attempts"`
	TimeoutSeconds int    `json:"timeout_seconds"`
}

type RedisQueue struct {
	client           *redis.Client
	stream           string
	group            string
	retrySet         string
	deadLetterStream string
	readBlock time.Duration
}

func NewRedisQueue(address string) *RedisQueue {
	return newRedisQueue(&redis.Options{Addr: address}, 5*time.Second)
}

// OpenRedisQueue supports managed Redis URLs, without logging credentials.
func OpenRedisQueue(address string, demo bool) (*RedisQueue,error) {
 options:= &redis.Options{Addr:address}
 if strings.Contains(address, "://") {
  parsed,err:=redis.ParseURL(address); if err!=nil{return nil,errors.New("invalid Redis connection URL")}; options=parsed
 }
 if demo && options.TLSConfig==nil{return nil,errors.New("hosted demo requires rediss TLS")}
 block:=5*time.Second
 if demo {options.PoolSize=4;options.MinIdleConns=0;options.Protocol=2;block=-1}
 return newRedisQueue(options,block),nil
}

func newRedisQueue(options *redis.Options, block time.Duration) *RedisQueue {
 client := redis.NewClient(options)

	return &RedisQueue{
		client:           client,
		readBlock: block,
		stream:           DefaultStream,
		group:            DefaultConsumerGroup,
		retrySet:         DefaultRetrySet,
		deadLetterStream: DefaultDeadLetterStream,
	}
}

func (q *RedisQueue) Ping(ctx context.Context) error {
	return q.client.Ping(ctx).Err()
}

func (q *RedisQueue) CreateConsumerGroup(ctx context.Context) error {
	err := q.client.XGroupCreateMkStream(
		ctx,
		q.stream,
		q.group,
		"0",
	).Err()

	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}

	return nil
}

func (q *RedisQueue) Enqueue(
	ctx context.Context,
	newJob job.Job,
) (string, error) {
	messageID, err := q.client.XAdd(ctx, &redis.XAddArgs{
		Stream: q.stream,
		Values: map[string]any{
			"job_id":          newJob.ID,
			"type":            newJob.Type,
			"payload":         string(newJob.Payload),
			"max_attempts":    newJob.MaxAttempts,
			"timeout_seconds": newJob.TimeoutSeconds,
		},
	}).Result()

	if err != nil {
		return "", err
	}

	return messageID, nil
}

func (q *RedisQueue) Read(
	ctx context.Context,
	consumerName string,
) (Message, error) {
	streams, err := q.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    q.group,
		Consumer: consumerName,
		Streams:  []string{q.stream, ">"},
		Count:    1,
		Block:    q.readBlock,
	}).Result()

	if errors.Is(err, redis.Nil) {
		return Message{}, ErrNoMessage
	}

	if err != nil {
		return Message{}, err
	}

	if len(streams) == 0 || len(streams[0].Messages) == 0 {
		return Message{}, ErrNoMessage
	}

	raw := streams[0].Messages[0]
	message, err := parseStreamMessage(raw)
	if err != nil {
		if quarantineErr := q.quarantine(ctx, consumerName, raw.ID, err.Error()); quarantineErr != nil {
			return Message{}, quarantineErr
		}
		return Message{}, ErrNoMessage
	}
	message.Consumer = consumerName
	return message, nil
}

func (q *RedisQueue) ClaimStale(
	ctx context.Context,
	consumerName string,
	minIdle time.Duration,
	start string,
	count int64,
) ([]Message, string, error) {
	streamMessages, nextStart, err := q.client.XAutoClaim(
		ctx,
		&redis.XAutoClaimArgs{
			Stream:   q.stream,
			Group:    q.group,
			Consumer: consumerName,
			MinIdle:  minIdle,
			Start:    start,
			Count:    count,
		},
	).Result()

	if errors.Is(err, redis.Nil) {
		return nil, "0-0", nil
	}

	if err != nil {
		return nil, start, err
	}

	messages := make([]Message, 0, len(streamMessages))

	for _, streamMessage := range streamMessages {
		message, err := parseStreamMessage(streamMessage)
		if err != nil {
			if quarantineErr := q.quarantine(ctx, consumerName, streamMessage.ID, err.Error()); quarantineErr != nil {
				return messages, nextStart, quarantineErr
			}
			continue
		}
		message.Consumer = consumerName

		message.Recovered = true
		messages = append(messages, message)
	}

	return messages, nextStart, nil
}

var acknowledgeOwnedScript = redis.NewScript(`
	local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
	if #pending == 0 then return 0 end
	if pending[1][2] ~= ARGV[2] then return -1 end
	return redis.call('XACK', KEYS[1], ARGV[1], ARGV[3])
`)

func (q *RedisQueue) Acknowledge(ctx context.Context, messageID, consumer string) error {
	count, err := acknowledgeOwnedScript.Run(ctx, q.client, []string{q.stream},
		q.group, consumer, messageID).Int64()
	if err != nil { return err }
	if count < 0 { return ErrPendingOwnershipLost }
	return nil
}

// Quarantine only messages still owned by this consumer. Do not copy raw payloads
// into diagnostic records, since they may contain sensitive data.
var quarantineScript = redis.NewScript(`
	local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
	if #pending == 0 then return 0 end
	if pending[1][2] ~= ARGV[2] then return -1 end
	redis.call('XADD', KEYS[2], '*', 'original_message_id', ARGV[3], 'reason', ARGV[4])
	return redis.call('XACK', KEYS[1], ARGV[1], ARGV[3])
`)

func (q *RedisQueue) quarantine(ctx context.Context, consumer, messageID, reason string) error {
	count, err := quarantineScript.Run(ctx, q.client, []string{q.stream, q.stream+":quarantine"},
		q.group, consumer, messageID, reason).Int64()
	if err != nil { return err }
	if count < 0 { return ErrPendingOwnershipLost }
	return nil
}

// ErrPendingOwnershipLost means the message is gone or belongs to another consumer.
var ErrPendingOwnershipLost = errors.New("pending message ownership lost")

// Check ownership and refresh in one Redis operation. XCLAIM alone would
// transfer ownership back to a stale consumer.
var refreshPendingScript = redis.NewScript(`
	local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
	if #pending == 0 or pending[1][2] ~= ARGV[2] then
		return 0
	end
	local ids = redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[3], 'JUSTID')
	return #ids
`)

func (q *RedisQueue) RefreshPending(
	ctx context.Context,
	consumerName string,
	messageID string,
) error {
	count, err := refreshPendingScript.Run(
		ctx,
		q.client,
		[]string{q.stream},
		q.group,
		consumerName,
		messageID,
	).Int64()
	if err != nil {
		return fmt.Errorf("refresh pending message: %w", err)
	}
	if count == 0 {
		return ErrPendingOwnershipLost
	}
	return nil
}

func (q *RedisQueue) ScheduleRetry(
	ctx context.Context,
	message Message,
	nextAttemptAt time.Time,
) error {
	entry := retryEntry{
		JobID:          message.JobID,
		Type:           message.Type,
		Payload:        string(message.Payload),
		MaxAttempts:    message.MaxAttempts,
		TimeoutSeconds: message.TimeoutSeconds,
	}

	encodedEntry, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("encode retry entry: %w", err)
	}

	_, err = q.client.TxPipelined(
		ctx,
		func(pipe redis.Pipeliner) error {
			pipe.ZAdd(ctx, q.retrySet, redis.Z{
				Score:  float64(nextAttemptAt.UnixMilli()),
				Member: string(encodedEntry),
			})

			pipe.XAck(
				ctx,
				q.stream,
				q.group,
				message.ID,
			)

			return nil
		},
	)

	if err != nil {
		return fmt.Errorf("schedule retry: %w", err)
	}

	return nil
}

func (q *RedisQueue) MoveToDeadLetter(
	ctx context.Context,
	message Message,
	attempts int,
	lastError string,
) error {
	_, err := q.client.TxPipelined(
		ctx,
		func(pipe redis.Pipeliner) error {
			pipe.XAdd(ctx, &redis.XAddArgs{
				Stream: q.deadLetterStream,
				Values: map[string]any{
					"job_id":              message.JobID,
					"type":                message.Type,
					"payload":             string(message.Payload),
					"attempts":            attempts,
					"max_attempts":        message.MaxAttempts,
					"timeout_seconds":     message.TimeoutSeconds,
					"last_error":          lastError,
					"failed_at":           time.Now().UTC().Format(time.RFC3339Nano),
					"original_message_id": message.ID,
				},
			})

			pipe.XAck(
				ctx,
				q.stream,
				q.group,
				message.ID,
			)

			return nil
		},
	)
	if err != nil {
		return fmt.Errorf("move job to dead-letter queue: %w", err)
	}

	return nil
}

var promoteRetriesScript = redis.NewScript(`
	local entries = redis.call(
		'ZRANGEBYSCORE',
		KEYS[1],
		'-inf',
		ARGV[1],
		'LIMIT',
		0,
		ARGV[2]
	)

	for _, entry in ipairs(entries) do
		local job = cjson.decode(entry)

		redis.call(
			'XADD',
			KEYS[2],
			'*',
			'job_id', job.job_id,
			'type', job.type,
			'payload', job.payload,
			'max_attempts', tostring(job.max_attempts),
			'timeout_seconds', tostring(job.timeout_seconds or 30)
		)

		redis.call('ZREM', KEYS[1], entry)
	end

	return #entries
`)

func (q *RedisQueue) PromoteDueRetries(
	ctx context.Context,
	now time.Time,
	limit int,
) (int64, error) {
	count, err := promoteRetriesScript.Run(
		ctx,
		q.client,
		[]string{q.retrySet, q.stream},
		now.UnixMilli(),
		limit,
	).Int64()

	if err != nil {
		return 0, fmt.Errorf("promote due retries: %w", err)
	}

	return count, nil
}

func (q *RedisQueue) Close() error {
	return q.client.Close()
}

func parseStreamMessage(
	streamMessage redis.XMessage,
) (Message, error) {
	jobID, err := readStringField(
		streamMessage.Values,
		"job_id",
	)
	if err != nil {
		return Message{}, err
	}

	if _, err := uuid.Parse(jobID); err != nil {
		return Message{}, errors.New("invalid job_id")
	}

	jobType, err := readStringField(
		streamMessage.Values,
		"type",
	)
	if err != nil {
		return Message{}, err
	}

	payload, err := readStringField(
		streamMessage.Values,
		"payload",
	)
	if err != nil {
		return Message{}, err
	}

	if !json.Valid([]byte(payload)) {
		return Message{}, errors.New(
			"message contains invalid JSON payload",
		)
	}

	maxAttemptsValue, err := readStringField(
		streamMessage.Values,
		"max_attempts",
	)
	if err != nil {
		return Message{}, err
	}

	maxAttempts, err := strconv.Atoi(maxAttemptsValue)
	if err != nil || maxAttempts < 1 || maxAttempts > 10 {
		return Message{}, errors.New("invalid max_attempts value")
	}

	timeoutSeconds := 30

	if _, exists := streamMessage.Values["timeout_seconds"]; exists {
		timeoutSecondsValue, err := readStringField(
			streamMessage.Values,
			"timeout_seconds",
		)
		if err != nil {
			return Message{}, err
		}

		timeoutSeconds, err = strconv.Atoi(timeoutSecondsValue)
		if err != nil {
			return Message{}, fmt.Errorf(
				"invalid timeout_seconds value: %w",
				err,
			)
		}

		if timeoutSeconds < 1 || timeoutSeconds > 3600 {
			return Message{}, fmt.Errorf(
				"invalid timeout_seconds value %d",
				timeoutSeconds,
			)
		}
	}

	return Message{
		ID:             streamMessage.ID,
		JobID:          jobID,
		Type:           jobType,
		Payload:        json.RawMessage(payload),
		MaxAttempts:    maxAttempts,
		TimeoutSeconds: timeoutSeconds,
	}, nil
}

func readStringField(
	values map[string]any,
	field string,
) (string, error) {
	value, exists := values[field]
	if !exists {
		return "", fmt.Errorf("message is missing field %q", field)
	}

	switch typedValue := value.(type) {
	case string:
		return typedValue, nil
	case []byte:
		return string(typedValue), nil
	default:
		return fmt.Sprint(typedValue), nil
	}
}

// publishEventScript deduplicates a delivery after an ambiguous network result
// or a crash between Redis publication and the PostgreSQL commit.
var publishEventScript = redis.NewScript(`
	if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then
		return 0
	end
	redis.call('XADD', KEYS[2], '*', unpack(ARGV, 2))
	redis.call('HSET', KEYS[1], ARGV[1], '1')
	return 1
`)

func (q *RedisQueue) PublishEvent(ctx context.Context, event job.OutboxEvent) error {
	j := event.Job
	stream := q.stream
	args := []any{strconv.FormatInt(event.ID, 10),
		"job_id", j.ID, "type", j.Type, "payload", string(j.Payload),
		"max_attempts", j.MaxAttempts, "timeout_seconds", j.TimeoutSeconds,
		"outbox_event_id", event.ID,
	}
	switch event.Type {
	case "enqueue", "retry":
	case "dead_letter":
		stream = q.deadLetterStream
		args = append(args, "attempts", event.Attempt, "last_error", event.Error,
			"failed_at", j.UpdatedAt.UTC().Format(time.RFC3339Nano),
			"original_message_id", event.OriginalMessageID)
	default:
		return fmt.Errorf("unknown outbox event type %q", event.Type)
	}
	_, err := publishEventScript.Run(ctx, q.client,
		[]string{q.stream + ":published-events", stream}, args...).Int64()
	return err
}
