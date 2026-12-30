package reddb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const HelperSpecVersion = "1.0"

type Querier interface {
	Query(ctx context.Context, sql string, params ...any) ([]byte, error)
}

type Helpers struct{ q Querier }

func NewHelpers(q Querier) *Helpers { return &Helpers{q: q} }

func (h *Helpers) Documents() *DocumentClient { return &DocumentClient{q: h.q} }

func (h *Helpers) KV() *KVClient { return &KVClient{q: h.q, Collection: "kv_default"} }

func (h *Helpers) KVScope(collection string) (*KVClient, error) {
	if err := assertIdentifier(collection, "KV collection"); err != nil {
		return nil, err
	}
	return &KVClient{q: h.q, Collection: collection}, nil
}

func (h *Helpers) Queue() *QueueClient { return &QueueClient{q: h.q} }

func (h *Helpers) Queues() *QueueClient { return h.Queue() }

func (h *Helpers) QueueScope(name string) (*ScopedQueueClient, error) {
	return h.Queue().Scope(name)
}

func (h *Helpers) Secrets(collection string) (*SecretsClient, error) {
	if !vaultIdentifierPattern.MatchString(collection) {
		return nil, NewError(CodeInvalidArgument, "invalid vault collection")
	}
	return &SecretsClient{q: h.q, Collection: collection}, nil
}

func (h *Helpers) Vault(collection string) (*SecretsClient, error) {
	return h.Secrets(collection)
}

func (h *Helpers) Tx() *TxClient { return &TxClient{q: h.q} }

type InsertResult struct {
	Affected uint64         `json:"affected"`
	RID      string         `json:"rid"`
	Item     map[string]any `json:"item,omitempty"`
}

type DeleteResult struct {
	Affected uint64 `json:"affected"`
	Deleted  bool   `json:"deleted"`
}

type ExistsResult struct {
	Exists bool `json:"exists"`
}

type ListResult struct {
	Items      []map[string]any `json:"items"`
	NextCursor string           `json:"next_cursor,omitempty"`
}

type QueuePushResult struct {
	Affected uint64 `json:"affected"`
	RID      string `json:"rid,omitempty"`
}

type QueueMessage struct {
	MessageID     string
	DeliveryID    string
	Payload       any
	Consumer      string
	DeliveryCount uint64
	Raw           map[string]any
}

type SecretsClient struct {
	q          Querier
	Collection string
}

var vaultIdentifierPattern = regexp.MustCompile(`^[A-Za-z0-9_.]+$`)

func (v *SecretsClient) Put(ctx context.Context, key string, value any) error {
	path, err := v.path(key)
	if err != nil {
		return err
	}
	literal, err := kvValueLiteral(value)
	if err != nil {
		return err
	}
	_, err = v.q.Query(ctx, "VAULT PUT "+path+" = "+literal)
	return err
}

func (v *SecretsClient) Get(ctx context.Context, key string) (map[string]any, error) {
	return v.read(ctx, "GET", key)
}

func (v *SecretsClient) Reveal(ctx context.Context, key string) (map[string]any, error) {
	return v.read(ctx, "REVEAL", key)
}

func (v *SecretsClient) read(ctx context.Context, verb, key string) (map[string]any, error) {
	path, err := v.path(key)
	if err != nil {
		return nil, err
	}
	body, err := v.q.Query(ctx, "VAULT "+verb+" "+path)
	if err != nil {
		return nil, err
	}
	row, _, err := firstRow(body)
	if err != nil {
		return nil, err
	}
	if len(row) == 0 {
		return nil, nil
	}
	return row, nil
}

func (v *SecretsClient) path(key string) (string, error) {
	if !vaultIdentifierPattern.MatchString(key) {
		return "", NewError(CodeInvalidArgument, "invalid vault key")
	}
	return v.Collection + "." + key, nil
}

type DocumentClient struct{ q Querier }

func (d *DocumentClient) Insert(ctx context.Context, collection string, document map[string]any) (*InsertResult, error) {
	if document == nil {
		return nil, NewError(CodeInvalidArgument, "documents.insert document must be an object")
	}
	if err := d.ensureCollection(ctx, collection); err != nil {
		return nil, err
	}
	jsonLit, err := jsonInlineLiteral(document)
	if err != nil {
		return nil, err
	}
	sql := fmt.Sprintf("INSERT INTO %s DOCUMENT VALUES (%s) RETURNING *",
		sqlIdentifierPath(collection), jsonLit)
	body, err := d.q.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	row, affected, err := firstRow(body)
	if err != nil {
		return nil, err
	}
	if row == nil || row["rid"] == nil {
		return nil, NewError(CodeInvalidResponse, "documents.insert expected one returned item with rid")
	}
	rid, _ := ridString(row["rid"])
	if affected == 0 {
		affected = 1
	}
	return &InsertResult{Affected: affected, RID: rid, Item: row}, nil
}

func (d *DocumentClient) Get(ctx context.Context, collection, rid string) (map[string]any, error) {
	sql := fmt.Sprintf("SELECT * FROM %s WHERE rid = $1 LIMIT 1", sqlIdentifierPath(collection))
	body, err := d.q.Query(ctx, sql, rid)
	if err != nil {
		return nil, err
	}
	row, _, err := firstRow(body)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, NewError(CodeNotFound, fmt.Sprintf("document %q was not found", rid))
	}
	return row, nil
}

type ListOptions struct {
	Limit   int
	OrderBy string
	Filter  string
}

func (d *DocumentClient) List(ctx context.Context, collection string, opts ListOptions) (*ListResult, error) {
	limit, err := normalizeLimit(opts.Limit)
	if err != nil {
		return nil, err
	}
	order := opts.OrderBy
	if order == "" {
		order = "rid ASC"
	}
	where := ""
	if opts.Filter != "" {
		where = " WHERE " + opts.Filter
	}
	sql := fmt.Sprintf("SELECT * FROM %s%s ORDER BY %s LIMIT %d",
		sqlIdentifierPath(collection), where, order, limit)
	body, err := d.q.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	rows, err := allRows(body)
	if err != nil {
		return nil, err
	}
	return &ListResult{Items: rows}, nil
}

func (d *DocumentClient) Patch(ctx context.Context, collection, rid string, patch map[string]any) (map[string]any, error) {
	if patch == nil {
		return nil, NewError(CodeInvalidArgument, "documents.patch patch must be an object")
	}
	if len(patch) == 0 {
		return nil, NewError(CodeInvalidArgument, "documents.patch patch must be a non-empty object")
	}
	parts := make([]string, 0, len(patch))
	for field, value := range patch {
		if strings.Contains(field, "/") {
			return nil, NewError(CodeInvalidArgument,
				"documents.patch currently accepts top-level document fields")
		}
		lit, err := valueLiteral(value)
		if err != nil {
			return nil, err
		}
		parts = append(parts, fmt.Sprintf("%s = %s", sqlIdentifier(field), lit))
	}
	sql := fmt.Sprintf("UPDATE %s SET %s WHERE rid = $1 RETURNING *",
		sqlIdentifierPath(collection), strings.Join(parts, ", "))
	body, err := d.q.Query(ctx, sql, rid)
	if err != nil {
		return nil, err
	}
	row, _, err := firstRow(body)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, NewError(CodeNotFound, fmt.Sprintf("document %q was not found", rid))
	}
	return row, nil
}

func (d *DocumentClient) Delete(ctx context.Context, collection, rid string) (*DeleteResult, error) {
	sql := fmt.Sprintf("DELETE FROM %s WHERE rid = $1", sqlIdentifierPath(collection))
	body, err := d.q.Query(ctx, sql, rid)
	if err != nil {
		return nil, err
	}
	n, err := affectedFromBody(body)
	if err != nil {
		return nil, err
	}
	return &DeleteResult{Affected: n, Deleted: n > 0}, nil
}

func (d *DocumentClient) ensureCollection(ctx context.Context, collection string) error {
	sql := fmt.Sprintf("CREATE DOCUMENT %s", sqlIdentifierPath(collection))
	_, err := d.q.Query(ctx, sql)
	if err == nil {
		return nil
	}
	if strings.Contains(err.Error(), "already exists") {
		return nil
	}
	return err
}

type KVClient struct {
	q          Querier
	Collection string
}

type SetOptions struct {
	Collection string
	Tags       []string
	ExpireMs   int64
}

func (k *KVClient) Set(ctx context.Context, key string, value any, opts ...SetOptions) error {
	return k.Put(ctx, key, value, opts...)
}

func (k *KVClient) Put(ctx context.Context, key string, value any, opts ...SetOptions) error {
	opt := SetOptions{}
	if len(opts) > 0 {
		opt = opts[0]
	}
	collection := opt.Collection
	if collection == "" {
		collection = k.Collection
	}
	lit, err := kvValueLiteral(value)
	if err != nil {
		return err
	}
	expire := ""
	if opt.ExpireMs > 0 {
		expire = fmt.Sprintf(" EXPIRE %d ms", opt.ExpireMs)
	}
	tagClause := ""
	if len(opt.Tags) > 0 {
		parts := make([]string, len(opt.Tags))
		for i, t := range opt.Tags {
			parts[i] = kvTagLiteral(t)
		}
		tagClause = " TAGS [" + strings.Join(parts, ", ") + "]"
	}
	path, err := KVPath(collection, key)
	if err != nil {
		return err
	}
	sql := fmt.Sprintf("KV PUT %s = %s%s%s", path, lit, expire, tagClause)
	_, err = k.q.Query(ctx, sql)
	return err
}

func (k *KVClient) Get(ctx context.Context, key string, collection ...string) (any, error) {
	coll := k.Collection
	if len(collection) > 0 && collection[0] != "" {
		coll = collection[0]
	}
	path, err := KVPath(coll, key)
	if err != nil {
		return nil, err
	}
	body, err := k.q.Query(ctx, "KV GET "+path)
	if err != nil {
		return nil, err
	}
	row, _, err := firstRow(body)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, nil
	}
	return row["value"], nil
}

func (k *KVClient) Exists(ctx context.Context, key string, collection ...string) (*ExistsResult, error) {
	val, err := k.Get(ctx, key, collection...)
	if err != nil {
		return nil, err
	}
	return &ExistsResult{Exists: val != nil}, nil
}

func (k *KVClient) Delete(ctx context.Context, key string, collection ...string) (*DeleteResult, error) {
	coll := k.Collection
	if len(collection) > 0 && collection[0] != "" {
		coll = collection[0]
	}
	path, err := KVPath(coll, key)
	if err != nil {
		return nil, err
	}
	body, err := k.q.Query(ctx, "KV DELETE "+path)
	if err != nil {
		return nil, err
	}
	n, err := affectedFromBody(body)
	if err != nil {
		return nil, err
	}
	return &DeleteResult{Affected: n, Deleted: n > 0}, nil
}

type KVListOptions struct {
	Collection string
	Limit      int
	Prefix     string
}

func (k *KVClient) List(ctx context.Context, opts KVListOptions) (*ListResult, error) {
	coll := opts.Collection
	if coll == "" {
		coll = k.Collection
	}
	limit, err := normalizeLimit(opts.Limit)
	if err != nil {
		return nil, err
	}
	sql := fmt.Sprintf("SELECT key, value FROM %s ORDER BY key ASC LIMIT %d",
		sqlIdentifier(coll), limit)
	body, err := k.q.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	rows, err := allRows(body)
	if err != nil {
		return nil, err
	}
	if opts.Prefix != "" {
		filtered := rows[:0]
		for _, r := range rows {
			key, _ := r["key"].(string)
			if strings.HasPrefix(key, opts.Prefix) {
				filtered = append(filtered, r)
			}
		}
		rows = filtered
	}
	return &ListResult{Items: rows}, nil
}

type QueueClient struct{ q Querier }

type ScopedQueueClient struct {
	queue *QueueClient
	Name  string
}

func (qc *QueueClient) Scope(name string) (*ScopedQueueClient, error) {
	if err := assertIdentifier(name, "queue name"); err != nil {
		return nil, err
	}
	return &ScopedQueueClient{queue: qc, Name: name}, nil
}

type PushOptions struct {
	Priority *int
}

func (qc *QueueClient) Push(ctx context.Context, queue string, value any, opts ...PushOptions) (*QueuePushResult, error) {
	if err := assertIdentifier(queue, "queue name"); err != nil {
		return nil, err
	}
	opt := PushOptions{}
	if len(opts) > 0 {
		opt = opts[0]
	}
	lit, err := queueValueLiteral(value)
	if err != nil {
		return nil, err
	}
	priority := ""
	if opt.Priority != nil {
		priority = fmt.Sprintf(" PRIORITY %d", *opt.Priority)
	}
	sql := fmt.Sprintf("QUEUE PUSH %s %s%s", sqlIdentifier(queue), lit, priority)
	body, err := qc.q.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	affected, err := affectedFromBody(body)
	if err != nil {
		return nil, err
	}
	res := &QueuePushResult{Affected: affected}
	if res.Affected == 0 {
		res.Affected = 1
	}
	if row, _, err := firstRow(body); err != nil {
		return nil, err
	} else if row != nil {
		if rid, ok := ridString(row["rid"]); ok {
			res.RID = rid
		}
	}
	return res, nil
}

func (qc *QueueClient) Pop(ctx context.Context, queue string, count ...int) ([]any, error) {
	return qc.fetch(ctx, "POP", queue, count)
}

func (qc *QueueClient) Peek(ctx context.Context, queue string, count ...int) ([]any, error) {
	return qc.fetch(ctx, "PEEK", queue, count)
}

func (qc *QueueClient) fetch(ctx context.Context, verb, queue string, count []int) ([]any, error) {
	if err := assertIdentifier(queue, "queue name"); err != nil {
		return nil, err
	}
	suffix := ""
	if len(count) > 0 {
		if count[0] < 0 {
			return nil, NewError(CodeInvalidArgument,
				"queue count must be a non-negative integer")
		}
		suffix = fmt.Sprintf(" COUNT %d", count[0])
	}
	body, err := qc.q.Query(ctx, fmt.Sprintf("QUEUE %s %s%s", verb, sqlIdentifier(queue), suffix))
	if err != nil {
		return nil, err
	}
	rows, err := allRows(body)
	if err != nil {
		return nil, err
	}
	out := make([]any, 0, len(rows))
	for _, row := range rows {
		out = append(out, row["payload"])
	}
	return out, nil
}

func (qc *QueueClient) Len(ctx context.Context, queue string) (uint64, error) {
	if err := assertIdentifier(queue, "queue name"); err != nil {
		return 0, err
	}
	body, err := qc.q.Query(ctx, "QUEUE LEN "+sqlIdentifier(queue))
	if err != nil {
		return 0, err
	}
	row, _, err := firstRow(body)
	if err != nil {
		return 0, err
	}
	if row == nil {
		return 0, nil
	}
	switch v := row["len"].(type) {
	case float64:
		return uint64(v), nil
	case json.Number:
		n, _ := v.Int64()
		return uint64(n), nil
	case int64:
		return uint64(v), nil
	case uint64:
		return v, nil
	}
	return 0, nil
}

func (qc *QueueClient) Purge(ctx context.Context, queue string) (*DeleteResult, error) {
	if err := assertIdentifier(queue, "queue name"); err != nil {
		return nil, err
	}
	body, err := qc.q.Query(ctx, "QUEUE PURGE "+sqlIdentifier(queue))
	if err != nil {
		return nil, err
	}
	n, err := affectedFromBody(body)
	if err != nil {
		return nil, err
	}
	return &DeleteResult{Affected: n, Deleted: n > 0}, nil
}

type ReadWaitOptions struct {
	Group string
	Count int
}

func (qc *QueueClient) ReadWait(
	ctx context.Context,
	queue, consumer string,
	wait time.Duration,
	opts ...ReadWaitOptions,
) ([]any, error) {
	messages, err := qc.ReadWaitEntries(ctx, queue, consumer, wait, opts...)
	if err != nil {
		return nil, err
	}
	out := make([]any, 0, len(messages))
	for _, message := range messages {
		out = append(out, message.Payload)
	}
	return out, nil
}

func (qc *QueueClient) ReadWaitEntries(
	ctx context.Context,
	queue, consumer string,
	wait time.Duration,
	opts ...ReadWaitOptions,
) ([]QueueMessage, error) {
	if err := assertIdentifier(queue, "queue name"); err != nil {
		return nil, err
	}
	if err := assertIdentifier(consumer, "consumer name"); err != nil {
		return nil, err
	}
	if wait < 0 {
		return nil, NewError(CodeInvalidArgument,
			"queue ReadWait requires a non-negative wait duration (no infinite wait)")
	}
	opt := ReadWaitOptions{}
	if len(opts) > 0 {
		opt = opts[0]
	}
	groupClause := ""
	if opt.Group != "" {
		if err := assertIdentifier(opt.Group, "group name"); err != nil {
			return nil, err
		}
		groupClause = " GROUP " + sqlIdentifier(opt.Group)
	}
	countClause := ""
	if opt.Count != 0 {
		if opt.Count < 0 {
			return nil, NewError(CodeInvalidArgument,
				"queue count must be a non-negative integer")
		}
		countClause = fmt.Sprintf(" COUNT %d", opt.Count)
	}
	waitMs := wait.Milliseconds()
	sql := fmt.Sprintf("QUEUE READ %s%s CONSUMER %s%s WAIT %dms",
		sqlIdentifier(queue), groupClause, sqlIdentifier(consumer), countClause, waitMs)
	body, err := qc.q.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	rows, err := allRows(body)
	if err != nil {
		return nil, err
	}
	out := make([]QueueMessage, 0, len(rows))
	for _, row := range rows {
		out = append(out, queueMessageFromRow(row))
	}
	return out, nil
}

func queueMessageFromRow(row map[string]any) QueueMessage {
	return QueueMessage{
		MessageID:     stringValue(row["message_id"]),
		DeliveryID:    stringValue(row["delivery_id"]),
		Payload:       row["payload"],
		Consumer:      stringValue(row["consumer"]),
		DeliveryCount: uintValue(row["delivery_count"]),
		Raw:           row,
	}
}

func stringValue(value any) string {
	if value == nil {
		return ""
	}
	return fmt.Sprint(value)
}

func uintValue(value any) uint64 {
	switch typed := value.(type) {
	case uint64:
		return typed
	case int64:
		if typed >= 0 {
			return uint64(typed)
		}
	case float64:
		if typed >= 0 {
			return uint64(typed)
		}
	case json.Number:
		parsed, err := strconv.ParseUint(string(typed), 10, 64)
		if err == nil {
			return parsed
		}
	}
	return 0
}

func (qc *QueueClient) Create(ctx context.Context, queue string) error {
	if err := assertIdentifier(queue, "queue name"); err != nil {
		return err
	}
	_, err := qc.q.Query(ctx, "CREATE QUEUE IF NOT EXISTS "+sqlIdentifier(queue))
	if err == nil {
		return nil
	}
	if strings.Contains(err.Error(), "already exists") {
		return nil
	}
	return err
}

func (q *ScopedQueueClient) Push(ctx context.Context, value any, opts ...PushOptions) (*QueuePushResult, error) {
	return q.queue.Push(ctx, q.Name, value, opts...)
}

func (q *ScopedQueueClient) Pop(ctx context.Context, count ...int) ([]any, error) {
	return q.queue.Pop(ctx, q.Name, count...)
}

func (q *ScopedQueueClient) Peek(ctx context.Context, count ...int) ([]any, error) {
	return q.queue.Peek(ctx, q.Name, count...)
}

func (q *ScopedQueueClient) Len(ctx context.Context) (uint64, error) {
	return q.queue.Len(ctx, q.Name)
}

func (q *ScopedQueueClient) Purge(ctx context.Context) (*DeleteResult, error) {
	return q.queue.Purge(ctx, q.Name)
}

func (q *ScopedQueueClient) ReadWaitEntries(
	ctx context.Context,
	consumer string,
	wait time.Duration,
	opts ...ReadWaitOptions,
) ([]QueueMessage, error) {
	return q.queue.ReadWaitEntries(ctx, q.Name, consumer, wait, opts...)
}

func (q *ScopedQueueClient) Ack(ctx context.Context, deliveryID string) error {
	if deliveryID == "" {
		return NewError(CodeInvalidArgument, "queue delivery_id must be non-empty")
	}
	_, err := q.queue.q.Query(ctx, fmt.Sprintf(
		"QUEUE ACK %s WITH delivery_id = %s", sqlIdentifier(q.Name), kvTagLiteral(deliveryID)))
	return err
}

var queueRetryDelayPattern = regexp.MustCompile(`^(?:\d+(?:\.\d+)?)(?:ms|s|sec|secs|m|min|mins|h|hr|hrs|d|day|days)?$`)

func (q *ScopedQueueClient) Nack(ctx context.Context, deliveryID, delay string) error {
	if deliveryID == "" {
		return NewError(CodeInvalidArgument, "queue delivery_id must be non-empty")
	}
	delayClause := ""
	if delay != "" {
		if !queueRetryDelayPattern.MatchString(delay) {
			return NewError(CodeInvalidArgument, "invalid queue retry delay")
		}
		delayClause = " WITH DELAY " + delay
	}
	_, err := q.queue.q.Query(ctx, fmt.Sprintf(
		"QUEUE NACK %s WITH delivery_id = %s%s",
		sqlIdentifier(q.Name), kvTagLiteral(deliveryID), delayClause))
	return err
}

func (q *ScopedQueueClient) Extend(ctx context.Context, deliveryID string) error {
	if deliveryID == "" {
		return NewError(CodeInvalidArgument, "queue delivery_id must be non-empty")
	}
	_, err := q.queue.q.Query(ctx, fmt.Sprintf(
		"QUEUE EXTEND %s WITH delivery_id = %s",
		sqlIdentifier(q.Name), kvTagLiteral(deliveryID)))
	return err
}

type QueueReceiveBackoffOptions struct {
	Initial    time.Duration
	Max        time.Duration
	Multiplier float64
	Jitter     bool
}

type QueueConsumerOptions struct {
	Consumer       string
	Group          string
	Wait           time.Duration
	RetryDelay     string
	Concurrency    int
	ReceiveBackoff QueueReceiveBackoffOptions
	LeaseHeartbeat time.Duration
	HandlerTimeout time.Duration
	Handle         func(context.Context, QueueMessage) error
	HandleError    func(context.Context, error, *QueueMessage) error
}

type QueueConsumerState string

const (
	QueueConsumerIdle     QueueConsumerState = "idle"
	QueueConsumerRunning  QueueConsumerState = "running"
	QueueConsumerPaused   QueueConsumerState = "paused"
	QueueConsumerStopping QueueConsumerState = "stopping"
	QueueConsumerStopped  QueueConsumerState = "stopped"
	QueueConsumerFailed   QueueConsumerState = "failed"
)

type QueueConsumerStatus struct {
	State       QueueConsumerState
	IsRunning   bool
	IsPaused    bool
	InFlight    int
	Concurrency int
}

type QueueConsumer struct {
	queue    *ScopedQueueClient
	options  QueueConsumerOptions
	mu       sync.Mutex
	cancel   context.CancelFunc
	state    QueueConsumerState
	paused   bool
	stopping bool
	inFlight int
	wake     chan struct{}
	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}
	err      error
}

func (q *ScopedQueueClient) Consumer(options QueueConsumerOptions) (*QueueConsumer, error) {
	if options.Consumer == "" {
		return nil, NewError(CodeInvalidArgument, "queue consumer name must be non-empty")
	}
	if err := assertIdentifier(options.Consumer, "consumer name"); err != nil {
		return nil, err
	}
	if options.Group != "" {
		if err := assertIdentifier(options.Group, "group name"); err != nil {
			return nil, err
		}
	}
	if options.Wait < 0 {
		return nil, NewError(CodeInvalidArgument, "queue consumer wait must be non-negative")
	}
	if options.Wait == 0 {
		options.Wait = 30 * time.Second
	}
	if options.Concurrency == 0 {
		options.Concurrency = 1
	}
	if options.Concurrency < 1 || options.Concurrency > 128 {
		return nil, NewError(CodeInvalidArgument,
			"queue consumer concurrency must be between 1 and 128")
	}
	if options.LeaseHeartbeat < 0 || options.HandlerTimeout < 0 {
		return nil, NewError(CodeInvalidArgument,
			"queue consumer heartbeat and timeout must be non-negative")
	}
	backoff := options.ReceiveBackoff
	if backoff == (QueueReceiveBackoffOptions{}) {
		backoff = QueueReceiveBackoffOptions{
			Initial: 250 * time.Millisecond, Max: 30 * time.Second,
			Multiplier: 2, Jitter: true,
		}
	}
	if backoff.Initial <= 0 || backoff.Max < backoff.Initial || backoff.Multiplier < 1 {
		return nil, NewError(CodeInvalidArgument, "invalid queue receive backoff")
	}
	options.ReceiveBackoff = backoff
	if options.RetryDelay != "" && !queueRetryDelayPattern.MatchString(options.RetryDelay) {
		return nil, NewError(CodeInvalidArgument, "invalid queue retry delay")
	}
	if options.Handle == nil {
		return nil, NewError(CodeInvalidArgument, "queue consumer requires a handler")
	}
	return &QueueConsumer{
		queue: q, options: options, state: QueueConsumerIdle,
		wake: make(chan struct{}, 1), stop: make(chan struct{}),
	}, nil
}

func (c *QueueConsumer) Start(parent context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.done != nil {
		return NewError(CodeInvalidArgument, "queue consumer already started")
	}
	ctx, cancel := context.WithCancel(parent)
	c.cancel = cancel
	c.done = make(chan struct{})
	c.state = QueueConsumerRunning
	go func() {
		defer close(c.done)
		c.err = c.run(ctx)
		c.mu.Lock()
		if c.err != nil {
			c.state = QueueConsumerFailed
		} else {
			c.state = QueueConsumerStopped
		}
		c.mu.Unlock()
	}()
	return nil
}

func (c *QueueConsumer) Stop() {
	c.mu.Lock()
	if c.state == QueueConsumerIdle || c.state == QueueConsumerStopped || c.state == QueueConsumerFailed {
		c.mu.Unlock()
		return
	}
	c.stopping = true
	c.paused = false
	c.state = QueueConsumerStopping
	c.mu.Unlock()
	c.stopOnce.Do(func() { close(c.stop) })
	c.signal()
}

func (c *QueueConsumer) Pause() {
	c.mu.Lock()
	if c.state == QueueConsumerRunning {
		c.paused = true
		c.state = QueueConsumerPaused
	}
	c.mu.Unlock()
}

func (c *QueueConsumer) Resume() {
	c.mu.Lock()
	if c.state == QueueConsumerPaused {
		c.paused = false
		c.state = QueueConsumerRunning
	}
	c.mu.Unlock()
	c.signal()
}

func (c *QueueConsumer) Abort() {
	c.Stop()
	c.mu.Lock()
	if c.cancel != nil {
		c.cancel()
	}
	c.mu.Unlock()
}

func (c *QueueConsumer) Wait() error {
	c.mu.Lock()
	done := c.done
	c.mu.Unlock()
	if done == nil {
		return NewError(CodeInvalidArgument, "queue consumer has not started")
	}
	<-done
	return c.err
}

func (c *QueueConsumer) run(ctx context.Context) error {
	errors := make(chan error, c.options.Concurrency)
	for range c.options.Concurrency {
		go func() { errors <- c.runLane(ctx) }()
	}
	var first error
	for range c.options.Concurrency {
		if err := <-errors; err != nil && first == nil {
			first = err
			c.mu.Lock()
			if c.cancel != nil {
				c.cancel()
			}
			c.mu.Unlock()
		}
	}
	return first
}

func (c *QueueConsumer) runLane(ctx context.Context) error {
	readOptions := ReadWaitOptions{Group: c.options.Group, Count: 1}
	receiveFailures := 0
	for {
		if !c.waitUntilReady(ctx) {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return nil
		}
		messages, err := c.queue.ReadWaitEntries(
			ctx, c.options.Consumer, c.options.Wait, readOptions)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if reportErr := c.reportError(ctx, err, nil); reportErr != nil {
				return reportErr
			}
			receiveFailures++
			if !c.backoff(ctx, receiveFailures) {
				return nil
			}
			continue
		}
		receiveFailures = 0
		if len(messages) == 0 {
			continue
		}
		if err := c.processMessage(ctx, messages[0]); err != nil {
			return err
		}
	}
}

func (c *QueueConsumer) processMessage(ctx context.Context, message QueueMessage) error {
	if message.DeliveryID == "" {
		return c.reportError(ctx,
			NewError(CodeInvalidResponse, "queue delivery is missing delivery_id"), &message)
	}
	c.addInFlight(1)
	defer c.addInFlight(-1)
	handlerCtx, cancelHandler := context.WithCancel(ctx)
	defer cancelHandler()
	handlerDone := make(chan error, 1)
	go func() { handlerDone <- c.options.Handle(handlerCtx, message) }()

	var heartbeat *time.Ticker
	var heartbeatC <-chan time.Time
	if c.options.LeaseHeartbeat > 0 {
		heartbeat = time.NewTicker(c.options.LeaseHeartbeat)
		heartbeatC = heartbeat.C
		defer heartbeat.Stop()
	}
	var timeout *time.Timer
	var timeoutC <-chan time.Time
	if c.options.HandlerTimeout > 0 {
		timeout = time.NewTimer(c.options.HandlerTimeout)
		timeoutC = timeout.C
		defer timeout.Stop()
	}

	for {
		select {
		case handlerErr := <-handlerDone:
			if handlerErr != nil {
				if nackErr := c.queue.Nack(ctx, message.DeliveryID, c.options.RetryDelay); nackErr != nil {
					handlerErr = fmt.Errorf("%w; queue NACK failed: %v", handlerErr, nackErr)
				}
				return c.reportError(ctx, handlerErr, &message)
			}
			if ackErr := c.queue.Ack(ctx, message.DeliveryID); ackErr != nil {
				return c.reportError(ctx, ackErr, &message)
			}
			return nil
		case <-heartbeatC:
			if leaseErr := c.queue.Extend(ctx, message.DeliveryID); leaseErr != nil {
				cancelHandler()
				<-handlerDone
				return c.reportError(ctx, leaseErr, &message)
			}
		case <-timeoutC:
			cancelHandler()
			<-handlerDone
			timeoutErr := NewError(CodeQueueHandlerTimeout,
				fmt.Sprintf("queue handler exceeded %s", c.options.HandlerTimeout))
			if nackErr := c.queue.Nack(ctx, message.DeliveryID, c.options.RetryDelay); nackErr != nil {
				timeoutErr = WrapError(CodeQueueHandlerTimeout,
					"queue handler timed out and NACK failed", nackErr)
			}
			return c.reportError(ctx, timeoutErr, &message)
		case <-ctx.Done():
			cancelHandler()
			<-handlerDone
			return nil
		}
	}
}

func (c *QueueConsumer) waitUntilReady(ctx context.Context) bool {
	for {
		c.mu.Lock()
		paused := c.paused
		stopping := c.stopping
		c.mu.Unlock()
		if stopping {
			return false
		}
		if !paused {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-c.stop:
			return false
		case <-c.wake:
		}
	}
}

func (c *QueueConsumer) backoff(ctx context.Context, failures int) bool {
	options := c.options.ReceiveBackoff
	delay := float64(options.Initial) * math.Pow(options.Multiplier, float64(failures-1))
	if delay > float64(options.Max) {
		delay = float64(options.Max)
	}
	if options.Jitter {
		delay *= rand.Float64()
	}
	timer := time.NewTimer(time.Duration(delay))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-c.stop:
		return false
	case <-timer.C:
		return true
	}
}

func (c *QueueConsumer) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *QueueConsumer) addInFlight(delta int) {
	c.mu.Lock()
	c.inFlight += delta
	c.mu.Unlock()
}

func (c *QueueConsumer) Status() QueueConsumerStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	return QueueConsumerStatus{
		State: c.state, IsRunning: c.state == QueueConsumerRunning || c.state == QueueConsumerPaused,
		IsPaused: c.paused, InFlight: c.inFlight, Concurrency: c.options.Concurrency,
	}
}

func (c *QueueConsumer) reportError(
	ctx context.Context,
	err error,
	message *QueueMessage,
) error {
	if c.options.HandleError == nil {
		return err
	}
	return c.options.HandleError(ctx, err, message)
}

type TxClient struct {
	q    Querier
	inTx bool
}

func (t *TxClient) Begin(ctx context.Context) error {
	_, err := t.q.Query(ctx, "BEGIN")
	return err
}

func (t *TxClient) Commit(ctx context.Context) error {
	_, err := t.q.Query(ctx, "COMMIT")
	return err
}

func (t *TxClient) Rollback(ctx context.Context) error {
	_, err := t.q.Query(ctx, "ROLLBACK")
	return err
}

func (t *TxClient) Run(ctx context.Context, fn func(*TxClient) error) error {
	if t.inTx {
		return NewError(CodeInvalidArgument, "tx.run does not support nested transactions; use SAVEPOINT explicitly")
	}
	if err := t.Begin(ctx); err != nil {
		return err
	}
	child := &TxClient{q: t.q, inTx: true}
	if cbErr := fn(child); cbErr != nil {
		_ = t.Rollback(ctx)
		return cbErr
	}
	return t.Commit(ctx)
}

func KVPath(collection, key string) (string, error) {
	ident, err := kvIdentifier(collection)
	if err != nil {
		return "", err
	}
	return ident + "." + kvKeySegment(key), nil
}

func kvIdentifier(value string) (string, error) {
	for _, ch := range value {
		if !isIdentChar(ch) {
			return "", NewError(CodeInvalidArgument,
				fmt.Sprintf("invalid KV collection %q: character %q is not supported",
					value, ch))
		}
	}
	return value, nil
}

func kvKeySegment(value string) string {
	if value != "" && allIdentChars(value) {
		return value
	}
	return "'" + strings.ReplaceAll(strings.ReplaceAll(value, "\\", "\\\\"), "'", "''") + "'"
}

func kvValueLiteral(value any) (string, error) {
	switch v := value.(type) {
	case nil:
		return "NULL", nil
	case bool:
		if v {
			return "true", nil
		}
		return "false", nil
	case string:
		return "'" + strings.ReplaceAll(strings.ReplaceAll(v, "\\", "\\\\"), "'", "''") + "'", nil
	case int, int8, int16, int32, int64:
		return fmt.Sprintf("%d", v), nil
	case uint, uint8, uint16, uint32, uint64:
		return fmt.Sprintf("%d", v), nil
	case float32, float64:
		return fmt.Sprintf("%v", v), nil
	}
	bs, err := json.Marshal(value)
	if err != nil {
		return "", NewError(CodeInvalidArgument, err.Error())
	}
	return "'" + strings.ReplaceAll(strings.ReplaceAll(string(bs), "\\", "\\\\"), "'", "''") + "'", nil
}

func kvTagLiteral(tag string) string {
	return "'" + strings.ReplaceAll(strings.ReplaceAll(tag, "\\", "\\\\"), "'", "''") + "'"
}

func queueValueLiteral(value any) (string, error) {
	switch v := value.(type) {
	case nil:
		return "NULL", nil
	case bool:
		if v {
			return "true", nil
		}
		return "false", nil
	case string:
		return "'" + strings.ReplaceAll(strings.ReplaceAll(v, "\\", "\\\\"), "'", "''") + "'", nil
	case int, int8, int16, int32, int64:
		return fmt.Sprintf("%d", v), nil
	case uint, uint8, uint16, uint32, uint64:
		return fmt.Sprintf("%d", v), nil
	case float32, float64:
		return fmt.Sprintf("%v", v), nil
	}
	bs, err := json.Marshal(value)
	if err != nil {
		return "", NewError(CodeInvalidArgument, err.Error())
	}
	return string(bs), nil
}

func valueLiteral(value any) (string, error) {
	return kvValueLiteral(value)
}

func jsonInlineLiteral(value any) (string, error) {
	bs, err := json.Marshal(value)
	if err != nil {
		return "", NewError(CodeInvalidArgument, err.Error())
	}
	return string(bs), nil
}

func sqlIdentifier(value string) string {
	if value != "" && allIdentChars(value) {
		return value
	}
	return "\"" + strings.ReplaceAll(value, "\"", "\"\"") + "\""
}

func sqlIdentifierPath(value string) string {
	if !strings.Contains(value, ".") {
		return sqlIdentifier(value)
	}
	parts := strings.Split(value, ".")
	for i, p := range parts {
		parts[i] = sqlIdentifier(p)
	}
	return strings.Join(parts, ".")
}

func assertIdentifier(value, label string) error {
	if value == "" || !allIdentChars(value) {
		return NewError(CodeInvalidArgument,
			fmt.Sprintf("invalid %s %q: must match [A-Za-z0-9_]+", label, value))
	}
	return nil
}

func normalizeLimit(value int) (int, error) {
	if value == 0 {
		return 100, nil
	}
	if value < 0 {
		return 0, NewError(CodeInvalidArgument, "limit must be a positive integer")
	}
	return value, nil
}

func isIdentChar(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
		(r >= '0' && r <= '9') || r == '_'
}

func allIdentChars(s string) bool {
	for _, r := range s {
		if !isIdentChar(r) {
			return false
		}
	}
	return true
}

func decodeBody(body []byte) (map[string]any, error) {
	if len(body) == 0 {
		return nil, nil
	}
	var obj map[string]any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&obj); err != nil {
		return nil, err
	}
	normalized, err := normalizeExactJSONValue(obj)
	if err != nil {
		return nil, err
	}
	obj, _ = normalized.(map[string]any)
	return obj, nil
}

func normalizeExactJSONValue(value any) (any, error) {
	switch v := value.(type) {
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			normalized, err := normalizeExactJSONValue(item)
			if err != nil {
				return nil, err
			}
			out[i] = normalized
		}
		return out, nil
	case map[string]any:
		if len(v) == 1 {
			if raw, ok := v["$int"].(string); ok {
				n, err := strconv.ParseInt(raw, 10, 64)
				if err != nil {
					return nil, err
				}
				return n, nil
			}
			if raw, ok := v["$uint"].(string); ok {
				n, err := strconv.ParseUint(raw, 10, 64)
				if err != nil {
					return nil, err
				}
				return n, nil
			}
			if raw, ok := v["$decimal"].(string); ok {
				return raw, nil
			}
			if _, ok := v["$number"]; ok {
				return nil, NewError(CodeInvalidResponse, "superseded exact-number envelope")
			}
			if _, ok := v["$decimalText"]; ok {
				return nil, NewError(CodeInvalidResponse, "superseded exact-number envelope")
			}
		}
		out := make(map[string]any, len(v))
		for key, item := range v {
			normalized, err := normalizeExactJSONValue(item)
			if err != nil {
				return nil, err
			}
			out[key] = normalized
		}
		return out, nil
	}
	return value, nil
}

func firstRow(body []byte) (map[string]any, uint64, error) {
	obj, err := decodeBody(body)
	if err != nil || obj == nil {
		return nil, 0, err
	}
	affected := affectedFromMap(obj)
	if affected == 0 {
		if nested, ok := obj["result"].(map[string]any); ok {
			affected = affectedFromMap(nested)
		}
	}
	rows := resultRows(obj)
	if len(rows) == 0 {
		return nil, affected, nil
	}
	return rows[0], affected, nil
}

func allRows(body []byte) ([]map[string]any, error) {
	obj, err := decodeBody(body)
	if err != nil || obj == nil {
		return nil, err
	}
	return resultRows(obj), nil
}

func resultRows(obj map[string]any) []map[string]any {
	raw, legacy := obj["rows"].([]any)
	if !legacy {
		if nested, ok := obj["result"].(map[string]any); ok {
			obj = nested
		}
		raw, legacy = obj["rows"].([]any)
		if !legacy {
			raw, _ = obj["records"].([]any)
		}
	}
	columns, _ := obj["columns"].([]any)
	out := make([]map[string]any, 0, len(raw))
	for _, item := range raw {
		record, ok := item.(map[string]any)
		if !ok {
			continue
		}
		values, canonical := record["values"].(map[string]any)
		if legacy || !canonical {
			out = append(out, record)
			continue
		}
		meta, _ := record["meta"].(map[string]any)
		row := make(map[string]any)
		if len(columns) > 0 {
			for _, column := range columns {
				name, ok := column.(string)
				if !ok {
					continue
				}
				if value, exists := values[name]; exists {
					row[name] = value
				} else if value, exists := meta[name]; exists {
					row[name] = value
				}
			}
		} else {
			for key, value := range meta {
				row[key] = value
			}
			for key, value := range values {
				row[key] = value
			}
		}
		out = append(out, row)
	}
	return out
}

func affectedFromBody(body []byte) (uint64, error) {
	obj, err := decodeBody(body)
	if err != nil || obj == nil {
		return 0, err
	}
	if n := affectedFromMap(obj); n > 0 {
		return n, nil
	}
	if nested, ok := obj["result"].(map[string]any); ok {
		return affectedFromMap(nested), nil
	}
	return 0, nil
}

func ridString(value any) (string, bool) {
	switch v := value.(type) {
	case string:
		return v, true
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), true
	case json.Number:
		return v.String(), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case uint64:
		return strconv.FormatUint(v, 10), true
	}
	return "", false
}
