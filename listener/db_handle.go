package listener

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bytedance/gopkg/cloud/metainfo"
	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/schema"
	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/kouleen/common/bootstrap"
	"github.com/kouleen/common/message"
	"github.com/kouleen/common/pkg/ctxutil"
	"github.com/kouleen/common/pkg/logutil"
	"github.com/kouleen/idl/kitex_gen/common"
	"github.com/kouleen/idl/kitex_gen/system"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

const (
	canalElectionKey   = "/workflow-center/canal/leader"
	canalPositionKey   = "/workflow-center/canal/position"
	leaderSessionTTL   = 10
	leaderRetryDelay   = 3 * time.Second
	positionFlushDelay = time.Second
)

func init() {
	for i := 0; i < 10; i++ {
		go workerMessage()
	}
	go runListener()
}

// runListener 读取 canal 配置并持续参与 etcd 选主，只有 leader 才会消费 binlog。
func runListener() {
	mysqlAddressListener := os.Getenv("MYSQL_ADDR_LISTENER")
	if mysqlAddressListener == "" {
		log.Println("mysql_addr_listener is empty")
		return
	}
	mysqlUserListener := os.Getenv("MYSQL_USER_LISTENER")
	if mysqlUserListener == "" {
		log.Println("mysql_user_listener is empty")
		return
	}
	mysqlPwdListener := os.Getenv("MYSQL_PASSWORD_LISTENER")
	if mysqlPwdListener == "" {
		log.Println("mysql_passwd_listener is empty")
		return
	}

	cfg := canal.NewDefaultConfig()
	cfg.Addr = mysqlAddressListener
	cfg.User = mysqlUserListener
	cfg.Password = mysqlPwdListener
	cfg.ServerID = canalServerID()
	cfg.Dump.ExecutionPath = ""

	etcdClient, err := bootstrap.NewEtcdClient()
	if err != nil {
		log.Printf("init etcd client failed: %v", err)
		return
	}
	defer func() { _ = etcdClient.Close() }()

	store := &positionStore{client: etcdClient, key: canalPositionKey}
	go store.flushLoop(context.Background())

	for {
		runAsLeader(cfg, etcdClient, store)
	}
}

// runAsLeader 参与竞选；当选后启动 canal，丢失租约或 canal 出错后退出并重新竞选。
func runAsLeader(cfg *canal.Config, client *clientv3.Client, store *positionStore) {
	session, err := concurrency.NewSession(client, concurrency.WithTTL(leaderSessionTTL))
	if err != nil {
		log.Printf("create etcd session failed: %v", err)
		time.Sleep(leaderRetryDelay)
		return
	}
	defer func() { _ = session.Close() }()

	election := concurrency.NewElection(session, canalElectionKey)
	if err := election.Campaign(context.Background(), candidateID()); err != nil {
		log.Printf("campaign leader failed: %v", err)
		time.Sleep(leaderRetryDelay)
		return
	}
	log.Printf("became canal leader, candidate: %s", candidateID())
	// 新一轮任期重新从 etcd 加载位点，丢弃上一任期残留的内存位点
	store.reset()
	store.setLeader(true)
	defer store.setLeader(false)

	lost := make(chan struct{})
	go func() {
		<-session.Done()
		close(lost)
	}()

	runCanal(cfg, store, lost)

	select {
	case <-lost:
		// 租约已失效，新 leader 可能已接管，不能再写位点
		log.Printf("leadership lost, skip final position flush")
	default:
		if err := store.flush(context.Background()); err != nil {
			log.Printf("flush canal position failed: %v", err)
		}
	}
	resignCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := election.Resign(resignCtx); err != nil {
		log.Printf("resign leader failed: %v", err)
	}
	time.Sleep(leaderRetryDelay)
}

// runCanal 从持久化位点启动 canal；租约丢失时立即关闭，避免与新 leader 双活。
func runCanal(cfg *canal.Config, store *positionStore, lost <-chan struct{}) {
	c, err := canal.NewCanal(cfg)
	if err != nil {
		log.Printf("new canal failed: %v", err)
		return
	}

	pos, found, err := store.Load(context.Background())
	if err != nil {
		log.Printf("load canal position failed: %v", err)
		c.Close()
		return
	}
	if found {
		log.Printf("resume canal from saved position: %+v", pos)
	} else {
		pos, err = getMasterPos(cfg.Addr, cfg.User, cfg.Password)
		if err != nil {
			log.Printf("get master position failed: %v", err)
			c.Close()
			return
		}
		log.Printf("no saved position, sync from latest: %+v", pos)
	}

	// 起始文件名取自加载到的位点，后续靠 OnRotate 更新，保证消息 ID 跨重放稳定
	handler := &DbHandle{store: store, binlogFile: pos.Name}
	c.SetEventHandler(handler)

	done := make(chan struct{})
	go func() {
		select {
		case <-lost:
			log.Printf("etcd leadership lost, stop canal")
			c.Close()
		case <-done:
		}
	}()

	if err := c.RunFrom(pos); err != nil {
		log.Printf("canal run failed: %v", err)
	}
	close(done)
	c.Close()
}

func candidateID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}

// canalServerID 允许用 CANAL_SERVER_ID 覆盖；多实例共用同一 ID 会被主库互踢。
func canalServerID() uint32 {
	raw := os.Getenv("CANAL_SERVER_ID")
	if raw == "" {
		return 2001
	}
	id, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || id == 0 {
		return 2001
	}
	return uint32(id)
}

// positionStore 把 binlog 位点持久化到 etcd。
// 只有已入队消息全部投递完成时才推进位点，进程崩溃时最多重复投递，不会漏事件。
type positionStore struct {
	client *clientv3.Client
	key    string

	// leader 标记当前进程是否为 leader，只有 leader 才能推进 etcd 位点，
	// 避免旧 leader 在网络分区恢复后把新 leader 已推进的位点覆盖回退。
	leader atomic.Bool

	mu    sync.Mutex
	pos   mysql.Position
	valid bool
	dirty bool
}

func (s *positionStore) setLeader(isLeader bool) {
	s.leader.Store(isLeader)
}

// reset 清空内存位点，避免上一任期残留的位点被误写回 etcd。
func (s *positionStore) reset() {
	s.mu.Lock()
	s.valid = false
	s.dirty = false
	s.mu.Unlock()
}

// Load 读取上次持久化的位点。
func (s *positionStore) Load(ctx context.Context) (mysql.Position, bool, error) {
	resp, err := s.client.Get(ctx, s.key)
	if err != nil {
		return mysql.Position{}, false, err
	}
	if len(resp.Kvs) == 0 {
		return mysql.Position{}, false, nil
	}
	var pos mysql.Position
	if err := json.Unmarshal(resp.Kvs[0].Value, &pos); err != nil {
		return mysql.Position{}, false, err
	}
	if pos.Name == "" {
		return mysql.Position{}, false, nil
	}
	return pos, true, nil
}

// observe 记录 canal 回调的最新位点，由 flushLoop 异步落盘。
func (s *positionStore) observe(pos mysql.Position) error {
	s.mu.Lock()
	s.pos = pos
	s.valid = true
	s.dirty = true
	s.mu.Unlock()
	return nil
}

func (s *positionStore) flush(ctx context.Context) error {
	// 非 leader 不写位点；还有消息未投递到 MQ 时不推进位点，
	// 宁可重启后重复投递，也不能提前推进导致事件丢失。
	if !s.leader.Load() || messagesInFlight.Load() != 0 {
		return nil
	}
	s.mu.Lock()
	if !s.valid || !s.dirty {
		s.mu.Unlock()
		return nil
	}
	pos := s.pos
	s.dirty = false
	s.mu.Unlock()

	data, err := json.Marshal(pos)
	if err != nil {
		s.markDirty()
		return err
	}
	if _, err := s.client.Put(ctx, s.key, string(data)); err != nil {
		s.markDirty()
		return err
	}
	return nil
}

func (s *positionStore) markDirty() {
	s.mu.Lock()
	s.dirty = true
	s.mu.Unlock()
}

func (s *positionStore) flushLoop(ctx context.Context) {
	ticker := time.NewTicker(positionFlushDelay)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if messagesInFlight.Load() != 0 {
				continue
			}
			if err := s.flush(ctx); err != nil {
				log.Printf("save canal position failed: %v", err)
			}
		}
	}
}

// 查询当前最新位点（首次运行、无存档时用）
func getMasterPos(addr, user, pwd string) (mysql.Position, error) {
	dsn := fmt.Sprintf("%s:%s@tcp(%s)/?charset=utf8mb4", user, pwd, addr)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return mysql.Position{}, err
	}
	defer func(db *sql.DB) {
		_ = db.Close()
	}(db)

	queries := []string{
		"SHOW MASTER STATUS",
		"SHOW BINARY LOG STATUS",
	}

	var errs []string
	for _, query := range queries {
		masterPos, queryErr := queryMasterPos(db, query)
		if queryErr == nil {
			return masterPos, nil
		}
		errs = append(errs, fmt.Sprintf("%s: %v", query, queryErr))
	}

	return mysql.Position{}, fmt.Errorf("get master position failed: %s", strings.Join(errs, "; "))
}

func queryMasterPos(db *sql.DB, query string) (mysql.Position, error) {
	rows, err := db.Query(query)
	if err != nil {
		return mysql.Position{}, err
	}
	defer func(rows *sql.Rows) {
		_ = rows.Close()
	}(rows)

	cols, colsErr := rows.Columns()
	if colsErr != nil {
		return mysql.Position{}, colsErr
	}
	if len(cols) < 2 {
		return mysql.Position{}, fmt.Errorf("unexpected column count: %d", len(cols))
	}

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return mysql.Position{}, err
		}
		return mysql.Position{}, sql.ErrNoRows
	}

	raw := make([]sql.RawBytes, len(cols))
	dest := make([]any, len(cols))
	for i := range raw {
		dest[i] = &raw[i]
	}
	if scanErr := rows.Scan(dest...); scanErr != nil {
		return mysql.Position{}, scanErr
	}

	file := string(raw[0])
	if file == "" {
		return mysql.Position{}, fmt.Errorf("empty binlog file")
	}

	pos64, parseErr := strconv.ParseUint(string(raw[1]), 10, 32)
	if parseErr != nil {
		return mysql.Position{}, fmt.Errorf("invalid binlog position %q: %w", string(raw[1]), parseErr)
	}

	return mysql.Position{Name: file, Pos: uint32(pos64)}, nil
}

type DbHandle struct {
	canal.DummyEventHandler
	store *positionStore
	// binlogFile 当前正在解析的 binlog 文件，用于生成跨重放稳定的消息 ID。
	// OnRow/OnRotate 都由 canal 同步循环串行调用，无需加锁。
	binlogFile string
}

// OnRotate binlog 切换文件时更新当前文件名。
func (p *DbHandle) OnRotate(header *replication.EventHeader, e *replication.RotateEvent) error {
	p.binlogFile = string(e.NextLogName)
	return nil
}

// eventID 由「binlog 文件 + 事件结束位置」组成，canal 重放同一段 binlog 时该值不变。
// 取不到有效位点时返回空串，由投递端退回随机 UUID。
func (p *DbHandle) eventID(e *canal.RowsEvent) string {
	if p.binlogFile == "" || e == nil || e.Header == nil || e.Header.LogPos == 0 {
		return ""
	}
	return fmt.Sprintf("%s:%d", p.binlogFile, e.Header.LogPos)
}

// OnPosSynced 在事务提交（XID）或 DDL 后回调，交给 positionStore 异步落 etcd。
func (p *DbHandle) OnPosSynced(header *replication.EventHeader, pos mysql.Position, set mysql.GTIDSet, force bool) error {
	if p.store == nil {
		return nil
	}
	return p.store.observe(pos)
}

// rowToJson []any 行数据 → map[字段名]值
func rowToJson(table *schema.Table, row []any) string {
	ret := make(map[string]any, len(table.Columns))
	for idx, col := range table.Columns {
		if idx < len(row) {
			ret[col.Name] = row[idx]
		}
	}
	res, err := json.Marshal(ret)
	if err != nil {
		return ""
	}
	return string(res)
}

type MessageCtx struct {
	TraceId   string
	MessageID string
	Body      []byte
}

var messageChan = make(chan MessageCtx, 100)

// messagesInFlight 统计已入队但尚未完成投递的消息数，位点只在其为 0 时推进。
var messagesInFlight atomic.Int64

// sendBinlogMsg 投递一批变更日志，messageID 为空时由 worker 生成 UUID。
func sendBinlogMsg(ctx context.Context, req []*system.SystemChangeLogRequest, messageID string) error {
	messageByte, err := json.Marshal(req)
	if err != nil {
		return err
	}
	messagesInFlight.Add(1)
	select {
	case messageChan <- MessageCtx{
		TraceId:   ctxutil.GetTraceId(ctx),
		MessageID: messageID,
		Body:      messageByte,
	}:
		// 写入缓冲成功，直接返回，业务不阻塞
		return nil
	case <-ctx.Done():
		// 请求上下文取消，放弃写入
		messagesInFlight.Add(-1)
		return ctx.Err()
		//default:
		//	// channel满了，直接返回错误/丢弃消息，防止业务阻塞（可选策略）
		//	return fmt.Errorf("message channel full")
	}
}

// 变更日志按批发送，避免大 DDL 产生超大消息体；与消费端的落库批次共用同一配置。
const (
	defaultChangeLogBatchSize = 500
	changeLogBatchSizeEnv     = "SYSTEM_CHANGE_LOG_BATCH_SIZE"
)

var changeLogBatchSize = loadChangeLogBatchSize()

func loadChangeLogBatchSize() int {
	raw := os.Getenv(changeLogBatchSizeEnv)
	if raw == "" {
		return defaultChangeLogBatchSize
	}
	size, err := strconv.Atoi(raw)
	if err != nil || size <= 0 {
		return defaultChangeLogBatchSize
	}
	return size
}

// sendChangeLogs 按批拆分后逐条投递，单批失败即返回，避免部分投递后继续发送。
// baseID 非空时每批追加起始下标作为 MessageID，重放同一段 binlog 时 ID 不变，
// 消费端据此生成确定性主键，ON DUPLICATE KEY 会把重复分片直接忽略。
func sendChangeLogs(ctx context.Context, req []*system.SystemChangeLogRequest, baseID string) error {
	for start := 0; start < len(req); start += changeLogBatchSize {
		end := start + changeLogBatchSize
		if end > len(req) {
			end = len(req)
		}
		messageID := ""
		if baseID != "" {
			messageID = fmt.Sprintf("%s:%d", baseID, start)
		}
		if err := sendBinlogMsg(ctx, req[start:end], messageID); err != nil {
			return err
		}
	}
	return nil
}

func workerMessage() {
	headers := make(map[string]any)
	for messageBody := range messageChan {
		ctx := metainfo.WithPersistentValue(context.Background(), "x-trace-id", messageBody.TraceId)
		messageID := messageBody.MessageID
		if messageID == "" {
			messageID = uuid.NewString()
		}
		if err := message.SendToQueue(ctx, common.SYSTEM_CHANGE_LOG_QUEUE, &message.Message{
			TraceID:     messageBody.TraceId,
			MessageID:   messageID,
			ContentType: "application/json",
			Body:        messageBody.Body,
			Headers:     headers,
		}); err != nil {
			logutil.CtxError(ctx, "send message to queue failed: %v", err)
			// 这里可以加重试、投递到死信队列
		}
		// 无论投递成功与否都要递减，否则位点永远不推进
		messagesInFlight.Add(-1)
	}
}

func (p *DbHandle) OnRow(e *canal.RowsEvent) error {
	ctx := metainfo.WithPersistentValue(context.Background(), "x-trace-id", uuid.NewString())
	defer func() {
		if err := recover(); err != nil {
			logutil.CtxError(ctx, "OnRow panic: %v", err)
		}
	}()
	dbName := e.Table.Schema
	tableName := e.Table.Name
	action := e.Action
	logutil.CtxInfo(ctx, "db handle: row event dbName: %s,tableName: %s,action:%s", dbName, tableName, action)

	// 以 binlog 位点作为消息 ID 基底，canal 重放同一事件时生成相同的主键
	baseID := p.eventID(e)

	switch action {
	case canal.InsertAction:
		req := make([]*system.SystemChangeLogRequest, len(e.Rows))
		for index, row := range e.Rows {
			afterJson := rowToJson(e.Table, row)
			systemChangeLog := &system.SystemChangeLogRequest{
				Schema: dbName,
				Table:  tableName,
				Action: action,
				After:  afterJson,
			}
			req[index] = systemChangeLog
		}
		if err := sendChangeLogs(ctx, req, baseID); err != nil {
			return err
		}
	case canal.DeleteAction:
		req := make([]*system.SystemChangeLogRequest, len(e.Rows))
		for index, row := range e.Rows {
			beforeJson := rowToJson(e.Table, row)
			systemChangeLog := &system.SystemChangeLogRequest{
				Schema: dbName,
				Table:  tableName,
				Action: action,
				Before: beforeJson,
			}
			req[index] = systemChangeLog
		}
		if err := sendChangeLogs(ctx, req, baseID); err != nil {
			return err
		}
	case canal.UpdateAction:
		req := make([]*system.SystemChangeLogRequest, 0, len(e.Rows)/2)
		for i := 0; i+1 < len(e.Rows); i += 2 {
			beforeJson := rowToJson(e.Table, e.Rows[i])
			afterJson := rowToJson(e.Table, e.Rows[i+1])
			systemChangeLog := &system.SystemChangeLogRequest{
				Schema: dbName,
				Table:  tableName,
				Action: action,
				Before: beforeJson,
				After:  afterJson,
			}
			req = append(req, systemChangeLog)
		}
		if err := sendChangeLogs(ctx, req, baseID); err != nil {
			return err
		}
	}
	return nil
}
