package discovery

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// EtcdStore 将 etcd clientv3 适配为 KVStore 接口，供 Watcher 在生产环境使用。
type EtcdStore struct {
	client *clientv3.Client // 底层 etcd v3 gRPC 客户端
}

// NewEtcdStore 建立 etcd 连接并返回一个可复用的 EtcdStore。
func NewEtcdStore(endpoints []string, dialTimeout time.Duration) (*EtcdStore, error) {
	if len(endpoints) == 0 {
		return nil, errors.New("etcd endpoints cannot be empty")
	}
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: dialTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("create etcd client: %w", err)
	}
	return &EtcdStore{client: cli}, nil
}

// Close 关闭底层 etcd gRPC 连接。
func (s *EtcdStore) Close() error {
	return s.client.Close()
}

// List 按前缀全量拉取当前所有键值及对应的服务端 Revision。
func (s *EtcdStore) List(ctx context.Context, prefix string) (map[string][]byte, int64, error) {
	resp, err := s.client.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, 0, err
	}

	items := make(map[string][]byte, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		items[string(kv.Key)] = bytes.Clone(kv.Value)
	}

	return items, resp.Header.Revision, nil
}

// Watch 从指定 startRev 开始监听前缀变更，并把 etcd WatchResponse 翻译为统一的 WatchBatch。
func (s *EtcdStore) Watch(ctx context.Context, prefix string, startRev int64) <-chan WatchBatch {
	out := make(chan WatchBatch, 8)
	rawCh := s.client.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(startRev))

	go func() {
		defer close(out)
		for wresp := range rawCh {
			if wresp.Canceled {
				// 情况 1：服务端通知历史版本已被压缩 → 告诉 Watcher 必须全量重建
				if wresp.CompactRevision > 0 || errors.Is(wresp.Err(), rpctypes.ErrCompacted) {
					select {
					case out <- WatchBatch{Compacted: true}:
					case <-ctx.Done():
					}
					return
				}

				// 情况 2：如果是我们自己主动 cancelWatch()（ctx.Err() != nil），直接安静退出就行；
				// 只有我们没取消（ctx.Err() == nil）、却是 etcd 服务端意外把流断了，才给外层报 Err 触发退避重连
				if ctx.Err() == nil {
					err := wresp.Err()
					if err == nil {
						// etcd 某些版本在 CancelReason 为空时 wresp.Err() 可能返 nil，兜底补个错误，避免外层当正常空批处理
						err = errors.New("etcd watch canceled")
					}
					select {
					case out <- WatchBatch{Err: err}:
					case <-ctx.Done():
					}
				}
				return
			}

			events := make([]Event, 0, len(wresp.Events))
			for _, ev := range wresp.Events {
				if ev.Kv == nil {
					continue
				}

				switch ev.Type {
				case mvccpb.PUT:
					events = append(events, Event{
						Type:  EventPut,
						Key:   string(ev.Kv.Key),
						Value: bytes.Clone(ev.Kv.Value),
					})
				case mvccpb.DELETE:
					events = append(events, Event{
						Type: EventDelete,
						Key:  string(ev.Kv.Key),
					})
				}
			}

			batch := WatchBatch{
				Events:   events,
				Revision: wresp.Header.Revision,
			}
			select {
			case out <- batch:
			case <-ctx.Done():
				return
			}
		}
	}()

	return out
}
