package server

import (
	"context"
	"time"

	"github.com/k3s-io/kine/pkg/savescum"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

type LimitedServer struct {
	notifyInterval time.Duration
	backend        Backend
	scheme         string
}

func (l *LimitedServer) Range(ctx context.Context, r *etcdserverpb.RangeRequest) (*RangeResponse, error) {
	if len(r.RangeEnd) == 0 {
		savescum.Cov("kine_range_get")
		return l.get(ctx, r)
	}
	savescum.Cov("kine_range_list")
	return l.list(ctx, r)
}

func txnHeader(rev int64) *etcdserverpb.ResponseHeader {
	return &etcdserverpb.ResponseHeader{
		Revision: rev,
	}
}

func (l *LimitedServer) Txn(ctx context.Context, txn *etcdserverpb.TxnRequest) (*etcdserverpb.TxnResponse, error) {
	if put := isCreate(txn); put != nil {
		savescum.Cov("kine_txn_create")
		return l.create(ctx, put)
	}
	if rev, key, ok := isDelete(txn); ok {
		savescum.Cov("kine_txn_delete")
		return l.delete(ctx, key, rev)
	}
	if rev, key, value, lease, ok := isUpdate(txn); ok {
		savescum.Cov("kine_txn_update")
		return l.update(ctx, rev, key, value, lease)
	}
	if ver, ok := isCompact(txn); ok {
		savescum.Cov("kine_txn_compact")
		return l.compact(ctx, ver)
	}
	return nil, ErrNotSupported
}

type ResponseHeader struct {
	Revision int64
}

type RangeResponse struct {
	Header *etcdserverpb.ResponseHeader
	Kvs    []*KeyValue
	More   bool
	Count  int64
}
