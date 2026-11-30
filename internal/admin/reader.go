package admin

import (
	"context"
	"errors"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
)

type Cluster struct {
	Name            string
	ServerVersion   string
	MatchingMembers int
	WorkerMembers   int
}

type Reader struct {
	client adminservice.AdminServiceClient
}

func NewReader(cc grpc.ClientConnInterface) *Reader {
	return &Reader{client: adminservice.NewAdminServiceClient(cc)}
}

func (r *Reader) ListQueues(ctx context.Context, pageSize int, token []byte) ([]lane.Queue, []byte, error) {
	return nil, nil, errors.New("unimplemented")
}

func (r *Reader) GetDLQTasks(ctx context.Context, category lane.Category, cluster string, pageSize int, token []byte) ([]lane.Row, []byte, error) {
	return nil, nil, errors.New("unimplemented")
}

func (r *Reader) GetNamespace(ctx context.Context, id string) (bool, error) {
	return false, errors.New("unimplemented")
}

func (r *Reader) DeepHealthCheck(ctx context.Context) (bool, error) {
	return false, errors.New("unimplemented")
}

func (r *Reader) DescribeCluster(ctx context.Context) (Cluster, error) {
	return Cluster{}, errors.New("unimplemented")
}
