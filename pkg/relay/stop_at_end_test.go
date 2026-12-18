package relay_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/zerodha/kaf-relay/pkg/relay"
)

func TestStopAtEndSnapshot(t *testing.T) {
	const topic = "orders"
	src := newCluster(t, topic, 3)

	produce(t, src, topic, 0, "existing-0", "snapshot-0", "late-0", "late-0-again")
	produce(t, src, topic, 1, "snapshot-1a", "snapshot-1b", "late-1")
	produce(t, src, topic, 2, "late-on-empty-partition")

	// Present a startup snapshot behind the current log end, as happens when
	// producers append records after ListOffsets but before the first fetch.
	ends := map[int32]int64{0: 2, 1: 2, 2: 0}
	src.ControlKey(kmsg.NewPtrListOffsetsRequest().Key(), func(req kmsg.Request) (kmsg.Response, error, bool) {
		src.KeepControl()
		list := req.(*kmsg.ListOffsetsRequest)
		resp := list.ResponseKind().(*kmsg.ListOffsetsResponse)
		for _, requested := range list.Topics {
			result := kmsg.ListOffsetsResponseTopic{Topic: requested.Topic}
			for _, p := range requested.Partitions {
				if p.Timestamp != -1 {
					return nil, nil, false
				}
				result.Partitions = append(result.Partitions, kmsg.ListOffsetsResponseTopicPartition{
					Partition: p.Partition, Offset: ends[p.Partition],
				})
			}
			resp.Topics = append(resp.Topics, result)
		}
		return resp, nil, true
	})

	target := newMemTarget(topic)
	target.offsets[0] = 1
	tp := relay.Topic{SourceTopic: topic, TargetTopic: topic, AutoTargetPartition: true}
	r := newRelayWithConfig(t, []*kfake.Cluster{src}, target, tp, relay.RelayCfg{StopAtEnd: true})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() != nil {
		t.Fatal("relay did not stop after forwarding the snapshot")
	}
	want := map[int32][]string{0: {"snapshot-0"}, 1: {"snapshot-1a", "snapshot-1b"}}
	if got := target.received(); !reflect.DeepEqual(got, want) {
		t.Fatalf("forwarded %v, want %v", got, want)
	}
}
