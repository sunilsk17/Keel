package addrbook

import (
	"reflect"
	"testing"

	"github.com/sunilsk17/Keel/raft"
)

func TestParse(t *testing.T) {
	got, err := Parse("1=a:1, 2=b:2,")
	want := map[raft.NodeID]string{1: "a:1", 2: "b:2"}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, %v", got, err)
	}
	for _, bad := range []string{"", "1", "x=a:1", "0=a:1", "1=", "1=a,1=b"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q) succeeded", bad)
		}
	}
	if ids := Sorted(map[raft.NodeID]string{3: "", 1: "", 2: ""}); !reflect.DeepEqual(ids, []raft.NodeID{1, 2, 3}) {
		t.Fatalf("Sorted = %v", ids)
	}
	if ids, err := IDs("2, 1"); err != nil || !reflect.DeepEqual(ids, []raft.NodeID{2, 1}) {
		t.Fatalf("IDs = %v, %v", ids, err)
	}
}
