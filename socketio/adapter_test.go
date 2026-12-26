package socketio

import (
	"fmt"
	"sync"
	"testing"
)

func TestMemoryAdapterRoomsAndLifecycleHooks(t *testing.T) {
	srv := NewServer(Config{})
	nsp := srv.Sockets()
	adapter := nsp.Adapter().(*MemoryAdapter)

	var mu sync.Mutex
	var created, deleted []string
	var joined, left []string

	adapter.OnCreateRoom(func(room string) {
		mu.Lock()
		created = append(created, room)
		mu.Unlock()
	})
	adapter.OnDeleteRoom(func(room string) {
		mu.Lock()
		deleted = append(deleted, room)
		mu.Unlock()
	})
	adapter.OnJoinRoom(func(room, sid string) {
		mu.Lock()
		joined = append(joined, fmt.Sprintf("%s:%s", room, sid))
		mu.Unlock()
	})
	adapter.OnLeaveRoom(func(room, sid string) {
		mu.Lock()
		left = append(left, fmt.Sprintf("%s:%s", room, sid))
		mu.Unlock()
	})

	_ = adapter.AddAll("s1", "room-a", "room-b")
	_ = adapter.AddAll("s2", "room-a")

	if got := adapter.Rooms("s1"); len(got) != 2 || got[0] != "room-a" || got[1] != "room-b" {
		t.Fatalf("Rooms(s1) = %v, want [room-a room-b]", got)
	}
	if got := adapter.SocketIDs("room-a"); len(got) != 2 || got[0] != "s1" || got[1] != "s2" {
		t.Fatalf("SocketIDs(room-a) = %v, want [s1 s2]", got)
	}
	if got := adapter.SocketIDs("room-a", "room-b"); len(got) != 2 {
		t.Fatalf("deduped SocketIDs(room-a, room-b) = %v, want 2 unique", got)
	}

	_ = adapter.Del("s1", "room-b")
	if got := adapter.Rooms("s1"); len(got) != 1 || got[0] != "room-a" {
		t.Fatalf("Rooms(s1) after leave room-b = %v", got)
	}

	_ = adapter.DelAll("s1")
	_ = adapter.DelAll("s2")

	mu.Lock()
	defer mu.Unlock()
	if len(created) != 2 {
		t.Fatalf("expected 2 create-room events, got %v", created)
	}
	if len(deleted) != 2 {
		t.Fatalf("expected 2 delete-room events, got %v", deleted)
	}
	if len(joined) != 3 {
		t.Fatalf("expected 3 join-room events, got %v", joined)
	}
	if len(left) != 3 {
		t.Fatalf("expected 3 leave-room events, got %v", left)
	}
}

func TestMemoryAdapterConcurrentRoomOpsRaceFree(t *testing.T) {
	srv := NewServer(Config{})
	adapter := srv.Sockets().Adapter()

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sid := fmt.Sprintf("sid-%d", id)
			_ = adapter.AddAll(sid, "r1", "r2", "shared")
			_ = adapter.Rooms(sid)
			_ = adapter.SocketIDs("r1", "shared")
			_ = adapter.Del(sid, "r1")
			_ = adapter.DelAll(sid)
		}(i)
	}
	wg.Wait()
	if ids := adapter.SocketIDs(); len(ids) != 0 {
		t.Fatalf("expected empty adapter after DelAll, got %v", ids)
	}
}
