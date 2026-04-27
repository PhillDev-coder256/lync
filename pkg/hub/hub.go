package hub
package hub

import (
	"log"
	"sync"
	"github.com/gorilla/websocket"
)

type BroadcastPayload struct {
	Table   string
	Payload []byte
}

type Subscription struct {
	Table string
	Conn  *websocket.Conn
}

type Hub struct {
	Topics     map[string]map[*websocket.Conn]bool
	Broadcast  chan BroadcastPayload
	Register   chan *websocket.Conn
	Unregister chan *websocket.Conn
	Subscribe  chan Subscription
	mu         sync.Mutex
}

func NewHub() *Hub {
	return &Hub{
		Topics:     make(map[string]map[*websocket.Conn]bool),
		Broadcast:  make(chan BroadcastPayload),
		Register:   make(chan *websocket.Conn),
		Unregister: make(chan *websocket.Conn),
		Subscribe:  make(chan Subscription),
	}
}

func (h *Hub) Run() {
	for {
		select {
		case sub := <-h.Subscribe:
			h.mu.Lock()
			if h.Topics[sub.Table] == nil {
				h.Topics[sub.Table] = make(map[*websocket.Conn]bool)
			}
			h.Topics[sub.Table][sub.Conn] = true
			h.mu.Unlock()
			log.Printf("✔ Client subscribed to: %s", sub.Table)

		case msg := <-h.Broadcast:
			h.mu.Lock()
			if clients, ok := h.Topics[msg.Table]; ok {
				for conn := range clients {
					err := conn.WriteMessage(websocket.TextMessage, msg.Payload)
					if err != nil {
						conn.Close()
						delete(clients, conn)
					}
				}
			}
			h.mu.Unlock()
		}
	}
}