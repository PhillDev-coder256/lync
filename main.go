package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// ---------------- WEBSOCKET HUB ----------------
// Manages high-concurrency client connections and topic-based broadcasting

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

type Subscription struct {
	table string
	conn  *websocket.Conn
}

type BroadcastPayload struct {
	Table   string
	Payload []byte
}

type Hub struct {
	topics     map[string]map[*websocket.Conn]bool
	broadcast  chan BroadcastPayload
	register   chan *websocket.Conn
	unregister chan *websocket.Conn
	subscribe  chan Subscription
	mu         sync.RWMutex
}

func newHub() *Hub {
	return &Hub{
		topics:     make(map[string]map[*websocket.Conn]bool),
		broadcast:  make(chan BroadcastPayload),
		register:   make(chan *websocket.Conn),
		unregister: make(chan *websocket.Conn),
		subscribe:  make(chan Subscription),
	}
}

func (h *Hub) run() {
	for {
		select {
		case ws := <-h.register:
			log.Printf("🔌 New client connected: %s", ws.RemoteAddr())

		case ws := <-h.unregister:
			h.mu.Lock()
			h.removeClient(ws)
			h.mu.Unlock()
			log.Printf("❌ Client disconnected")

		case sub := <-h.subscribe:
			h.mu.Lock()
			if h.topics[sub.table] == nil {
				h.topics[sub.table] = make(map[*websocket.Conn]bool)
			}
			h.topics[sub.table][sub.conn] = true
			h.mu.Unlock()
			log.Printf("📌 Subscription: client interested in table [%s]", sub.table)

		case msg := <-h.broadcast:
			h.mu.RLock()
			if clients, ok := h.topics[msg.Table]; ok {
				for ws := range clients {
					err := ws.WriteMessage(websocket.TextMessage, msg.Payload)
					if err != nil {
						ws.Close()
						// We don't delete here to avoid mutating map during iteration
						// The unregister channel handles cleanup
					}
				}
			}
			h.mu.RUnlock()
		}
	}
}

func (h *Hub) removeClient(ws *websocket.Conn) {
	for table := range h.topics {
		delete(h.topics[table], ws)
	}
}

// ---------------- DB REPLICATION ----------------

const (
	CONN_STR  = "postgres://admin:admin@localhost:5432/lynctest?replication=database&sslmode=disable"
	SLOT_NAME = "lync_replication_slot"
)

var (
	relations = make(map[uint32]*pglogrepl.RelationMessage)
	hub       = newHub()
)

func main() {
	// Start the WebSocket Hub
	go hub.run()

	// 1. WebSocket Route Handler
	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		wsConn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("Upgrade error: %v", err)
			return
		}

		hub.register <- wsConn

		// Keep-alive listener for subscriptions
		go func(c *websocket.Conn) {
			defer func() {
				hub.unregister <- c
				c.Close()
			}()

			for {
				_, msg, err := c.ReadMessage()
				if err != nil {
					break
				}

				var cmd struct {
					Command string `json:"command"`
					Table   string `json:"table"`
				}

				if err := json.Unmarshal(msg, &cmd); err == nil {
					if cmd.Command == "subscribe" && cmd.Table != "" {
						hub.subscribe <- Subscription{table: cmd.Table, conn: c}
					}
				}
			}
		}(wsConn)
	})

	// 2. Start Web Server
	go func() {
		log.Println("🌐 WebSocket Server listening on :8080/ws")
		if err := http.ListenAndServe(":8080", nil); err != nil {
			log.Fatalf("Server failed: %v", err)
		}
	}()

	// 3. Postgres Logical Replication Setup
	ctx := context.Background()
	pgConn, err := pgconn.Connect(ctx, CONN_STR)
	if err != nil {
		log.Fatalf("Unable to connect to database: %v", err)
	}
	defer pgConn.Close(ctx)

	// Create a temporary replication slot
	_, _ = pglogrepl.CreateReplicationSlot(ctx, pgConn, SLOT_NAME, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{Temporary: true},
	)

	// Start streaming changes from 'lync_pub' publication
	err = pglogrepl.StartReplication(ctx, pgConn, SLOT_NAME, 0, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", "publication_names 'lync_pub'"},
	})
	if err != nil {
		log.Fatalf("Start replication failed: %v. (Did you create the publication?)", err)
	}

	log.Println("🐘 Postgres Replication Stream Active")

	var clientPos pglogrepl.LSN
	nextUpdate := time.Now().Add(10 * time.Second)

	// 4. Main Replication Loop
	for {
		if time.Now().After(nextUpdate) {
			_ = pglogrepl.SendStandbyStatusUpdate(ctx, pgConn, pglogrepl.StandbyStatusUpdate{
				WALWritePosition: clientPos,
			})
			nextUpdate = time.Now().Add(10 * time.Second)
		}

		recvCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		msg, err := pgConn.ReceiveMessage(recvCtx)
		cancel()

		if err != nil {
			if pgconn.Timeout(err) {
				continue
			}
			log.Fatalf("Replication stream broken: %v", err)
		}

		if copyData, ok := msg.(*pgproto3.CopyData); ok {
			switch copyData.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				pkm, _ := pglogrepl.ParsePrimaryKeepaliveMessage(copyData.Data[1:])
				if pkm.ReplyRequested {
					nextUpdate = time.Time{}
				}
			case pglogrepl.XLogDataByteID:
				xld, _ := pglogrepl.ParseXLogData(copyData.Data[1:])
				processWAL(xld.WALData)
				clientPos = xld.WALStart + pglogrepl.LSN(len(xld.WALData))
			}
		}
	}
}

// ---------------- WAL PROCESSOR ----------------

func processWAL(data []byte) {
	msg, err := pglogrepl.Parse(data)
	if err != nil {
		log.Printf("Parse error: %v", err)
		return
	}

	switch m := msg.(type) {
	case *pglogrepl.RelationMessage:
		relations[m.RelationID] = m
	case *pglogrepl.InsertMessage:
		rel := relations[m.RelationID]
		values := decodeTuple(rel, m.Tuple)
		push(rel.RelationName, "INSERT", values)
	case *pglogrepl.UpdateMessage:
		rel := relations[m.RelationID]
		values := decodeTuple(rel, m.NewTuple)
		push(rel.RelationName, "UPDATE", values)
	case *pglogrepl.DeleteMessage:
		rel := relations[m.RelationID]
		values := decodeTuple(rel, m.OldTuple)
		push(rel.RelationName, "DELETE", values)
	}
}

func decodeTuple(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) map[string]interface{} {
	values := make(map[string]interface{})
	if tuple == nil {
		return values
	}

	for idx, col := range tuple.Columns {
		colName := rel.Columns[idx].Name
		rawData := col.Data

		switch rel.Columns[idx].DataType {
		case 20, 23: // Ints
			values[colName] = string(rawData)
		case 16: // Bool
			values[colName] = (string(rawData) == "t")
		case 114, 3802: // JSON
			var j interface{}
			_ = json.Unmarshal(rawData, &j)
			values[colName] = j
		default:
			values[colName] = string(rawData)
		}
	}
	return values
}

func push(table, action string, data map[string]interface{}) {
	payload := map[string]interface{}{
		"action": action,
		"table":  table,
		"data":   data,
		"at":     time.Now().Format(time.RFC3339),
	}

	b, err := json.Marshal(payload)
	if err != nil {
		return
	}

	hub.broadcast <- BroadcastPayload{
		Table:   table,
		Payload: b,
	}
	fmt.Printf("📢 [%s] %s\n", action, table)
}
