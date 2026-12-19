package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type Handshake struct {
	IP     string `json:"ip"`
	Mask   string `json:"mask"`
	Role   string `json:"role"`
	HostIP string `json:"host_ip"`
	Room   string `json:"room"`
	Peers  int    `json:"peers"`
}

type Client struct {
	ip     string
	ipByte byte
	name   string
	conn   *websocket.Conn
	send   chan []byte
	room   *Room
}

type Room struct {
	mu      sync.RWMutex
	name    string
	clients map[byte]*Client
	host    *Client
}

var (
	roomsMu  sync.Mutex
	rooms    = make(map[string]*Room)
	upgrader = websocket.Upgrader{
		ReadBufferSize:  4096,
		WriteBufferSize: 4096,
		CheckOrigin:     func(r *http.Request) bool { return true },
	}
)

func getRoom(name string) *Room {
	roomsMu.Lock()
	defer roomsMu.Unlock()
	r, ok := rooms[name]
	if !ok {
		r = &Room{
			name:    name,
			clients: make(map[byte]*Client),
		}
		rooms[name] = r
	}
	return r
}

func (r *Room) addClient(conn *websocket.Conn, name, mode string) (*Client, Handshake, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var ipByte byte
	for b := byte(10); b <= 250; b++ {
		if _, used := r.clients[b]; !used {
			ipByte = b
			break
		}
	}
	if ipByte == 0 {
		return nil, Handshake{}, fmt.Errorf("room full")
	}

	ip := fmt.Sprintf("10.88.0.%d", ipByte)
	c := &Client{
		ip:     ip,
		ipByte: ipByte,
		name:   name,
		conn:   conn,
		send:   make(chan []byte, 256),
		room:   r,
	}
	r.clients[ipByte] = c

	role := "join"
	if mode == "lobby" {
		role = "lobby"
	} else if mode == "host" || (mode == "auto" && r.host == nil) {
		r.host = c
		role = "host"
	}

	hostIP := ""
	if r.host != nil {
		hostIP = r.host.ip
	}

	hs := Handshake{
		IP:     ip,
		Mask:   "0.0.0.0",
		Role:   role,
		HostIP: hostIP,
		Room:   r.name,
		Peers:  len(r.clients),
	}
	return c, hs, nil
}

func (r *Room) removeClient(c *Client) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.clients, c.ipByte)
	if r.host == c {
		r.host = nil
		for _, other := range r.clients {
			r.host = other
			break
		}
	}
	close(c.send)
}

func (r *Room) routePacket(src *Client, pkt []byte) {
	if len(pkt) < 20 || (pkt[0]>>4) != 4 {
		return
	}
	d0, d1, d2, d3 := pkt[16], pkt[17], pkt[18], pkt[19]
	isBroadcast := (d0 == 255 && d1 == 255 && d2 == 255 && d3 == 255) ||
		(d0 == 10 && d1 == 88 && d2 == 0 && d3 == 255) ||
		((d0 & 0xF0) == 224)

	r.mu.RLock()
	defer r.mu.RUnlock()

	if isBroadcast {
		for _, peer := range r.clients {
			if peer == src {
				continue
			}
			select {
			case peer.send <- pkt:
			default:
			}
		}
		return
	}

	if d0 == 10 && d1 == 88 && d2 == 0 {
		if peer, ok := r.clients[d3]; ok && peer != src {
			select {
			case peer.send <- pkt:
			default:
			}
		}
	}
}

func handleWS(w http.ResponseWriter, r *http.Request) {
	roomName := r.URL.Query().Get("room")
	if roomName == "" {
		roomName = "crusader"
	}
	playerName := r.URL.Query().Get("name")
	if playerName == "" {
		playerName = "Player"
	}
	mode := r.URL.Query().Get("mode")
	if mode == "" {
		mode = "auto"
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	room := getRoom(roomName)
	client, hs, err := room.addClient(conn, playerName, mode)
	if err != nil {
		conn.Close()
		return
	}

	hsBytes, _ := json.Marshal(hs)
	if err := conn.WriteMessage(websocket.TextMessage, hsBytes); err != nil {
		room.removeClient(client)
		conn.Close()
		return
	}

	log.Printf("[+] %s (%s) joined room=%s role=%s host=%s peers=%d",
		client.ip, client.name, roomName, hs.Role, hs.HostIP, hs.Peers)

	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		defer conn.Close()
		for {
			select {
			case pkt, ok := <-client.send:
				if !ok {
					return
				}
				conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				if err := conn.WriteMessage(websocket.BinaryMessage, pkt); err != nil {
					return
				}
			case <-ticker.C:
				conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
					return
				}
			case <-done:
				return
			}
		}
	}()

	conn.SetReadDeadline(time.Now().Add(45 * time.Second))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(45 * time.Second))
		return nil
	})

	for {
		mt, msg, err := conn.ReadMessage()
		if err != nil {
			break
		}
		conn.SetReadDeadline(time.Now().Add(45 * time.Second))
		if mt == websocket.BinaryMessage {
			room.routePacket(client, msg)
		}
	}

	close(done)
	room.removeClient(client)
	log.Printf("[-] %s (%s) left room=%s", client.ip, client.name, roomName)
}

func main() {
	http.HandleFunc("/stronghold-lan", handleWS)
	log.Println("Stronghold LAN Hub listening on 127.0.0.1:18888")
	log.Fatal(http.ListenAndServe("127.0.0.1:18888", nil))
}