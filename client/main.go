package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"golang.zx2c4.com/wireguard/tun"
)

type Handshake struct {
	IP     string `json:"ip"`
	Mask   string `json:"mask"`
	Role   string `json:"role"`
	HostIP string `json:"host_ip"`
	Room   string `json:"room"`
	Peers  int    `json:"peers"`
}

func loadConfig(path string) map[string]string {
	cfg := map[string]string{
		"server": "wss://example.com/stronghold-lan",
		"room":   "crusader",
		"name":   "auto",
		"mode":   "auto",
	}
	f, err := os.Open(path)
	if err != nil {
		return cfg
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, ";") || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "[") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) == 2 {
			k := strings.ToLower(strings.TrimSpace(parts[0]))
			v := strings.TrimSpace(parts[1])
			if v != "" {
				cfg[k] = v
			}
		}
	}
	return cfg
}

func runNetsh(args ...string) error {
	cmd := exec.Command("netsh", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("netsh %v: %v (%s)", args, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func shouldForward(pkt []byte) bool {
	if len(pkt) < 20 || (pkt[0]>>4) != 4 {
		return false
	}
	d0, d1, d2, d3 := pkt[16], pkt[17], pkt[18], pkt[19]
	if d0 == 10 && d1 == 88 && d2 == 0 {
		return true
	}
	if d0 == 255 && d1 == 255 && d2 == 255 && d3 == 255 {
		return true
	}
	if (d0 & 0xF0) == 224 {
		return true
	}
	return false
}

func main() {
	dirFlag := flag.String("dir", "", "mod directory")
	flag.Parse()

	modDir := *dirFlag
	if modDir == "" {
		exe, _ := os.Executable()
		modDir = filepath.Dir(exe)
	}
	_ = os.Chdir(modDir)

	cfg := loadConfig(filepath.Join(modDir, "config.ini"))
	playerName := cfg["name"]
	if strings.EqualFold(playerName, "auto") || playerName == "" {
		playerName = os.Getenv("USERNAME")
		if playerName == "" {
			playerName = "Player"
		}
	}

	u, err := url.Parse(cfg["server"])
	if err != nil {
		log.Fatalf("Invalid server URL: %v", err)
	}
	q := u.Query()
	q.Set("room", cfg["room"])
	q.Set("name", playerName)
	q.Set("mode", cfg["mode"])
	u.RawQuery = q.Encode()

	log.Printf("Connecting to %s ...", u.String())
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := dialer.Dial(u.String(), nil)
	if err != nil {
		log.Fatalf("WebSocket connect failed: %v", err)
	}
	defer conn.Close()

	_, hsData, err := conn.ReadMessage()
	if err != nil {
		log.Fatalf("Handshake read failed: %v", err)
	}
	var hs Handshake
	if err := json.Unmarshal(hsData, &hs); err != nil {
		log.Fatalf("Invalid handshake: %v", err)
	}
	log.Printf("Assigned Virtual IP: %s | Role: %s | Host: %s | Peers: %d",
		hs.IP, hs.Role, hs.HostIP, hs.Peers)

	dev, err := tun.CreateTUN("StrongholdLAN", 1420)
	if err != nil {
		log.Fatalf("CreateTUN failed (run as Administrator with wintun.dll): %v", err)
	}
	defer dev.Close()

	// Give Windows a moment to register the adapter
	time.Sleep(500 * time.Millisecond)
	if err := runNetsh("interface", "ip", "set", "address", "name=StrongholdLAN", "static", hs.IP, hs.Mask); err != nil {
		log.Printf("Warning setting IP: %v", err)
	}
	_ = runNetsh("interface", "ip", "set", "interface", "StrongholdLAN", "metric=3")

	readyContent := fmt.Sprintf("MY_IP=%s\r\nHOST_IP=%s\r\nROLE=%s\r\nPLAYER_NAME=%s\r\n",
		hs.IP, hs.HostIP, hs.Role, playerName)
	tmpReady := filepath.Join(modDir, ".ready.tmp")
	finalReady := filepath.Join(modDir, ".ready")
	if err := os.WriteFile(tmpReady, []byte(readyContent), 0644); err != nil {
		log.Fatalf("Failed writing .ready: %v", err)
	}
	_ = os.Rename(tmpReady, finalReady)

	log.Println("StrongholdLAN adapter is UP! Keep this window open while playing.")

	var wsMu sync.Mutex
	errCh := make(chan error, 2)

	// WS -> TUN
	go func() {
		for {
			mt, msg, err := conn.ReadMessage()
			if err != nil {
				errCh <- err
				return
			}
			if mt == websocket.BinaryMessage && len(msg) >= 20 {
				buf := make([]byte, len(msg))
				copy(buf, msg)
				if _, err := dev.Write([][]byte{buf}, 0); err != nil {
					errCh <- err
					return
				}
			}
		}
	}()

	// TUN -> WS
	go func() {
		const batch = 1
		bufs := make([][]byte, batch)
		sizes := make([]int, batch)
		bufs[0] = make([]byte, 2048)
		for {
			n, err := dev.Read(bufs, sizes, 0)
			if err != nil {
				errCh <- err
				return
			}
			for i := 0; i < n; i++ {
				pkt := bufs[i][:sizes[i]]
				if !shouldForward(pkt) {
					continue
				}
				wsMu.Lock()
				conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				werr := conn.WriteMessage(websocket.BinaryMessage, pkt)
				wsMu.Unlock()
				if werr != nil {
					errCh <- werr
					return
				}
			}
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case <-sigCh:
		log.Println("Shutting down StrongholdLAN...")
	case err := <-errCh:
		log.Printf("Connection closed: %v", err)
	}
}