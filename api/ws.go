package handler

import (
	"encoding/json"
	"fmt"
	

	"net/http"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true // izinkan semua origin
	},
}

// Struktur user
type User struct {
	Conn     *websocket.Conn
	Username string
}

// Struktur message
type Message struct {
	Type     string `json:"type"`     // login/chat/private
	Username string `json:"username"` // nama pengirim
	Message  string `json:"message"`  // isi chat
	To       string `json:"to"`       // tujuan kalau private
}

// map user aktif
var users = make(map[*websocket.Conn]*User)

// channel broadcast untuk pesan publik
var broadcast = make(chan []byte)

// kirim daftar user aktif
func broadcastUserList() {
	var userList []string
	for _, u := range users {
		userList = append(userList, u.Username)
	}
	data, _ := json.Marshal(map[string]interface{}{
		"type":  "users",
		"users": userList,
	})
	for conn := range users {
		if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
			conn.Close()
			delete(users, conn)
		}
	}
}

// kirim private message ke user tertentu
func sendToUser(username string, payload interface{}) {
	data, _ := json.Marshal(payload)
	for _, user := range users {
		if user.Username == username {
			if err := user.Conn.WriteMessage(websocket.TextMessage, data); err != nil {
				user.Conn.Close()
				delete(users, user.Conn)
				broadcastUserList()
			}
		}
	}
}

// menangani koneksi websocket
func Handler(w http.ResponseWriter, r *http.Request) {
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		http.Error(w, "Gagal upgrade websocket", http.StatusBadRequest)
		return
	}
	defer ws.Close()

	fmt.Println("Client baru terhubung")

	for {
		_, msgBytes, err := ws.ReadMessage()
		if err != nil {
			// hapus user ketika keluar
			if u, ok := users[ws]; ok {
				fmt.Println("User keluar:", u.Username)
				delete(users, ws)
				broadcastUserList()
			}
			break // keluar dari loop
		}

		// decode pesan
		var msg Message
		if err := json.Unmarshal(msgBytes, &msg); err != nil {
			continue
		}

		switch msg.Type {
		case "login":
			fmt.Println("User login:", msg.Username)
			users[ws] = &User{
				Conn:     ws,
				Username: msg.Username,
			}
			broadcastUserList()

		case "chat":
			fmt.Printf("Pesan publik dari %s: %s\n", msg.Username, msg.Message)
			data, _ := json.Marshal(map[string]string{
				"type":     "chat",
				"username": msg.Username,
				"message":  msg.Message,
			})
			broadcast <- data

		case "private":
			fmt.Printf("Pesan private dari %s ke %s: %s\n", msg.Username, msg.To, msg.Message)
			sendToUser(msg.To, map[string]string{
				"type":    "private",
				"from":    msg.Username,
				"message": msg.Message,
			})
		}
	}
}

// goroutine untuk broadcast pesan ke semua user
func HandleMessages() {
	for {
		message := <-broadcast
		for conn := range users {
			if err := conn.WriteMessage(websocket.TextMessage, message); err != nil {
				conn.Close()
				delete(users, conn)
				broadcastUserList()
			}
		}
	}
}
