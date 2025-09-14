package main

import (

	"fmt"
	"log"
	"net/http"
	"chat-server/api"
)


func main() {
	http.HandleFunc("/ws", handler.Handler)

	// jalankan goroutine broadcast
	go handler.HandleMessages()

	fmt.Println("Server berjalan di :8080")
	if err := http.ListenAndServe(":8080", nil); err != nil {
		log.Fatal("ListenAndServe: ", err)
	}
}
