package main

// main.go — точка входа сервера.
// Здесь мы: поднимаем HTTP-сервер на Gin, отдаём маршрут GET /ws, апгрейдим
// соединение в WebSocket через gorilla, и на каждом клиенте крутим две горутины:
// одна ЧИТАЕТ сокет, другая (writePump) ПИШЕТ в сокет. Правило gorilla: писать
// в одно соединение можно только из одной горутины.

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"lanchat/protocol"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// upgrader превращает обычный HTTP-запрос в WebSocket-соединение.
// CheckOrigin разрешает любой источник — для учебного проекта это удобно.
var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// Глобальные объекты сервера: база, хаб и счётчик для генерации id пользователей.
var (
	store       *Store
	hub         *Hub
	userCounter int64
)

func main() {
	// 1) Открываем базу и создаём таблицы.
	var err error
	store, err = OpenStore("chat.db")
	if err != nil {
		log.Fatal("не удалось открыть базу:", err)
	}

	// 2) Продолжаем нумерацию id с того места, где остановились в прошлый запуск.
	n, _ := store.CountUsers()
	atomic.StoreInt64(&userCounter, int64(n))

	// 3) Запускаем хаб в отдельной горутине.
	hub = NewHub()
	go hub.Run()

	// 4) Поднимаем HTTP-сервер на Gin и вешаем маршрут WebSocket.
	r := gin.Default()
	r.GET("/ws", wsHandler)

	log.Println("Сервер запущен на http://localhost:8080 (WebSocket: /ws)")
	if err := r.Run(":8080"); err != nil {
		log.Fatal(err)
	}
}

// wsHandler вызывается Gin на каждый запрос GET /ws.
func wsHandler(c *gin.Context) {
	// Апгрейдим HTTP -> WebSocket.
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Println("не удалось апгрейдить соединение:", err)
		return
	}
	log.Println("клиент подключился:", conn.RemoteAddr())
	handleConn(conn)
}

// handleConn обслуживает одно соединение от начала (регистрации) до конца.
func handleConn(conn *websocket.Conn) {
	// Первое сообщение обязано быть регистрацией.
	var first protocol.Msg
	if err := conn.ReadJSON(&first); err != nil {
		conn.Close()
		return
	}
	if first.Type != protocol.TypeRegister {
		sendErr(conn, "ожидалась регистрация (register)")
		conn.Close()
		return
	}

	// Генерируем уникальный id вида "u1", "u2", ... и сохраняем пользователя в базу.
	id := fmt.Sprintf("u%d", atomic.AddInt64(&userCounter, 1))
	if err := store.SaveUser(id, first.FirstName, first.LastName); err != nil {
		log.Println("не удалось сохранить пользователя:", err)
	}

	// Создаём клиента с личной очередью исходящих сообщений.
	client := &Client{
		id:        id,
		firstName: first.FirstName,
		lastName:  first.LastName,
		conn:      conn,
		send:      make(chan []byte, 64),
	}

	// Запускаем горутину-писателя: она единственная пишет в этот сокет.
	go writePump(client)

	// Отвечаем register_ok. Клиент ещё не в хабе, поэтому пишем в его очередь напрямую
	// (это безопасно: закрыть очередь может только хаб, а его тут ещё нет).
	okBytes, _ := json.Marshal(protocol.Msg{Type: protocol.TypeRegisterOK, UserID: id})
	client.send <- okBytes

	// Регистрируем клиента в хабе — теперь он в общем реестре и получает user_list.
	hub.register <- client

	// Входим в цикл чтения. Он завершится, когда клиент отключится.
	readPump(client)
}

// writePump — единственная горутина, которая пишет в сокет клиента.
// Она забирает байты из личной очереди send и отправляет их в сеть.
func writePump(c *Client) {
	for data := range c.send {
		if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
			break
		}
	}
	// Очередь закрыл хаб (клиент отключился) — закрываем и соединение.
	c.conn.Close()
}

// readPump — горутина, которая читает сообщения от клиента и обрабатывает их.
func readPump(c *Client) {
	// Когда чтение прервётся (клиент ушёл) — снимем его с учёта и пометим офлайн.
	defer func() {
		hub.unregister <- c
		store.SetOnline(c.id, false)
	}()

	for {
		var m protocol.Msg
		// Ошибка чтения = клиент отключился, выходим из цикла.
		if err := c.conn.ReadJSON(&m); err != nil {
			return
		}

		switch m.Type {
		// Общий чат: сохранить в базу и разослать всем через хаб.
		case protocol.TypeGroupMsg:
			ts := time.Now().UTC().Format(time.RFC3339)
			store.SaveMessage(c.id, "", true, m.Text, ts)
			out, _ := json.Marshal(protocol.Msg{
				Type: protocol.TypeGroupMsg, From: c.id, FromName: c.firstName, Text: m.Text, Ts: ts,
			})
			hub.broadcast <- out

		// Личное сообщение: сохранить, доставить адресату и отправить эхо себе.
		case protocol.TypePrivateMsg:
			ts := time.Now().UTC().Format(time.RFC3339)
			store.SaveMessage(c.id, m.To, false, m.Text, ts)
			out, _ := json.Marshal(protocol.Msg{
				Type: protocol.TypePrivateMsg, From: c.id, FromName: c.firstName, To: m.To, Text: m.Text, Ts: ts,
			})
			hub.directCh <- direct{to: m.To, data: out}  // адресату
			hub.directCh <- direct{to: c.id, data: out}   // эхо отправителю (через хаб — безопасно)

		// Запрос истории: достать из базы нужную переписку и отправить обратно.
		case protocol.TypeHistoryRequest:
			var msgs []protocol.Message
			if m.Chat == "group" {
				msgs, _ = store.GroupHistory()
			} else {
				msgs, _ = store.PrivateHistory(c.id, m.Peer)
			}
			out, _ := json.Marshal(protocol.Msg{
				Type: protocol.TypeHistory, Chat: m.Chat, Peer: m.Peer, Messages: msgs,
			})
			hub.directCh <- direct{to: c.id, data: out}
		}
	}
}

// sendErr отправляет сообщение об ошибке прямо в сокет.
// Используется только до старта writePump, поэтому писать в сокет тут безопасно.
func sendErr(conn *websocket.Conn, text string) {
	b, _ := json.Marshal(protocol.Msg{Type: protocol.TypeError, Message: text})
	conn.WriteMessage(websocket.TextMessage, b)
}
