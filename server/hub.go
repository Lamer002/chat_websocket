package main

// hub.go — сердце сервера. HUB (хаб) — это ОДНА горутина, которая единолично
// владеет списком подключённых клиентов (map). Никто другой этот map не трогает.
// Внешний мир общается с хабом ТОЛЬКО через каналы: register / unregister /
// broadcast / directCh. Так мы избегаем гонок данных: у общей map один хозяин.

import (
	"encoding/json"

	"lanchat/protocol"

	"github.com/gorilla/websocket"
)

// Client — один подключённый пользователь на стороне сервера.
type Client struct {
	id        string
	firstName string
	lastName  string
	conn      *websocket.Conn
	send      chan []byte // личная очередь исходящих: сюда кладут байты, писатель их отправляет
}

// direct — задание "доставить сообщение конкретному пользователю по id".
type direct struct {
	to   string
	data []byte
}

// Hub хранит реестр клиентов и каналы для общения с ним.
type Hub struct {
	clients    map[string]*Client // id -> клиент (владеет только горутина Run)
	register   chan *Client       // сюда шлём нового клиента
	unregister chan *Client       // сюда шлём отключившегося клиента
	broadcast  chan []byte        // сюда шлём сообщение "всем" (общий чат)
	directCh   chan direct        // сюда шлём сообщение "одному" (личное/эхо/история)
}

// NewHub создаёт хаб с пустым реестром и готовыми каналами.
func NewHub() *Hub {
	return &Hub{
		clients:    make(map[string]*Client),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		broadcast:  make(chan []byte),
		directCh:   make(chan direct),
	}
}

// Run — главный цикл хаба. Запускается в отдельной горутине (go hub.Run()).
// Он по очереди обрабатывает события из каналов, поэтому map всегда меняется
// только в одном месте и одной горутиной — гонок нет.
func (h *Hub) Run() {
	for {
		select {
		// Новый клиент: добавляем в реестр и рассылаем всем свежий список онлайн.
		case c := <-h.register:
			h.clients[c.id] = c
			h.sendUserList()

		// Клиент ушёл: убираем из реестра, закрываем его очередь, обновляем список.
		case c := <-h.unregister:
			if _, ok := h.clients[c.id]; ok {
				delete(h.clients, c.id)
				close(c.send) // писатель этого клиента завершится, увидев закрытый канал
				h.sendUserList()
			}

		// Общий чат: разослать сообщение всем подключённым.
		case data := <-h.broadcast:
			var dead []*Client
			for _, c := range h.clients {
				// Кладём в очередь клиента без блокировки. Если очередь переполнена —
				// клиент не успевает читать, считаем его "мёртвым" и отключим ниже.
				select {
				case c.send <- data:
				default:
					dead = append(dead, c)
				}
			}
			h.dropDead(dead)

		// Личная доставка: найти клиента по id и положить сообщение в его очередь.
		case d := <-h.directCh:
			if c, ok := h.clients[d.to]; ok {
				select {
				case c.send <- d.data:
				default:
					h.dropDead([]*Client{c})
				}
			}
		}
	}
}

// dropDead отключает клиентов, которые перестали читать свою очередь.
func (h *Hub) dropDead(dead []*Client) {
	if len(dead) == 0 {
		return
	}
	for _, c := range dead {
		if _, ok := h.clients[c.id]; ok {
			delete(h.clients, c.id)
			close(c.send)
			c.conn.Close() // рвём соединение, чтобы разбудить читающую горутину
		}
	}
	h.sendUserList()
}

// sendUserList собирает список онлайн из реестра и рассылает его всем.
// Вызывается только из горутины Run, поэтому читать map здесь безопасно.
func (h *Hub) sendUserList() {
	users := make([]protocol.User, 0, len(h.clients))
	for _, c := range h.clients {
		users = append(users, protocol.User{
			ID:     c.id,
			Name:   c.firstName + " " + c.lastName,
			Online: true,
		})
	}
	data, _ := json.Marshal(protocol.Msg{Type: protocol.TypeUserList, Users: users})

	// Рассылаем без блокировки: медленные клиенты будут отключены при следующей рассылке.
	for _, c := range h.clients {
		select {
		case c.send <- data:
		default:
		}
	}
}
