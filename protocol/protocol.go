// Пакет protocol — это ОБЩИЙ КОНТРАКТ между сервером и клиентом.
// Здесь описаны все типы сообщений, которыми они обмениваются по WebSocket.
// Файл одинаковый и на сервере, и на клиенте: если оба используют один
// и тот же контракт — они гарантированно понимают друг друга.
package protocol

// Константы имён типов сообщений.
// Поле "type" есть у КАЖДОГО сообщения — по нему получатель понимает, что пришло.
const (
	// --- клиент -> сервер ---
	TypeRegister       = "register"        // регистрация: имя и фамилия при старте
	TypeGroupMsg       = "group_msg"       // сообщение в общий канал
	TypePrivateMsg     = "private_msg"     // личное сообщение конкретному пользователю
	TypeHistoryRequest = "history_request" // запрос истории чата (общий или личный)

	// --- сервер -> клиент ---
	TypeRegisterOK = "register_ok" // регистрация принята, выдан userID
	TypeUserList   = "user_list"   // актуальный список онлайн-пользователей
	TypeHistory    = "history"     // история сообщений в ответ на history_request
	TypeError      = "error"       // сообщение об ошибке

	// group_msg и private_msg сервер тоже отправляет клиенту (как новое сообщение),
	// поэтому эти две константы используются в обе стороны.
)

// User — один пользователь в списке онлайн (для сообщения user_list).
type User struct {
	ID     string `json:"id"`     // идентификатор, например "u1"
	Name   string `json:"name"`   // отображаемое имя "Имя Фамилия"
	Online bool   `json:"online"` // сейчас в сети или нет
}

// Message — одно сохранённое сообщение (используется внутри истории).
// По сути это тот же group_msg / private_msg, но взятый из базы.
type Message struct {
	Type     string `json:"type"`           // "group_msg" или "private_msg"
	From     string `json:"from"`           // id отправителя
	FromName string `json:"fromName"`       // имя отправителя (для показа)
	To       string `json:"to,omitempty"`   // id получателя (только для личных)
	Text     string `json:"text"`           // текст сообщения
	Ts       string `json:"ts"`             // время в формате ISO 8601 (RFC3339)
}

// Msg — универсальный "конверт" для любого сообщения по проводу.
// Мы кладём сюда все возможные поля (лишние просто не заполняются, тег
// omitempty убирает их из JSON). Получатель смотрит на Type и берёт нужные поля.
// Такой единый конверт удобен для учебного проекта: одна структура на всё.
type Msg struct {
	Type string `json:"type"` // обязательное поле — тип сообщения

	// поля регистрации (register)
	FirstName string `json:"firstName,omitempty"`
	LastName  string `json:"lastName,omitempty"`

	// ответ на регистрацию (register_ok)
	UserID string `json:"userID,omitempty"`

	// поля сообщения (group_msg / private_msg)
	From     string `json:"from,omitempty"`     // кто отправил (проставляет сервер)
	FromName string `json:"fromName,omitempty"` // имя отправителя
	To       string `json:"to,omitempty"`       // кому (для личного сообщения)
	Text     string `json:"text,omitempty"`     // текст
	Ts       string `json:"ts,omitempty"`       // время

	// список онлайн (user_list)
	Users []User `json:"users,omitempty"`

	// история (history_request / history)
	Chat     string    `json:"chat,omitempty"`     // "group" или "private"
	Peer     string    `json:"peer,omitempty"`     // с кем личная история
	Messages []Message `json:"messages,omitempty"` // сами сообщения истории

	// ошибка (error)
	Message string `json:"message,omitempty"`
}
