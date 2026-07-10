package main

// ui.go — экранный интерфейс клиента: меню, общий чат, личный чат.
// Клиент — это машина состояний из нескольких экранов. Пользователь ходит
// между ними: меню -> выбрал чат (экран очищается) -> переписка -> "назад" -> меню.
//
// Важно про конкурентность:
//   - В сокет ПИШЕТ только главная горутина (ввод пользователя).
//   - Из сокета ЧИТАЕТ только фоновая горутина receiveLoop.
//   - Общие поля (users, unread, screen) защищаем мьютексом.

import (
	"bufio"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"lanchat/protocol"

	"github.com/gorilla/websocket"
)

// Экраны приложения.
const (
	screenMenu    = iota // список людей + "Общий чат"
	screenGroup          // общий чат
	screenPrivate        // личный чат с конкретным человеком
)

// App хранит всё состояние клиента.
type App struct {
	conn   *websocket.Conn
	myID   string
	myName string

	mu      sync.Mutex        // защищает поля ниже
	users   []protocol.User   // последний список онлайн (без нас самих), отсортирован по имени
	unread  map[string]int    // "group" или peerID -> число непрочитанных
	screen  int               // текущий экран
	peerID   string           // с кем открыт личный чат
	peerName string

	ready chan struct{} // закрывается, когда пришёл register_ok
}

// NewApp создаёт приложение с начальным экраном "меню".
func NewApp(conn *websocket.Conn, myName string) *App {
	return &App{
		conn:   conn,
		myName: myName,
		unread: make(map[string]int),
		screen: screenMenu,
		ready:  make(chan struct{}),
	}
}

// clear очищает экран терминала (ANSI-последовательность).
func (a *App) clear() {
	fmt.Print("\033[2J\033[3J\033[H")
}

// -------------------- ГЛАВНЫЙ ЦИКЛ ВВОДА --------------------

// Run рисует меню и обрабатывает ввод пользователя до выхода.
func (a *App) Run() {
	a.renderMenu()
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())

		// Смотрим, на каком экране мы сейчас, и трактуем ввод соответственно.
		a.mu.Lock()
		screen := a.screen
		a.mu.Unlock()

		if screen == screenMenu {
			a.handleMenuInput(line)
		} else {
			a.handleChatInput(line)
		}
	}
}

// handleMenuInput обрабатывает выбор пункта в меню.
func (a *App) handleMenuInput(line string) {
	// Выход из программы.
	if line == "q" {
		fmt.Println("Пока!")
		a.conn.Close()
		os.Exit(0)
	}

	// "0" — открыть общий чат.
	if line == "0" {
		a.enterGroup()
		return
	}

	// Число N — открыть личный чат с N-м человеком из списка.
	a.mu.Lock()
	users := a.users
	a.mu.Unlock()

	n, err := strconv.Atoi(line)
	if err == nil && n >= 1 && n <= len(users) {
		a.enterPrivate(users[n-1])
		return
	}

	// Непонятный ввод — просто перерисуем меню.
	a.renderMenu()
}

// handleChatInput обрабатывает ввод внутри чата (общего или личного).
func (a *App) handleChatInput(line string) {
	// "/back" — вернуться в меню.
	if line == "/back" {
		a.mu.Lock()
		a.screen = screenMenu
		a.mu.Unlock()
		a.renderMenu()
		return
	}
	// Пустую строку не отправляем.
	if line == "" {
		return
	}

	// Отправляем сообщение в зависимости от текущего экрана.
	a.mu.Lock()
	screen := a.screen
	peer := a.peerID
	a.mu.Unlock()

	if screen == screenGroup {
		a.conn.WriteJSON(protocol.Msg{Type: protocol.TypeGroupMsg, Text: line})
	} else if screen == screenPrivate {
		a.conn.WriteJSON(protocol.Msg{Type: protocol.TypePrivateMsg, To: peer, Text: line})
	}
}

// -------------------- ПЕРЕХОДЫ МЕЖДУ ЭКРАНАМИ --------------------

// enterGroup открывает общий чат: очищает экран и запрашивает историю.
func (a *App) enterGroup() {
	a.mu.Lock()
	a.screen = screenGroup
	a.unread["group"] = 0 // входим — значит прочитали
	a.mu.Unlock()

	a.clear()
	fmt.Println("=== Общий чат ===   (введите /back чтобы вернуться в меню)")
	fmt.Println(strings.Repeat("-", 50))

	// Просим у сервера историю общего канала — она придёт сообщением history.
	a.conn.WriteJSON(protocol.Msg{Type: protocol.TypeHistoryRequest, Chat: "group"})
}

// enterPrivate открывает личный чат с выбранным человеком.
func (a *App) enterPrivate(u protocol.User) {
	a.mu.Lock()
	a.screen = screenPrivate
	a.peerID = u.ID
	a.peerName = u.Name
	a.unread[u.ID] = 0
	a.mu.Unlock()

	a.clear()
	fmt.Printf("=== Личный чат с %s ===   (введите /back чтобы вернуться в меню)\n", u.Name)
	fmt.Println(strings.Repeat("-", 50))

	// Просим историю личной переписки с этим человеком.
	a.conn.WriteJSON(protocol.Msg{Type: protocol.TypeHistoryRequest, Chat: "private", Peer: u.ID})
}

// renderMenu рисует меню: общий чат + список онлайн, с пометками непрочитанного.
func (a *App) renderMenu() {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.clear()
	fmt.Printf("=== МЕНЮ ===   вы вошли как %s (%s)\n", a.myName, a.myID)
	fmt.Println(strings.Repeat("-", 50))

	// Пункт "Общий чат" (всегда под номером 0), с пометкой непрочитанного.
	fmt.Printf(" 0) Общий чат%s\n", unreadMark(a.unread["group"]))

	// Список онлайн-пользователей под номерами 1..N.
	if len(a.users) == 0 {
		fmt.Println("    (пока никого больше нет онлайн)")
	}
	for i, u := range a.users {
		fmt.Printf("%2d) %s%s\n", i+1, u.Name, unreadMark(a.unread[u.ID]))
	}

	fmt.Println(strings.Repeat("-", 50))
	fmt.Println("Введите номер собеседника, 0 — общий чат, q — выход:")
}

// -------------------- ПРИЁМ СООБЩЕНИЙ (ФОНОВАЯ ГОРУТИНА) --------------------

// receiveLoop постоянно читает сообщения от сервера и обрабатывает их.
func (a *App) receiveLoop() {
	for {
		var m protocol.Msg
		if err := a.conn.ReadJSON(&m); err != nil {
			fmt.Println("\nСоединение с сервером закрыто.")
			os.Exit(0)
		}
		a.handleIncoming(m)
	}
}

// handleIncoming решает, что делать с пришедшим сообщением, в зависимости от
// текущего экрана: показать сразу или отложить как "непрочитанное".
func (a *App) handleIncoming(m protocol.Msg) {
	switch m.Type {

	// Регистрация принята — запоминаем свой id и разблокируем главную горутину.
	case protocol.TypeRegisterOK:
		a.mu.Lock()
		a.myID = m.UserID
		a.mu.Unlock()
		close(a.ready)

	// Новый список онлайн — сохраняем (без себя) и, если мы в меню, перерисовываем.
	case protocol.TypeUserList:
		a.mu.Lock()
		a.users = filterAndSort(m.Users, a.myID)
		onMenu := a.screen == screenMenu
		a.mu.Unlock()
		if onMenu {
			a.renderMenu()
		}

	// Сообщение общего чата: показать, если мы в общем чате; иначе — пометить непрочитанным.
	case protocol.TypeGroupMsg:
		a.mu.Lock()
		if a.screen == screenGroup {
			a.mu.Unlock()
			a.printMsg(m)
		} else {
			a.unread["group"]++
			onMenu := a.screen == screenMenu
			a.mu.Unlock()
			if onMenu {
				a.renderMenu()
			}
		}

	// Личное сообщение: определить собеседника (для эха это "to", иначе "from").
	case protocol.TypePrivateMsg:
		a.mu.Lock()
		other := m.From
		if m.From == a.myID {
			other = m.To
		}
		if a.screen == screenPrivate && a.peerID == other {
			a.mu.Unlock()
			a.printMsg(m)
		} else {
			a.unread[other]++
			onMenu := a.screen == screenMenu
			a.mu.Unlock()
			if onMenu {
				a.renderMenu()
			}
		}

	// История: показываем блоком сверху (мы её запросили при входе в чат).
	case protocol.TypeHistory:
		if len(m.Messages) == 0 {
			fmt.Println("(история пуста)")
			fmt.Println(strings.Repeat("-", 50))
			return
		}
		fmt.Println("--- история ---")
		for _, msg := range m.Messages {
			a.printMsg(protocol.Msg{
				Type: msg.Type, From: msg.From, FromName: msg.FromName,
				To: msg.To, Text: msg.Text, Ts: msg.Ts,
			})
		}
		fmt.Println("--- новые сообщения ниже ---")

	// Ошибка от сервера.
	case protocol.TypeError:
		fmt.Println("Ошибка:", m.Message)
	}
}

// printMsg печатает одно сообщение в виде "[время] Имя: текст".
func (a *App) printMsg(m protocol.Msg) {
	// Своё имя показываем как "Вы".
	name := m.FromName
	if m.From == a.myID {
		name = "Вы"
	}
	if name == "" {
		name = m.From
	}
	fmt.Printf("[%s] %s: %s\n", shortTime(m.Ts), name, m.Text)
}

// -------------------- ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ --------------------

// filterAndSort убирает нас самих из списка и сортирует по имени — чтобы номера
// в меню были стабильными и не прыгали.
func filterAndSort(users []protocol.User, myID string) []protocol.User {
	out := make([]protocol.User, 0, len(users))
	for _, u := range users {
		if u.ID != myID {
			out = append(out, u)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// unreadMark возвращает пометку " (N новых)" если есть непрочитанные, иначе пусто.
func unreadMark(n int) string {
	if n > 0 {
		return fmt.Sprintf("   ● %d новых", n)
	}
	return ""
}

// shortTime превращает время ISO 8601 в короткое "ЧЧ:ММ" по местному времени.
func shortTime(ts string) string {
	t, err := time.Parse(time.RFC3339, ts)
	if err != nil {
		return ts
	}
	return t.Local().Format("15:04")
}
