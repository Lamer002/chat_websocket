package main

// main.go (клиент) — точка входа консольного клиента.
// Здесь мы: спрашиваем адрес сервера и имя, подключаемся по WebSocket,
// регистрируемся, запускаем фоновую горутину-приёмник и главный цикл ввода.

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"strings"

	"lanchat/protocol"

	"github.com/gorilla/websocket"
)

func main() {
	// Адрес сервера можно передать флагом: -addr 192.168.1.50:8080
	// По умолчанию — локальный сервер.
	addr := flag.String("addr", "localhost:8080", "адрес сервера в виде host:port")
	flag.Parse()

	// Спрашиваем имя и фамилию — это будущая регистрация.
	reader := bufio.NewReader(os.Stdin)
	fmt.Print("Ваше имя: ")
	firstName, _ := reader.ReadString('\n')
	fmt.Print("Ваша фамилия: ")
	lastName, _ := reader.ReadString('\n')
	firstName = strings.TrimSpace(firstName)
	lastName = strings.TrimSpace(lastName)

	// Собираем адрес вида ws://host:port/ws и подключаемся.
	u := url.URL{Scheme: "ws", Host: *addr, Path: "/ws"}
	conn, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		log.Fatal("не удалось подключиться к серверу:", err)
	}
	defer conn.Close()

	// Отправляем регистрацию. Писать в сокет мы будем только из этой (главной) горутины.
	conn.WriteJSON(protocol.Msg{
		Type: protocol.TypeRegister, FirstName: firstName, LastName: lastName,
	})

	// Создаём приложение (состояние экранов) и фоновый приёмник сообщений.
	app := NewApp(conn, firstName+" "+lastName)
	go app.receiveLoop()

	// Ждём register_ok — чтобы знать свой userID до входа в меню.
	<-app.ready

	// Запускаем главный цикл: рисуем меню и читаем ввод пользователя.
	app.Run()
}
