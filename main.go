package main

import (
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// --- 数据结构 ---

type Message struct {
	Type    string      `json:"type"`
	Payload interface{} `json:"payload"`
}

type GameState struct {
	Heaps          []int          `json:"heaps"`
	Turn           int            `json:"turn"`
	Status         string         `json:"status"`
	Winner         int            `json:"winner"`
	Scores         map[int]int    `json:"scores"`
	PlayerNames    map[int]string `json:"playerNames"`
	Mode           string         `json:"mode"`
	CurrentMaxTake int            `json:"currentMaxTake"`
}

type ChatMessage struct {
	SenderName string `json:"senderName"`
	Content    string `json:"content"`
	IsSystem   bool   `json:"isSystem"`
	IsSelf     bool   `json:"isSelf"`
	Role       string `json:"role"`
}

type Room struct {
	ID         string
	Players    map[int]*websocket.Conn
	Spectators map[*websocket.Conn]string
	Names      map[int]string
	State      GameState
	Scores     map[int]int
	// 记录每个玩家(1或2)下一次行动的限制 (仅过热模式使用)
	PlayerLimits map[int]int
	mutex        sync.Mutex
}

var (
	rooms      = make(map[string]*Room)
	roomsMutex sync.Mutex
	upgrader   = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
)

func main() {
	rand.Seed(time.Now().UnixNano())
	http.Handle("/", http.FileServer(http.Dir("./static")))
	http.HandleFunc("/ws", handleWebSocket)

	fmt.Println("🚀 路由支持版服务器启动在 :8181")
	log.Fatal(http.ListenAndServe("0.0.0.0:8181", nil))
}

func handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	var currentRoomID string
	var myRoleID int // 1=P1, 2=P2, 0=Spectator
	var myName string

	for {
		var msg Message
		err := conn.ReadJSON(&msg)
		if err != nil {
			if currentRoomID != "" {
				handleDisconnect(currentRoomID, myRoleID, conn, myName)
			}
			break
		}

		switch msg.Type {
		case "create":
			data := msg.Payload.(map[string]interface{})
			myName = data["nickname"].(string)

			mode := "normal"
			if m, ok := data["mode"].(string); ok {
				mode = m
			}
			currentRoomID, myRoleID = handleCreateRoom(conn, myName, mode)

		case "join":
			data := msg.Payload.(map[string]interface{})
			roomID := data["roomId"].(string)
			myName = data["nickname"].(string)
			currentRoomID, myRoleID = handleJoinRoom(conn, roomID, myName)

		case "move":
			data := msg.Payload.(map[string]interface{})
			handleMove(currentRoomID, myRoleID, int(data["heapIdx"].(float64)), int(data["count"].(float64)))

		case "chat":
			content := msg.Payload.(string)
			handleChat(currentRoomID, myRoleID, myName, content)

		case "restart":
			handleRestart(currentRoomID)

		case "disband":
			fmt.Printf("收到解散请求: 房间=%s, 玩家=%d\n", currentRoomID, myRoleID)
			handleDisband(currentRoomID, myRoleID)
		}
	}
}

// --- 业务逻辑 ---

func handleCreateRoom(conn *websocket.Conn, nickname string, mode string) (string, int) {
	roomID := fmt.Sprintf("%04d", rand.Intn(10000))

	if mode != "overheat" {
		mode = "normal"
	}

	roomsMutex.Lock()
	room := &Room{
		ID:           roomID,
		Players:      make(map[int]*websocket.Conn),
		Spectators:   make(map[*websocket.Conn]string),
		Names:        make(map[int]string),
		Scores:       map[int]int{1: 0, 2: 0},
		PlayerLimits: map[int]int{1: 3, 2: 3},
		State: GameState{
			Heaps:          []int{3, 5, 7},
			Turn:           1,
			Status:         "waiting",
			Scores:         map[int]int{1: 0, 2: 0},
			PlayerNames:    map[int]string{},
			Mode:           mode,
			CurrentMaxTake: 3,
		},
	}
	room.Players[1] = conn
	room.Names[1] = nickname
	room.State.PlayerNames[1] = nickname
	rooms[roomID] = room
	roomsMutex.Unlock()

	conn.WriteJSON(Message{Type: "joined_success", Payload: map[string]interface{}{
		"roomId": roomID, "playerId": 1, "role": "player",
	}})

	sendState(room)
	return roomID, 1
}

func handleJoinRoom(conn *websocket.Conn, roomID string, nickname string) (string, int) {
	roomsMutex.Lock()
	room, exists := rooms[roomID]
	roomsMutex.Unlock()

	if !exists {
		conn.WriteJSON(Message{Type: "error", Payload: "房间不存在"})
		return "", 0
	}

	room.mutex.Lock()
	defer room.mutex.Unlock()

	roleID := 0
	roleStr := "spectator"

	// 检测重连逻辑
	// 如果昵称匹配 P1 且 P1 连接不在(或断开)，认为是 P1 重连
	if room.Names[1] == nickname {
		if _, active := room.Players[1]; !active {
			roleID = 1
			roleStr = "player"
			room.Players[1] = conn // 恢复连接
			broadcastChat(room, "", fmt.Sprintf("玩家 %s 重新连接了！", nickname), true, "")
			// 立即发送成功消息和状态
			conn.WriteJSON(Message{Type: "joined_success", Payload: map[string]interface{}{
				"roomId": roomID, "playerId": roleID, "role": roleStr,
			}})
			sendState(room)
			return roomID, roleID
		}
	}
	// 同理检测 P2 重连
	if room.Names[2] == nickname {
		if _, active := room.Players[2]; !active {
			roleID = 2
			roleStr = "player"
			room.Players[2] = conn
			broadcastChat(room, "", fmt.Sprintf("玩家 %s 重新连接了！", nickname), true, "")
			conn.WriteJSON(Message{Type: "joined_success", Payload: map[string]interface{}{
				"roomId": roomID, "playerId": roleID, "role": roleStr,
			}})
			sendState(room)
			return roomID, roleID
		}
	}

	// 如果不是重连，走正常加入逻辑
	// 注意：这里要确保 P2 位置是空的 (即 Names 里没有注册过 P2，或者 P2 彻底退出了)
	// 简单起见，如果 Names[2] 为空，就认为是新 P2
	if _, p2Exists := room.Names[2]; !p2Exists {
		roleID = 2
		roleStr = "player"
		room.Players[2] = conn
		room.Names[2] = nickname
		room.State.PlayerNames[2] = nickname
		room.State.Status = "playing"
		broadcastChat(room, "", fmt.Sprintf("玩家 %s 加入了对局！", nickname), true, "")
	} else {
		roleID = 0
		room.Spectators[conn] = nickname
		broadcastChat(room, "", fmt.Sprintf("观众 %s 搬着小板凳来围观了", nickname), true, "")
	}

	room.State.Scores = room.Scores

	conn.WriteJSON(Message{Type: "joined_success", Payload: map[string]interface{}{
		"roomId": roomID, "playerId": roleID, "role": roleStr,
	}})

	sendState(room)
	return roomID, roleID
}

func handleMove(roomID string, playerID int, heapIdx, count int) {
	if playerID == 0 {
		return
	}

	roomsMutex.Lock()
	room, exists := rooms[roomID]
	roomsMutex.Unlock()
	if !exists {
		return
	}

	room.mutex.Lock()
	defer room.mutex.Unlock()

	state := &room.State
	if state.Status != "playing" || state.Turn != playerID {
		return
	}

	realIdx := heapIdx - 1
	if realIdx < 0 || realIdx >= len(state.Heaps) {
		return
	}

	if count < 1 || count > state.Heaps[realIdx] {
		return
	}

	limit := 3
	if state.Mode == "overheat" {
		limit = room.PlayerLimits[playerID]
	}

	if count > limit {
		return
	}

	state.Heaps[realIdx] -= count
	playerName := room.Names[playerID]
	broadcastChat(room, "", fmt.Sprintf("%s 从第 %d 堆拿走了 %d 个", playerName, heapIdx, count), true, "")

	if state.Mode == "overheat" {
		newLimit := 4 - count
		if newLimit < 1 {
			newLimit = 1
		}
		room.PlayerLimits[playerID] = newLimit
	} else {
		room.PlayerLimits[playerID] = 3
	}

	sum := 0
	for _, v := range state.Heaps {
		sum += v
	}

	if sum == 0 {
		state.Status = "finished"
		winner := 3 - playerID
		state.Winner = winner
		room.Scores[winner]++
		state.Scores = room.Scores
		winnerName := room.Names[winner]
		broadcastChat(room, "", fmt.Sprintf("🏆 %s 获胜！", winnerName), true, "")
	} else {
		nextPlayer := 3 - playerID
		state.Turn = nextPlayer

		if state.Mode == "overheat" {
			state.CurrentMaxTake = room.PlayerLimits[nextPlayer]
		} else {
			state.CurrentMaxTake = 3
		}
	}
	sendState(room)
}

func handleChat(roomID string, playerID int, senderName string, content string) {
	roomsMutex.Lock()
	room, exists := rooms[roomID]
	roomsMutex.Unlock()
	if !exists {
		return
	}

	room.mutex.Lock()
	defer room.mutex.Unlock()

	roleTag := "spectator"
	if playerID == 1 {
		roleTag = "p1"
	}
	if playerID == 2 {
		roleTag = "p2"
	}

	broadcastChat(room, senderName, content, false, roleTag)
}

func handleRestart(roomID string) {
	roomsMutex.Lock()
	room, exists := rooms[roomID]
	roomsMutex.Unlock()
	if !exists {
		return
	}

	room.mutex.Lock()
	defer room.mutex.Unlock()

	if room.State.Status != "finished" {
		return
	}

	nextStartPlayer := 1
	if room.State.Winner != 0 {
		nextStartPlayer = 3 - room.State.Winner
	}

	room.State.Heaps = []int{3, 5, 7}
	room.State.Status = "playing"
	room.State.Winner = 0
	room.State.Turn = nextStartPlayer
	room.State.Scores = room.Scores

	room.PlayerLimits[1] = 3
	room.PlayerLimits[2] = 3
	room.State.CurrentMaxTake = 3

	startName := room.Names[nextStartPlayer]
	broadcastChat(room, "", fmt.Sprintf("🔄 游戏重置！%s 先手", startName), true, "")
	sendState(room)
}

func handleDisband(roomID string, playerID int) {
	roomsMutex.Lock()
	room, exists := rooms[roomID]
	if !exists {
		roomsMutex.Unlock()
		return
	}

	if playerID != 1 {
		roomsMutex.Unlock()
		return
	}

	delete(rooms, roomID)
	roomsMutex.Unlock()

	broadcast(room, Message{Type: "room_closed", Payload: "房主已解散房间"})
}

func handleDisconnect(roomID string, playerID int, conn *websocket.Conn, name string) {
	roomsMutex.Lock()
	room, exists := rooms[roomID]
	roomsMutex.Unlock()

	if !exists {
		return
	}

	room.mutex.Lock()
	defer room.mutex.Unlock()

	if playerID == 0 {
		delete(room.Spectators, conn)
		broadcastChat(room, "", fmt.Sprintf("观众 %s 离开了", name), true, "")
	} else {
		// 玩家断线
		// 1. 删除连接引用，但保留 room.Names 和 room.Scores
		delete(room.Players, playerID)

		// 2. 广播通知，而不是结束游戏
		broadcastChat(room, "", fmt.Sprintf("⚠️ 玩家 %s 掉线了 (等待重连...)", name), true, "")
	}
}

// --- 辅助函数 ---

func broadcastChat(room *Room, sender string, content string, isSystem bool, role string) {
	msg := ChatMessage{
		SenderName: sender,
		Content:    content,
		IsSystem:   isSystem,
		Role:       role,
	}
	broadcast(room, Message{Type: "chat", Payload: msg})
}

func sendState(room *Room) {
	broadcast(room, Message{Type: "update", Payload: room.State})
}

func broadcast(room *Room, msg Message) {
	if p1, ok := room.Players[1]; ok {
		p1.WriteJSON(msg)
	}
	if p2, ok := room.Players[2]; ok {
		p2.WriteJSON(msg)
	}
	for s := range room.Spectators {
		s.WriteJSON(msg)
	}
}
