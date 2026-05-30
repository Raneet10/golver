package auctionservice

import (
	"encoding/json"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"

	"github.com/raneet/golver/internal/types"
)

const solverSendBuf = 256

var upgrader = websocket.Upgrader{
	// Allow all origins for development. Restrict in production.
	CheckOrigin: func(r *http.Request) bool { return true },
}

type solverConn struct {
	solverID string
	chains   map[uint64]bool
	conn     *websocket.Conn
	send     chan []byte
}

// Hub manages active solver WebSocket connections and routes messages between
// solvers and the AuctionManager. Safe for concurrent use.
type Hub struct {
	conns   map[string]*solverConn
	mu      sync.RWMutex
	manager *AuctionManager
	logger  *zap.Logger
}

// NewHub creates a Hub with an empty solver connection registry.
func NewHub(logger *zap.Logger) *Hub {
	return &Hub{
		conns:  make(map[string]*solverConn),
		logger: logger,
	}
}

func (h *Hub) setManager(m *AuctionManager) {
	h.manager = m
}

// ServeHTTP upgrades the connection and handles the solver session.
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.logger.Error("websocket upgrade failed", zap.Error(err))
		return
	}
	sc := &solverConn{
		conn:   conn,
		chains: make(map[uint64]bool),
		send:   make(chan []byte, solverSendBuf),
	}
	go h.writePump(sc)
	h.readPump(sc) // blocks until the connection closes
}

// readPump processes inbound messages from a solver.
func (h *Hub) readPump(sc *solverConn) {
	defer func() {
		h.unregister(sc.solverID)
		_ = sc.conn.Close()
	}()
	for {
		_, data, err := sc.conn.ReadMessage()
		if err != nil {
			break
		}
		var msg SolverMsg
		if err := json.Unmarshal(data, &msg); err != nil {
			h.logger.Warn("invalid message from solver", zap.Error(err))
			continue
		}
		switch msg.Type {
		case "register":
			sc.solverID = msg.SolverID
			for _, c := range msg.Chains {
				sc.chains[c] = true
			}
			h.register(sc)
			h.logger.Info("solver registered",
				zap.String("solver_id", sc.solverID),
				zap.Any("chains", msg.Chains),
			)
		case "bid":
			if h.manager != nil {
				h.manager.SubmitBid(Bid{
					OrderID:     msg.OrderID,
					SolverID:    sc.solverID,
					FeeBps:      msg.FeeBps,
					EstimatedMs: msg.EstimatedMs,
				})
			}
		}
	}
}

// writePump drains the send channel and writes messages to the solver.
func (h *Hub) writePump(sc *solverConn) {
	defer func() { _ = sc.conn.Close() }()
	for data := range sc.send {
		if err := sc.conn.WriteMessage(websocket.TextMessage, data); err != nil {
			break
		}
	}
}

func (h *Hub) register(sc *solverConn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.conns[sc.solverID] = sc
}

func (h *Hub) unregister(solverID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if sc, ok := h.conns[solverID]; ok {
		close(sc.send)
		delete(h.conns, solverID)
		h.logger.Info("solver disconnected", zap.String("solver_id", solverID))
	}
}

// Broadcast sends the order to all solvers that support destChainID.
func (h *Hub) Broadcast(order types.DecodedOrder, destChainID uint64) {
	data, err := json.Marshal(ServiceMsg{Type: "order", Order: &order})
	if err != nil {
		return
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, sc := range h.conns {
		if !sc.chains[destChainID] {
			continue
		}
		select {
		case sc.send <- data:
		default:
			h.logger.Warn("solver send buffer full, skipping broadcast",
				zap.String("solver_id", sc.solverID),
			)
		}
	}
}

// Notify sends a won/lost result to a specific solver.
func (h *Hub) Notify(solverID, msgType, orderID string) {
	h.mu.RLock()
	sc, ok := h.conns[solverID]
	h.mu.RUnlock()
	if !ok {
		return
	}
	data, _ := json.Marshal(ServiceMsg{Type: msgType, OrderID: orderID})
	select {
	case sc.send <- data:
	default:
	}
}
