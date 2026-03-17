package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"gopkg.in/yaml.v3"
)

// Configuration
const (
	pollInterval = 2 * time.Second
	cacheSize    = 10 // Number of blocks to cache
)

type Config struct {
	Server struct {
		Port string `yaml:"port"`
	} `yaml:"server"`
	Node struct {
		URL    string `yaml:"url"`
		APIKey string `yaml:"api_key"`
	} `yaml:"node"`
}

var appConfig Config

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true // Allow all origins
	},
}

// Chain API Structs
type ChainResponse struct {
	Success bool            `json:"success"`
	Data    json.RawMessage `json:"data"` // Use RawMessage to defer parsing
}

type ChainStatusData struct {
	Height   int    `json:"height"`
	LastHash string `json:"last_hash"`
}

type Transaction struct {
	Amount      float64            `json:"amount"`
	BlockHash   string             `json:"block_hash"`
	BlockHeight int                `json:"block_height"`
	Fee         int                `json:"fee"`
	From        interface{}        `json:"from"` // Can be int or string
	GasLimit    int                `json:"gas_limit"`
	GasPrice    int                `json:"gas_price"`
	OpCount     int                `json:"op_count"`
	PublicKey   string             `json:"public_key"`
	Receipt     TransactionReceipt `json:"receipt"`
	Signature   string             `json:"signature"`
	Status      string             `json:"status"`
	To          int                `json:"to"`
	TxID        string             `json:"tx_id"`
	Type        interface{}        `json:"type"`                  // Can be int or string
	TypeString  string             `json:"type_string,omitempty"` // Derived from Type
	Timestamp   int64              `json:"timestamp,omitempty"`   // Only available in Block, not Transaction endpoint

	// Fields populated for template convenience
	FormattedAmount string `json:"-"`
	FormattedTime   string `json:"-"`
}

type TransactionReceipt struct {
	Error   string `json:"error"`
	GasUsed int    `json:"gas_used"`
	Status  bool   `json:"status"`
}

type Block struct {
	Hash          string        `json:"hash"`
	PrevHash      string        `json:"prev_hash"`
	Validator     string        `json:"validator"`
	Height        int           `json:"height"`
	Timestamp     int64         `json:"timestamp"`
	Transactions  []Transaction `json:"transactions"`
	TxCount       int           `json:"tx_count,omitempty"`       // Derived
	FormattedTime string        `json:"formatted_time,omitempty"` // Derived
}

type HistoryItem struct {
	Amount          float64 `json:"amount"`
	Asset           string  `json:"asset"`
	BlockHeight     int     `json:"block_height"`
	Counterparty    int     `json:"counterparty"`
	Hash            string  `json:"hash"`
	Timestamp       int64   `json:"timestamp"`
	Type            string  `json:"type"`
	FormattedTime   string  `json:"-"`
	FormattedAmount string  `json:"-"`
}

type AccountInfo struct {
	ID        int           `json:"id"`
	Name      string        `json:"name"`
	Balance   float64       `json:"balance"`
	Nonce     int           `json:"nonce"`
	PublicKey string        `json:"public_key"`
	Data      string        `json:"data"`
	History   []HistoryItem `json:"history"`
}

type HistoryResponse struct {
	Success bool          `json:"success"`
	Data    []HistoryItem `json:"data"`
}

type AccountResponse struct {
	Success bool        `json:"success"`
	Data    AccountInfo `json:"data"`
}

type AccountView struct {
	Info             AccountInfo
	FormattedBalance string
}

// Request to Chain Node to prepare a transaction
type PrepareTxRequest struct {
	Type      int    `json:"type"` // 1 = Transfer
	From      uint64 `json:"from"`
	To        uint64 `json:"to"`
	ToAccount uint64 `json:"to_account"` // Legacy support for Chain API
	Amount    uint64 `json:"amount"`     // Raw Amount
	PublicKey string `json:"public_key"` // Hex String
}

// Response from Chain Node
type PrepareTxResponse struct {
	Success bool `json:"success"`
	Data    struct {
		HashToSign    string `json:"hash_to_sign"` // Hex string
		UnsignedTxHex string `json:"unsigned_tx_hex"`
	} `json:"data"`
}

// Final payload to broadcast
type BroadcastTxRequest struct {
	UnsignedTxHex string `json:"unsigned_tx_hex"`
	Signature     string `json:"signature"`  // Hex string
	PublicKey     string `json:"public_key"` // Hex string
}

type BroadcastResponse struct {
	Success bool `json:"success"`
	Data    struct {
		TxID string `json:"tx_id"`
	} `json:"data"`
	Error string `json:"error"`
}

type ChainNewKeyResponse struct {
	PrivateKeyHex string `json:"private_key_hex"`
	PublicKeyHex  string `json:"public_key_hex"`
}

type ChainCreateAccountRequest struct {
	PublicKey string `json:"public_key"`
}

type ChainCreateAccountResponse struct {
	TxID   string `json:"tx_id"`
	Status string `json:"status"`
}

type ExplorerNewWalletResponse struct {
	PrivateKey string `json:"private_key"`
	PublicKey  string `json:"public_key"`
	TxID       string `json:"tx_id"`
}

type ChainAccountLookupResponse struct {
	AccountNumber uint64 `json:"account_number"`
	Found         bool   `json:"found"`
}

type BlockTransaction struct {
	ID         string      `json:"id"`
	From       uint64      `json:"from"`
	Type       interface{} `json:"type"`
	TypeString string      `json:"-"`
	Fee        float64     `json:"fee"`
	OpCount    uint64      `json:"op_count"`
}

type BlockDetailResponse struct {
	Height        int64              `json:"height"`
	Hash          string             `json:"hash"`
	PrevBlockHash string             `json:"prev_block_hash"`
	Timestamp     int64              `json:"timestamp"`
	Validator     string             `json:"validator"`
	Transactions  []BlockTransaction `json:"transactions"`
}

// Page Data for HTML templates
type PageData struct {
	NodeStatus   string
	LatestHeight int
	Blocks       []Block
	Error        string
	Transaction  *Transaction
	Block        *Block
	BlockDetail  *BlockDetailResponse
	PrevHeight   int64
	NextHeight   int64
	Account      *AccountView
}

// WebSocket Hub
type Hub struct {
	clients      map[*Client]bool
	broadcast    chan Block // Channel to send new blocks to clients
	register     chan *Client
	unregister   chan *Client
	latestBlocks []Block
	mu           sync.RWMutex // Mutex to protect latestBlocks
}

func newHub() *Hub {
	return &Hub{
		broadcast:    make(chan Block),
		register:     make(chan *Client),
		unregister:   make(chan *Client),
		clients:      make(map[*Client]bool),
		latestBlocks: make([]Block, 0, cacheSize),
	}
}

func (h *Hub) run() {
	for {
		select {
		case client := <-h.register:
			h.clients[client] = true
			// Send latest cached blocks to the new client
			h.mu.RLock()
			for _, block := range h.latestBlocks {
				client.send <- block
			}
			h.mu.RUnlock()
		case client := <-h.unregister:
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				close(client.send)
			}
		case block := <-h.broadcast:
			h.mu.Lock()
			// Add new block to cache, remove oldest if cache is full
			if len(h.latestBlocks) >= cacheSize {
				h.latestBlocks = h.latestBlocks[1:] // Remove oldest
			}
			h.latestBlocks = append(h.latestBlocks, block)
			h.mu.Unlock()

			// Send block to all active clients
			for client := range h.clients {
				select {
				case client.send <- block:
				default:
					close(client.send)
					delete(h.clients, client)
				}
			}
		}
	}
}

// WebSocket Client
type Client struct {
	hub  *Hub
	conn *websocket.Conn
	send chan Block // Buffered channel for outgoing messages
}

func (c *Client) writePump() {
	defer func() {
		c.conn.Close()
	}()
	for {
		select {
		case message, ok := <-c.send:
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			w, err := c.conn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}
			json.NewEncoder(w).Encode(message)

			// Add queued chat messages to the current WebSocket message.
			n := len(c.send)
			for i := 0; i < n; i++ {
				json.NewEncoder(w).Encode(<-c.send)
			}

			if err := w.Close(); err != nil {
				return
			}
		}
	}
}

func serveWs(c *gin.Context, hub *Hub) {
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Println("upgrade:", err)
		return
	}
	client := &Client{hub: hub, conn: conn, send: make(chan Block, 256)}
	client.hub.register <- client

	// Allow collection of old clients, don't need to read messages from clients
	go client.writePump()
}

// Poller Routine
func startPoller(hub *Hub) {
	var localHeight int

	// Initial fast sync setup
	status, err := fetchChainStatus()
	if err != nil {
		log.Printf("⚠️ Initial status fetch failed: %v. Defaulting to 0.", err)
		localHeight = 0
	} else {
		localHeight = status.Height - 20
		if localHeight < 0 {
			localHeight = 0
		}
		log.Printf("🦅 Fast Sync: Starting from block #%d", localHeight)
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for range ticker.C {
		log.Println("Polling for new blocks...")
		status, err := fetchChainStatus()
		if err != nil {
			log.Printf("Error fetching chain status: %v", err)
			continue
		}

		if status.Height > localHeight {
			log.Printf("New block detected: remoteHeight=%d, localHeight=%d", status.Height, localHeight)
			for h := localHeight + 1; h <= status.Height; h++ {
				block, err := fetchBlockByHeight(h)
				if err != nil {
					log.Printf("Error fetching block %d: %v", h, err)
					// If we fail to fetch a block, we should probably stop and retry later
					// or handle this more gracefully, e.g., by not updating localHeight
					break
				}
				log.Printf("Fetched block %d with %d transactions", block.Height, len(block.Transactions))
				hub.broadcast <- *block
				localHeight = block.Height
			}
		}
	}
}

// Helper function to make HTTP requests to the node
func makeNodeRequest(endpoint string, queryParams map[string]string) ([]byte, error) {
	reqURL, err := url.Parse(appConfig.Node.URL + endpoint)
	if err != nil {
		return nil, fmt.Errorf("failed to parse URL: %w", err)
	}

	if queryParams != nil {
		q := reqURL.Query()
		for key, value := range queryParams {
			q.Add(key, value)
		}
		reqURL.RawQuery = q.Encode()
	}

	req, err := http.NewRequest("GET", reqURL.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Add("X-Sopcos-Key", appConfig.Node.APIKey)

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to make request to node: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("node returned non-OK status: %d, body: %s", resp.StatusCode, string(bodyBytes))
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	var chainResp ChainResponse
	if err := json.Unmarshal(body, &chainResp); err != nil {
		return nil, fmt.Errorf("failed to unmarshal chain response: %w", err)
	}
	if !chainResp.Success {
		return nil, fmt.Errorf("chain API reported success=false: %s", string(chainResp.Data))
	}

	return chainResp.Data, nil
}

// Helper function to make POST requests to the node
func makeNodePostRequest(endpoint string, payload interface{}) ([]byte, error) {
	url := appConfig.Node.URL + endpoint
	var reqBody io.Reader
	if payload != nil {
		jsonData, _ := json.Marshal(payload)
		reqBody = bytes.NewBuffer(jsonData)
	} else {
		reqBody = bytes.NewBuffer([]byte("{}"))
	}

	req, err := http.NewRequest("POST", url, reqBody)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Sopcos-Key", appConfig.Node.APIKey)

	client := &http.Client{Timeout: 30 * time.Second} // PoW might take time
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to make request to node: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	var chainResp ChainResponse
	// Try to unmarshal as standard ChainResponse. If it fails or Success is false, handle error.
	if err := json.Unmarshal(body, &chainResp); err == nil && !chainResp.Success {
		return nil, fmt.Errorf("chain API reported error: %s", string(chainResp.Data))
	} else if err != nil {
		// If unmarshal fails, it might be raw JSON or an error string, but we'll assume standard format for now
		// or return the body as error if status code is bad
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("node returned non-OK status: %d, body: %s", resp.StatusCode, string(body))
		}
	}

	// If unmarshal succeeded and Success is true, return Data.
	// Note: Some endpoints might return data directly without "success" wrapper if they are legacy.
	// But based on makeNodeRequest, we assume wrapper.
	return chainResp.Data, nil
}

func fetchChainStatus() (*ChainStatusData, error) {
	data, err := makeNodeRequest("/status", nil)
	if err != nil {
		return nil, err
	}

	var status ChainStatusData
	if err := json.Unmarshal(data, &status); err != nil {
		return nil, fmt.Errorf("failed to unmarshal chain status data: %w", err)
	}
	return &status, nil
}

func fetchBlockByHeight(height int) (*Block, error) {
	params := map[string]string{"height": strconv.Itoa(height)}
	data, err := makeNodeRequest("/block", params)
	if err != nil {
		return nil, err
	}

	var block Block
	if err := json.Unmarshal(data, &block); err != nil {
		return nil, fmt.Errorf("failed to unmarshal block data: %w", err)
	}

	block.TxCount = len(block.Transactions)
	block.FormattedTime = time.Unix(block.Timestamp, 0).Format("15:04:05")

	for i := range block.Transactions {
		processTransaction(&block.Transactions[i])
	}

	return &block, nil
}

func fetchAccount(id string) (*AccountView, error) {
	params := map[string]string{"id": id}
	data, err := makeNodeRequest("/account", params)
	if err != nil {
		return nil, err
	}

	var info AccountInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return nil, fmt.Errorf("failed to unmarshal account data: %w", err)
	}

	// Fetch History
	historyURL := fmt.Sprintf("%s/wallet/history?account=%s&limit=20", appConfig.Node.URL, id)
	fmt.Println("🦅 Debug: Fetching History from:", historyURL)

	req, err := http.NewRequest("GET", historyURL, nil)
	if err != nil {
		fmt.Println("❌ Error creating history request:", err)
	} else {
		req.Header.Set("X-Sopcos-Key", appConfig.Node.APIKey)

		client := &http.Client{}
		resp, err := client.Do(req)
		if err != nil {
			fmt.Println("❌ Error fetching history:", err)
		} else {
			defer resp.Body.Close()
			var histResp HistoryResponse
			if err := json.NewDecoder(resp.Body).Decode(&histResp); err != nil {
				fmt.Println("❌ Error decoding history JSON:", err)
			} else {
				fmt.Printf("🦅 Debug: Found %d history items\n", len(histResp.Data))
				for i := range histResp.Data {
					item := &histResp.Data[i]
					item.FormattedTime = time.Unix(item.Timestamp, 0).Format("02 Jan 15:04")
					item.FormattedAmount = fmt.Sprintf("%.6f", item.Amount/1000000.0)
				}
				info.History = histResp.Data
			}
		}
	}

	return &AccountView{
		Info:             info,
		FormattedBalance: fmt.Sprintf("%.6f SOPC", info.Balance/1000000.0),
	}, nil
}

func fetchTransactionByHash(hash string) (*Transaction, error) {
	params := map[string]string{"hash": hash}
	data, err := makeNodeRequest("/transaction", params)
	if err != nil {
		return nil, err
	}

	var tx Transaction
	if err := json.Unmarshal(data, &tx); err != nil {
		return nil, fmt.Errorf("failed to unmarshal transaction data: %w", err)
	}

	processTransaction(&tx)

	return &tx, nil
}

func handleWalletBalance(c *gin.Context) {
	id := c.Query("id")
	if id == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "id is required"})
		return
	}

	data, err := makeNodeRequest("/account", map[string]string{"id": id})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.Data(http.StatusOK, "application/json", data)
}

func handleWalletCreate(c *gin.Context) {
	// Step 1: Get Keys
	keyData, err := makeNodePostRequest("/wallet/newkey", nil)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to generate keys: " + err.Error()})
		return
	}
	var keyResp ChainNewKeyResponse
	if err := json.Unmarshal(keyData, &keyResp); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to parse key response"})
		return
	}

	// Step 2: Register Account
	regReq := ChainCreateAccountRequest{
		PublicKey: keyResp.PublicKeyHex,
	}
	regData, err := makeNodePostRequest("/account/create", regReq)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to register account: " + err.Error()})
		return
	}
	var regResp ChainCreateAccountResponse
	if err := json.Unmarshal(regData, &regResp); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to parse registration response"})
		return
	}

	// Step 3: Respond
	resp := ExplorerNewWalletResponse{
		PrivateKey: keyResp.PrivateKeyHex,
		PublicKey:  keyResp.PublicKeyHex,
		TxID:       regResp.TxID,
	}
	c.JSON(http.StatusOK, resp)
}

func handleWalletCheckID(c *gin.Context) {
	pubkey := c.Query("pubkey")
	if pubkey == "" {
		c.String(http.StatusBadRequest, "Public key is required")
		return
	}

	data, err := makeNodeRequest("/account/lookup", map[string]string{"pubkey": pubkey})
	if err != nil {
		c.String(http.StatusInternalServerError, "Error checking account: "+err.Error())
		return
	}

	var lookup ChainAccountLookupResponse
	if err := json.Unmarshal(data, &lookup); err != nil {
		c.String(http.StatusInternalServerError, "Failed to parse response")
		return
	}

	c.Header("Content-Type", "text/html; charset=utf-8")
	if lookup.Found {
		fmt.Fprintf(c.Writer, "<h1>🎉 Success!</h1><h3>Your Account ID is: <b>%d</b></h3><p>You can now close this tab and use this ID to login.</p>", lookup.AccountNumber)
	} else {
		fmt.Fprintf(c.Writer, "<h1>⏳ Mining...</h1><p>Your account is not ready yet. Please refresh this page in a few seconds.</p>")
	}
}

func handleBlockDetail(c *gin.Context) {
	heightStr := c.Query("height")
	if heightStr == "" {
		c.HTML(http.StatusBadRequest, "block.html", PageData{Error: "Height is required"})
		return
	}

	// Fetch Block Details
	data, err := makeNodeRequest("/block", map[string]string{"height": heightStr})
	if err != nil {
		c.HTML(http.StatusInternalServerError, "block.html", PageData{Error: "Failed to fetch block: " + err.Error()})
		return
	}

	var blockDetail BlockDetailResponse
	if err := json.Unmarshal(data, &blockDetail); err != nil {
		c.HTML(http.StatusInternalServerError, "block.html", PageData{Error: "Failed to parse block data"})
		return
	}

	// Process transactions for display (Type Mapping)
	for i := range blockDetail.Transactions {
		tx := &blockDetail.Transactions[i]
		tx.TypeString = resolveTxType(tx.Type)
	}

	// Navigation Logic
	currentHeight := blockDetail.Height
	prevHeight := currentHeight - 1
	if prevHeight < 0 {
		prevHeight = 0
	}
	nextHeight := currentHeight + 1

	// Check latest height to cap Next button
	status, _ := fetchChainStatus()
	latestHeight := int64(0)
	if status != nil {
		latestHeight = int64(status.Height)
	}

	c.HTML(http.StatusOK, "block.html", PageData{
		NodeStatus:   "Online",
		BlockDetail:  &blockDetail,
		PrevHeight:   prevHeight,
		NextHeight:   nextHeight,
		LatestHeight: int(latestHeight),
	})
}

func handleWalletSend(c *gin.Context) {
	senderIDStr := c.PostForm("sender_id")
	receiverIDStr := c.PostForm("receiver_id")
	amountStr := c.PostForm("amount")
	privKey := c.PostForm("private_key")

	// 1. Parse Inputs
	senderID, _ := strconv.ParseUint(senderIDStr, 10, 64)
	receiverID, _ := strconv.ParseUint(receiverIDStr, 10, 64)
	amountFloat, _ := strconv.ParseFloat(amountStr, 64)
	rawAmount := uint64(amountFloat * 1000000)

	// ADD THIS DEBUG LINE:
	fmt.Printf("🦅 DEBUG EXPLORER INPUTS -> From: %d, To: %d, Amount: %f\n", senderID, receiverID, amountFloat)

	// 2. Derive Public Key
	pubKeyHex, err := DerivePublicKey(privKey)
	if err != nil {
		c.String(http.StatusBadRequest, "Invalid Private Key: "+err.Error())
		return
	}

	// 3. Prepare Transaction (Step 1)
	prepareReq := PrepareTxRequest{
		Type:      1, // CRITICAL: Explicitly set Transfer Type
		From:      senderID,
		To:        receiverID,
		ToAccount: receiverID, // Populate legacy field for Chain API compatibility
		Amount:    rawAmount,
		PublicKey: pubKeyHex,
	}

	// Helper to send POST JSON
	sendJSON := func(endpoint string, payload interface{}, target interface{}) error {
		url := appConfig.Node.URL + endpoint // Use config URL
		jsonData, _ := json.Marshal(payload)

		req, err := http.NewRequest("POST", url, bytes.NewBuffer(jsonData))
		if err != nil {
			return err
		}

		// Set Headers
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Sopcos-Key", appConfig.Node.APIKey) // <--- The Fix 🦅

		client := &http.Client{}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()

		body, _ := io.ReadAll(resp.Body)

		// Log for debugging
		if resp.StatusCode != 200 {
			fmt.Printf("🦅 ERROR %s: %s\n", endpoint, string(body))
		} else {
			fmt.Printf("🦅 SUCCESS %s: %s\n", endpoint, string(body))
		}

		return json.Unmarshal(body, target)
	}

	var prepareResp PrepareTxResponse
	fmt.Printf("🦅 Sending Prepare: %+v\n", prepareReq)
	if err := sendJSON("/tx/prepare", prepareReq, &prepareResp); err != nil {
		c.String(http.StatusInternalServerError, "Prepare failed: "+err.Error())
		return
	}

	if !prepareResp.Success {
		c.String(http.StatusBadRequest, "Chain rejected prepare request")
		return
	}

	// 4. Sign Transaction (Step 2)
	signatureHex, err := SignRawHash(privKey, prepareResp.Data.HashToSign)
	if err != nil {
		c.String(http.StatusInternalServerError, "Signing failed: "+err.Error())
		return
	}

	// 5. Broadcast Transaction (Step 3)
	broadcastReq := BroadcastTxRequest{
		UnsignedTxHex: prepareResp.Data.UnsignedTxHex,
		Signature:     signatureHex,
		PublicKey:     pubKeyHex,
	}

	var broadcastResp BroadcastResponse
	if err := sendJSON("/tx/send", broadcastReq, &broadcastResp); err != nil {
		c.String(http.StatusInternalServerError, "Broadcast failed: "+err.Error())
		return
	}

	if !broadcastResp.Success {
		c.String(http.StatusBadRequest, "Broadcast failed: "+broadcastResp.Error)
		return
	}

	// 6. Success -> Redirect
	c.Redirect(http.StatusFound, fmt.Sprintf("/tx?hash=%s", broadcastResp.Data.TxID))
}

// resolveTxType returns the string representation of a transaction type
func resolveTxType(t interface{}) string {
	var typeInt int
	switch v := t.(type) {
	case float64:
		typeInt = int(v)
	case int:
		typeInt = v
	case string:
		return v
	default:
		return "Unknown"
	}

	switch typeInt {
	case 0:
		return "Core Transfer"
	case 5:
		return "Validator Registration"
	default:
		return fmt.Sprintf("Type %d", typeInt)
	}
}

// processTransaction extracts type information and formats 'From' field
func processTransaction(tx *Transaction) {
	// Determine TypeString and IsPolicyAnchor
	tx.TypeString = resolveTxType(tx.Type)

	// Format 'From' field
	if fromFloat, ok := tx.From.(float64); ok {
		tx.From = strconv.Itoa(int(fromFloat))
	}

	// Format Amount
	tx.FormattedAmount = fmt.Sprintf("%.6f SOPC", tx.Amount/1000000.0)

	// Format Timestamp
	tx.FormattedTime = time.Unix(tx.Timestamp, 0).Format("02 Jan 2006 15:04:05")
}

func main() {
	// Load Config
	data, err := os.ReadFile("config.yaml")
	if err != nil {
		log.Fatalf("Failed to read config.yaml: %v", err)
	}
	if err := yaml.Unmarshal(data, &appConfig); err != nil {
		log.Fatalf("Failed to parse config.yaml: %v", err)
	}

	hub := newHub()
	go hub.run()
	go startPoller(hub)

	r := gin.Default()

	// Load templates
	r.SetFuncMap(template.FuncMap{
		"mod": func(i, j int) int { return i % j },
		"add": func(i, j int) int { return i + j },
	})
	r.LoadHTMLGlob("templates/*")

	// Serve static files
	r.Static("/assets", "./assets")

	// Endpoints
	r.GET("/ws", func(c *gin.Context) {
		serveWs(c, hub)
	})

	r.GET("/api/blocks", func(c *gin.Context) {
		hub.mu.RLock()
		defer hub.mu.RUnlock()
		c.JSON(http.StatusOK, hub.latestBlocks)
	})

	r.GET("/", func(c *gin.Context) {
		status, err := fetchChainStatus()
		if err != nil {
			log.Printf("Error fetching node status for index page: %v", err)
			c.HTML(http.StatusOK, "index.html", PageData{
				NodeStatus: "Offline",
				Error:      "Could not connect to node.",
			})
			return
		}

		hub.mu.RLock()
		cachedBlocks := make([]Block, len(hub.latestBlocks))
		copy(cachedBlocks, hub.latestBlocks)
		hub.mu.RUnlock()

		// Reverse the order for display (newest first)
		for i, j := 0, len(cachedBlocks)-1; i < j; i, j = i+1, j-1 {
			cachedBlocks[i], cachedBlocks[j] = cachedBlocks[j], cachedBlocks[i]
		}

		nodeStatus := "Online"
		if err != nil {
			nodeStatus = "Offline"
		}

		c.HTML(http.StatusOK, "index.html", PageData{
			NodeStatus:   nodeStatus,
			LatestHeight: status.Height,
			Blocks:       cachedBlocks,
		})
	})

	r.GET("/tx", func(c *gin.Context) {
		_, errNodeStatus := fetchChainStatus()
		nodeStatus := "Online"
		if errNodeStatus != nil {
			log.Printf("Error fetching node status for transaction page: %v", errNodeStatus)
			nodeStatus = "Offline"
		}

		hash := c.Query("hash")
		if hash == "" {
			c.HTML(http.StatusBadRequest, "transaction.html", PageData{
				NodeStatus: nodeStatus,
				Error:      "Transaction hash is required.",
			})
			return
		}

		tx, err := fetchTransactionByHash(hash)
		if err != nil {
			log.Printf("Error fetching transaction %s: %v", hash, err)
			c.HTML(http.StatusInternalServerError, "transaction.html", PageData{
				NodeStatus:  nodeStatus,
				Error:       fmt.Sprintf("Could not fetch transaction: %v", err),
				Transaction: nil,
			})
			return
		}

		c.HTML(http.StatusOK, "transaction.html", PageData{
			NodeStatus:  nodeStatus,
			Transaction: tx,
		})
	})

	r.GET("/account", func(c *gin.Context) {
		_, errNodeStatus := fetchChainStatus()
		nodeStatus := "Online"
		if errNodeStatus != nil {
			nodeStatus = "Offline"
		}

		id := c.Query("id")
		if id == "" {
			c.HTML(http.StatusBadRequest, "account.html", PageData{
				NodeStatus: nodeStatus,
				Error:      "Account ID is required.",
			})
			return
		}

		account, err := fetchAccount(id)
		if err != nil {
			log.Printf("Error fetching account %s: %v", id, err)
			c.HTML(http.StatusInternalServerError, "account.html", PageData{
				NodeStatus: nodeStatus,
				Error:      fmt.Sprintf("Could not fetch account: %v", err),
			})
			return
		}

		c.HTML(http.StatusOK, "account.html", PageData{
			NodeStatus: nodeStatus,
			Account:    account,
		})
	})

	r.GET("/wallet", func(c *gin.Context) {
		_, errNodeStatus := fetchChainStatus()
		nodeStatus := "Online"
		if errNodeStatus != nil {
			nodeStatus = "Offline"
		}

		c.HTML(http.StatusOK, "wallet.html", PageData{
			NodeStatus: nodeStatus,
		})
	})

	r.GET("/wallet/balance", handleWalletBalance)
	r.POST("/wallet/send", handleWalletSend)
	r.POST("/wallet/create", handleWalletCreate)
	r.GET("/wallet/check-id", handleWalletCheckID)
	r.GET("/block", handleBlockDetail)

	// Start server
	log.Printf("🦅 Server starting on %s", appConfig.Server.Port)
	if err := r.Run(appConfig.Server.Port); err != nil {
		log.Fatalf("Server failed to start: %v", err)
	}
}

// DerivePublicKey derives the hex-encoded UNCOMPRESSED public key from a private key hex string.
func DerivePublicKey(hexKey string) (string, error) {
	cleanKey := strings.TrimPrefix(hexKey, "0x")
	privateKey, err := crypto.HexToECDSA(cleanKey)
	if err != nil {
		return "", fmt.Errorf("invalid private key: %w", err)
	}

	// Reverting to Uncompressed format (starts with 04) to match Chain Identity
	pubBytes := crypto.FromECDSAPub(&privateKey.PublicKey)
	return hex.EncodeToString(pubBytes), nil
}

// SignRawHash signs a pre-calculated hash (hex string) directly.
func SignRawHash(hexKey string, hashHex string) (string, error) {
	cleanKey := strings.TrimPrefix(hexKey, "0x")
	privateKey, err := crypto.HexToECDSA(cleanKey)
	if err != nil {
		return "", fmt.Errorf("invalid private key: %w", err)
	}

	hashBytes, err := hex.DecodeString(hashHex)
	if err != nil {
		return "", fmt.Errorf("invalid hash hex: %w", err)
	}

	signature, err := crypto.Sign(hashBytes, privateKey)
	if err != nil {
		return "", fmt.Errorf("signing failed: %w", err)
	}

	// Return only [R|S] (64 bytes)
	if len(signature) == 65 {
		signature = signature[:64]
	}

	return hex.EncodeToString(signature), nil
}
