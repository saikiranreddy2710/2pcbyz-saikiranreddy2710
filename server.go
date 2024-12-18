package main

import (
	"context"
	"crypto/rsa"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net"
	pcb "pcb/pcb"
	"pcb/queue"
	"pcb/utils"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"google.golang.org/grpc"
)

type server struct {
	pcb.UnimplementedPcbServiceServer
	client               pcb.PcbServiceClient
	id                   int
	isPrimary            bool
	peers                []*server
	address              string
	Datastore            map[int64]*pcb.Transaction
	db                   *sql.DB
	ActiveServers        map[int]bool
	cluster              map[int]*Peer
	ClusterID            int
	mutex                sync.Mutex
	prepareCh            chan bool
	acceptCh             chan bool
	commitCh             chan bool
	clusterMap           map[int]string
	mu                   sync.Mutex
	ID                   int
	Balance              map[int64]float64
	Locks                map[int64]bool
	Newlocks             map[int64]bool
	WAL                  []*pcb.Transaction
	data                 map[int]*DataItem
	latestballot         int64
	isActive             bool
	isLeader             bool
	active               bool
	isByzantine          bool
	transqueue           *queue.Queue
	status               map[int64]string
	transactionMap       map[int64]bool
	currentviewid        int64
	sequenceid           int64
	PrivateKey           *rsa.PrivateKey
	PublicKey            *rsa.PublicKey
	timers               map[int64]*time.Timer
	requestTimeout       time.Duration
	MiniSeq              int64
	MaxSeq               int64
	acceptedCount        int
	preprepareResponses  map[int64][]*pcb.PrePrepareResponse
	prepareResponses     map[int64][]*pcb.Prepared
	commitResponses      map[int64][]*pcb.CommitResponse
	LasExeSeq            int64
	datastore            map[int64]*pcb.Transaction
	Logs                 map[int64]*pcb.Transaction
	msgLogs              map[int64]*NormalLog
	cond                 *sync.Cond
	Log                  []pcb.TransactionRequest
	collector            int
	signal               chan int
	activePeers          []*server
	balance              int64
	Timer                *time.Timer
	pMsg                 map[int64]*PTuple
	primaryid            int64
	currentSequnece      int64
	host                 string
	port                 int
	logs                 map[int64]*Request
	sequnecenumber       int64
	privateKey           *rsa.PrivateKey
	publicKey            *rsa.PublicKey // Add this line
	viewChangeInProgress bool
	viewChangeCond       *sync.Cond
	requestCompleted     map[int64]bool
	timer                time.Duration
}

const (
	MaxMsgNO                = 100
	maxfoutlyMaxFaultyNodes = 2
	MaxFaultyNode           = 2
)
const StateTimerOut = 5 * time.Second
const MaxStateMsgNO = 100
const CheckPointInterval = 1 << 5 //32
const CheckPointK = 2 * CheckPointInterval

type Stage int

const (
	Idle Stage = iota
	PrePrepared
	Prepared
	Committed
	Reply
	Byzantine
)

type Request struct {
	Sequencenumber int64
	TimeStamp      int64
	ClientID       string
	Operation      string
}
type ClientRecord struct {
	LastReplyTime int64
	Request       map[int64]pcb.Transaction
	Reply         map[int64]pcb.Reply
}
type PrePrepare struct {
	ViewID         int64
	Sequencenumber int64
	Digest         string
	Serverid       int64
	Transaction    []*pcb.Transaction
}

type PrepareMsg map[int64]*Prepare
type Prepare struct {
	ViewID         int64
	Sequencenumber int64
	Digest         string
	serverid       int64
}
type PTuple struct {
	PPMsg PrePrepare
	PMsg  PrepareMsg
}
type Commit struct {
	viewid         int64
	Sequencenumber int64
	Digest         string
	serverid       int64
}
type NormalLog struct {
	clientID   string
	PrePrepare *pcb.PrePrepareRequest
	Prepare    PrepareMsg
	Commit     map[int64]Commit
	Stage      Stage
}

func NewNormalLog() *NormalLog {
	nl := &NormalLog{
		Stage:      Idle,
		PrePrepare: nil,
		Prepare:    make(PrepareMsg),
		Commit:     make(map[int64]Commit),
	}
	return nl
}
func (s *server) getOrCreateLog(seqNum int64) *NormalLog {
	log, ok := s.msgLogs[seqNum]
	if !ok {
		log = NewNormalLog()
		s.msgLogs[seqNum] = log
	}
	return log
}

type DataItem struct {
	Value  int
	Locked bool
}
type Block struct {
	Transactions []*pcb.Transaction
}
type LockTable struct {
	locks map[string]bool
	mu    sync.Mutex
}
type newlocktable struct {
	newlocks map[string]bool
	mu       sync.Mutex
}

var lockTable = LockTable{
	locks: make(map[string]bool),
}

func (s *server) LockItem(item int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Locks[item] {
		return false
	}
	s.Locks[item] = true
	log.Printf("Lock acquired on %v\n", item)
	return true
}
func (s *server) releaseLock(item int64) {
	s.Locks[item] = false
	log.Printf("Lock released on %v\n", item)
}
func (s *server) checkBalance(accountID int64, amount int64) bool {
	balance := s.getBalance(accountID)
	fmt.Printf("Balance %v\n", balance)
	if balance >= int(amount) {
		return true
	}
	log.Printf("Insufficient balance for account %d: %.2f available, %.2f required\n", accountID, float64(balance), amount)
	return false
}
func (s *server) getBalance(accountID int64) int {
	var balance int
	row := s.db.QueryRow("SELECT balance FROM accounts WHERE account_id = ?", accountID)
	if err := row.Scan(&balance); err != nil {
		log.Printf("Failed to get balance for account %d: %v", accountID, err)
		return 0
	}
	return balance
}

func NewServer(id int, ClusterID int, isPrimary bool, host string, port int) *server {
	ActiveServers := make(map[int]bool)
	privateKey, publicKey, err := utils.GenerateKeys()
	if err != nil {
		log.Fatalf("Failed to generate RSA key pair: %v", err)
	}

	s := &server{
		id:             id,
		ClusterID:      ClusterID,
		Datastore:      make(map[int64]*pcb.Transaction),
		isPrimary:      isPrimary,
		peers:          make([]*server, 0),
		address:        fmt.Sprintf("%s:%d", host, port),
		prepareCh:      make(chan bool, 3),
		acceptCh:       make(chan bool, 3),
		commitCh:       make(chan bool, 3),
		Balance:        make(map[int64]float64),
		Locks:          make(map[int64]bool),
		WAL:            []*pcb.Transaction{},
		data:           make(map[int]*DataItem),
		latestballot:   0,
		isActive:       ActiveServers[id],
		active:         false,
		transqueue:     queue.NewQueue(),
		status:         make(map[int64]string),
		transactionMap: make(map[int64]bool),
		timers:         make(map[int64]*time.Timer),
		MiniSeq:        0,
		MaxSeq:         1000,
		acceptedCount:  0,
		datastore:      make(map[int64]*pcb.Transaction),
		PrivateKey:     privateKey,
		PublicKey:      publicKey,
		sequenceid:     1,
		msgLogs:        make(map[int64]*NormalLog),
		requestTimeout: 5 * time.Second,
		timer:          5 * time.Second,
	}
	if s.id == 1 && s.id == 5 && s.id == 9 {
		s.isPrimary = true
	}

	for i := 1; i <= 1000; i++ {
		s.data[i] = &DataItem{
			Locked: false,
		}
	}

	s.InitializeDatabase()
	return s

}
func (s *server) InitializeDatabase() {
	db, err := sql.Open("sqlite3", fmt.Sprintf("server_%d.db", s.id))
	if err != nil {
		log.Fatalf("Failed to initialize database for server %d: %v", s.id, err)
	}
	s.db = db

	// Create the necessary table if it doesn't exist
	query := `
	CREATE TABLE IF NOT EXISTS accounts (
		account_id INTEGER PRIMARY KEY,
		balance INTEGER
	);
	`
	if _, err := s.db.Exec(query); err != nil {
		log.Fatalf("Failed to create table for server %d: %v", s.id, err)
	}
	// Initialize dataset values based on cluster
	start := (s.ClusterID-1)*1000 + 1
	end := s.ClusterID * 1000

	for i := start; i <= end; i++ {
		_, err = s.db.Exec("INSERT INTO accounts (account_id, balance) VALUES (?, ?) ON CONFLICT(account_id) DO NOTHING;", i, 10)
		if err != nil {
			log.Printf("Server %d: Failed to insert account %d: %v", s.id, i, err)
		}
	}
	log.Printf("Server %d: Initialized database with data items %d to %d", s.id, start, end)
}
func main() {
	basePort := 7000
	numServers := 12
	leaders := []int{1, 5, 9}
	servers := InitializeServers(numServers, leaders, basePort)
	var wg sync.WaitGroup
	for _, srv := range servers {
		wg.Add(1)
		go func(s *server, port int) {
			defer wg.Done()
			startServer(s, port)

		}(srv, basePort+srv.id)

	}
	wg.Wait()
}

type Peer struct {
	id      int
	address string
	client  pcb.PcbServiceClient
	active  bool
}

func startServer(s *server, port int) {
	grpcServer := grpc.NewServer()
	pcb.RegisterPcbServiceServer(grpcServer, s)

	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		log.Fatalf("Server %d failed to listen on port %d: %v", s.id, port, err)
	}

	log.Printf("Server %d started and listening on port %d ", s.id, port, s.isPrimary)
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Server %d failed to serve: %v", s.id, err)
	}

}
func InitializeServers(n int, leaderID []int, basePort int) []*server {
	host := "localhost"
	servers := make([]*server, n)
	clusters := make(map[int][]*server)

	for i := 0; i < n; i++ {
		id := i + 1
		isPrimary := false
		for _, leader := range leaderID {
			if id == leader {
				isPrimary = true
				break
			}
		}

		port := basePort + id
		clusterID := (id-1)/4 + 1
		srv := NewServer(id, clusterID, isPrimary, host, port)
		servers[i] = srv
		if _, exists := clusters[clusterID]; !exists {
			clusters[clusterID] = make([]*server, 0)
		}
		clusters[clusterID] = append(clusters[clusterID], srv)
	}
	for _, srv := range servers {
		srv.peers = clusters[srv.ClusterID]
		log.Printf("Server %d: Assigned peers from cluster %d: %+v\n", srv.id, srv.ClusterID, peerAddresses(srv.peers))
	}
	return servers
}

// Helper function to extract peer addresses for logging
func peerAddresses(peers []*server) []string {
	addresses := make([]string, len(peers))
	for i, peer := range peers {
		addresses[i] = peer.address
	}
	return addresses
}
func (s *server) UpdataServerStatus(ctx context.Context, req *pcb.ServerStatusRequest) (*pcb.ServerStatusResponse, error) {
	// Check if the server's ID is in the list of live servers
	isActive := false
	for _, serverID := range req.Liveservers {
		if serverID == int64(s.id) {

			isActive = true
			break
		}
	}
	s.active = isActive

	log.Printf("Server %d: Active status updated to %v", s.id, s.active)

	// Return a response indicating the status update was successful
	byzantine := false
	for _, serverID := range req.Byzantineservers {
		if serverID == int64(s.id) {
			byzantine = true
			break
		}
	}
	s.isByzantine = byzantine
	return &pcb.ServerStatusResponse{
		Status: fmt.Sprintf("Server %d status updated to %v and %v", s.id, s.active, s.isByzantine),
	}, nil
}
func (s *server) updateBalance(accountID int64, amount int) error {
	_, err := s.db.Exec("UPDATE accounts SET balance = balance + ? WHERE account_id = ?", amount, accountID)
	return err
}
func (s *server) Get(context.Context, *pcb.GetRequest) (*pcb.GetResponse, error) {
	return &pcb.GetResponse{
		Transactions: mapToSlice(s.Datastore),
	}, nil
}
func mapToSlice(m map[int64]*pcb.Transaction) []*pcb.Transaction {
	slice := make([]*pcb.Transaction, 0, len(m))
	for _, v := range m {
		slice = append(slice, v)
	}
	return slice
}

func (s *server) SubmitTransaction(ctx context.Context, req *pcb.TransactionRequest) (*pcb.Reply, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.transqueue.Enqueue(req.Transaction[0])
	go func() {
		for {
			tx := s.transqueue.Dequeue()
			if tx == nil {
				break
			}
			s.processTransactionFromQueue(ctx, tx)
		}
	}()

	s.status[req.Sequencenumber] = "NO Status"
	if s.transactionMap[req.Sequencenumber] {
		return &pcb.Reply{
			Sequencenumber: req.Sequencenumber,
			Response:       "Success",
			Serverid:       int64(s.id),
			Transaction:    req.Transaction[0],
		}, nil
	} else {
		return &pcb.Reply{
			Sequencenumber: req.Sequencenumber,
			Response:       "Failed",
			Serverid:       int64(s.id),
			Transaction:    req.Transaction[0],
		}, nil
	}
}

func (s *server) isLocked(dataItemID int) bool {
	item, exists := s.data[dataItemID]
	if !exists {
		return false
	}
	return item.Locked
}

func (s *server) processTransactionFromQueue(ctx context.Context, req *pcb.Transaction) (*pcb.TransactionResponse, error) {
	message, err := json.Marshal(req)
	if err != nil {
		log.Fatalf("Failed to serialize received transaction: %v", err)
	}

	publicKey := &s.PrivateKey.PublicKey
	s.timers[req.Sequencenumber] = time.NewTimer(s.requestTimeout)

	isValid := utils.VerifySignature(publicKey, message, []byte(req.Sign))
	if isValid == nil {
		log.Printf("Invalid signature: verification failed")
		return nil, fmt.Errorf("invalid signature")
	}

	if s.isPrimary && s.active {
		s.mu.Lock()
		defer s.mu.Unlock()

		item1 := req.Sender
		item2 := req.Receiver

		maxRetries := 5
		retryInterval := 5 * time.Second
		retryCount := 0

		// Retry mechanism for acquiring locks
		for {
			// Check if locks are available
			if !s.Locks[item1] && !s.Locks[item2] {
				// Acquire locks
				s.Locks[item1] = true
				log.Printf("Lock acquired on %v by server %d", item1, s.id)
				s.Locks[item2] = true
				log.Printf("Lock acquired on %v by server %d", item2, s.id)

				// Proceed with the consensus
				consensusReq := &pcb.ConsensesRequest{
					Transaction: req,
				}
				go s.Consensus(ctx, consensusReq)
				break
			}

			// If max retries are reached, return an error
			if retryCount >= maxRetries {
				log.Printf("Failed to acquire locks on %v and %v after %d retries", item1, item2, maxRetries)
				return nil, fmt.Errorf("lock acquisition timeout")
			}

			// Wait and retry
			log.Printf("Locks held on %v or %v, retrying in %v... (retry %d/%d)", item1, item2, retryInterval, retryCount+1, maxRetries)
			s.cond.Wait()
			retryCount++
			time.Sleep(retryInterval)
		}
	}

	return nil, nil
}

func (s *server) Consensus(ctx context.Context, req *pcb.ConsensesRequest) (*pcb.ConsensesResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isPrimary {
		for _, peer := range s.peers {
			if peer.id != s.id {
				go peer.PrePrepare(context.Background(), &pcb.PrePrepareRequest{
					Viewid:         s.currentviewid,
					Sequencenumber: int64(req.Transaction.Sequencenumber),
					Digest:         "",
					Serverid:       int64(s.id),
					Transaction:    []*pcb.Transaction{req.Transaction},
				})
			}

		}

	}
	log := s.getOrCreateLog(req.Transaction.Sequencenumber)
	prePrepareReq := &pcb.PrePrepareRequest{
		Viewid:         s.currentviewid,
		Sequencenumber: req.Transaction.Sequencenumber,
		Digest:         "",
		Serverid:       int64(s.id),
		Transaction:    []*pcb.Transaction{req.Transaction},
	}
	log.PrePrepare = prePrepareReq

	if log.Prepare == nil {
		log.Prepare = make(PrepareMsg)
	}
	log.Prepare[log.PrePrepare.Serverid] = &Prepare{
		ViewID:         log.PrePrepare.Viewid,
		Sequencenumber: log.PrePrepare.Sequencenumber,
		Digest:         log.PrePrepare.Digest,
		serverid:       log.PrePrepare.Serverid,
	}
	log.Stage = PrePrepared
	s.status[req.Sequencenumber] = "PREPREPARED"

	return &pcb.ConsensesResponse{
		Status: "Success",
	}, nil

}

func (s *server) PrePrepare(ctx context.Context, req *pcb.PrePrepareRequest) (*pcb.PrePrepareResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isPrimary {
		return nil, fmt.Errorf("server is primary, cannot process PrePrepare")
	}

	fmt.Printf("Server %d: Received PrePrepare for transaction %d.\n", s.id, req.Sequencenumber)
	response := &pcb.PrePrepareResponse{
		Sequencenumber: req.Sequencenumber,
		Serverid:       int64(s.id),
		Viewid:         req.Viewid,
	}

	if req.Viewid != s.currentviewid {
		response.Accepted = false
		response.Reason = fmt.Sprintf("Invalid view ID. Expected %d, got %d", s.currentviewid, req.Viewid)
		fmt.Printf("Server %d: %s\n", s.id, response.Reason)
		return response, nil
	}

	if req.Sequencenumber < s.MiniSeq || req.Sequencenumber > s.MaxSeq {
		response.Accepted = false
		response.Reason = fmt.Sprintf("Sequence number %d out of bounds (%d-%d)", req.Sequencenumber, s.MiniSeq, s.MaxSeq)
		fmt.Printf("Server %d: %s\n", s.id, response.Reason)
		return response, nil
	}
	log := s.getOrCreateLog(req.Sequencenumber)

	if log.Stage != Idle {
		fmt.Errorf("invalid stage[current %s] when to prePrepared", log.Stage)
		return response, nil
	}

	if log.PrePrepare != nil {
		if log.PrePrepare.Digest != req.Digest {
			fmt.Errorf("pre-Prepare message in same v-n but not same digest")
			return response, nil
		} else {
			fmt.Println("======>[idle2PrePrepare] duplicate pre-Prepare message")
			return response, nil
		}
	}

	log.PrePrepare = req

	if log.Prepare == nil {
		log.Prepare = make(PrepareMsg)
	}
	log.Prepare[log.PrePrepare.Serverid] = &Prepare{
		ViewID:         log.PrePrepare.Viewid,
		Sequencenumber: log.PrePrepare.Sequencenumber,
		Digest:         log.PrePrepare.Digest,
		serverid:       log.PrePrepare.Serverid,
	}
	log.Stage = PrePrepared
	s.status[req.Sequencenumber] = "PREPREPARED"

	response.Accepted = true
	fmt.Printf("Server %d: PrePrepare for transaction %d accepted.\n", s.id, req.Sequencenumber)

	var primaryPeer *server
	for _, peer := range s.peers {
		if peer.isPrimary {
			primaryPeer = peer
			break
		}
	}
	go primaryPeer.collectPrePrepareResponse(ctx, response)
	return response, nil
}

func (s *server) collectPrePrepareResponse(ctx context.Context, resp *pcb.PrePrepareResponse) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.acceptedCount = 1

	if s.isPrimary {
		if s.preprepareResponses == nil {
			s.preprepareResponses = make(map[int64][]*pcb.PrePrepareResponse)
		}
		if resp.Accepted {
			s.preprepareResponses[resp.Serverid] = append(s.preprepareResponses[resp.Serverid], resp)
		}
		uniqueResponders := make(map[int64]bool)
		for serverID, responses := range s.preprepareResponses {
			for _, r := range responses {
				if r.Sequencenumber == resp.Sequencenumber && r.Accepted {
					uniqueResponders[serverID] = true
					break
				}
			}
		}

		s.acceptedCount = +len(uniqueResponders)
		f := (len(s.peers) - 1) / 3
		threshold := 2*f + 1
		if s.acceptedCount == threshold {
			fmt.Printf("Acceted preprepare values are %d\n", s.acceptedCount)
			fmt.Printf("Leader Server %d: Collected 2f+1 PrePrepare responses for transaction %d.\n", s.id, resp.Sequencenumber)
			prepareRequest := pcb.PrepareRequest{
				Viewid:         s.currentviewid,
				Sequencenumber: resp.Sequencenumber,
				Digest:         "",
				Serverid:       int64(s.id),
			}

			go s.InitiatePrepare(ctx, &prepareRequest)

		} else {
			fmt.Printf("Transaction does not have enough PrePrepare responses yet.\n")
		}
		s.acceptedCount = 1

	}
}
func (s *server) InitiatePrepare(ctx context.Context, t *pcb.PrepareRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isPrimary {

		fmt.Printf("Leader Server %d: Broadcasting Prepare for transaction %d.\n", s.id, t.Sequencenumber)
		pr := &pcb.PrepareRequest{
			Viewid:         t.Viewid,
			Sequencenumber: t.Sequencenumber,
			Digest:         t.Digest,
			Serverid:       t.Serverid,
		}

		for _, peer := range s.peers {
			go peer.Prepare(ctx, pr)
		}
		prepareresponse := pcb.Prepared{
			Sequencenumber: pr.Sequencenumber,
			Serverid:       int64(s.id),
			Viewid:         pr.Viewid,
		}

		prepareresponse.Accepted = true
		log := s.getOrCreateLog(pr.Sequencenumber)
		log.Prepare[pr.Serverid] = &Prepare{
			ViewID:         pr.Viewid,
			Sequencenumber: pr.Sequencenumber,
			Digest:         pr.Digest,
			serverid:       pr.Serverid,
		}
		log.Stage = Prepared
		s.status[t.Sequencenumber] = "PREPARE"
	}
}
func (s *server) Prepare(ctx context.Context, req *pcb.PrepareRequest) (*pcb.Prepared, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isPrimary {
		return nil, fmt.Errorf("server is primary, cannot process Prepare")
	}
	if s.isByzantine {
		return nil, nil
	}

	if !s.active {
		return nil, nil
	}

	fmt.Printf("Server %d: Received Prepare for transaction %d.\n", s.id, req.Sequencenumber)
	prepareresponse := pcb.Prepared{
		Sequencenumber: req.Sequencenumber,
		Serverid:       int64(s.id),
		Viewid:         req.Viewid,
	}
	if req.Viewid != s.currentviewid {
		prepareresponse.Accepted = false
		prepareresponse.Reason = fmt.Sprintf("Invalid view ID. Expected %d, got %d", s.currentviewid, req.Viewid)
		fmt.Printf("Server %d: %s\n", s.id, prepareresponse.Reason)
		return &prepareresponse, nil
	}

	if req.Sequencenumber < s.MiniSeq || req.Sequencenumber > s.MaxSeq {
		prepareresponse.Accepted = false
		prepareresponse.Reason = fmt.Sprintf("Sequence number %d out of bounds (%d-%d)", req.Sequencenumber, s.MiniSeq, s.MaxSeq)
		fmt.Printf("Server %d: %s\n", s.id, prepareresponse.Reason)
		return &prepareresponse, nil
	}

	prepareresponse.Accepted = true

	log := s.getOrCreateLog(req.Sequencenumber)
	log.Prepare[req.Serverid] = &Prepare{
		ViewID:         req.Viewid,
		Sequencenumber: req.Sequencenumber,
		Digest:         req.Digest,
		serverid:       req.Serverid,
	}
	log.Stage = Prepared
	s.status[req.Sequencenumber] = "PREPARED"
	fmt.Printf("Server %d: Prepare log %v\n", s.id, log.Stage)
	if s.isByzantine {
		return nil, nil
	}
	var primaryPeer *server
	for _, peer := range s.peers {
		if peer.isPrimary {
			primaryPeer = peer
			break
		}
	}
	go primaryPeer.CollectPrepareResponse(ctx, &prepareresponse)

	return &prepareresponse, nil
}
func (s *server) CollectPrepareResponse(ctx context.Context, resp *pcb.Prepared) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acceptedCount = 1
	if s.isPrimary {
		if s.prepareResponses == nil {
			s.prepareResponses = make(map[int64][]*pcb.Prepared)
		}

		if resp.Accepted {
			s.prepareResponses[resp.Serverid] = append(s.prepareResponses[resp.Serverid], resp)
		}
		uniqueResponders := make(map[int64]bool)
		for serverID, responses := range s.prepareResponses {
			for _, r := range responses {
				if r.Sequencenumber == resp.Sequencenumber && r.Accepted {
					uniqueResponders[serverID] = true
					break
				}
			}
		}
		s.acceptedCount += len(uniqueResponders)
		f := (len(s.peers) - 1) / 3
		threshold := 2*f + 1
		fmt.Printf("Accepted values are %d\n", s.acceptedCount)
		if s.acceptedCount == threshold {
			fmt.Printf("Leader Server %d: Collected 2f+1 Prepare responses for transaction %d.\n", s.id, resp.Sequencenumber)

			go s.Commit(ctx, &pcb.CommitRequest{
				Viewid:         resp.Viewid,
				Sequencenumber: resp.Sequencenumber,
				Digest:         resp.Digest,
				Serverid:       resp.Serverid,
			})
		}
		s.acceptedCount = 1
	}
}

func (s *server) Commit(ctx context.Context, c *pcb.CommitRequest) (*pcb.CommitResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active {
		return nil, nil
	}
	if s.isPrimary {
		fmt.Printf("Leader Server %d: Broadcasting Commit for transaction %d.\n", s.id, c.Sequencenumber)
		commit := &pcb.CommitRequest{
			Viewid:         c.Viewid,
			Sequencenumber: c.Sequencenumber,
			Digest:         c.Digest,
			Serverid:       int64(s.id),
			Transaction:    c.Transaction,
		}
		s.executeTransaction(ctx, commit)
		for _, peer := range s.peers {
			if peer.id != s.id {
				go peer.Commit(ctx, c)
			}
		}

	} else {
		fmt.Printf("Server %d: Received Commit for transaction %d.\n", s.id, c.Sequencenumber)

		commit := &pcb.CommitRequest{
			Viewid:         c.Viewid,
			Sequencenumber: c.Sequencenumber,
			Digest:         c.Digest,
			Serverid:       int64(s.id),
			Transaction:    c.Transaction,
		}
		go s.processcommit(ctx, commit)
	}
	return nil, nil
}

func (s *server) processcommit(ctx context.Context, c *pcb.CommitRequest) {
	if !s.active {
		return
	}
	if s.isByzantine {
		return
	}
	if s.currentviewid != c.Viewid {
		fmt.Printf("Server %d: Invalid view ID. Expected %d, got %d\n", s.id, s.currentviewid, c.Viewid)
		return
	}
	if c.Sequencenumber < s.MiniSeq || c.Sequencenumber > s.MaxSeq {
		fmt.Printf("Server %d: Sequence number %d out of bounds (%d-%d)\n", s.id, c.Sequencenumber, s.MiniSeq, s.MaxSeq)
		return
	}
	log := s.msgLogs[c.Sequencenumber]

	ppMsg := log.PrePrepare
	if ppMsg == nil {
		fmt.Println("======>[prePrepare stage havn't got pre-Prepare message(%d) yet with server ", c.Sequencenumber, s.id)
		return
	}

	commit := Commit{
		viewid:         c.Viewid,
		Sequencenumber: c.Sequencenumber,
		Digest:         c.Digest,
		serverid:       int64(s.id),
	}
	log.Commit[commit.serverid] = commit
	log.Stage = Committed
	s.status[c.Sequencenumber] = "COMMITTED"
	s.executeTransaction(ctx, c)
	return

}
func (s *server) updateDatastore(txnID int64, txn *pcb.Transaction) {
	s.mutex.Lock() // Lock for write access
	defer s.mutex.Unlock()
	if _, exists := s.Datastore[txn.Sequencenumber]; !exists {
		s.Datastore[txnID] = &pcb.Transaction{
			Sender:         txn.Sender,
			Receiver:       txn.Receiver,
			Amount:         txn.Amount,
			Sequencenumber: txn.Sequencenumber,
		}
		log.Printf("Server %d: Updated datastore with transaction %d: %+v\n", s.id, txnID, s.Datastore[txnID])
	}
}

func (s *server) executeTransaction(ctx context.Context, c *pcb.CommitRequest) bool {
	if !s.active {
		return false
	}
	if s.isByzantine {
		return false
	}

	tx := s.msgLogs[c.Sequencenumber].PrePrepare.Transaction

	fmt.Printf("Server %d: Executing transaction %v.\n", s.id, tx)
	sequenceNumber := c.Sequencenumber
	sender := tx[0].Sender
	receiver := tx[0].Receiver
	amount := tx[0].Amount
	txnID := tx[0].Sequencenumber

	if !s.checkBalance(sender, amount) {
		fmt.Printf("Server %d: Insufficient balance for account %d: %.2f available, %.2f required\n", s.id, sender, float64(s.getBalance(sender)), float64(amount))
		return false
	}

	s.updateDatastore(txnID, tx[0])
	s.updateBalance(sender, int(-amount))
	s.updateBalance(receiver, int(amount))
	s.releaseLock(sender)
	s.releaseLock(receiver)

	fmt.Printf("Server %d: Transaction %d executed successfully.\n", s.id, sequenceNumber)
	s.status[sequenceNumber] = "EXECUTED"
	fmt.Printf("Server %d: status of the transactions is with sequence number %d is  %s\n", s.id, sequenceNumber, s.status[sequenceNumber])

	fmt.Println("Status of the transaction is ", s.status[sequenceNumber])
	s.LasExeSeq = sequenceNumber
	return true
}
func (s *server) CSPrepare(ctx context.Context, req *pcb.CSPrepareRequest) (*pcb.CSPrepareResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item1 := req.Transactions[0].Sender
	item2 := req.Transactions[0].Receiver

	amount := req.Transactions[0].Amount

	transactionReq := &pcb.TransactionRequest{
		Transaction:    req.Transactions,
		Sequencenumber: req.Transactions[0].Sequencenumber,
	}

	go s.SubmitTransaction(ctx, transactionReq)
	s.WAL = append(s.WAL, req.Transactions[0])
	s.cond = sync.NewCond(&s.mu)

	if req.Role == "sender" {
		balance := s.getBalance(item1)
		fmt.Printf("checking balance%dn", balance)
		fmt.Printf("checking amount %d\n", amount)

		if float64(balance) < float64(amount) {
			log.Printf("Insufficient balance for account %d: %.2f available, %.2f required\n", item1, float64(balance), float64(amount))
			s.releaseLock(item1)
			s.releaseLock(item2)
			return &pcb.CSPrepareResponse{Ack: false}, nil
		}
		// for _, peer := range s.peers {
		// 	peer.updateBalance(item1, int(-amount))
		// }
		if s.status[req.Sequencenumber] == "EXECUTED" {
			s.releaseLock(item1)
			s.releaseLock(item2)
			return &pcb.CSPrepareResponse{Ack: false}, nil
		}

	} else {
		// for _, peer := range s.peers {
		// 	peer.updateBalance(item2, int(amount))
		// }
		if s.status[req.Sequencenumber] == "EXECUTED" {

			s.releaseLock(item1)
			s.releaseLock(item2)
			return &pcb.CSPrepareResponse{Ack: false}, nil
		}

	}

	fmt.Printf("Successfully prepared\n")
	return &pcb.CSPrepareResponse{Ack: true}, nil
}
func (s *server) CSCommit(ctx context.Context, req *pcb.CSCommitRequest) (*pcb.CSCommitResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active {
		return nil, nil
	}
	if s.isByzantine {
		return nil, nil
	}
	s.updateDatastore(req.Transactions[0].Sequencenumber, req.Transactions[0])
	s.removetransactionfromwal(req.Transactions[0].Sequencenumber)

	return &pcb.CSCommitResponse{Ack: true}, nil
}

func (s *server) removetransactionfromwal(seq int64) {
	for i, txn := range s.WAL {
		if txn.Sequencenumber == seq {
			s.WAL = append(s.WAL[:i], s.WAL[i+1:]...)
			break
		}
	}
}

func (s *server) GetBalance(ctx context.Context, req *pcb.BalanceRequest) (*pcb.BalanceResponse, error) {
	balance := s.getBalance(req.Item)
	return &pcb.BalanceResponse{
		Serverid: int64(s.id),
		Balance:  int64(balance),
	}, nil
}
func (s *server) CSAbort(ctx context.Context, req *pcb.CSAbortRequest) (*pcb.CSAbortResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, txn := range s.WAL {
		if txn.Sender == req.Transactions[0].Sender || txn.Receiver == req.Transactions[0].Receiver {
			s.rollbackTransaction(txn)
		}
	}

	s.releaseLock(req.Transactions[0].Sender)
	s.releaseLock(req.Transactions[0].Receiver)

	return &pcb.CSAbortResponse{Ack: true}, nil
}
func (s *server) rollbackTransaction(txn *pcb.Transaction) {
	//s.updateBalance(txn.Sender, int(txn.Amount))
	//s.updateBalance(txn.Receiver, int(-txn.Amount))
}
