package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"fmt"
	"log"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/credentials/insecure"

	pcb "pcb/pcb" // Update with your proto package path

	"google.golang.org/grpc"
)

// Transaction represents a transaction to be sent to the server.
type Transaction struct {
	Sender    int
	Receiver  int
	Amount    int
	Sequence  int
	Timestamp time.Time
}

type Set struct {
	SetNumber        int
	Transactions     []Transaction
	LiveServers      []int
	ContactServers   []int
	Byzantineservers []int
}

// sendTransaction sends a transaction to the specified server.
func sendTransaction(serverAddress string, transaction Transaction) {
	// Connect to the gRPC server

	conn, err := grpc.Dial(serverAddress, grpc.WithInsecure())
	if err != nil {
		log.Fatalf("Failed to connect to server at %s: %v", serverAddress, err)
	}
	defer conn.Close()

	// Create a client for the gRPC server
	client := pcb.NewPcbServiceClient(conn)
	// Construct the request
	req := &pcb.TransactionRequest{
		Sequencenumber: int64(transaction.Sequence),
		Digest:         "",
		Timestamp:      time.Now().Unix(),
		Transaction: []*pcb.Transaction{
			{
				Sender:         int64(transaction.Sender),
				Receiver:       int64(transaction.Receiver),
				Amount:         int64(transaction.Amount),
				Sequencenumber: int64(transaction.Sequence),
			},
		},
	}

	// Send the transaction

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Assuming your server method for submitting a transaction is called SubmitTransaction
	resp, err := client.SubmitTransaction(ctx, req)
	if err != nil {
		log.Fatalf("Failed to send transaction: %v", err)
	}

	// Handle the response
	fmt.Printf("Transaction Response: %s\n", resp)
}
func GetServerForCluster(cluster int) string {
	switch cluster {
	case 1:
		return "localhost:7001" // Server 1 for Cluster 1
	case 2:
		return "localhost:7005" // Server 4 for Cluster 2
	case 3:
		return "localhost:7009" // Server 7 for Cluster 3
	default:
		return "" // Invalid cluster
	}
}
func GetAllServersForCluster(clusterID int) []string {
	switch clusterID {
	case 1:
		return []string{"localhost:7001", "localhost:7002", "localhost:7003", "localhost:7004"}
	case 2:
		return []string{"localhost:7007", "localhost:7005", "localhost:7006", "localhost:7008"}
	case 3:
		return []string{"localhost:7012", "localhost:7011", "localhost:7009", "localhost:7010"}
	default:
		return []string{}
	}
}

type ClusterResponse struct {
	ClusterID  int
	PrepareAck bool
	Abort      bool
}

func CrossShardTransaction(txn Transaction, clusters []int, contact []string) {
	fmt.Printf("Cross-shard transaction: %v\n", txn)
	c1address := updatecontactserver(clusters[0], contact)
	c2address := updatecontactserver(clusters[1], contact)

	fmt.Printf("Contacting leaders of Clusters %d and %d.\n", clusters[0], clusters[1])

	prepareResponse1 := sendPrepareRequest(clusters[0], txn, c1address, "sender")
	prepareResponse2 := sendPrepareRequest(clusters[1], txn, c2address, "receiver")

	if !prepareResponse1 || !prepareResponse2 {
		fmt.Println("Transaction aborted during prepare phase.")
		abortTransaction(txn, clusters)
		return
	}

	fmt.Println("Both clusters prepared. Sending commit request.")
	commitTransaction(txn, clusters)
}

func sendPrepareRequest(cluster int, txn Transaction, serverAddress string, role string) bool {
	fmt.Printf("Sending Prepare request to cluster %d for transaction %v\n", cluster, txn)
	conn, err := grpc.Dial(serverAddress, grpc.WithInsecure())
	if err != nil {
		log.Fatalf("Failed to connect to server at %s: %v", serverAddress, err)
	}
	defer conn.Close()
	client := pcb.NewPcbServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	req := &pcb.CSPrepareRequest{
		Sequencenumber: int64(txn.Sequence),
		Transactions: []*pcb.Transaction{
			{
				Sender:         int64(txn.Sender),
				Receiver:       int64(txn.Receiver),
				Amount:         int64(txn.Amount),
				Sequencenumber: int64(txn.Sequence),
			},
		},
		Role: role,
	}
	resp, err := client.CSPrepare(ctx, req)
	if err != nil {
		log.Fatalf("Failed to send prepare request: %v", err)
	}
	fmt.Printf("Prepare Response: %s\n", resp)
	return resp.Ack
}

func commitTransaction(txn Transaction, clusters []int) {
	for _, cluster := range clusters {
		serverAddresses := GetAllServersForCluster(cluster)
		fmt.Printf("server addresses: %v\n", serverAddresses)
		for _, serverAddress := range serverAddresses {
			sendCommitRequest(int64(cluster), txn, serverAddress)
		}
	}
}
func sendCommitRequest(cluster int64, txn Transaction, serverAddress string) {
	log.Printf("Sending commit request to cluster %d for transaction %v\n", cluster, txn)
	conn, err := grpc.NewClient(serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to create gRPC client for cluster %s: %v", cluster, err)
	}
	defer conn.Close()
	client := pcb.NewPcbServiceClient(conn)
	req := &pcb.CSCommitRequest{
		Sequencenumber: int32(txn.Sequence),
		Transactions: []*pcb.Transaction{
			{
				Sender:         int64(txn.Sender),
				Receiver:       int64(txn.Receiver),
				Amount:         int64(txn.Amount),
				Sequencenumber: int64(txn.Sequence),
			},
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	resp, err := client.CSCommit(ctx, req)
	if err != nil {
		log.Fatalf("Failed to send commit request: %v", err)
	}
	fmt.Printf("Commit Response: %s\n", resp)

}

func abortTransaction(txn Transaction, clusters []int) {
	for _, cluster := range clusters {
		sendAbortRequest(int64(cluster), txn)
	}
}
func sendAbortRequest(cluster int64, txn Transaction) {
	log.Printf("Sending abort request to cluster %d for transaction %v\n", cluster, txn)
	serverAddresses := GetAllServersForCluster(int(cluster))
	for _, serverAddress := range serverAddresses {
		conn, err := grpc.NewClient(serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("Failed to create gRPC client for cluster %s: %v", cluster, err)
		}
		defer conn.Close()
		client := pcb.NewPcbServiceClient(conn)
		req := &pcb.CSAbortRequest{
			BallotNum: 1,
			Transactions: []*pcb.Transaction{
				{
					Sender:   int64(txn.Sender),
					Receiver: int64(txn.Receiver),
					Amount:   int64(txn.Amount),
				},
			},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		resp, err := client.CSAbort(ctx, req)
		if err != nil {
			log.Fatalf("Failed to send abort request: %v", err)
		}
		fmt.Printf("Abort Response: %s\n", resp)
	}
}

func getBalance() {
	var itemid int64
	fmt.Println("Enter the item id")
	fmt.Scan(&itemid)

	// Validate item id
	if itemid < 1 || itemid > 3000 {
		fmt.Println("Invalid item id")
		return
	}

	// Determine cluster based on itemid
	var clusterID int
	if itemid >= 1 && itemid <= 1000 {
		clusterID = 1
	} else if itemid >= 1001 && itemid <= 2000 {
		clusterID = 2
	} else if itemid >= 2001 && itemid <= 3000 {
		clusterID = 3
	}

	// Fetch servers for the selected cluster
	servers := GetAllServersForCluster(clusterID)

	// Create the BalanceRequest based on the itemid (or other relevant details)
	req := &pcb.BalanceRequest{
		Item: itemid, // Assuming BalanceRequest takes an item ID (adjust if needed)
	}

	for _, serverAddr := range servers {
		// Connect to each server in the cluster
		conn, err := grpc.Dial(serverAddr, grpc.WithInsecure(), grpc.WithBlock())
		if err != nil {
			log.Fatalf("Could not connect to server %s: %v", serverAddr, err)
		}
		defer conn.Close()

		client := pcb.NewPcbServiceClient(conn)

		// Send the request to the server
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := client.GetBalance(ctx, req)
		if err != nil {
			log.Printf("Failed to get balance from server %s: %v", serverAddr, err)
			continue
		}

		// Print the balance response
		fmt.Printf("%+v\n", resp)
	}
}

func getDatastore() {
	var clusterID int
	for i := 1; i <= 3; i++ {
		clusterID = i
		servers := []string{"localhost:7001", "localhost:7005", "localhost:7009"}
		if servers == nil {
			fmt.Println("No servers found for this cluster.")
			return
		}
		for _, serverAddr := range servers {
			// Connect to each server in the cluster
			conn, err := grpc.Dial(serverAddr, grpc.WithInsecure(), grpc.WithBlock())
			if err != nil {
				log.Fatalf("Could not connect to server %s: %v", serverAddr, err)
			}
			defer conn.Close()
			client := pcb.NewPcbServiceClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := client.Get(ctx, &pcb.GetRequest{})
			if err != nil {
				log.Printf("Failed to get datastore from server %s: %v", serverAddr, err)
				continue
			}
			fmt.Printf("Datastore from server %s: %v\n", serverAddr, resp)
		}
	}
}

// func getWAL() {
// 	var clusterID int
// 	for i := 1; i <= 3; i++ {
// 		clusterID = i
// 		servers := GetAllServersForCluster(clusterID)
// 		if servers == nil {
// 			fmt.Println("No servers found for this cluster.")
// 			return
// 		}
// 		for _, serverAddr := range servers {
// 			conn, err := grpc.Dial(serverAddr, grpc.WithInsecure(), grpc.WithBlock())
// 			if err != nil {
// 				log.Fatalf("Could not connect to server %s: %v", serverAddr, err)
// 			}
// 			defer conn.Close()
// 			client := pcb.NewPcbServiceClient(conn)
// 			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
// 			defer cancel()
// 			resp, err := client.GetWAL(ctx, &pcb.WALRequest{})
// 			if err != nil {
// 				log.Printf("Failed to get datastore from server %s: %v", serverAddr, err)
// 				continue
// 			}
// 			fmt.Printf("WAL from server %s: %v\n", serverAddr, resp)
// 		}
// 	}

// }

func ParseCSV(filename string) ([]Set, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("error opening file: %v", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("error reading csv file: %v", err)
	}

	var sets []Set
	var currentSet *Set
	numPattern := regexp.MustCompile(`^-?\d+$`) // Regex to detect numeric values

	for _, row := range records {
		if len(row) < 5 {
			// Ensure the row has at least 4 columns (set number, transaction, live servers, contact servers)
			fmt.Println("Skipping row with insufficient columns:", row)
			continue
		}

		line := row[0]
		transactionStr := row[1]
		transactionStr = strings.Trim(transactionStr, "()")
		transactionParts := strings.Split(transactionStr, ",")
		if len(transactionParts) != 3 {
			// Ensure transaction has exactly 3 parts
			fmt.Println("Invalid transaction format:", row)
			continue
		}

		// Parse Sender, Receiver, and Amount as integers
		sender, err := strconv.Atoi(strings.TrimSpace(transactionParts[0]))
		if err != nil {
			return nil, fmt.Errorf("error parsing sender: %v", err)
		}
		receiver, err := strconv.Atoi(strings.TrimSpace(transactionParts[1]))
		if err != nil {
			return nil, fmt.Errorf("error parsing receiver: %v", err)
		}
		amount, err := strconv.Atoi(strings.TrimSpace(transactionParts[2]))
		if err != nil {
			return nil, fmt.Errorf("error parsing amount: %v", err)
		}

		transaction := Transaction{
			Sender:   sender,
			Receiver: receiver,
			Amount:   amount,
		}

		if numPattern.MatchString(line) {
			// If the line contains a set number
			if currentSet != nil {
				sets = append(sets, *currentSet)
			}

			setNumber, err := strconv.Atoi(line)
			if err != nil {
				return nil, fmt.Errorf("error parsing set number: %v", err)
			}

			// Parse live servers
			liveServersStr := strings.Trim(row[2], "[]")
			liveServersIDs := strings.Split(liveServersStr, ",")
			liveServers := make([]int, len(liveServersIDs)) // Slice to store integer IDs

			for i := range liveServersIDs {
				liveServersIDs[i] = strings.TrimSpace(liveServersIDs[i])

				// Convert server names like "S1" to integers
				if len(liveServersIDs[i]) > 1 && liveServersIDs[i][0] == 'S' {
					id, err := strconv.Atoi(liveServersIDs[i][1:]) // Extract and convert the numeric part
					if err != nil {
						log.Printf("Error converting server name %s to integer: %v", liveServers[i], err)
					} else {
						liveServers[i] = id
					}
				} else {
					log.Printf("Unexpected server name format: %s", liveServers[i])
				}
			}

			// Parse contact servers
			contactServersStr := strings.Trim(row[3], "[]")
			contactServersIDs := strings.Split(contactServersStr, ",")
			contactServers := make([]int, len(contactServersIDs))
			for i := range contactServersIDs {
				contactServersIDs[i] = strings.TrimSpace(contactServersIDs[i])
				if len(contactServersIDs[i]) > 3 && contactServersIDs[i][0] == 'S' {
					id, err := strconv.Atoi(contactServersIDs[i][1:]) // Extract and convert the numeric part
					if err != nil {
						log.Printf("Error converting server name %s to integer: %v", contactServers[i], err)
					} else {
						contactServers[i] = id
					}
				} else {
					log.Printf("Unexpected server name format: %s", contactServers[i])

				}
			}
			ByzantineServersStr := strings.Trim(row[4], "[]")
			ByzantineServersIDs := strings.Split(ByzantineServersStr, ",")
			ByzantineServers := make([]int, len(ByzantineServersIDs))
			for i := range ByzantineServersIDs {
				ByzantineServersIDs[i] = strings.TrimSpace(ByzantineServersIDs[i])
				if len(ByzantineServersIDs[i]) > 1 && ByzantineServersIDs[i][0] == 'S' {
					id, err := strconv.Atoi(ByzantineServersIDs[i][1:]) // Extract and convert the numeric part
					if err != nil {
						log.Printf("Error converting server name %s to integer: %v", ByzantineServers[i], err)
					} else {
						ByzantineServers[i] = id
					}
				} else {
					log.Printf("Unexpected server name format: %s", ByzantineServers[i])

				}
			}
			currentSet = &Set{
				SetNumber:        setNumber,
				LiveServers:      liveServers,
				ContactServers:   contactServers,
				Byzantineservers: ByzantineServers,
				Transactions:     []Transaction{transaction}, // Start with the first transaction
			}
		} else {
			// If it's not a new set, append the transaction to the current set
			if currentSet != nil {
				currentSet.Transactions = append(currentSet.Transactions, transaction)
			} else {
				fmt.Println("Skipping transaction as no set is defined yet:", transaction)
			}
		}
	}

	// Append the last set if it's non-nil
	if currentSet != nil {
		sets = append(sets, *currentSet)
	}

	return sets, nil
}
func updateserverstatus(liveServer []int, byzantineserver []int) {
	// Iterate over clusters (assuming there are 3 clusters)
	for i := 1; i <= 3; i++ {
		go func(i int) {
			serverAddress := GetAllServersForCluster(i)
			for _, server := range serverAddress {
				conn, err := grpc.Dial(server, grpc.WithInsecure())
				if err != nil {
					log.Println("Failed to connect:", err)
					return
				}
				defer conn.Close()

				client := pcb.NewPcbServiceClient(conn)
				// Pass the live server list directly as int64 slice
				req := &pcb.ServerStatusRequest{
					Liveservers:      make([]int64, len(liveServer)),
					Byzantineservers: make([]int64, len(byzantineserver)),
				}

				// Convert each int in liveServer to int64 directly
				for j, v := range liveServer {
					req.Liveservers[j] = int64(v)
				}
				for k, m := range byzantineserver {
					req.Byzantineservers[k] = int64(m)
				}
				resp, err := client.UpdataServerStatus(context.Background(), req)
				if err != nil {
					log.Println("Failed to update server status:", err)
					return
				}
				log.Println("Server status updated:", resp)
			}
		}(i)
	}
}
func updatecontactserver(cluster int, contactservers []string) string {
	if cluster == 1 {
		if contactservers[0] == "S1" {
			return "localhost:7001"
		}
		if contactservers[0] == "S2" {
			return "localhost:7002"
		}
		if contactservers[0] == "S3" {
			return "localhost:7003"
		}
		if contactservers[0] == "S4" {
			return "localhost:7004"
		}
	}
	if cluster == 2 {
		if contactservers[1] == "S5" {
			return "localhost:7005"
		}
		if contactservers[1] == "S6" {
			return "localhost:7006"
		}
		if contactservers[1] == "S7" {
			return "localhost:7007"
		}
		if contactservers[0] == "S8" {
			return "localhost:7008"
		}

	}
	if cluster == 3 {
		if contactservers[2] == "S10" {
			return "localhost:7010"
		}
		if contactservers[2] == "S11" {
			return "localhost:7011"
		}
		if contactservers[2] == "S9" {
			return "localhost:7009"
		}
		if contactservers[0] == "S12" {
			return "localhost:7012"
		}
	}
	return ""
}

func main() {
	filePath := "/Users/saikiranreddy/Documents/2pcbyz-saikiranreddy2710/Lab4_Testset_2.csv"
	//serverAddress := []string{"localhost:7001", "localhost:7002", "localhost:7003", "localhost:7004", "localhost:7005", "localhost:7006", "localhost:7007", "localhost:7008", "localhost:7009", "localhost:7010", "localhost:7011", "localhost:7012"}

	datasets, err := ParseCSV(filePath)
	if err != nil {
		fmt.Println("Error:", err)
		return
	}
	contactservers := []string{"S1", "S5", "S9"}
	sequenceNumber := 1
	for _, dataset := range datasets {
		fmt.Printf("Set Number: %d\n", dataset.SetNumber)
		fmt.Printf("Live Servers: %v\n", dataset.LiveServers)
		fmt.Printf("Byazantine Servers: %v\n", dataset.Byzantineservers)
		var wg sync.WaitGroup
		wg.Add(1)
		go func(liveServers, Byzantineservers []int) {
			defer wg.Done() // Ensure the goroutine marks itself as done
			updateserverstatus(liveServers, Byzantineservers)
		}(dataset.LiveServers, dataset.Byzantineservers)

		// Wait for all status updates to finish
		wg.Wait()

		fmt.Println("Press any key to continue")
		fmt.Scanln()
		fmt.Println("Continuing...")
		for _, transaction := range dataset.Transactions {
			var cluster []int
			if transaction.Sender >= 1 && transaction.Sender <= 1000 && transaction.Receiver >= 1 && transaction.Receiver <= 1000 {
				cluster = []int{1}
			} else if transaction.Sender >= 1001 && transaction.Sender <= 2000 && transaction.Receiver >= 1001 && transaction.Receiver <= 2000 {
				cluster = []int{2}
			} else if transaction.Sender >= 2001 && transaction.Sender <= 3000 && transaction.Receiver >= 2001 && transaction.Receiver <= 3000 {
				cluster = []int{3}
			} else if transaction.Sender >= 1 && transaction.Sender <= 1000 && transaction.Receiver >= 1001 && transaction.Receiver <= 2000 {
				cluster = []int{1, 2}
			} else if transaction.Sender >= 1 && transaction.Sender <= 1000 && transaction.Receiver >= 2001 && transaction.Receiver <= 3000 {
				cluster = []int{1, 3}
			} else if transaction.Sender >= 1001 && transaction.Sender <= 2000 && transaction.Receiver >= 2001 && transaction.Receiver <= 3000 {
				cluster = []int{2, 3}
			} else if transaction.Sender >= 1001 && transaction.Sender <= 2000 && transaction.Receiver >= 1 && transaction.Receiver <= 1000 {
				cluster = []int{2, 1}
			} else if transaction.Sender >= 2001 && transaction.Sender <= 3000 && transaction.Receiver >= 1001 && transaction.Receiver <= 2000 {
				cluster = []int{3, 2}
			} else if transaction.Sender >= 2001 && transaction.Sender <= 3000 && transaction.Receiver >= 1 && transaction.Receiver <= 1000 {
				cluster = []int{3, 1}

			} else {
				fmt.Printf("Sender %d and Receiver %d are outside the valid range. Skipping transaction.\n", transaction.Sender, transaction.Receiver)
				continue
			}
			transaction.Sequence = sequenceNumber
			sequenceNumber++

			if len(cluster) == 1 {

				fmt.Printf("Processing single-cluster transaction in Cluster %d: %+v\n", cluster[0], transaction)
				// serverAddress := updatecontactserver(cluster[0], dataset.ContactServers)
				serverAddress := GetServerForCluster(cluster[0])
				// fmt.Printf("Server Address: %s\n", serverAddress)
				sendTransaction(serverAddress, transaction)
			} else {
				// Cross-shard transaction
				fmt.Printf("Processing cross-shard transaction across Clusters %v: %+v\n", cluster, transaction)
				CrossShardTransaction(transaction, cluster, contactservers)
			}

		}
		scanner := bufio.NewScanner(os.Stdin)
		for {
			// Show the menu
			fmt.Println("Select an option:")
			fmt.Println("1. Get Balance")

			fmt.Println("2. Get Datastore Info")
			fmt.Println("3. WAL Logs ")
			fmt.Println("4. Exit")

			// Read user input
			scanner.Scan()
			input := scanner.Text()

			// Handle the input
			switch input {
			case "1":
				// Call function to get balance
				getBalance()
				fmt.Printf("Balance")

			// 	getWallet(client)
			case "2":

				getDatastore()
				fmt.Printf("Datastore")
			case "3":
				// getWAL()
				fmt.Printf("WAL")

			case "4":
				// Exit the program
				fmt.Println("Exiting...")
				break
			default:
				// Invalid option
				fmt.Println("Invalid selection. Please choose a valid option.")
			}
			if input == "4" {
				break
			}

		}
	}
}
