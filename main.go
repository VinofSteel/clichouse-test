package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/shopspring/decimal"
)

// Steps:
// 1: docker run --name mysql-test --network mysql-clickouse-network -p 3306:3306 -e MYSQL_ROOT_PASSWORD=HXPGUQYG3udR3HfU5Sga4ZxJteqqo0Wx -e MYSQL_DATABASE=backers mysql/mysql-server:8.0
// 2: docker run --name clickhouse-test --network mysql-clickouse-network --ulimit nofile=262144:262144 -p 9000:9000 -p 8123:8123 -e CLICKHOUSE_USER=user -e CLICKHOUSE_PASSWORD=password clickhouse/clickhouse-server
// 3: docker exec -it mysql-test mysql -u root -p
// 4: HXPGUQYG3udR3HfU5Sga4ZxJteqqo0Wx
// 5: 
/* 
 ALTER USER 'root'@'localhost' IDENTIFIED WITH mysql_native_password BY 'HXPGUQYG3udR3HfU5Sga4ZxJteqqo0Wx'; CREATE USER 'root'@'%' IDENTIFIED WITH mysql_native_password BY 'HXPGUQYG3udR3HfU5Sga4ZxJteqqo0Wx'; GRANT ALL PRIVILEGES ON *.* TO 'root'@'%'; FLUSH PRIVILEGES;
*/


func main() {
	conn, err := connect()
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	ctx := context.Background()

    // Step 0: Insert data into MySQL
    if err := insertIntoMySQL(ctx); err != nil {
        log.Fatalf("Error during MySQL setup: %v", err)
    }
	
	// Optional: Drop the table if it already exists from a previous run
	log.Println("Dropping table 'torneio' to start fresh...")
	conn.Exec(ctx, "DROP TABLE IF EXISTS torneio")

	// Step 1: Create the table with MergeTree engine
	if err := createMergeTreeTable(conn, ctx); err != nil {
		log.Fatalf("Failed to create MergeTree table: %v", err)
	}
	log.Println("Table 'torneio' created successfully.")

	// Step 2: Insert 10 million records concurrently
	numRecords, batchSize := 50_000_000, 10000
	if err := insertData(conn, ctx, numRecords, batchSize); err != nil {
		log.Fatalf("Failed to insert data: %v", err)
	}

	// Step 3: Verify the count
	var count uint64
	if err := conn.QueryRow(ctx, "SELECT count() FROM torneio").Scan(&count); err != nil {
		log.Fatalf("Failed to count records: %v", err)
	}
	log.Printf("Successfully verified. Total records: %d", count)

	// Step 4: Running some benchmarks on the MergeTree table
	benchmarkQuery(conn, ctx, "Full table scan on MergeTree", "SELECT * FROM torneio")
	startDate := time.Now().Add(-time.Hour * 24 * 30 * 6) // 6 months ago
	endDate := time.Now().Add(-time.Hour * 24 * 30 * 3)  // 3 months ago
	dateFilterQuery := fmt.Sprintf("SELECT * FROM torneio WHERE dat_torneio BETWEEN '%s' AND '%s'", startDate.Format("2006-01-02 15:04:05"), endDate.Format("2006-01-02 15:04:05"))
	benchmarkQuery(conn, ctx, "Filter by date range on MergeTree", dateFilterQuery)
	benchmarkQuery(conn, ctx, "Filter by buyin range on MergeTree", "SELECT * FROM torneio WHERE val_buyin BETWEEN 10.00 AND 50.00")
	benchmarkQuery(conn, ctx, "Filter by category on MergeTree", "SELECT * FROM torneio WHERE val_categoria = 'Category-1'")
	benchmarkQuery(conn, ctx, "Filter by name using LIKE on MergeTree", "SELECT * FROM torneio WHERE nom_torneio LIKE '%Tour%'")

	// --- MySQL Table Engine Integration ---
	// Optional: Drop the MySQL engine table if it already exists
	log.Println("Dropping MySQL engine table to start fresh...")
	conn.Exec(ctx, "DROP TABLE IF EXISTS shark_player_tournaments_stats_mysql")

	// Step 5: Create a table with MySQL engine to link to the existing MySQL DB
	if err := createMySQLTableEngine(conn, ctx); err != nil {
		log.Fatalf("Failed to create MySQL engine table: %v", err)
	}
	log.Println("MySQL engine table 'shark_player_tournaments_stats_mysql' created successfully.")
	
	// Step 6: Query and benchmark the MySQL-linked table
	benchmarkQuery(conn, ctx, "MySQL Engine - Full table scan", "SELECT * FROM shark_player_tournaments_stats_mysql")
    benchmarkQuery(conn, ctx, "MySQL Engine - Aggregate on JSON field", `
        SELECT
            sum(JSONExtractFloat(dsc_stats, 'qtd_total.val_buyin.val_buyin_usd')) AS total_buyin_usd,
            sum(JSONExtractFloat(dsc_stats, 'qtd_total.val_buyin.val_buyin_brl')) AS total_buyin_brl,
            sum(JSONExtractFloat(dsc_stats, 'qtd_total.val_buyin.val_buyin_eur')) AS total_buyin_eur
        FROM shark_player_tournaments_stats_mysql
    `)
}

func connect() (driver.Conn, error) {
		ctx := context.Background()
		conn, err := clickhouse.Open(&clickhouse.Options{
				Addr: []string{"localhost:9000"},
				Auth: clickhouse.Auth{
					Database: "default",
					Username: "user",
					Password: "password",
				},
				ClientInfo: clickhouse.ClientInfo{
						Products: []struct {
								Name    string
								Version string
						}{
								{Name: "go-client", Version: "0.1"},
						},
				},
				Debugf: func(format string, v ...interface{}) {
						fmt.Printf(format, v)
				},
		})
        if err != nil {
                return nil, err
        }

        if err := conn.Ping(ctx); err != nil {
                if exception, ok := err.(*clickhouse.Exception); ok {
                        fmt.Printf("Exception [%d] %s \n%s\n", exception.Code, exception.Message, exception.StackTrace)
                }
                return nil, err
        }
        return conn, nil
}

func insertData(conn driver.Conn, ctx context.Context, numRecords, batchSize int) error {
    log.Printf("Starting concurrent data insertion for %d records (batch size: %d)...", numRecords, batchSize)
    start := time.Now()

    var wg sync.WaitGroup
    for i := 0; i < numRecords; i += batchSize {
        wg.Add(1)
        go func(start int) {
            defer wg.Done()
            batch, err := conn.PrepareBatch(ctx, "INSERT INTO torneio")
            if err != nil {
                log.Printf("Failed to prepare batch: %v", err)
                return
            }

            for j := start; j < start+batchSize && j < numRecords; j++ {
                // Generate random data for a single record
                codTorneio := uint32(j)
                datTorneio := time.Now().Add(-time.Hour * time.Duration(rand.Intn(8760)))
                numTorneio := fmt.Sprintf("Num-%d", rand.Intn(1000000))
                nomNickname := fmt.Sprintf("User-%d", rand.Intn(10000))
                codJogador := uint32(rand.Intn(10000))
                nomTorneio := fmt.Sprintf("Tournament-%d", rand.Intn(5000))
                nomOriginal := fmt.Sprintf("Original-%d", rand.Intn(5000))
                nomMoeda := "USD"
                tipTorneio := "NLH"
                valBuyin := decimal.NewFromFloat(float64(rand.Intn(10000)) / 100.0)
                valBuyinTm := decimal.NewFromFloat(float64(rand.Intn(10000)) / 100.0)
                bolBuyinSat := uint8(rand.Intn(2))
                valReentrys := decimal.NewFromFloat(float64(rand.Intn(100)) / 100.0)
                valRebuys := decimal.NewFromFloat(float64(rand.Intn(100)) / 100.0)
                valAddon := decimal.NewFromFloat(float64(rand.Intn(100)) / 100.0)
                valWonItm := decimal.NewFromFloat(float64(rand.Intn(50000)) / 100.0)
                valWonFinal := decimal.NewFromFloat(float64(rand.Intn(50000)) / 100.0)
                valWonTm := decimal.NewFromFloat(float64(rand.Intn(50000)) / 100.0)
                bolWonSat := uint8(rand.Intn(2))
                valBountys := decimal.NewFromFloat(float64(rand.Intn(1000)) / 100.0)
                valGasto := valBuyin.Add(valReentrys).Add(valRebuys).Add(valAddon)
                valGanho := valWonFinal.Add(valBountys)
                valFinal := valGanho.Sub(valGasto)
                valSite := uint32(rand.Intn(10))
                codUpload := uint32(rand.Intn(100))
                valCategoria := fmt.Sprintf("Category-%d", rand.Intn(5))
                bolTorneioUnique := uint8(1)
                codSite := uint32(rand.Intn(10))
                codAuditoria := uint32(rand.Intn(1000))
                codDominio := uint32(rand.Intn(50))

                batch.Append(
                    codTorneio, datTorneio, numTorneio, nomNickname, codJogador, nomTorneio, nomOriginal,
                    nomMoeda, tipTorneio, valBuyin, valBuyinTm, bolBuyinSat, valReentrys, valRebuys,
                    valAddon, valWonItm, valWonFinal, valWonTm, bolWonSat, valBountys, valGasto,
                    valGanho, valFinal, valSite, codUpload, valCategoria, bolTorneioUnique,
                    codSite, codAuditoria, codDominio,
                )
            }
            if err := batch.Send(); err != nil {
                log.Printf("Failed to send batch: %v", err)
            }
        }(i)
    }

    wg.Wait()
    duration := time.Since(start)
    log.Printf("Successfully inserted %d records concurrently in %s", numRecords, duration)

    return nil
}

func benchmarkQuery(conn driver.Conn, ctx context.Context, queryName, query string) {
    log.Printf("--- Starting benchmark for: %s ---", queryName)
    start := time.Now()
    
    rows, err := conn.Query(ctx, query)
    if err != nil {
        log.Fatalf("Query failed for %s: %v", queryName, err)
    }
    defer rows.Close()

    // Iterate through all rows to ensure the full result set is fetched
    for rows.Next() {
        // We don't need to do anything with the data, just consume it
    }

    if err := rows.Err(); err != nil {
        log.Fatalf("Rows error for %s: %v", queryName, err)
    }

    duration := time.Since(start)
    log.Printf("--- Benchmark for %s finished in %s ---", queryName, duration)
}

