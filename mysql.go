package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	_ "github.com/go-sql-driver/mysql"
)

func insertIntoMySQL(ctx context.Context) error {
	log.Println("Connecting to MySQL and inserting test data...")

	 // Use localhost and the mapped port for the Go app on the host machine
    dsn := "root:HXPGUQYG3udR3HfU5Sga4ZxJteqqo0Wx@tcp(localhost:3306)/backers"
    db, err := sql.Open("mysql", dsn)
    if err != nil {
        return fmt.Errorf("failed to open MySQL connection: %v", err)
    }
    defer db.Close()

    if err := db.PingContext(ctx); err != nil {
        return fmt.Errorf("failed to ping MySQL: %v", err)
    }

	// Create the table
	createTableSQL := `
		CREATE TABLE IF NOT EXISTS shark_player_tournaments_stats (
			cod_shark_player_tournaments_stats INT UNSIGNED,
			dat_lab DATETIME,
			dat_stats DATE,
			dat_event DATE,
			cod_dominio INT UNSIGNED,
			dsc_stats JSON
		)`
	if _, err := db.ExecContext(ctx, createTableSQL); err != nil {
		return fmt.Errorf("failed to create MySQL table: %v", err)
	}

	// Insert some sample data with JSON
	insertSQL := `
		INSERT INTO shark_player_tournaments_stats
		(cod_shark_player_tournaments_stats, dat_lab, dat_stats, dat_event, cod_dominio, dsc_stats)
		VALUES (?, ?, ?, ?, ?, ?)`
	
	// Example JSON data from your previous prompt
	jsonStats := `{
		"qtd_total": {"qtd": 47, "val_buyin": {"val_buyin_usd": "480.94", "val_buyin_brl": "2405.32"}},
		"qtd_playerName": {"Beckan420": {"network": "ggnetwork"}},
		"qtd_site": {"305": {"network": "ggnetwork"}}
	}`
	
	// Use a loop to insert records
	for i := 1; i <= 50; i++ {
		_, err := db.ExecContext(ctx, insertSQL, i, time.Now(), time.Now(), time.Now(), 1, jsonStats)
		if err != nil {
			return fmt.Errorf("failed to insert data into MySQL: %v", err)
		}
	}
	log.Println("Test data inserted into MySQL successfully.")
	return nil
}

func createMySQLTableEngine(conn driver.Conn, ctx context.Context) error {
	createTableSQL := `
		CREATE TABLE IF NOT EXISTS shark_player_tournaments_stats_mysql (
			cod_shark_player_tournaments_stats UInt32,
			dat_lab                            DateTime,
			dat_stats                          Date,
			dat_event                          Date,
			cod_dominio                        UInt32,
			dsc_stats                          String
		)
		ENGINE = MySQL('mysql-test:3306', 'backers', 'shark_player_tournaments_stats', 'root', 'HXPGUQYG3udR3HfU5Sga4ZxJteqqo0Wx');
	`
	return conn.Exec(ctx, createTableSQL)
}

func createMergeTreeTable(conn driver.Conn, ctx context.Context) error {
	createTableSQL := `
		CREATE TABLE IF NOT EXISTS torneio (
			cod_torneio        UInt32,
			dat_torneio        DateTime,
			num_torneio        String,
			nom_nickname       String,
			cod_jogador        UInt32,
			nom_torneio        String,
			nom_original       String,
			nom_moeda          String,
			tip_torneio        String,
			val_buyin          Decimal(14, 2),
			val_buyin_tm       Decimal(14, 2),
			bol_buyin_sat      UInt8,
			val_reentrys       Decimal(14, 2),
			val_rebuys         Decimal(14, 2),
			val_addon          Decimal(14, 2),
			val_won_itm        Decimal(14, 2),
			val_won_final      Decimal(14, 2),
			val_won_tm         Decimal(14, 2),
			bol_won_sat        UInt8,
			val_bountys        Decimal(14, 2),
			val_gasto          Decimal(14, 2),
			val_ganho          Decimal(14, 2),
			val_final          Decimal(14, 2),
			val_site           UInt32,
			cod_upload         UInt32,
			val_categoria      String,
			bol_torneio_unique UInt8,
			cod_site           UInt32,
			cod_auditoria      UInt32,
			cod_dominio        UInt32
		) ENGINE = MergeTree()
		ORDER BY (dat_torneio, cod_torneio)
	`
	return conn.Exec(ctx, createTableSQL)
}

