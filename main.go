package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/gorilla/mux"
)

// ----------------------------
// Structs
// ----------------------------
type RequestData struct {
	EquipToken string  `json:"equip_token"`
	X          float64 `json:"x"`
	Y          float64 `json:"y"`
	Datetime   string  `json:"datetime"` // "YYYY-MM-DD HH:MM:SS"
}

type Coord struct {
	EquipID int
	X       float64
	Y       float64
	Time    string
}

// ----------------------------
// Globals
// ----------------------------
var db *sql.DB
var equipCache = make(map[string]int)
var cacheMutex sync.RWMutex

var coordBuffer = make(chan Coord, 5000) // buffer for high-frequency inserts

// ----------------------------
// Helpers
// ----------------------------

// Connects to DB with retry
func connectDB() *sql.DB {
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%s)/%s",
		os.Getenv("DB_USER"),
		os.Getenv("DB_PASSWORD"),
		os.Getenv("DB_HOST"),
		os.Getenv("DB_PORT"),
		os.Getenv("DB_NAME"),
	)

	var err error
	var db *sql.DB

	for i := 0; i < 10; i++ {
		db, err = sql.Open("mysql", dsn)
		if err != nil {
			fmt.Println("DB open error:", err)
		} else if err = db.Ping(); err == nil {
			fmt.Println("Connected to DB!")
			return db
		}
		fmt.Println("Waiting for DB...")
		time.Sleep(2 * time.Second)
	}

	panic("Cannot connect to DB: " + err.Error())
}

// Get equip ID from cache or DB
func getEquipID(token string) (int, error) {
	cacheMutex.RLock()
	id, ok := equipCache[token]
	cacheMutex.RUnlock()
	if ok {
		return id, nil
	}

	// Not in cache → query DB
	var equipID int
	var usingID int

	err := db.QueryRow("SELECT id FROM eqips WHERE token = ?", token).Scan(&equipID)
	if err != nil {
		return 0, err
	}

	err = db.QueryRow("SELECT id FROM using_eqip WHERE eqip_id = ? and active = 1", equipID).Scan(&usingID)
	if err != nil {
		return 0, err
	}

	cacheMutex.Lock()
	equipCache[token] = usingID
	cacheMutex.Unlock()

	return usingID, nil
}

// Worker to insert coordinates in batch
func startWorker() {
	go func() {
		batch := []Coord{}
		ticker := time.NewTicker(1 * time.Second)
		for {
			select {
			case c := <-coordBuffer:
				batch = append(batch, c)
				if len(batch) >= 100 { // batch size
					insertBatch(batch)
					batch = nil
				}
			case <-ticker.C:
				if len(batch) > 0 {
					insertBatch(batch)
					batch = nil
				}
			}
		}
	}()
}

// Batch insert to DB
func insertBatch(batch []Coord) {
	if len(batch) == 0 {
		return
	}
	query := "INSERT INTO eqip_coords (eqip_id, x, y, datetime) VALUES "
	args := []interface{}{}
	values := ""

	for i, c := range batch {
		if i > 0 {
			values += ","
		}
		values += "(?, ?, ?, ?)"
		args = append(args, c.EquipID, c.X, c.Y, c.Time)
	}

	_, err := db.Exec(query+values, args...)
	if err != nil {
		fmt.Println("Batch insert error:", err)
	}
}

// ----------------------------
// Handler
// ----------------------------
func coordsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Auth
	var data RequestData
	if err := json.NewDecoder(r.Body).Decode(&data); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	if data.EquipToken == "" || data.Datetime == "" {
		http.Error(w, "Missing equip_token or datetime", http.StatusBadRequest)
		return
	}

	equipID, err := getEquipID(data.EquipToken)
	if err != nil {
		http.Error(w, "Equip not found", http.StatusNotFound)
		return
	}

	// Push to buffer
	coordBuffer <- Coord{
		EquipID: equipID,
		X:       data.X,
		Y:       data.Y,
		Time:    data.Datetime,
	}

	// Return immediately
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{
		"status": "queued",
	})
}

// ----------------------------
// Main
// ----------------------------
func main() {
	db = connectDB()
	startWorker()

	router := mux.NewRouter()
	router.HandleFunc("/", coordsHandler)

	port := "8331"
	fmt.Println("Server running on port", port)
	http.ListenAndServe(":"+port, router)
}
