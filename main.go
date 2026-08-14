package main

import (
	"database/sql"
	"embed"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed index.html
var staticFS embed.FS

var (
	db      *sql.DB
	dbWrite sync.Mutex
)

// ── Database ──────────────────────────────────────────────

func dbPath() string {
	exe, err := os.Executable()
	if err != nil {
		return "club.db"
	}
	return filepath.Join(filepath.Dir(exe), "club.db")
}

func initDB(path string) error {
	var err error
	dsn := "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	db, err = sql.Open("sqlite", dsn)
	if err != nil {
		return err
	}

	_, err = db.Exec(`
CREATE TABLE IF NOT EXISTS tables (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  status TEXT DEFAULT 'free',
  player_name TEXT DEFAULT '',
  start_time INTEGER DEFAULT 0,
  target_end_time INTEGER DEFAULT 0,
  hourly_rate REAL DEFAULT 600.0,
  base_cost REAL DEFAULT 0.0
);
CREATE TABLE IF NOT EXISTS settings (
  key TEXT PRIMARY KEY,
  value TEXT
);
CREATE TABLE IF NOT EXISTS history (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  table_id INTEGER,
  player_name TEXT,
  session_start INTEGER,
  session_end INTEGER,
  total_duration_minutes INTEGER,
  total_paid REAL
);
CREATE TABLE IF NOT EXISTS bar_items (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL,
  price REAL DEFAULT 0,
  stock INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS table_orders (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  table_id INTEGER,
  item_id INTEGER,
  item_name TEXT,
  quantity INTEGER DEFAULT 1,
  price_per_unit REAL DEFAULT 0,
  total_price REAL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS history_orders (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  history_id INTEGER,
  item_id INTEGER,
  item_name TEXT,
  quantity INTEGER DEFAULT 1,
  price_per_unit REAL DEFAULT 0,
  total_price REAL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS bar_sales (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  item_id INTEGER,
  item_name TEXT,
  quantity INTEGER DEFAULT 1,
  price_per_unit REAL DEFAULT 0,
  total_price REAL DEFAULT 0,
  sale_time INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS expenses (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  description TEXT NOT NULL,
  amount REAL DEFAULT 0,
  expense_date INTEGER DEFAULT 0
);
`)
	if err != nil {
		return err
	}

	for _, col := range []string{"time_cost", "bar_total"} {
		has, err := hasColumn("history", col)
		if err != nil {
			return err
		}
		if !has {
			if _, err = db.Exec("ALTER TABLE history ADD COLUMN " + col + " REAL DEFAULT 0"); err != nil {
				return err
			}
		}
	}

	var count int
	if err = db.QueryRow("SELECT COUNT(*) FROM tables").Scan(&count); err != nil {
		return err
	}
	if count == 0 {
		for i := 0; i < 6; i++ {
			if _, err = db.Exec("INSERT INTO tables DEFAULT VALUES"); err != nil {
				return err
			}
		}
	}

	var exists int
	err = db.QueryRow("SELECT COUNT(*) FROM settings WHERE key = 'hourly_rate'").Scan(&exists)
	if err != nil {
		return err
	}
	if exists == 0 {
		_, err = db.Exec("INSERT INTO settings (key, value) VALUES ('hourly_rate', '600')")
	}

	return err
}

func hasColumn(table, column string) (bool, error) {
	rows, err := db.Query(fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var cid, notnull, pk int
		var name, ctype string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

// ── Helpers ───────────────────────────────────────────────

type tableRow struct {
	ID            int     `json:"id"`
	Status        string  `json:"status"`
	PlayerName    string  `json:"player_name"`
	StartTime     int64   `json:"start_time"`
	TargetEndTime int64   `json:"target_end_time"`
	HourlyRate    float64 `json:"hourly_rate"`
	BaseCost      float64 `json:"base_cost"`
}

type historyRow struct {
	ID               int            `json:"id"`
	TableID          int            `json:"table_id"`
	PlayerName       string         `json:"player_name"`
	SessionStart     int64          `json:"session_start"`
	SessionEnd       int64          `json:"session_end"`
	TotalDurationMin int            `json:"total_duration_minutes"`
	TimeCost         float64        `json:"time_cost"`
	BarTotal         float64        `json:"bar_total"`
	TotalPaid        float64        `json:"total_paid"`
	Orders           []historyOrder `json:"orders"`
}

type historyOrder struct {
	ID           int     `json:"id"`
	ItemID       int     `json:"item_id"`
	ItemName     string  `json:"item_name"`
	Quantity     int     `json:"quantity"`
	PricePerUnit float64 `json:"price_per_unit"`
	TotalPrice   float64 `json:"total_price"`
}

type barItem struct {
	ID    int     `json:"id"`
	Name  string  `json:"name"`
	Price float64 `json:"price"`
	Stock int     `json:"stock"`
}

type orderRow struct {
	ID           int     `json:"id"`
	TableID      int     `json:"table_id"`
	ItemID       int     `json:"item_id"`
	ItemName     string  `json:"item_name"`
	Quantity     int     `json:"quantity"`
	PricePerUnit float64 `json:"price_per_unit"`
	TotalPrice   float64 `json:"total_price"`
}

type barSale struct {
	ID           int     `json:"id"`
	ItemID       int     `json:"item_id"`
	ItemName     string  `json:"item_name"`
	Quantity     int     `json:"quantity"`
	PricePerUnit float64 `json:"price_per_unit"`
	TotalPrice   float64 `json:"total_price"`
	SaleTime     int64   `json:"sale_time"`
}

type expenseItem struct {
	ID          int     `json:"id"`
	Description string  `json:"description"`
	Amount      float64 `json:"amount"`
	ExpenseDate int64   `json:"expense_date"`
}

func getTable(id int) (*tableRow, error) {
	var t tableRow
	err := db.QueryRow(
		"SELECT id, status, player_name, start_time, target_end_time, hourly_rate, base_cost FROM tables WHERE id = ?",
		id,
	).Scan(&t.ID, &t.Status, &t.PlayerName, &t.StartTime, &t.TargetEndTime, &t.HourlyRate, &t.BaseCost)
	return &t, err
}

func allTables() ([]tableRow, error) {
	rows, err := db.Query("SELECT id, status, player_name, start_time, target_end_time, hourly_rate, base_cost FROM tables ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	tables := []tableRow{}
	for rows.Next() {
		var t tableRow
		if err := rows.Scan(&t.ID, &t.Status, &t.PlayerName, &t.StartTime, &t.TargetEndTime, &t.HourlyRate, &t.BaseCost); err != nil {
			return nil, err
		}
		tables = append(tables, t)
	}
	return tables, rows.Err()
}

func calcCost(t *tableRow, now int64) float64 {
	if t.Status == "free" {
		return 0
	}
	elapsed := float64(now-t.StartTime) / 1000
	if t.Status == "fact" {
		return (elapsed / 3600) * t.HourlyRate
	}
	bookingDur := float64(t.TargetEndTime-t.StartTime) / 1000
	if elapsed <= bookingDur {
		return t.BaseCost
	}
	return t.BaseCost + ((elapsed-bookingDur)/3600)*t.HourlyRate
}

func round2(v float64) float64 {
	return float64(int64(v*100+0.5)) / 100
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func serveHTML(w http.ResponseWriter) {
	data, err := staticFS.ReadFile("index.html")
	if err != nil {
		http.Error(w, "index.html not found", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(data)
}

// ── Handlers ──────────────────────────────────────────────

func handleGetTables(w http.ResponseWriter) {
	tables, err := allTables()
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, tables)
}

func handleStart(w http.ResponseWriter, tableID int, body map[string]any) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	t, err := getTable(tableID)
	if err != nil || t == nil {
		writeErr(w, 404, "Стол не найден")
		return
	}
	if t.Status != "free" {
		writeErr(w, 400, "Стол уже занят")
		return
	}

	playerName, _ := body["playerName"].(string)
	playerName = strings.TrimSpace(playerName)
	mode := "fact"
	if m, ok := body["mode"].(string); ok && m == "booking" {
		mode = "booking"
	}
	minutes := int(num(body["minutes"]))
	if minutes < 1 {
		minutes = 30
	}

	now := time.Now().UnixMilli()
	var targetEnd int64
	var baseCost float64
	if mode == "booking" {
		targetEnd = now + int64(minutes)*60_000
		baseCost = (float64(minutes) / 60) * t.HourlyRate
	}

	_, err = db.Exec(
		"UPDATE tables SET status=?, player_name=?, start_time=?, target_end_time=?, base_cost=? WHERE id=?",
		mode, playerName, now, targetEnd, baseCost, tableID,
	)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	t, _ = getTable(tableID)
	writeJSON(w, 200, t)
}

func handleStop(w http.ResponseWriter, tableID int) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	t, err := getTable(tableID)
	if err != nil || t == nil {
		writeErr(w, 404, "Стол не найден")
		return
	}
	if t.Status == "free" {
		writeErr(w, 400, "Стол уже свободен")
		return
	}

	now := time.Now().UnixMilli()
	durationMin := int((now - t.StartTime) / 60_000)

	orders, err := getOrders(tableID)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	var barTotal float64
	for _, o := range orders {
		barTotal += o.TotalPrice
	}
	barTotal = round2(barTotal)
	timeCost := round2(calcCost(t, now))
	totalPaid := round2(timeCost + barTotal)

	res, err := db.Exec(
		"INSERT INTO history (table_id, player_name, session_start, session_end, total_duration_minutes, time_cost, bar_total, total_paid) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
		tableID, t.PlayerName, t.StartTime, now, durationMin, timeCost, barTotal, totalPaid,
	)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	historyID, err := res.LastInsertId()
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	for _, o := range orders {
		if _, err = db.Exec(
			"INSERT INTO history_orders (history_id, item_id, item_name, quantity, price_per_unit, total_price) VALUES (?, ?, ?, ?, ?, ?)",
			historyID, o.ItemID, o.ItemName, o.Quantity, o.PricePerUnit, o.TotalPrice,
		); err != nil {
			writeErr(w, 500, err.Error())
			return
		}
	}

	if _, err = db.Exec("DELETE FROM table_orders WHERE table_id = ?", tableID); err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	_, err = db.Exec(
		"UPDATE tables SET status='free', player_name='', start_time=0, target_end_time=0, base_cost=0 WHERE id=?",
		tableID,
	)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	t, _ = getTable(tableID)
	writeJSON(w, 200, t)
}

func handleHistory(w http.ResponseWriter, r *http.Request) {
	startMs, endMs, err := parseRange(r)
	if err != nil {
		writeErr(w, 400, "Некорректная дата")
		return
	}

	conds := []string{}
	args := []any{}
	if startMs > 0 {
		conds = append(conds, "session_start >= ?")
		args = append(args, startMs)
	}
	if endMs > 0 {
		conds = append(conds, "session_end <= ?")
		args = append(args, endMs)
	}

	sqlQuery := "SELECT id, table_id, player_name, session_start, session_end, total_duration_minutes, time_cost, bar_total, total_paid FROM history"
	if len(conds) > 0 {
		sqlQuery += " WHERE " + strings.Join(conds, " AND ")
	}
	sqlQuery += " ORDER BY session_end DESC"

	rows, err := db.Query(sqlQuery, args...)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	items := []historyRow{}
	var timeTotal, barTableTotal, paidTotal float64
	for rows.Next() {
		var h historyRow
		if err := rows.Scan(&h.ID, &h.TableID, &h.PlayerName, &h.SessionStart, &h.SessionEnd, &h.TotalDurationMin, &h.TimeCost, &h.BarTotal, &h.TotalPaid); err != nil {
			rows.Close()
			writeErr(w, 500, err.Error())
			return
		}
		h.Orders, _ = getHistoryOrders(h.ID)
		timeTotal += h.TimeCost
		barTableTotal += h.BarTotal
		paidTotal += h.TotalPaid
		items = append(items, h)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	sales, directTotal, err := barSalesInRange(startMs, endMs)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	cash := round2(paidTotal + directTotal)
	writeJSON(w, 200, map[string]any{
		"rows":         items,
		"total":        cash,
		"direct_sales": sales,
		"breakdown": map[string]float64{
			"time":       round2(timeTotal),
			"bar_tables": round2(barTableTotal),
			"bar_direct": round2(directTotal),
			"cash":       cash,
		},
	})
}

func parseRange(r *http.Request) (startMs, endMs int64, err error) {
	q := r.URL.Query()
	if from := q.Get("from"); from != "" {
		condTime, err := time.Parse("2006-01-02", from)
		if err != nil {
			return 0, 0, err
		}
		startMs = condTime.UnixMilli()
	}
	if to := q.Get("to"); to != "" {
		condTime, err := time.Parse("2006-01-02", to)
		if err != nil {
			return 0, 0, err
		}
		endMs = condTime.Add(24*time.Hour - time.Millisecond).UnixMilli()
	}
	return startMs, endMs, nil
}

func getHistoryOrders(historyID int) ([]historyOrder, error) {
	rows, err := db.Query("SELECT id, item_id, item_name, quantity, price_per_unit, total_price FROM history_orders WHERE history_id = ? ORDER BY id", historyID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	orders := []historyOrder{}
	for rows.Next() {
		var o historyOrder
		if err := rows.Scan(&o.ID, &o.ItemID, &o.ItemName, &o.Quantity, &o.PricePerUnit, &o.TotalPrice); err != nil {
			return nil, err
		}
		orders = append(orders, o)
	}
	return orders, rows.Err()
}

func barSalesInRange(startMs, endMs int64) ([]barSale, float64, error) {
	conds := []string{}
	args := []any{}
	if startMs > 0 {
		conds = append(conds, "sale_time >= ?")
		args = append(args, startMs)
	}
	if endMs > 0 {
		conds = append(conds, "sale_time <= ?")
		args = append(args, endMs)
	}

	query := "SELECT id, item_id, item_name, quantity, price_per_unit, total_price, sale_time FROM bar_sales"
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY sale_time DESC"

	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	sales := []barSale{}
	var total float64
	for rows.Next() {
		var s barSale
		if err := rows.Scan(&s.ID, &s.ItemID, &s.ItemName, &s.Quantity, &s.PricePerUnit, &s.TotalPrice, &s.SaleTime); err != nil {
			return nil, 0, err
		}
		total += s.TotalPrice
		sales = append(sales, s)
	}
	return sales, total, rows.Err()
}

func handleDeleteHistory(w http.ResponseWriter, id int) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	var exists int
	if err := db.QueryRow("SELECT COUNT(*) FROM history WHERE id = ?", id).Scan(&exists); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if exists == 0 {
		writeErr(w, 404, "Запись не найдена")
		return
	}

	if _, err := db.Exec("DELETE FROM history_orders WHERE history_id = ?", id); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if _, err := db.Exec("DELETE FROM history WHERE id = ?", id); err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	writeJSON(w, 200, map[string]any{"ok": true})
}

func revenueTotals(startMs, endMs int64) (timeTotal, barTableTotal, paidTotal, directTotal float64, err error) {
	conds := []string{}
	args := []any{}
	if startMs > 0 {
		conds = append(conds, "session_start >= ?")
		args = append(args, startMs)
	}
	if endMs > 0 {
		conds = append(conds, "session_end <= ?")
		args = append(args, endMs)
	}
	histQuery := "SELECT COALESCE(SUM(time_cost),0), COALESCE(SUM(bar_total),0), COALESCE(SUM(total_paid),0) FROM history"
	if len(conds) > 0 {
		histQuery += " WHERE " + strings.Join(conds, " AND ")
	}
	if err = db.QueryRow(histQuery, args...).Scan(&timeTotal, &barTableTotal, &paidTotal); err != nil {
		return 0, 0, 0, 0, err
	}

	salesConds := []string{}
	salesArgs := []any{}
	if startMs > 0 {
		salesConds = append(salesConds, "sale_time >= ?")
		salesArgs = append(salesArgs, startMs)
	}
	if endMs > 0 {
		salesConds = append(salesConds, "sale_time <= ?")
		salesArgs = append(salesArgs, endMs)
	}
	salesQuery := "SELECT COALESCE(SUM(total_price),0) FROM bar_sales"
	if len(salesConds) > 0 {
		salesQuery += " WHERE " + strings.Join(salesConds, " AND ")
	}
	if err = db.QueryRow(salesQuery, salesArgs...).Scan(&directTotal); err != nil {
		return 0, 0, 0, 0, err
	}
	return timeTotal, barTableTotal, paidTotal, directTotal, nil
}

func expensesInRange(startMs, endMs int64) ([]expenseItem, float64, error) {
	conds := []string{}
	args := []any{}
	if startMs > 0 {
		conds = append(conds, "expense_date >= ?")
		args = append(args, startMs)
	}
	if endMs > 0 {
		conds = append(conds, "expense_date <= ?")
		args = append(args, endMs)
	}

	query := "SELECT id, description, amount, expense_date FROM expenses"
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY expense_date DESC"

	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	items := []expenseItem{}
	var total float64
	for rows.Next() {
		var e expenseItem
		if err := rows.Scan(&e.ID, &e.Description, &e.Amount, &e.ExpenseDate); err != nil {
			return nil, 0, err
		}
		total += e.Amount
		items = append(items, e)
	}
	return items, total, rows.Err()
}

func handleAnalytics(w http.ResponseWriter, r *http.Request) {
	startMs, endMs, err := parseRange(r)
	if err != nil {
		writeErr(w, 400, "Некорректная дата")
		return
	}

	timeTotal, barTableTotal, paidTotal, directTotal, err := revenueTotals(startMs, endMs)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	expenses, expensesTotal, err := expensesInRange(startMs, endMs)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	earned := round2(paidTotal + directTotal)
	expensesTotal = round2(expensesTotal)
	writeJSON(w, 200, map[string]any{
		"earned": map[string]float64{
			"time":       round2(timeTotal),
			"bar_tables": round2(barTableTotal),
			"bar_direct": round2(directTotal),
			"total":      earned,
		},
		"expenses_total": expensesTotal,
		"profit":         round2(earned - expensesTotal),
		"expenses":       expenses,
	})
}

func handleAddExpense(w http.ResponseWriter, body map[string]any) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	description, _ := body["description"].(string)
	description = strings.TrimSpace(description)
	if description == "" {
		writeErr(w, 400, "Описание обязательно")
		return
	}
	amount := num(body["amount"])
	if amount < 0 {
		amount = 0
	}

	expenseDate := time.Now().UnixMilli()
	if d, ok := body["date"].(string); ok && d != "" {
		condTime, err := time.Parse("2006-01-02", d)
		if err == nil {
			expenseDate = condTime.UnixMilli()
		}
	}

	if _, err := db.Exec(
		"INSERT INTO expenses (description, amount, expense_date) VALUES (?, ?, ?)",
		description, amount, expenseDate,
	); err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	writeJSON(w, 200, map[string]any{"ok": true})
}

func handleDeleteExpense(w http.ResponseWriter, id int) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	var exists int
	if err := db.QueryRow("SELECT COUNT(*) FROM expenses WHERE id = ?", id).Scan(&exists); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if exists == 0 {
		writeErr(w, 404, "Расход не найден")
		return
	}
	if _, err := db.Exec("DELETE FROM expenses WHERE id = ?", id); err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	writeJSON(w, 200, map[string]any{"ok": true})
}

func handleDeleteBarSale(w http.ResponseWriter, id int) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	var s barSale
	err := db.QueryRow("SELECT * FROM bar_sales WHERE id = ?", id).Scan(&s.ID, &s.ItemID, &s.ItemName, &s.Quantity, &s.PricePerUnit, &s.TotalPrice, &s.SaleTime)
	if err != nil {
		writeErr(w, 404, "Продажа не найдена")
		return
	}

	if _, err = db.Exec("UPDATE bar_items SET stock = stock + ? WHERE id = ?", s.Quantity, s.ItemID); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if _, err = db.Exec("DELETE FROM bar_sales WHERE id = ?", id); err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	writeJSON(w, 200, map[string]any{"ok": true})
}

func handleGetSettings(w http.ResponseWriter) {
	rows, err := db.Query("SELECT key, value FROM settings")
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	defer rows.Close()

	s := map[string]string{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			writeErr(w, 500, err.Error())
			return
		}
		s[k] = v
	}

	var tableCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM tables").Scan(&tableCount); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	s["table_count"] = strconv.Itoa(tableCount)
	writeJSON(w, 200, s)
}

func handleUpdateRate(w http.ResponseWriter, body map[string]any) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	rate := int(num(body["rate"]))
	if rate < 0 {
		rate = 0
	}

	_, err := db.Exec("INSERT OR REPLACE INTO settings (key, value) VALUES ('hourly_rate', ?)", strconv.Itoa(rate))
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	_, err = db.Exec("UPDATE tables SET hourly_rate = ? WHERE status = 'free'", float64(rate))
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	writeJSON(w, 200, map[string]any{"ok": true, "rate": rate})
}

func handleUpdateTableCount(w http.ResponseWriter, body map[string]any) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	target := int(num(body["count"]))
	if target < 1 {
		target = 1
	}

	var current int
	if err := db.QueryRow("SELECT COUNT(*) FROM tables").Scan(&current); err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	if target > current {
		for i := 0; i < target-current; i++ {
			if _, err := db.Exec("INSERT INTO tables DEFAULT VALUES"); err != nil {
				writeErr(w, 500, err.Error())
				return
			}
		}
	} else if target < current {
		free := []int{}
		rows, err := db.Query("SELECT id FROM tables WHERE status = 'free' ORDER BY id DESC")
		if err != nil {
			writeErr(w, 500, err.Error())
			return
		}
		for rows.Next() {
			var id int
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				writeErr(w, 500, err.Error())
				return
			}
			free = append(free, id)
		}
		rows.Close()

		toRemove := current - target
		if toRemove > len(free) {
			writeErr(w, 400, fmt.Sprintf("Можно удалить только %d столов (остальные заняты)", len(free)))
			return
		}
		for i := 0; i < toRemove; i++ {
			if _, err := db.Exec("DELETE FROM tables WHERE id = ?", free[i]); err != nil {
				writeErr(w, 500, err.Error())
				return
			}
		}
	}

	tables, err := allTables()
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "tables": tables})
}

func handleGetBar(w http.ResponseWriter) {
	rows, err := db.Query("SELECT * FROM bar_items ORDER BY id")
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	defer rows.Close()

	items := []barItem{}
	for rows.Next() {
		var b barItem
		if err := rows.Scan(&b.ID, &b.Name, &b.Price, &b.Stock); err != nil {
			writeErr(w, 500, err.Error())
			return
		}
		items = append(items, b)
	}
	writeJSON(w, 200, items)
}

func handleAddBarItem(w http.ResponseWriter, body map[string]any) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	name, _ := body["name"].(string)
	name = strings.TrimSpace(name)
	if name == "" {
		writeErr(w, 400, "Название обязательно")
		return
	}
	price := num(body["price"])
	stock := int(num(body["stock"]))
	if price < 0 {
		price = 0
	}
	if stock < 0 {
		stock = 0
	}

	if _, err := db.Exec("INSERT INTO bar_items (name, price, stock) VALUES (?, ?, ?)", name, price, stock); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	handleGetBar(w)
}

func handleUpdateBarItem(w http.ResponseWriter, id int, body map[string]any) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	var name string
	var price float64
	var stock int
	err := db.QueryRow("SELECT name, price, stock FROM bar_items WHERE id = ?", id).Scan(&name, &price, &stock)
	if err != nil {
		writeErr(w, 404, "Товар не найден")
		return
	}

	if n, ok := body["name"]; ok {
		if s, ok := n.(string); ok {
			name = strings.TrimSpace(s)
		}
	}
	if p, ok := body["price"]; ok {
		price = num(p)
	}
	if s, ok := body["stock"]; ok {
		stock = int(num(s))
	}
	if price < 0 {
		price = 0
	}
	if stock < 0 {
		stock = 0
	}

	if _, err := db.Exec("UPDATE bar_items SET name=?, price=?, stock=? WHERE id=?", name, price, stock, id); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	handleGetBar(w)
}

func handleDeleteBarItem(w http.ResponseWriter, id int) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	var exists int
	if err := db.QueryRow("SELECT COUNT(*) FROM bar_items WHERE id = ?", id).Scan(&exists); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if exists == 0 {
		writeErr(w, 404, "Товар не найден")
		return
	}

	if _, err := db.Exec("DELETE FROM bar_items WHERE id = ?", id); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	handleGetBar(w)
}

func getOrders(tableID int) ([]orderRow, error) {
	rows, err := db.Query("SELECT * FROM table_orders WHERE table_id = ? ORDER BY id", tableID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	orders := []orderRow{}
	for rows.Next() {
		var o orderRow
		if err := rows.Scan(&o.ID, &o.TableID, &o.ItemID, &o.ItemName, &o.Quantity, &o.PricePerUnit, &o.TotalPrice); err != nil {
			return nil, err
		}
		orders = append(orders, o)
	}
	return orders, rows.Err()
}

func handleGetTableOrders(w http.ResponseWriter, tableID int) {
	orders, err := getOrders(tableID)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	var total float64
	for _, o := range orders {
		total += o.TotalPrice
	}
	writeJSON(w, 200, map[string]any{"orders": orders, "total": round2(total)})
}

func handleAddTableOrder(w http.ResponseWriter, tableID int, body map[string]any) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	t, err := getTable(tableID)
	if err != nil || t == nil {
		writeErr(w, 404, "Стол не найден")
		return
	}
	if t.Status == "free" {
		writeErr(w, 400, "Стол свободен")
		return
	}

	itemID := int(num(body["itemId"]))
	quantity := int(num(body["quantity"]))
	if quantity < 1 {
		quantity = 1
	}

	var item barItem
	err = db.QueryRow("SELECT * FROM bar_items WHERE id = ?", itemID).Scan(&item.ID, &item.Name, &item.Price, &item.Stock)
	if err != nil {
		writeErr(w, 404, "Товар не найден")
		return
	}
	if item.Stock < quantity {
		writeErr(w, 400, "Недостаточно на складе")
		return
	}

	total := round2(item.Price * float64(quantity))
	if _, err := db.Exec("UPDATE bar_items SET stock = stock - ? WHERE id = ?", quantity, itemID); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if _, err := db.Exec(
		"INSERT INTO table_orders (table_id, item_id, item_name, quantity, price_per_unit, total_price) VALUES (?, ?, ?, ?, ?, ?)",
		tableID, itemID, item.Name, quantity, item.Price, total,
	); err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	orders, err := getOrders(tableID)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	var ordersTotal float64
	for _, o := range orders {
		ordersTotal += o.TotalPrice
	}

	barItems, err := getBarItems()
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	writeJSON(w, 200, map[string]any{
		"ok":          true,
		"orders":      orders,
		"ordersTotal": round2(ordersTotal),
		"barItems":    barItems,
	})
}

func handleDeleteTableOrder(w http.ResponseWriter, tableID, orderID int) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	t, err := getTable(tableID)
	if err != nil || t == nil {
		writeErr(w, 404, "Стол не найден")
		return
	}

	var o orderRow
	err = db.QueryRow("SELECT * FROM table_orders WHERE id = ? AND table_id = ?", orderID, tableID).
		Scan(&o.ID, &o.TableID, &o.ItemID, &o.ItemName, &o.Quantity, &o.PricePerUnit, &o.TotalPrice)
	if err != nil {
		writeErr(w, 404, "Позиция не найдена")
		return
	}

	if _, err = db.Exec("UPDATE bar_items SET stock = stock + ? WHERE id = ?", o.Quantity, o.ItemID); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if _, err = db.Exec("DELETE FROM table_orders WHERE id = ?", orderID); err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	orders, err := getOrders(tableID)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	var ordersTotal float64
	for _, o2 := range orders {
		ordersTotal += o2.TotalPrice
	}

	barItems, err := getBarItems()
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	writeJSON(w, 200, map[string]any{
		"ok":          true,
		"orders":      orders,
		"ordersTotal": round2(ordersTotal),
		"barItems":    barItems,
	})
}

func handleBarSell(w http.ResponseWriter, body map[string]any) {
	dbWrite.Lock()
	defer dbWrite.Unlock()

	itemID := int(num(body["itemId"]))
	quantity := int(num(body["quantity"]))
	if quantity < 1 {
		quantity = 1
	}

	var item barItem
	err := db.QueryRow("SELECT * FROM bar_items WHERE id = ?", itemID).Scan(&item.ID, &item.Name, &item.Price, &item.Stock)
	if err != nil {
		writeErr(w, 404, "Товар не найден")
		return
	}
	if item.Stock < quantity {
		writeErr(w, 400, "Недостаточно на складе")
		return
	}

	total := round2(item.Price * float64(quantity))
	if _, err := db.Exec("UPDATE bar_items SET stock = stock - ? WHERE id = ?", quantity, itemID); err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	now := time.Now().UnixMilli()
	res, err := db.Exec(
		"INSERT INTO bar_sales (item_id, item_name, quantity, price_per_unit, total_price, sale_time) VALUES (?, ?, ?, ?, ?, ?)",
		itemID, item.Name, quantity, item.Price, total, now,
	)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	saleID, err := res.LastInsertId()
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	barItems, err := getBarItems()
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}

	sale := barSale{
		ID: int(saleID), ItemID: itemID, ItemName: item.Name,
		Quantity: quantity, PricePerUnit: item.Price, TotalPrice: total, SaleTime: now,
	}
	writeJSON(w, 200, map[string]any{"ok": true, "sale": sale, "barItems": barItems})
}

func getBarItems() ([]barItem, error) {
	rows, err := db.Query("SELECT * FROM bar_items ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := []barItem{}
	for rows.Next() {
		var b barItem
		if err := rows.Scan(&b.ID, &b.Name, &b.Price, &b.Stock); err != nil {
			return nil, err
		}
		items = append(items, b)
	}
	return items, rows.Err()
}

func num(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case json.Number:
		f, _ := n.Float64()
		return f
	case int:
		return float64(n)
	}
	return 0
}

// ── Router ────────────────────────────────────────────────

func handler(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	method := r.Method

	if strings.HasPrefix(path, "/api/") {
		serveAPI(w, r, path, method)
		return
	}
	serveHTML(w)
}

func serveAPI(w http.ResponseWriter, r *http.Request, path, method string) {
	var body map[string]any
	if method == "POST" || method == "PUT" {
		dec := json.NewDecoder(r.Body)
		dec.UseNumber()
		if err := dec.Decode(&body); err != nil {
			body = map[string]any{}
		}
	}

	switch method {
	case "GET":
		switch path {
		case "/api/tables":
			handleGetTables(w)
			return
		case "/api/history":
			handleHistory(w, r)
			return
		case "/api/settings":
			handleGetSettings(w)
			return
		case "/api/analytics":
			handleAnalytics(w, r)
			return
		case "/api/bar":
			handleGetBar(w)
			return
		}
		if m := matchOrder(path, "/api/tables/", "/orders"); m != 0 {
			handleGetTableOrders(w, m)
			return
		}

	case "POST":
		if path == "/api/shutdown" {
			handleShutdown(w)
			return
		}
		if m := matchAction(path, "/api/tables/", "/start"); m != 0 {
			handleStart(w, m, body)
			return
		}
		if m := matchAction(path, "/api/tables/", "/stop"); m != 0 {
			handleStop(w, m)
			return
		}
		if path == "/api/bar" {
			handleAddBarItem(w, body)
			return
		}
		if path == "/api/bar/sell" {
			handleBarSell(w, body)
			return
		}
		if path == "/api/expenses" {
			handleAddExpense(w, body)
			return
		}
		if m := matchOrder(path, "/api/tables/", "/orders"); m != 0 {
			handleAddTableOrder(w, m, body)
			return
		}

	case "PUT":
		if path == "/api/settings/rate" {
			handleUpdateRate(w, body)
			return
		}
		if path == "/api/settings/tables" {
			handleUpdateTableCount(w, body)
			return
		}
		if m := matchID(path, "/api/bar/"); m != 0 {
			handleUpdateBarItem(w, m, body)
			return
		}

	case "DELETE":
		if m := matchID(path, "/api/bar/sales/"); m != 0 {
			handleDeleteBarSale(w, m)
			return
		}
		if m := matchID(path, "/api/expenses/"); m != 0 {
			handleDeleteExpense(w, m)
			return
		}
		if m := matchID(path, "/api/bar/"); m != 0 {
			handleDeleteBarItem(w, m)
			return
		}
		if m := matchID(path, "/api/history/"); m != 0 {
			handleDeleteHistory(w, m)
			return
		}
		if tableID, orderID := matchOrderItem(path, "/api/tables/"); tableID != 0 {
			handleDeleteTableOrder(w, tableID, orderID)
			return
		}
	}

	writeErr(w, 404, "Не найдено")
}

func matchID(path, prefix string) int {
	if !strings.HasPrefix(path, prefix) {
		return 0
	}
	id, err := strconv.Atoi(strings.TrimPrefix(path, prefix))
	if err != nil {
		return 0
	}
	return id
}

func matchAction(path, prefix, suffix string) int {
	rest := strings.TrimPrefix(path, prefix)
	if !strings.HasSuffix(rest, suffix) {
		return 0
	}
	id, err := strconv.Atoi(strings.TrimSuffix(rest, suffix))
	if err != nil {
		return 0
	}
	return id
}

func matchOrder(path, prefix, suffix string) int {
	return matchAction(path, prefix, suffix)
}

func matchOrderItem(path, prefix string) (int, int) {
	parts := strings.Split(strings.TrimPrefix(path, prefix), "/orders/")
	if len(parts) != 2 {
		return 0, 0
	}
	tid, err1 := strconv.Atoi(parts[0])
	oid, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil || tid == 0 || oid == 0 {
		return 0, 0
	}
	return tid, oid
}

// ── Browser open ──────────────────────────────────────────

func openBrowser(url string) {
	time.Sleep(500 * time.Millisecond)
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	case "darwin":
		cmd = exec.Command("open", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	if err := cmd.Start(); err != nil {
		log.Println("Не удалось открыть браузер:", err)
	}
}

func shutdown() {
	log.Println("Завершение работы, закрытие базы данных...")
	db.Close()
	os.Exit(0)
}

func handleShutdown(w http.ResponseWriter) {
	writeJSON(w, 200, map[string]any{"status": "ok"})
	time.AfterFunc(500*time.Millisecond, shutdown)
}

// ── Main ──────────────────────────────────────────────────

func main() {
	path := dbPath()
	if err := initDB(path); err != nil {
		log.Fatalf("Ошибка инициализации БД: %v", err)
	}
	log.Printf("База данных: %s", path)

	addr := "127.0.0.1:8080"
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		for port := 8081; port <= 8085; port++ {
			addr = fmt.Sprintf("127.0.0.1:%d", port)
			if l, err := net.Listen("tcp", addr); err == nil {
				listener = l
				break
			}
		}
	}
	if listener == nil {
		log.Fatal("Не удалось открыть порт 8080-8085")
	}

	url := "http://localhost:" + strings.TrimPrefix(listener.Addr().String(), "127.0.0.1:")
	log.Printf("Iris запущен: %s", url)

	go func() {
		err := http.Serve(listener, http.HandlerFunc(handler))
		if err != nil {
			log.Fatal(err)
		}
	}()

	if os.Getenv("IRIS_NO_OPEN") == "" {
		go openBrowser(url)
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	shutdown()
}
