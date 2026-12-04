package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/nats-io/nats.go"
)

type TransaksiRequest struct {
	NasabahID      string  `json:"nasabah_id"`
	RekeningID     string  `json:"rekening_id"`
	CabangID       string  `json:"cabang_id"`
	JenisTransaksi string  `json:"jenis_transaksi"`
	JenisAkad      string  `json:"jenis_akad"`
	Nominal        float64 `json:"nominal"`
}

type TransaksiEvent struct {
	EventID        string  `json:"event_id"`
	EventType      string  `json:"event_type"`
	TrxID          string  `json:"trx_id"`
	NasabahID      string  `json:"nasabah_id"`
	RekeningID     string  `json:"rekening_id"`
	CabangID       string  `json:"cabang_id"`
	JenisTransaksi string  `json:"jenis_transaksi"`
	JenisAkad      string  `json:"jenis_akad"`
	Nominal        float64 `json:"nominal"`
	WaktuTrx       string  `json:"waktu_trx"`
	OccurredAt     string  `json:"occurred_at"`
}

type App struct {
	db *sql.DB
	js nats.JetStreamContext
	nc *nats.Conn
}

var validAkad = map[string]bool{
	"murabahah":  true,
	"musyarakah": true,
	"mudharabah": true,
	"ijarah":     true,
	"wadiah":     true,
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func connectPostgres(dsn string) (*sql.DB, error) {
	var db *sql.DB
	var err error
	for i := 1; i <= 15; i++ {
		db, err = sql.Open("postgres", dsn)
		if err == nil {
			if pingErr := db.Ping(); pingErr == nil {
				return db, nil
			} else {
				err = pingErr
			}
		}
		log.Printf("[POSTGRES] Menunggu database siap (%d/15): %v", i, err)
		time.Sleep(2 * time.Second)
	}
	return nil, err
}

func connectNATS(natsURL string) (*nats.Conn, nats.JetStreamContext, error) {
	var nc *nats.Conn
	var err error
	for i := 1; i <= 15; i++ {
		nc, err = nats.Connect(natsURL)
		if err == nil {
			js, jsErr := nc.JetStream()
			if jsErr == nil {
				_, _ = js.AddStream(&nats.StreamConfig{
					Name:     "BANK",
					Subjects: []string{"bank.>"},
				})
				return nc, js, nil
			}
			err = jsErr
		}
		log.Printf("[NATS] Menunggu broker siap (%d/15): %v", i, err)
		time.Sleep(2 * time.Second)
	}
	return nil, nil, err
}

func (a *App) initSchema() error {
	query := `
	CREATE TABLE IF NOT EXISTS transaksi_syariah (
		trx_id VARCHAR(40) PRIMARY KEY,
		nasabah_id VARCHAR(30) NOT NULL,
		rekening_id VARCHAR(30) NOT NULL,
		cabang_id VARCHAR(20) NOT NULL,
		jenis_transaksi VARCHAR(30) NOT NULL,
		jenis_akad VARCHAR(30) NOT NULL,
		nominal NUMERIC(15,2) NOT NULL,
		waktu_trx VARCHAR(25) NOT NULL,
		status_publish VARCHAR(20) NOT NULL DEFAULT 'PENDING',
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);`
	_, err := a.db.Exec(query)
	return err
}

func (a *App) saveAndPublish(req TransaksiRequest, seq int) (TransaksiEvent, error) {
	wib := time.FixedZone("WIB", 7*3600)
	nowWIB := time.Now().In(wib)
	tglStr := nowWIB.Format("20060102")
	trxID := fmt.Sprintf("TRX-%s-%05d-%s", tglStr, seq, uuid.New().String()[:4])
	eventID := uuid.New().String()

	ev := TransaksiEvent{
		EventID:        eventID,
		EventType:      "bank.transaksi.dibuat",
		TrxID:          trxID,
		NasabahID:      strings.ToUpper(strings.TrimSpace(req.NasabahID)),
		RekeningID:     strings.ToUpper(strings.TrimSpace(req.RekeningID)),
		CabangID:       strings.ToUpper(strings.TrimSpace(req.CabangID)),
		JenisTransaksi: strings.ToLower(strings.TrimSpace(req.JenisTransaksi)),
		JenisAkad:      strings.ToLower(strings.TrimSpace(req.JenisAkad)),
		Nominal:        math.Round(req.Nominal*100) / 100,
		WaktuTrx:       nowWIB.Format("2006-01-02 15:04:05"),
		OccurredAt:     time.Now().UTC().Format(time.RFC3339),
	}

	_, err := a.db.Exec(
		`INSERT INTO transaksi_syariah
		(trx_id, nasabah_id, rekening_id, cabang_id, jenis_transaksi, jenis_akad, nominal, waktu_trx, status_publish)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'PENDING')`,
		ev.TrxID, ev.NasabahID, ev.RekeningID, ev.CabangID, ev.JenisTransaksi, ev.JenisAkad, ev.Nominal, ev.WaktuTrx,
	)
	if err != nil {
		return ev, fmt.Errorf("gagal insert PostgreSQL: %w", err)
	}

	payload, _ := json.Marshal(ev)
	msg := &nats.Msg{
		Subject: "bank.transaksi.dibuat",
		Data:    payload,
		Header:  nats.Header{},
	}
	msg.Header.Set("Nats-Msg-Id", eventID)

	if _, err := a.js.PublishMsg(msg); err != nil {
		return ev, fmt.Errorf("gagal publish NATS: %w", err)
	}

	_, _ = a.db.Exec(`UPDATE transaksi_syariah SET status_publish = 'PUBLISHED' WHERE trx_id = $1`, ev.TrxID)
	return ev, nil
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func main() {
	pgDSN := getenv("DATABASE_URL", "postgres://bankuser:bankpass@postgres-bank:5432/bank_syariah?sslmode=disable")
	natsURL := getenv("NATS_URL", "nats://nats:4222")

	db, err := connectPostgres(pgDSN)
	if err != nil {
		log.Fatalf("Gagal koneksi PostgreSQL: %v", err)
	}
	defer db.Close()

	nc, js, err := connectNATS(natsURL)
	if err != nil {
		log.Fatalf("Gagal koneksi NATS JetStream: %v", err)
	}
	defer nc.Drain()

	app := &App{db: db, js: js, nc: nc}
	if err := app.initSchema(); err != nil {
		log.Fatalf("Gagal inisialisasi tabel PostgreSQL: %v", err)
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		pgStatus := "connected"
		if err := app.db.Ping(); err != nil {
			pgStatus = "error"
		}
		natsStatus := "connected"
		if !app.nc.IsConnected() {
			natsStatus = "disconnected"
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"service":  "bank-syariah-api-go",
			"node":     "node-a",
			"postgres": pgStatus,
			"nats":     natsStatus,
		})
	})

	mux.HandleFunc("POST /api/v1/transaksi", func(w http.ResponseWriter, r *http.Request) {
		var req TransaksiRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Format JSON tidak valid"})
			return
		}
		akad := strings.ToLower(strings.TrimSpace(req.JenisAkad))
		if req.Nominal <= 0 || !validAkad[akad] {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Nominal harus > 0 dan jenis_akad harus valid"})
			return
		}
		ev, err := app.saveAndPublish(req, 1)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"status": "CREATED_AND_PUBLISHED", "data": ev})
	})

	mux.HandleFunc("POST /api/v1/transaksi/seed", func(w http.ResponseWriter, r *http.Request) {
		jumlah := 50
		if q := r.URL.Query().Get("jumlah"); q != "" {
			if n, err := strconv.Atoi(q); err == nil && n > 0 && n <= 1000 {
				jumlah = n
			}
		}
		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		akadList := []string{"murabahah", "musyarakah", "mudharabah", "ijarah", "wadiah"}
		cabangList := []string{"CBG-01", "CBG-02", "CBG-03", "CBG-04", "CBG-05"}
		jenisList := []string{"setor_tunai", "tarik_tunai", "transfer", "pembiayaan"}

		sukses := 0
		for i := 1; i <= jumlah; i++ {
			req := TransaksiRequest{
				NasabahID:      fmt.Sprintf("NSB-%04d", rng.Intn(200)+1),
				RekeningID:     fmt.Sprintf("REK-%04d", rng.Intn(300)+1),
				CabangID:       cabangList[rng.Intn(len(cabangList))],
				JenisTransaksi: jenisList[rng.Intn(len(jenisList))],
				JenisAkad:      akadList[rng.Intn(len(akadList))],
				Nominal:        50000 + rng.Float64()*9950000,
			}
			if _, err := app.saveAndPublish(req, i); err == nil {
				sukses++
			}
		}
		writeJSON(w, http.StatusCreated, map[string]any{
			"status":          "SEED_PUBLISHED",
			"jumlah_sukses":   sukses,
			"target_postgres": "bank_syariah.transaksi_syariah",
			"target_nats":     "BANK (bank.transaksi.dibuat)",
		})
	})

	mux.HandleFunc("GET /api/v1/transaksi", func(w http.ResponseWriter, r *http.Request) {
		var total int
		_ = app.db.QueryRow(`SELECT COUNT(*) FROM transaksi_syariah`).Scan(&total)
		rows, err := app.db.Query(`SELECT trx_id, nasabah_id, cabang_id, jenis_transaksi, jenis_akad, nominal, waktu_trx, status_publish FROM transaksi_syariah ORDER BY created_at DESC LIMIT 15`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		defer rows.Close()

		var items []map[string]any
		for rows.Next() {
			var trxID, nsb, cbg, jns, akad, wkt, st string
			var nom float64
			if err := rows.Scan(&trxID, &nsb, &cbg, &jns, &akad, &nom, &wkt, &st); err == nil {
				items = append(items, map[string]any{
					"trx_id": trxID, "nasabah_id": nsb, "cabang_id": cbg,
					"jenis_transaksi": jns, "jenis_akad": akad, "nominal": nom,
					"waktu_trx": wkt, "status_publish": st,
				})
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"total_rows_postgres": total, "recent": items})
	})

	log.Println("[BANK-API-GO] Berjalan di port :8000 (PostgreSQL + NATS JetStream)")
	log.Fatal(http.ListenAndServe(":8000", mux))
}
