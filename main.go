package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

type OutboxRow struct {
	ID        int64
	ProduceTo string
	Payload   []byte
}

func measure(name string) func() {
	start := time.Now()
	return func() {
		fmt.Printf("%s takes %v\n", name, time.Since(start))
	}
}

// ProduceTo Replace this with your actual delivery (e.g., publish to Kafka dst topic).
func ProduceTo(ctx context.Context, brokers []string, r OutboxRow) error {
	start := time.Now()
	w := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        r.ProduceTo,
		BatchSize:    1,
		BatchTimeout: 5 * time.Millisecond,
	}
	defer func() {
		if err := w.Close(); err != nil {
			log.Fatal("failed to close writer:", err)
		}
	}()

	err := w.WriteMessages(ctx, kafka.Message{Value: r.Payload})

	fmt.Printf("%s took %v\n", "writer", time.Since(start))
	if err != nil {
		log.Fatal("failed to write messages:", err)
		return err
	}

	log.Println("produced: hello world")

	return nil
}

func DrainOutbox(ctx context.Context, brokers []string, conn *pgxpool.Conn, batchSize int, idleSleep time.Duration) {
	if batchSize <= 0 {
		batchSize = 100
	}
	if idleSleep <= 0 {
		idleSleep = 250 * time.Millisecond
	}

	defer conn.Release()

	for {

		if ctx.Err() != nil {
			return
		}

		err := func() error {
			tx, err := conn.BeginTx(ctx, pgx.TxOptions{})
			if err != nil {
				return err
			}
			defer tx.Rollback(ctx)

			rows, err := tx.Query(ctx, `
				SELECT id, produce_to, payload
				FROM public.outbox
				ORDER BY id
				FOR UPDATE SKIP LOCKED
				LIMIT $1
			`, batchSize)
			if err != nil {
				return err
			}
			defer rows.Close()

			batch := make([]OutboxRow, 0, batchSize)
			for rows.Next() {
				var r OutboxRow
				if err := rows.Scan(&r.ID, &r.ProduceTo, &r.Payload); err != nil {
					return err
				}
				batch = append(batch, r)
			}
			if err := rows.Err(); err != nil {
				return err
			}

			if len(batch) == 0 {
				// release any locks by committing (even though none taken)
				return tx.Commit(ctx)
			}

			// Deliver while holding row locks.
			// Keep batch size small if delivery can be slow.
			for _, r := range batch {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if err := ProduceTo(ctx, brokers, r); err != nil {
					// rollback => nothing deleted => retried later (at-least-once)
					return err
				}
			}

			ids := make([]int64, 0, len(batch))
			for _, r := range batch {
				ids = append(ids, r.ID)
			}

			_, err = tx.Exec(ctx, `DELETE FROM public.outbox WHERE id = ANY($1)`, ids)
			if err != nil {
				return err
			}

			return tx.Commit(ctx)
		}()

		if err != nil {
			log.Printf("outbox drain error: %v", err)
			// cancel-aware backoff
			select {
			case <-time.After(500 * time.Millisecond):
			case <-ctx.Done():
				return
			}
			continue
		}

		// idle sleep (cancel-aware)
		select {
		case <-time.After(idleSleep):
		case <-ctx.Done():
			return
		}
	}
}

func ConsumeFrom(ctx context.Context, brokers []string, groupID, consume_from string, produce_to string, done chan<- string, conn *pgxpool.Conn) {
	defer func() { done <- consume_from }()
	defer measure("ConsumeFrom")()
	defer conn.Release()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   consume_from,
		GroupID: groupID,
		//MinBytes: 1e3,
		MaxBytes: 10e6,
		MaxWait:  500 * time.Millisecond,
	})
	defer r.Close()

	log.Printf("listening consume_from=%s group=%s brokers=%v", consume_from, groupID, brokers)

	for {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			log.Printf("fetch error consume_from=%s: %v", consume_from, err)
			if errors.Is(err, context.Canceled) {
				return
			}

			continue
		}

		log.Printf("consume_from=%s partition=%d offset=%d key=%q value=%q time=%s",
			msg.Topic, msg.Partition, msg.Offset,
			string(msg.Key), string(msg.Value),
			msg.Time.Format(time.RFC3339Nano),
		)

		_, err = conn.Exec(ctx,
			`INSERT INTO public.outbox (produce_to, payload) VALUES ($1, $2)`,
			produce_to, msg.Value)

		if err != nil {
			log.Fatal(err)
		}

		if err := r.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
			log.Printf("commit error consume_from=%s: %v", consume_from, err)
		}
	}
}

func main() {
	brokers := []string{"127.0.0.1:9092"}
	groupID := "my-group"
	// enqueue-file-archive-dlq, enqueue-file-unarchive-dlq, arhive-file-dlq, unarhive-file-dlq, file-archive-complete-dlq, file-unarchive-complete-dlq
	consumerTopics := []string{
		"enqueue-file-archive",
		"file-archived",

		"enqueue-file-unarchive",
		"file-unarchived",
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg, err := pgxpool.ParseConfig("user=myapp password=myapp_pass host=localhost port=5432 dbname=myapp_test sslmode=disable pool_max_conns=10 pool_max_conn_lifetime=1h30m")
	if err != nil {
		log.Fatal(err)
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("signal received, shutting down...")
		cancel()
	}()

	done := make(chan string, len(consumerTopics))

	consume := func(consumeFrom, produceTo string) {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			log.Fatal(err)
		}
		go ConsumeFrom(ctx, brokers, groupID, consumeFrom, produceTo, done, conn)
	}

	go consume("enqueue-file-archive", "archive-file")
	go consume("file-archived", "file-archive-complete")

	go consume("enqueue-file-unarchive", "unarchive-file")
	go consume("file-unarchived", "file-unarchive-complete")

	conn, err := pool.Acquire(ctx)
	if err != nil {
		log.Fatal(err)
	}

	go DrainOutbox(ctx, brokers, conn, 10, 0)

	for i := 0; i < len(consumerTopics); i++ {
		topic := <-done
		log.Printf("consumer exited topic=%s", topic)
	}
	log.Println("all consumers stopped")
}
