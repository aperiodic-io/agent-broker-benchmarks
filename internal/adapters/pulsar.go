package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/log"

	"github.com/aperiodic-io/agent-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/agent-broker-benchmarks/internal/workload"
)

func openPulsar(ctx context.Context, nodes []string, namespace string) (Target, error) {
	host, _, err := net.SplitHostPort(nodes[0])
	if err != nil {
		return Target{}, err
	}
	admin := "http://" + net.JoinHostPort(host, "8080") + "/admin/v2"
	var persistence struct {
		Ensemble int `json:"bookkeeperEnsemble"`
		Write    int `json:"bookkeeperWriteQuorum"`
		Ack      int `json:"bookkeeperAckQuorum"`
	}
	if err := pulsarAdmin(ctx, http.MethodGet, admin+"/namespaces/public/default/persistence", "", &persistence); err != nil {
		return Target{}, err
	}
	if persistence.Ensemble != 3 || persistence.Write != 3 || persistence.Ack != 2 {
		return Target{}, fmt.Errorf("Pulsar BookKeeper persistence must be 3/3/2, got %+v", persistence)
	}
	var retention struct {
		Minutes   int `json:"retentionTimeInMinutes"`
		Megabytes int `json:"retentionSizeInMB"`
	}
	if err := pulsarAdmin(ctx, http.MethodGet, admin+"/namespaces/public/default/retention", "", &retention); err != nil {
		return Target{}, err
	}
	if retention.Minutes != -1 || retention.Megabytes != -1 {
		return Target{}, fmt.Errorf("Pulsar requires no automatic retention cutoff, got %+v", retention)
	}
	topic := "agent-" + namespace
	topicAddress := "persistent://public/default/" + topic
	path := admin + "/persistent/public/default/" + topic + "/partitions"
	if err := pulsarAdmin(ctx, http.MethodPut, path, "12", nil); err != nil {
		return Target{}, err
	}
	var metadata struct {
		Partitions int `json:"partitions"`
	}
	if err := pulsarAdmin(ctx, http.MethodGet, path, "", &metadata); err != nil {
		return Target{}, err
	}
	if metadata.Partitions != 12 {
		return Target{}, fmt.Errorf("Pulsar expected 12 partitions, got %d", metadata.Partitions)
	}
	cl, err := pulsar.NewClient(pulsar.ClientOptions{URL: "pulsar://" + strings.Join(nodes, ","),
		ConnectionTimeout: 5 * time.Second, OperationTimeout: 15 * time.Second,
		Logger: log.NewLoggerWithSlog(slog.New(slog.DiscardHandler))})
	if err != nil {
		return Target{}, err
	}
	producer, err := cl.CreateProducer(pulsar.ProducerOptions{Topic: topicAddress,
		DisableBatching: true, CompressionType: pulsar.NoCompression, SendTimeout: 20 * time.Second})
	if err != nil {
		cl.Close()
		return Target{}, err
	}
	return Target{
		Writer: func(_ int) bench.Publisher {
			return writer(func(ctx context.Context, name string, ev workload.Event) error {
				id, err := producer.Send(ctx, &pulsar.ProducerMessage{Key: name, Payload: ev.Payload})
				if err == nil && (id == nil || id.LedgerID() < 0 || id.EntryID() < 0) {
					return fmt.Errorf("unexpected Pulsar message id %v", id)
				}
				return err
			})
		},
		Close: func() {
			producer.Close()
			cl.Close()
		},
		Verify: func(ctx context.Context, cfg bench.Config) (int, error) {
			return verifyPulsar(ctx, cl, topicAddress, metadata.Partitions, cfg)
		},
		Follow: pulsarFollowers(cl, topicAddress, metadata.Partitions),
		Evidence: map[string]any{"api": "Pulsar persistent producer receipt", "partitions": metadata.Partitions,
			"bookkeeper_ensemble": persistence.Ensemble, "bookkeeper_write_quorum": persistence.Write,
			"bookkeeper_ack_quorum": persistence.Ack, "required_bookie_setting": "journalSyncData=true",
			"retention_time_in_minutes": retention.Minutes, "retention_size_in_mb": retention.Megabytes},
	}, nil
}

func verifyPulsar(ctx context.Context, client pulsar.Client, topic string, partitions int, cfg bench.Config) (int, error) {
	count := 0
	for i := 0; i < partitions; i++ {
		reader, err := client.CreateReader(pulsar.ReaderOptions{
			Topic: fmt.Sprintf("%s-partition-%d", topic, i), StartMessageID: pulsar.LatestMessageID(),
			StartMessageIDInclusive: true, ReceiverQueueSize: 1,
		})
		if err != nil {
			return count, err
		}
		err = func() error {
			defer reader.Close()
			last, err := reader.GetLastMessageID()
			if err != nil || last.EntryID() < 0 {
				return err
			}
			got, err := reader.Next(ctx)
			if err != nil {
				return err
			}
			if got.ID().LedgerID() != last.LedgerID() || got.ID().EntryID() != last.EntryID() {
				return fmt.Errorf("Pulsar partition %d tail readback differs from the last message ID", i)
			}
			if err := verifyReadback(cfg, got.Key(), got.Payload()); err != nil {
				return err
			}
			count++
			return nil
		}()
		if err != nil {
			return count, err
		}
	}
	if count == 0 {
		return count, fmt.Errorf("Pulsar readback found no published messages")
	}
	return count, nil
}

func pulsarAdmin(ctx context.Context, method, address, body string, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, address, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: %s", method, address, resp.Status)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}
