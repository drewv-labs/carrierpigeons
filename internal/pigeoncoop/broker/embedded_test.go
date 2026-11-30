package broker

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	mochi "github.com/mochi-mqtt/server/v2"
)

func TestStartEmbeddedPropagatesFatalServeErrorAndReleasesPort(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("probe listen failed: %v", err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()

	injectedErr := errors.New("injected mochi serve failure")
	emb, err := startEmbeddedWithServe(EmbeddedOptions{ListenAddr: addr}, func(_ *mochi.Server) error {
		return injectedErr
	})
	if err == nil {
		if emb != nil {
			emb.Close()
		}
		t.Fatal("expected startEmbeddedWithServe to return error when Serve() fails")
	}
	if !errors.Is(err, injectedErr) || !strings.Contains(err.Error(), "serve embedded MQTT broker") {
		t.Fatalf("unexpected wrapped error: %v", err)
	}

	// Verify bound TCP listener was cleanly closed so subsequent start on the same port succeeds.
	rebound, err := StartEmbedded(EmbeddedOptions{ListenAddr: addr})
	if err != nil {
		t.Fatalf("expected port %s to be released after failed Serve(), got %v", addr, err)
	}
	defer rebound.Close()

	cli := mqtt.NewClient(mqtt.NewClientOptions().
		AddBroker(rebound.LocalClientURL()).
		SetClientID("rebound-verify-cli").
		SetConnectRetry(false))
	if tok := cli.Connect(); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatalf("expected live embedded MQTT broker on %s, got %v", rebound.LocalClientURL(), tok.Error())
	}
	cli.Disconnect(50)
}

func TestEmbeddedBrokerCloseUnderConcurrentClientChurn(t *testing.T) {
	// Regression test for upstream mochi-mqtt v2.7.9 recursive RLock deadlock in
	// Clients.GetByListener (calling Clients.Len under RLock while a disconnecting
	// or connecting client calls Clients.Delete/Add -> Lock), plus verification
	// that accepted raw sockets stalled before MQTT CONNECT unblock on Close().
	for iter := range 12 {
		emb, err := StartEmbedded(EmbeddedOptions{ListenAddr: "127.0.0.1:0"})
		if err != nil {
			t.Fatalf("iter %d: StartEmbedded failed: %v", iter, err)
		}

		// Keep one raw TCP socket open without sending CONNECT to ensure
		// safeNetListener.Close unblocks pre-attach connection goroutines.
		rawConn, err := net.DialTimeout("tcp", emb.BoundAddr(), time.Second)
		if err != nil {
			emb.Close()
			t.Fatalf("iter %d: raw tcp dial failed: %v", iter, err)
		}
		defer rawConn.Close()

		const numClients = 6
		clients := make([]mqtt.Client, 0, numClients)
		for i := range numClients {
			cli := mqtt.NewClient(mqtt.NewClientOptions().
				AddBroker(emb.LocalClientURL()).
				SetClientID(fmt.Sprintf("churn-%d-%d", iter, i)).
				SetAutoReconnect(false).
				SetConnectRetry(false))
			if tok := cli.Connect(); !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
				emb.Close()
				t.Fatalf("iter %d client %d connect failed: %v", iter, i, tok.Error())
			}
			clients = append(clients, cli)
		}

		// Race concurrent client disconnects (triggering Clients.Delete -> Lock)
		// against EmbeddedBroker.Close().
		var wg sync.WaitGroup
		for _, cli := range clients {
			wg.Add(1)
			go func(c mqtt.Client) {
				defer wg.Done()
				c.Disconnect(10)
			}(cli)
		}

		closed := make(chan struct{})
		go func() {
			defer close(closed)
			emb.Close()
		}()

		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatalf("iter %d: EmbeddedBroker.Close() deadlocked under concurrent client disconnect churn", iter)
		}
		wg.Wait()
		_ = rawConn.Close()
	}
}
