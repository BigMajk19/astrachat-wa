package main

import (
	"context"
	"net"
	"slices"
	"testing"
	"time"
)

func TestDNSAddressesPutTheNetworkFirstThenThePublicOnes(t *testing.T) {
	got := dnsAddresses([]string{" 192.168.1.1 ", "fe80::1%wlan0", "not an ip", "0.0.0.0", "1.1.1.1", "10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"})
	want := []string{"192.168.1.1:53", "1.1.1.1:53", "10.0.0.1:53", "10.0.0.2:53", "8.8.8.8:53", "[2606:4700:4700::1111]:53", "[2001:4860:4860::8888]:53"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestDNSAddressesWithoutTheNetworksAreThePublicOnes(t *testing.T) {
	if got := dnsAddresses([]string{}); len(got) != len(fallbackDNS) {
		t.Fatalf("got %v", got)
	}
}

// A server that does not answer gives its place to the next; one that answers keeps it.
func TestDNSMovesOnFromAServerThatDoesNotAnswer(t *testing.T) {
	silent, err := net.ListenPacket("udp", "127.0.0.1:0") // takes the question, never answers
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	echo, err := net.ListenPacket("udp", "127.0.0.1:0") // answers with what it got
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		b := make([]byte, 512)
		for {
			n, from, err := echo.ReadFrom(b)
			if err != nil {
				return
			}
			_, _ = echo.WriteTo(b[:n], from)
		}
	}()

	addrs := []string{silent.LocalAddr().String(), echo.LocalAddr().String()}
	dnsServers.Store(&addrs)
	dnsCurrent.Store(0)

	ask := func() error {
		conn, err := dialDNS(context.Background(), "udp", "ignored:53")
		if err != nil {
			return err
		}
		defer conn.Close()
		if _, ok := conn.(net.PacketConn); !ok {
			t.Fatal("a UDP connection must stay a PacketConn")
		}
		_ = conn.SetDeadline(time.Now().Add(300 * time.Millisecond))
		if _, err := conn.Write([]byte("question")); err != nil {
			return err
		}
		_, err = conn.Read(make([]byte, 64))
		return err
	}

	if err := ask(); err == nil {
		t.Fatal("the silent server answered")
	}
	if dnsCurrent.Load() != 1 {
		t.Fatalf("still on server %d", dnsCurrent.Load())
	}
	for range 3 {
		if err := ask(); err != nil {
			t.Fatalf("the answering server: %v", err)
		}
	}
	if dnsCurrent.Load() != 1 {
		t.Fatalf("left the answering server for %d", dnsCurrent.Load())
	}

	useDNS([]string{"192.0.2.1"}) // a new network: its servers first again
	if dnsCurrent.Load() != 0 || (*dnsServers.Load())[0] != "192.0.2.1:53" {
		t.Fatalf("the new network's servers are not first: %v", *dnsServers.Load())
	}
}
