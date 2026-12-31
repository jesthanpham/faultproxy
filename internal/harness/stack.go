package harness

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/jesthanpham/faultproxy/internal/proxy"
)

const (
	project   = "faultproxy-real" // its own Compose project, so it never touches other copies of the ledger
	appPort   = "18090"
	dbPort    = "5744"
	proxyPort = "6544"
)

// Stack is the real ledger (app and Postgres in Docker) with this proxy in between.
type Stack struct {
	Proxy    *proxy.Proxy
	AppURL   string // the ledger's HTTP address
	DirectDB string // its Postgres, not through the proxy
	files    []string
}

// StartStack starts the proxy and then the ledger from ledgerDir, which is only read.
func StartStack(ctx context.Context, ledgerDir, override string) (*Stack, error) {
	s := &Stack{
		AppURL:   "http://127.0.0.1:" + appPort,
		DirectDB: "postgres://ledger:ledger@127.0.0.1:" + dbPort + "/ledger",
		files:    []string{"-f", filepath.Join(ledgerDir, "docker-compose.yml"), "-f", override},
	}
	if err := s.compose(ctx, "down", "-v", "--remove-orphans"); err != nil { // leftovers from a stopped run
		return nil, err
	}
	// Docker makes host.docker.internal reach ports on this machine's own loopback address (checked on OrbStack).
	p, err := proxy.Start("127.0.0.1:"+proxyPort, "127.0.0.1:"+dbPort, nil)
	if err != nil {
		return nil, err
	}
	s.Proxy = p
	if err := s.compose(ctx, "up", "-d", "--build"); err != nil {
		p.Close()
		return nil, err
	}
	for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(500 * time.Millisecond) {
		resp, err := http.Get(s.AppURL + "/actuator/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return s, nil
			}
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			p.Close()
			return nil, fmt.Errorf("the ledger didn't become healthy, see: docker compose -p %s logs app", project)
		}
	}
}

// Stop removes the containers and their data.
func (s *Stack) Stop() error {
	defer s.Proxy.Close()
	return s.compose(context.Background(), "down", "-v", "--remove-orphans")
}

func (s *Stack) compose(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, "docker", append(append([]string{"compose", "-p", project}, s.files...), args...)...)
	cmd.Env = append(os.Environ(), "APP_PORT="+appPort, "DB_PORT="+dbPort, "PROXY_PORT="+proxyPort)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("docker compose %s: %w\n%s", args[0], err, out)
	}
	return nil
}
