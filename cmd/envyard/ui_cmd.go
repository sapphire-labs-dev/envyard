package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os/exec"
	"runtime"
	"strconv"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/ui"
)

func uiCmd() *cobra.Command {
	var port int
	var noOpen bool
	c := &cobra.Command{
		Use:     "ui",
		GroupID: groupStart,
		Example: `  envyard ui
  envyard ui --port 8080 --no-open`,
		Short: "Open the Envyard UI: workspace map, live runs and reports (local web app)",
		Long: "Serve the Envyard UI on http://localhost:<port> and open it in the browser.\n" +
			"It listens on this machine only. Stop it with Ctrl+C.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			srv, err := ui.New(ui.Config{WorkspaceFile: workspaceFile, Version: version})
			if err != nil {
				return err
			}
			if !cmd.Flags().Changed("port") {
				if port, err = execx.FreePort(0, port, "--port"); err != nil {
					return err
				}
			}
			ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
			if err != nil {
				return fmt.Errorf("cannot listen on port %d (in use? try --port): %v", port, err)
			}
			url := fmt.Sprintf("http://localhost:%d", ln.Addr().(*net.TCPAddr).Port)
			fmt.Printf("Envyard UI on %s  (workspace %s)\nCtrl+C to stop\n", url, workspaceFile)
			if !noOpen {
				openBrowser(url)
			}
			web := &http.Server{Handler: srv.Handler()}
			context.AfterFunc(cmd.Context(), func() {
				fmt.Println("\nstopping...")
				srv.Close()
				_ = web.Close()
			})
			if err := web.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		},
	}
	c.Flags().IntVar(&port, "port", 7070, "port to listen on; 0: any. Without it, the first free one from 7070")
	c.Flags().BoolVar(&noOpen, "no-open", false, "do not open the browser")
	return c
}

func openBrowser(url string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	case "darwin":
		cmd = exec.Command("open", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	_ = cmd.Start()
}
