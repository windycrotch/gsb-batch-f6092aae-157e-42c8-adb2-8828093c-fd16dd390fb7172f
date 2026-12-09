/*
Copyright © 2024 tux <0xtux@pm.me>
*/

package cmd

import (
	"time"

	"github.com/spf13/cobra"
	"github.com/tuxdotrs/trok/internal/server"
)

// serverCmd represents the server command
var serverCmd = &cobra.Command{
	Use:   "server",
	Short: "Initiates the remote proxy server",
	Long:  "Initiates the remote proxy server",
	Run: func(cmd *cobra.Command, args []string) {
		addr, err := cmd.Flags().GetString("addr")
		if err != nil {
			panic(err)
		}
		webAddr, err := cmd.Flags().GetString("web-addr")
		if err != nil {
			panic(err)
		}
		pendingTimeout, err := cmd.Flags().GetDuration("pending-timeout")
		if err != nil {
			panic(err)
		}
		drainTimeout, err := cmd.Flags().GetDuration("drain-timeout")
		if err != nil {
			panic(err)
		}
		exitBudget, err := cmd.Flags().GetDuration("exit-budget")
		if err != nil {
			panic(err)
		}

		cfg := server.DefaultConfig()
		cfg.ControlAddr = addr
		cfg.WebAddr = webAddr
		cfg.PendingTimeout = pendingTimeout
		cfg.DrainTimeout = drainTimeout
		cfg.ExitBudget = exitBudget

		server.StartWithConfig(cfg)
	},
}

func init() {
	rootCmd.AddCommand(serverCmd)

	serverCmd.Flags().StringP("addr", "a", "0.0.0.0:1337", "Address for the control listener (HELO/ACPT) to listen on")
	serverCmd.Flags().String("web-addr", ":1338", "Address for the embedded web UI (set to \"off\" to disable)")
	serverCmd.Flags().Duration("pending-timeout", 5*time.Second, "Max time a visitor connection waits to be claimed by a client")
	serverCmd.Flags().Duration("drain-timeout", 2*time.Second, "Grace window for active forwarding sessions during shutdown")
	serverCmd.Flags().Duration("exit-budget", 3*time.Second, "Hard maximum time from shutdown signal to process exit")
}
