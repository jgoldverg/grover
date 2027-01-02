package cli

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/jgoldverg/grover/internal/config"
)

func profileCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "profile",
		Aliases: []string{"p"},
		Short:   "Manage named groverd nodes (also usable as node:/path aliases)",
	}
	cmd.AddCommand(profileSet(a), profileUse(a), profileList(a), profileDelete(a))
	return cmd
}

func profileSet(a *app) *cobra.Command {
	var server, caCert string
	var insecure, secure, noSSH bool
	var ssh config.SSH
	cmd := &cobra.Command{
		Use:   "set <name>",
		Short: "Create or update a profile",
		Example: "  grover profile set uc --server uc.example.edu:22444 --ca-cert ~/.grover/certs/uc.crt\n" +
			"  grover profile set local --server localhost:22444 --insecure-control\n" +
			"  grover profile set node1 --server 10.0.0.5:22444 --insecure-control \\\n" +
			"    --ssh-user ubuntu --ssh-key ~/.ssh/node --ssh-jump me@bastion.example.org --ssh-jump-key ~/.ssh/bastion",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := strings.TrimSpace(args[0])
			if name == "" || strings.ContainsAny(name, ":/ ") {
				return errorf("profile name %q must not contain ':', '/', or spaces", name)
			}
			cfg, err := config.LoadClient(a.configPath) // unmodified by global flags
			if err != nil {
				return err
			}
			p := cfg.Profiles[name]
			if cmd.Flags().Changed("server") {
				p.ServerURL = strings.TrimSpace(server)
			}
			if cmd.Flags().Changed("ca-cert") {
				p.CACertFile = strings.TrimSpace(caCert)
			}
			if insecure && secure {
				return errorf("choose --insecure-control or --tls, not both")
			}
			if insecure {
				p.InsecureControl = true
			}
			if secure {
				p.InsecureControl = false
			}
			sshFlags := map[string]*string{"ssh-user": &p.User, "ssh-key": &p.Key, "ssh-jump": &p.Jump,
				"ssh-jump-key": &p.JumpKey, "ssh-jump-addr": &p.JumpAddr}
			values := map[string]string{"ssh-user": ssh.User, "ssh-key": ssh.Key, "ssh-jump": ssh.Jump,
				"ssh-jump-key": ssh.JumpKey, "ssh-jump-addr": ssh.JumpAddr}
			for flag, field := range sshFlags {
				if cmd.Flags().Changed(flag) {
					if noSSH {
						return errorf("--no-ssh clears the ssh settings; do not combine it with --%s", flag)
					}
					*field = strings.TrimSpace(values[flag])
				}
			}
			if noSSH {
				p.SSH = config.SSH{}
			}
			if p.ServerURL == "" {
				return errorf("profile %q needs --server host:port", name)
			}
			if !p.Enabled() && p.SSH != (config.SSH{}) {
				return errorf("profile %q has ssh settings but no --ssh-user", name)
			}
			cfg.Profiles[name] = p
			if cfg.ActiveProfile == "" {
				cfg.ActiveProfile = name
			}
			if err := config.SaveClient(a.configPath, cfg); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "saved profile %s\n", name)
			printProfiles(cmd, cfg, nil)
			return nil
		},
	}
	cmd.Flags().StringVar(&server, "server", "", "groverd control address host:port")
	cmd.Flags().StringVar(&caCert, "ca-cert", "", "CA certificate for TLS")
	cmd.Flags().BoolVar(&insecure, "insecure-control", false, "dial this node without TLS")
	cmd.Flags().BoolVar(&secure, "tls", false, "dial this node with TLS (undo --insecure-control)")
	f := cmd.Flags()
	f.StringVar(&ssh.User, "ssh-user", "", "reach groverd over ssh as this user: each connection runs ssh to the --server host and on to 127.0.0.1:<port> there")
	f.StringVar(&ssh.Key, "ssh-key", "", "ssh private key for the node")
	f.StringVar(&ssh.Jump, "ssh-jump", "", "bastion to ssh through, user@host")
	f.StringVar(&ssh.JumpKey, "ssh-jump-key", "", "ssh private key for the bastion")
	f.StringVar(&ssh.JumpAddr, "ssh-jump-addr", "", "address to dial for the bastion (its host key is still checked as --ssh-jump's host)")
	f.BoolVar(&noSSH, "no-ssh", false, "dial --server directly again (clear the ssh settings)")
	return cmd
}

func profileUse(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "use <name>",
		Short: "Make a profile the default node",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.LoadClient(a.configPath)
			if err != nil {
				return err
			}
			if _, ok := cfg.Profiles[args[0]]; !ok {
				return errUnknownProfile(args[0], cfg)
			}
			cfg.ActiveProfile = args[0]
			if err := config.SaveClient(a.configPath, cfg); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "default node is now %s\n", args[0])
			return nil
		},
	}
}

func profileList(a *app) *cobra.Command {
	var noCheck bool
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List profiles and whether each node is up",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.LoadClient(a.configPath)
			if err != nil {
				return err
			}
			status := map[string]string{}
			if !noCheck {
				for _, c := range a.checkNodes(cmd.Context(), cfg.ProfileNames()) {
					status[c.name] = "up"
					if c.err != nil {
						status[c.name] = "down"
					}
				}
			}
			type entry struct {
				Name    string `json:"name"`
				Default bool   `json:"default"`
				Status  string `json:"status"`
				Server  string `json:"server"`
				TLS     bool   `json:"tls"`
				SSHUser string `json:"sshUser"`
				SSHJump string `json:"sshJump"`
				CACert  string `json:"caCert"`
			}
			var entries []entry
			for _, name := range cfg.ProfileNames() {
				p := cfg.Profiles[name]
				e := entry{Name: name, Default: name == cfg.ActiveProfile, Status: status[name], Server: p.ServerURL,
					TLS: !p.InsecureControl, CACert: p.CACertFile}
				if p.Enabled() {
					e.SSHUser, e.SSHJump = p.User, p.Jump
				}
				entries = append(entries, e)
			}
			return a.emit(cmd.OutOrStdout(), entries, func() error {
				printProfiles(cmd, cfg, status)
				return nil
			})
		},
	}
	cmd.Flags().BoolVar(&noCheck, "no-check", false, "do not ask each node whether it is up")
	return cmd
}

func profileDelete(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "delete <name>",
		Short: "Delete a profile",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.LoadClient(a.configPath)
			if err != nil {
				return err
			}
			if _, ok := cfg.Profiles[args[0]]; !ok {
				return errUnknownProfile(args[0], cfg)
			}
			delete(cfg.Profiles, args[0])
			if cfg.ActiveProfile == args[0] {
				cfg.ActiveProfile = ""
			}
			if err := config.SaveClient(a.configPath, cfg); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "deleted profile %s\n", args[0])
			return nil
		},
	}
}

// printProfiles lists profiles; status (name -> up/down) is empty when the
// nodes were not checked.
func printProfiles(cmd *cobra.Command, cfg config.Client, status map[string]string) {
	w := cmd.OutOrStdout()
	if len(cfg.Profiles) == 0 {
		fmt.Fprintf(w, "no profiles; default node is %s\n", cfg.ServerURL)
		return
	}
	type row struct{ mark, name, status, server, tls, user, jump, ca string }
	var rows []row
	var anyTLS, anySSH, anyJump, anyCA bool
	for _, name := range cfg.ProfileNames() {
		p := cfg.Profiles[name]
		r := row{name: name, status: dash(status[name]), server: p.ServerURL, tls: "no", user: "-", jump: "-", ca: dash(p.CACertFile)}
		if name == cfg.ActiveProfile {
			r.mark = "*"
		}
		if !p.InsecureControl {
			r.tls, anyTLS = "yes", true
		}
		if p.Enabled() {
			r.user, anySSH = p.User, true
			if p.Jump != "" {
				r.jump, anyJump = p.Jump, true
			}
		}
		anyCA = anyCA || p.CACertFile != ""
		rows = append(rows, r)
	}
	// Columns that say nothing for any profile are left out.
	head := []string{"", "NAME", "STATUS", "SERVER"}
	if anyTLS {
		head = append(head, "TLS")
	}
	if anySSH {
		head = append(head, "SSH USER")
	}
	if anyJump {
		head = append(head, "SSH JUMP")
	}
	if anyCA {
		head = append(head, "CA CERT")
	}
	t := table(w)
	fmt.Fprintln(t, strings.Join(head, "\t"))
	for _, r := range rows {
		cols := []string{r.mark, r.name, r.status, r.server}
		if anyTLS {
			cols = append(cols, r.tls)
		}
		if anySSH {
			cols = append(cols, r.user)
		}
		if anyJump {
			cols = append(cols, r.jump)
		}
		if anyCA {
			cols = append(cols, r.ca)
		}
		fmt.Fprintln(t, strings.Join(cols, "\t"))
	}
	t.Flush()
	fmt.Fprintln(w, "\n* default node")
}
