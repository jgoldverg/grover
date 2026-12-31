package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jgoldverg/grover/internal/client"
	"github.com/jgoldverg/grover/internal/orchestrate"
	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/routes"
)

func routeCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "route",
		Short: "Define named paths between nodes",
		Long: `A route is a named, two-way path between two nodes, optionally through relays.
Each transfer chooses its direction and protocol. Routes are stored on the
default node.

Transfers open what they need on first use and reuse it afterwards. Use
"route prepare" to do that ahead of time, e.g. before timed runs.`,
	}
	cmd.AddCommand(routePut(a), routeList(a), routeStatus(a), routePrepare(a), routeClose(a), routeDelete(a))
	return cmd
}

func routePut(a *app) *cobra.Command {
	var between, via []string
	var dialer string
	cmd := &cobra.Command{
		Use:   "put <name>",
		Short: "Create or replace a route",
		Example: `  grover route put uc-tacc          --between uc,tacc
  grover route put uc-tacc-via-dall --between uc,tacc --via dall
  grover route put uc-edu           --between uc,edu --dialer edu   # edu can only dial out`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ends := splitList(between)
			if len(ends) != 2 {
				return errorf("--between needs exactly two nodes, e.g. --between uc,tacc")
			}
			r := &pb.Route{Name: args[0]}
			// Store addresses, not profile names, so the route works from any CLI.
			var err error
			if r.A, err = a.pool.Addr(ends[0]); err != nil {
				return err
			}
			if r.B, err = a.pool.Addr(ends[1]); err != nil {
				return err
			}
			if dialer != "" {
				if r.Dialer, err = a.pool.Addr(dialer); err != nil {
					return err
				}
			}
			for _, hop := range splitList(via) {
				addr, err := a.pool.Addr(hop)
				if err != nil {
					return err
				}
				r.Via = append(r.Via, addr)
			}
			// The route lives on every node it names.
			var saved *pb.Route
			var invalid error
			var mu sync.Mutex
			if failed := a.onNodes(cmd.Context(), routeNodes(r), func(ctx context.Context, c *client.Conn) error {
				got, err := c.Routes.PutRoute(ctx, r)
				mu.Lock()
				defer mu.Unlock()
				if status.Code(err) == codes.InvalidArgument {
					invalid = err
				}
				if got != nil {
					saved = got
				}
				return err
			}); len(failed) > 0 {
				if invalid != nil {
					return errorf("route %s: %s", r.Name, status.Convert(invalid).Message())
				}
				return errorf("route %s not saved on %s; every node it names must be up", r.Name, strings.Join(failed, ", "))
			}
			if a.jsonOut {
				return printProto(cmd.OutOrStdout(), saved)
			}
			a.printRoutes(cmd.OutOrStdout(), []*pb.Route{saved})
			return nil
		},
	}
	cmd.Flags().StringSliceVar(&between, "between", nil, "the two ends, e.g. uc,tacc")
	cmd.Flags().StringSliceVar(&via, "via", nil, "relays, in order from the first end to the second")
	cmd.Flags().StringVar(&dialer, "dialer", "", "the end that must open connections, e.g. behind NAT (default: the sender)")
	return cmd
}

func routeList(a *app) *cobra.Command {
	return &cobra.Command{
		Use: "list", Aliases: []string{"ls"}, Short: "List routes", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			list, err := a.routes(cmd.Context())
			if err != nil {
				return err
			}
			if a.jsonOut {
				return printProto(cmd.OutOrStdout(), &pb.RouteList{Routes: list})
			}
			a.printRoutesOpen(cmd.OutOrStdout(), list, a.openSessions(cmd.Context(), list))
			return nil
		},
	}
}

func routeDelete(a *app) *cobra.Command {
	return &cobra.Command{
		Use: "delete <name>", Short: "Delete a route (close it first; open sessions are not touched)", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			// Delete it from every node that holds a copy, wherever it came from.
			var mu sync.Mutex
			deleted := 0
			failed := a.onNodes(cmd.Context(), a.allNodes(), func(ctx context.Context, c *client.Conn) error {
				_, err := c.Routes.DeleteRoute(ctx, &pb.RouteRef{Name: args[0]})
				if status.Code(err) == codes.NotFound {
					return nil
				}
				if err == nil {
					mu.Lock()
					deleted++
					mu.Unlock()
				}
				return err
			})
			if deleted == 0 && len(failed) == 0 {
				return errorf("no node has a route %q", args[0])
			}
			fmt.Fprintf(cmd.OutOrStdout(), "deleted route %s from %d node(s)\n", args[0], deleted)
			if len(failed) > 0 {
				return errorf("could not reach %s; delete it there once it is up", strings.Join(failed, ", "))
			}
			return nil
		},
	}
}

func routePrepare(a *app) *cobra.Command {
	var from string
	var protocols []string
	var connections uint32
	var punch bool
	cmd := &cobra.Command{
		Use:   "prepare <route>",
		Short: "Open a route ahead of time (both directions unless --from is given)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			r, err := a.route(ctx, args[0])
			if err != nil {
				return err
			}
			directions := [][2]string{{r.A, r.B}, {r.B, r.A}}
			if from != "" {
				addr, err := a.pool.Addr(from)
				if err != nil {
					return err
				}
				switch addr {
				case r.A:
					directions = directions[:1]
				case r.B:
					directions = directions[1:]
				default:
					return errorf("%s is not an end of route %s (%s)", from, r.Name, a.path(r))
				}
			}
			var sessions []*pb.RouteSession
			for _, name := range splitList(protocols) {
				protocol, err := routes.ParseProtocol(name)
				if err != nil {
					return err
				}
				for _, d := range directions {
					spec, err := orchestrate.RouteSpec(r, d[0], d[1], protocol)
					if err != nil {
						return err
					}
					spec.Connections, spec.Punch = connections, punch
					s, err := orchestrate.Acquire(ctx, a.pool, spec)
					if err != nil {
						return err
					}
					sessions = append(sessions, s)
				}
			}
			if a.jsonOut {
				return printProto(cmd.OutOrStdout(), &pb.SessionList{Sessions: sessions})
			}
			a.printSessions(cmd.OutOrStdout(), sessions)
			return nil
		},
	}
	cmd.Flags().StringVar(&from, "from", "", "only the direction sending from this node")
	cmd.Flags().StringSliceVar(&protocols, "protocol", []string{"tcp"}, "tcp, udp, or tcp,udp")
	cmd.Flags().Uint32Var(&connections, "connections", 0, "connections kept open when the receiver dials (default 16)")
	cmd.Flags().BoolVar(&punch, "punch", false, "open UDP paths with NAT traversal even if a direct address works (needs --protocol udp, no relays)")
	return cmd
}

func routeClose(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "close <route>",
		Short: "Close everything a route has open and idle",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, w := cmd.Context(), cmd.OutOrStdout()
			r, err := a.route(ctx, args[0])
			if err != nil {
				return err
			}
			sessions, err := a.sessions(ctx, r)
			if err != nil {
				return err
			}
			closed := 0
			var errs []error
			for _, s := range sessions {
				if s.GetActiveJobId() != "" {
					fmt.Fprintf(w, "still running: %s %s (job %s)\n", a.direction(s), protoName(s.Protocol), s.ActiveJobId)
					continue
				}
				if err := orchestrate.Close(ctx, a.pool, s.SourceControl, s.SessionId); err != nil {
					errs = append(errs, fmt.Errorf("%s: %w", s.SessionId, err))
					continue
				}
				closed++
			}
			fmt.Fprintf(w, "closed %d sessions of route %s\n", closed, r.Name)
			return errors.Join(errs...)
		},
	}
}

func routeStatus(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "status [route]",
		Short: "Show what is open on a route (all routes if none is named)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, w := cmd.Context(), cmd.OutOrStdout()
			var list []*pb.Route
			if len(args) == 1 {
				r, err := a.route(ctx, args[0])
				if err != nil {
					return err
				}
				list = []*pb.Route{r}
			} else {
				var err error
				if list, err = a.routes(ctx); err != nil {
					return err
				}
			}
			var all []*pb.RouteSession
			for i, r := range list {
				sessions, ends := a.routeHealth(ctx, r)
				all = append(all, sessions...)
				if a.jsonOut {
					continue
				}
				if i > 0 {
					fmt.Fprintln(w)
				}
				fmt.Fprintf(w, "%s: %s   %s\n", r.Name, a.path(r), ends)
				a.printSessions(w, sessions)
				if len(args) == 1 {
					a.printDetail(ctx, w, sessions)
				}
			}
			if a.jsonOut {
				return printProto(w, &pb.SessionList{Sessions: all})
			}
			return nil
		},
	}
}

// route loads a route from the default node.
// Routes live on the nodes they name (ends and relays), so the CLI asks the
// nodes: every profile, or the default node when there are no profiles.

// routeNodes is every node a route names, once each: its ends, then its relays.
func routeNodes(r *pb.Route) []string {
	var out []string
	for _, n := range append([]string{r.A, r.B}, r.Via...) {
		if !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	return out
}

// route finds a route by name. It returns as soon as any node has it, so a
// slow or dead profile does not hold up every transfer.
func (a *app) route(ctx context.Context, name string) (*pb.Route, error) {
	ctx, cancel := context.WithTimeout(ctx, nodeCheckTimeout)
	defer cancel()
	nodes := a.allNodes()
	found := make(chan *pb.Route, len(nodes))
	var wg sync.WaitGroup
	for _, node := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := a.conn(ctx, node)
			if err != nil {
				return
			}
			if r, err := c.Routes.GetRoute(ctx, &pb.RouteRef{Name: name}); err == nil {
				found <- r
			}
		}()
	}
	go func() { wg.Wait(); close(found) }()
	if r, ok := <-found; ok {
		return r, nil
	}
	return nil, errorf("no node that is up has a route %q (see: grover route list)", name)
}

// routes asks every node for the routes it holds and merges them by name;
// the most recently updated definition wins. Nodes that do not answer are
// skipped: a route through a dead node cannot be used anyway.
func (a *app) routes(ctx context.Context) ([]*pb.Route, error) {
	ctx, cancel := context.WithTimeout(ctx, nodeCheckTimeout)
	defer cancel()
	nodes := a.allNodes()
	lists := make([][]*pb.Route, len(nodes))
	errs := make([]error, len(nodes))
	var wg sync.WaitGroup
	for i, node := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := a.conn(ctx, node)
			if err != nil {
				errs[i] = err
				return
			}
			list, err := c.Routes.ListRoutes(ctx, &pb.Empty{})
			lists[i], errs[i] = list.GetRoutes(), err
		}()
	}
	wg.Wait()
	merged := map[string]*pb.Route{}
	answered := false
	for i, list := range lists {
		if errs[i] != nil {
			continue
		}
		answered = true
		for _, r := range list {
			if have := merged[r.Name]; have == nil || r.UpdatedAtUnixNano > have.UpdatedAtUnixNano {
				merged[r.Name] = r
			}
		}
	}
	if !answered && len(errs) > 0 {
		return nil, errs[0]
	}
	out := make([]*pb.Route, 0, len(merged))
	for _, r := range merged {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// onNodes runs fn on each node in parallel and returns the nodes it failed
// on, with why.
func (a *app) onNodes(ctx context.Context, nodes []string, fn func(context.Context, *client.Conn) error) []string {
	ctx, cancel := context.WithTimeout(ctx, nodeCheckTimeout)
	defer cancel()
	failed := make([]string, len(nodes))
	var wg sync.WaitGroup
	for i, node := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := a.conn(ctx, node)
			if err == nil {
				err = fn(ctx, c)
			}
			if err != nil {
				failed[i] = fmt.Sprintf("%s (%s)", a.cfg.NameOf(node), shortError(err))
			}
		}()
	}
	wg.Wait()
	var out []string
	for _, f := range failed {
		if f != "" {
			out = append(out, f)
		}
	}
	return out
}

// routeHealth checks a route's nodes (ends and relays) in parallel and lists
// the sessions open on the ends that answer. It never fails: a down node is
// reported in the summary instead.
func (a *app) routeHealth(ctx context.Context, r *pb.Route) ([]*pb.RouteSession, string) {
	nodes := append([]string{r.A, r.B}, r.Via...)
	checks := a.checkNodes(ctx, nodes)
	var down []string
	for _, c := range checks {
		if c.err != nil {
			down = append(down, fmt.Sprintf("%s down (%s)", a.cfg.NameOf(c.name), shortError(c.err)))
		}
	}
	var sessions []*pb.RouteSession
	for _, c := range checks[:2] { // sessions live on the sending end
		if c.err != nil {
			continue
		}
		conn, err := a.conn(ctx, c.name)
		if err != nil {
			continue
		}
		list, err := conn.Sessions.ListSessions(ctx, &pb.ListSessionsRequest{RouteId: r.Name})
		if err != nil {
			down = append(down, fmt.Sprintf("%s: %s", a.cfg.NameOf(c.name), shortError(err)))
			continue
		}
		sessions = append(sessions, list.GetSessions()...)
	}
	if len(down) == 0 {
		return sessions, "all nodes up"
	}
	return sessions, strings.Join(down, "; ")
}

// sessions lists a route's sessions in both directions. Each lives on the node
// that sends.
func (a *app) sessions(ctx context.Context, r *pb.Route) ([]*pb.RouteSession, error) {
	var out []*pb.RouteSession
	for _, end := range []string{r.A, r.B} {
		c, err := a.conn(ctx, end)
		if err != nil {
			return nil, err
		}
		list, err := c.Sessions.ListSessions(ctx, &pb.ListSessionsRequest{RouteId: r.Name})
		if err != nil {
			return nil, err
		}
		out = append(out, list.GetSessions()...)
	}
	return out, nil
}

// onRoute resolves a transfer over a route: the sending node and the path.
func (a *app) onRoute(ctx context.Context, name string, srcs []location, dst location, protocol string) (*client.Conn, orchestrate.Spec, error) {
	var spec orchestrate.Spec
	p, err := routes.ParseProtocol(protocol)
	if err != nil {
		return nil, spec, err
	}
	r, err := a.route(ctx, name)
	if err != nil {
		return nil, spec, err
	}
	src, dstAddr, err := a.ends(ctx, srcs, dst)
	if err != nil {
		return nil, spec, err
	}
	if (src.Node.Addr != r.A || dstAddr != r.B) && (src.Node.Addr != r.B || dstAddr != r.A) {
		return nil, spec, errorf("route %s is %s, but this transfer is %s -> %s", r.Name, a.path(r), a.cfg.NameOf(src.Node.Addr), a.cfg.NameOf(dstAddr))
	}
	spec, err = orchestrate.RouteSpec(r, src.Node.Addr, dstAddr, p)
	return src, spec, err
}

// ends resolves transfer locations to the sending node and receiving address.
func (a *app) ends(ctx context.Context, srcs []location, dst location) (*client.Conn, string, error) {
	for _, s := range srcs[1:] {
		if s.Node != srcs[0].Node {
			return nil, "", errorf("all sources must be on one node (got %q and %q)", srcs[0].Node, s.Node)
		}
	}
	dstAddr, err := a.pool.Addr(dst.Node)
	if err != nil {
		return nil, "", err
	}
	src, err := a.conn(ctx, srcs[0].Node)
	return src, dstAddr, err
}

// path renders a route as its nodes, e.g. "uc <-> dall <-> tacc".
func (a *app) path(r *pb.Route) string {
	names := []string{a.cfg.NameOf(r.A)}
	for _, hop := range r.Via {
		names = append(names, a.cfg.NameOf(hop))
	}
	return strings.Join(append(names, a.cfg.NameOf(r.B)), " <-> ")
}

func (a *app) direction(s *pb.RouteSession) string {
	return a.cfg.NameOf(s.SourceControl) + " -> " + a.cfg.NameOf(s.DestinationControl)
}

// openSessions asks each route end once, in parallel, for every session it
// has open, and groups them by route. Sessions live on the sending end.
func (a *app) openSessions(ctx context.Context, rs []*pb.Route) map[string][]*pb.RouteSession {
	var ends []string
	for _, r := range rs {
		for _, n := range []string{r.A, r.B} {
			if !slices.Contains(ends, n) {
				ends = append(ends, n)
			}
		}
	}
	var mu sync.Mutex
	out := map[string][]*pb.RouteSession{}
	a.onNodes(ctx, ends, func(ctx context.Context, c *client.Conn) error {
		list, err := c.Sessions.ListSessions(ctx, &pb.ListSessionsRequest{})
		mu.Lock()
		defer mu.Unlock()
		for _, s := range list.GetSessions() {
			out[s.RouteId] = append(out[s.RouteId], s)
		}
		return err
	})
	return out
}

// openSummary says what a route has open, per protocol: how its sessions
// reach the other end, and in which directions, e.g. "udp punched both ways".
func (a *app) openSummary(r *pb.Route, sessions []*pb.RouteSession) string {
	if len(sessions) == 0 {
		return "nothing open"
	}
	type key struct{ proto, kind string }
	dirs := map[key][]string{}
	var failed []string
	var keys []key
	for _, s := range sessions {
		k := key{protoName(s.Protocol), a.pathKind(s)}
		if _, seen := dirs[k]; !seen {
			keys = append(keys, k)
		}
		dirs[k] = append(dirs[k], a.direction(s))
		if s.State == pb.RuntimeState_RUNTIME_STATE_FAILED {
			failed = append(failed, fmt.Sprintf("%s %s failed", protoName(s.Protocol), a.direction(s)))
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		return keys[i].proto < keys[j].proto || (keys[i].proto == keys[j].proto && keys[i].kind < keys[j].kind)
	})
	var parts []string
	for _, k := range keys {
		d := slices.Compact(slices.Sorted(slices.Values(dirs[k])))
		way := strings.Join(d, ", ") + " only"
		forward := a.cfg.NameOf(r.A) + " -> " + a.cfg.NameOf(r.B)
		backward := a.cfg.NameOf(r.B) + " -> " + a.cfg.NameOf(r.A)
		if slices.Contains(d, forward) && slices.Contains(d, backward) {
			way = "both ways"
		}
		parts = append(parts, fmt.Sprintf("%s %s %s", k.proto, k.kind, way))
	}
	if len(failed) > 0 {
		parts = append(parts, "("+strings.Join(failed, ", ")+")")
	}
	return strings.Join(parts, "; ")
}

// printRoutesOpen lists routes with what each has open.
func (a *app) printRoutesOpen(w io.Writer, rs []*pb.Route, open map[string][]*pb.RouteSession) {
	if len(rs) == 0 {
		a.printRoutes(w, rs)
		return
	}
	t := table(w)
	fmt.Fprintln(t, "ROUTE\tPATH\tDIALER\tOPEN")
	for _, r := range rs {
		dialer := "sender"
		if r.Dialer != "" {
			dialer = a.cfg.NameOf(r.Dialer)
		}
		fmt.Fprintf(t, "%s\t%s\t%s\t%s\n", r.Name, a.path(r), dialer, a.openSummary(r, open[r.Name]))
	}
	t.Flush()
}

func (a *app) printRoutes(w io.Writer, rs []*pb.Route) {
	if len(rs) == 0 {
		fmt.Fprintln(w, "no routes; add one with: grover route put <name> --between <node>,<node>")
		return
	}
	t := table(w)
	fmt.Fprintln(t, "ROUTE\tPATH\tDIALER")
	for _, r := range rs {
		dialer := "sender"
		if r.Dialer != "" {
			dialer = a.cfg.NameOf(r.Dialer)
		}
		fmt.Fprintf(t, "%s\t%s\t%s\n", r.Name, a.path(r), dialer)
	}
	t.Flush()
}

func (a *app) printSessions(w io.Writer, sessions []*pb.RouteSession) {
	if len(sessions) == 0 {
		fmt.Fprintln(w, "  nothing open (the first transfer opens it)")
		return
	}
	t := table(w)
	for _, s := range sessions {
		job := ""
		if s.ActiveJobId != "" {
			job = "job " + s.ActiveJobId
		}
		fmt.Fprintf(t, "  %s\t%s\t%s\t%s\t%s\t%s\n", a.direction(s), protoName(s.Protocol), stateName(s.State),
			a.pathKind(s), dataPath(s), job)
		if s.GetError() != "" {
			fmt.Fprintf(t, "  \t\t\t%s\n", s.GetError())
		}
	}
	t.Flush()
}

// pathKind is how the session reaches the other end.
func (a *app) pathKind(s *pb.RouteSession) string {
	switch {
	case s.GetConnectFrom() == pb.ConnectionOrigin_CONNECTION_ORIGIN_DESTINATION && len(s.GetHops()) > 0:
		return relayPath(s, a.cfg.NameOf) + " (receiver dials)"
	case s.GetConnectFrom() == pb.ConnectionOrigin_CONNECTION_ORIGIN_DESTINATION:
		return "receiver dials"
	case s.GetSource().GetEndpointId() != "":
		return "punched"
	case len(s.GetHops()) > 0:
		return relayPath(s, a.cfg.NameOf)
	}
	return "direct"
}

// relayPath names a session's relays and says when the destination checked
// in with the last one (it could not be reached first). name maps a control
// address to a profile name; nil keeps addresses.
func relayPath(s *pb.RouteSession, name func(string) string) string {
	var relays []string
	checkedIn := false
	for _, hop := range s.GetHops() {
		n := hop.GetControl()
		if name != nil {
			n = name(n)
		}
		relays = append(relays, n)
		checkedIn = checkedIn || hop.GetMethod() == "check-in"
	}
	out := "via " + strings.Join(relays, ", ")
	if checkedIn {
		out += " (destination checked in)"
	}
	return out
}

// dataPath is the addresses data crosses: where the source sends, then each
// relay's onward address. A destination-origin session shows where the
// receiver dials.
func dataPath(s *pb.RouteSession) string {
	if s.ConnectFrom == pb.ConnectionOrigin_CONNECTION_ORIGIN_DESTINATION {
		return "receiver dials " + endpointLabel(s.GetDestination().GetData())
	}
	path := []string{endpointLabel(s.GetData())}
	for _, hop := range s.GetHops() {
		if hop.GetMethod() == "check-in" { // no address to dial: the receiver checked in
			path = append(path, "destination (checked in)")
			continue
		}
		path = append(path, endpointLabel(hop.Egress))
	}
	return "via " + strings.Join(path, " -> ")
}

// printDetail shows the data addresses, relay counters, and running job of
// each session.
func (a *app) printDetail(ctx context.Context, w io.Writer, sessions []*pb.RouteSession) {
	for _, s := range sessions {
		fmt.Fprintf(w, "\n%s %s (%s)\n", a.direction(s), protoName(s.Protocol), s.SessionId)
		if s.ConnectFrom == pb.ConnectionOrigin_CONNECTION_ORIGIN_DESTINATION {
			fmt.Fprintf(w, "  receiver dials %s\n", endpointLabel(s.GetDestination().GetData()))
		} else {
			fmt.Fprintf(w, "  sends to %s\n", endpointLabel(s.GetData()))
		}
		for _, hop := range s.GetHops() {
			line := "unreachable"
			if rc, err := a.conn(ctx, hop.Control); err == nil {
				if fw, err := rc.Relays.GetForward(ctx, &pb.ForwardRef{ForwardId: hop.ForwardId}); err == nil {
					st := fw.GetStats()
					line = fmt.Sprintf("in %s, out %s, %d connections, %d errors", formatBytes(st.GetBytesIn()),
						formatBytes(st.GetBytesOut()), st.GetActiveConnections(), st.GetErrors())
				} else {
					line = err.Error()
				}
			}
			fmt.Fprintf(w, "  %s forwards %s -> %s: %s\n", a.cfg.NameOf(hop.Control), endpointLabel(hop.Ingress), endpointLabel(hop.Egress), line)
		}
		if id := s.GetActiveJobId(); id != "" {
			if src, err := a.conn(ctx, s.SourceControl); err == nil {
				if j, err := src.Transfers.GetJob(ctx, &pb.GetJobRequest{JobId: id}); err == nil {
					fmt.Fprintf(w, "  job %s: %s\n", id, progressLine(j))
				}
			}
		}
	}
}

func splitList(values []string) []string {
	var out []string
	for _, v := range values {
		for _, p := range strings.Split(v, ",") {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
	}
	return out
}
