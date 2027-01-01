// limits reads or updates the daemon's runtime scheduler limit overrides.

package main

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
	"github.com/wow-look-at-my/go-containers/set"
	"github.com/wow-look-at-my/go-jobserver/jobserver"
)

func init() { register(newLimitsCmd) }

func newLimitsCmd(g *globals) *cobra.Command {
	var (
		jobs        int
		budget      float64
		cost        float64
		groups      []string
		clearJobs   bool
		clearBudget bool
		clearCost   bool
		clearGroups []string
		reset       bool
		asJSON      bool
	)
	cmd := &cobra.Command{
		Use:     "limits",
		Aliases: []string{"config"},
		Short:   "Show or update runtime scheduler limits",
		Long: `Show or update runtime scheduler limits (max jobs, CPU budget, default cost and group limits).

Startup flags set the declared defaults. Runtime overrides persist across
restarts until cleared or reset back to those defaults.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			var u jobserver.LimitsUpdate
			hasUpdate := false
			// The flags of this command hide the global ones of the same name, before or after the command name.
			if cmd.Flags().Changed("jobs") {
				u.MaxConcurrent = new(jobs)
				hasUpdate = true
			}
			if cmd.Flags().Changed("budget") {
				u.Budget = new(budget)
				hasUpdate = true
			}
			if cmd.Flags().Changed("cost") {
				u.DefaultCost = new(cost)
				hasUpdate = true
			}
			if clearJobs {
				u.ClearMaxConcurrent = true
				hasUpdate = true
			}
			if clearBudget {
				u.ClearBudget = true
				hasUpdate = true
			}
			if clearCost {
				u.ClearDefaultCost = true
				hasUpdate = true
			}
			if reset {
				u.Reset = true
				hasUpdate = true
			}
			for _, entry := range groups {
				name, val, ok := strings.Cut(entry, "=")
				if !ok || name == "" {
					return fmt.Errorf("--group %q is not name=N", entry)
				}
				n, err := strconv.Atoi(val)
				if err != nil {
					return fmt.Errorf("--group %q: %w", entry, err)
				}
				if u.Groups == nil {
					u.Groups = map[string]*int{}
				}
				u.Groups[name] = new(n)
				hasUpdate = true
			}
			for _, name := range clearGroups {
				if name == "" {
					return errors.New("--clear-group needs a group name")
				}
				if u.Groups != nil && u.Groups[name] != nil {
					return fmt.Errorf("cannot both set and clear group %q", name)
				}
				if u.Groups == nil {
					u.Groups = map[string]*int{}
				}
				u.Groups[name] = nil
				hasUpdate = true
			}

			req := jobserver.Request{Op: jobserver.OpLimits}
			if hasUpdate {
				req.Limits = &u
			}
			resp, err := do(g, req)
			if err != nil {
				return err
			}
			if resp.Scheduler == nil {
				return errors.New("the daemon returned no scheduler status")
			}
			warnUndeclaredGroups(resp.Scheduler, u.Groups)
			if asJSON {
				return printJSON(resp.Scheduler)
			}
			printLimits(resp.Scheduler)
			return nil
		},
	}
	f := cmd.Flags()
	f.IntVarP(&jobs, "jobs", "j", 0, "override max concurrent jobs (0 for unlimited)")
	f.Float64Var(&budget, "budget", 0, "override CPU budget (0 for one per CPU)")
	f.Float64Var(&cost, "cost", 0, "override default job CPU cost")
	f.Var((*listFlag)(&groups), "group", "override a group's limit as name=N (repeatable)")
	f.BoolVar(&clearJobs, "clear-jobs", false, "clear the max concurrent jobs override")
	f.BoolVar(&clearBudget, "clear-budget", false, "clear the CPU budget override")
	f.BoolVar(&clearCost, "clear-cost", false, "clear the default job CPU cost override")
	f.Var((*listFlag)(&clearGroups), "clear-group", "clear a group's limit override (repeatable)")
	f.BoolVar(&reset, "reset", false, "clear all runtime limit overrides back to startup defaults")
	f.BoolVar(&asJSON, "json", false, "print the raw API answer")
	return cmd
}

// warnUndeclaredGroups names each override that was set for a group the scheduler does not declare.
// The scheduler keeps such an override, and the status does not list it.
func warnUndeclaredGroups(st *jobserver.SchedulerStatus, asked map[string]*int) {
	declared := set.New[string]()
	for _, grp := range st.Groups {
		declared.Add(grp.Name)
	}
	names := make([]string, 0, len(asked))
	for name, limit := range asked {
		if limit != nil && !declared.Contains(name) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		fmt.Fprintf(os.Stderr, "group %s is not declared: its override of %d applies when the group is declared\n", name, *asked[name])
	}
}
