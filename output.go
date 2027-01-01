// printCPU reports the daemon's CPU measurement.

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"

	"github.com/wow-look-at-my/go-jobserver/jobserver"
)

// printCPU reports the daemon's CPU measurement.
func printCPU(cpu jobserver.CPUReport) {
	fmt.Printf("cpus     %d\n", cpu.CPUs)
	fmt.Printf("budget   %.2f\n", cpu.Budget)
	fmt.Printf("measured %.2f\n", cpu.Measured)
	if cpu.HostError != "" {
		fmt.Printf("host     unknown\n")
		fmt.Printf("error    configuration error: the host's CPU load is unknown (%s)\n", cpu.HostError)
		fmt.Printf("         the daemon cannot see work outside its own jobs or how many tasks want a CPU, and can destabilize the system under load\n")
	} else {
		fmt.Printf("host     %.2f\n", cpu.HostBusy)
		fmt.Printf("runnable %d\n", cpu.HostRunnable)
	}
	fmt.Printf("over     %v\n", cpu.OverBudget)
	if cpu.Note != "" {
		fmt.Printf("note     %s\n", cpu.Note)
	}
}

// printStats reports the daemon's counters.
func printStats(st *jobserver.Stats) {
	fmt.Printf("dir      %s\n", st.Dir)
	fmt.Printf("version  %s\n", st.Revision)
	fmt.Printf("pid      %d\n", st.PID)
	fmt.Printf("uptime   %s\n", st.Uptime)
	fmt.Printf("paused   %v\n", st.Paused)
	fmt.Printf("running  %d\n", st.Running)
	fmt.Printf("max_jobs %s\n", fmtCap(st.MaxConcurrent))
	fmt.Printf("total    %d\n", st.Total)
	printCPU(st.CPU)
	for _, c := range st.Controls {
		fmt.Printf("control  %s %s pid %d %s %s\n", c.Job, c.Mechanism, c.PID, c.Outcome, c.Detail)
	}
	for _, sc := range st.Schedules {
		line := fmt.Sprintf("schedule %s every %s added %d skipped %d", sc.Name, sc.Every, sc.Added, sc.Skipped)
		if sc.LastTask != "" {
			line += " last " + sc.LastTask
		}
		if sc.LastError != "" {
			line += " error " + sc.LastError
		}
		fmt.Println(line)
	}
	states := make([]string, 0, len(st.ByState))
	for state := range st.ByState {
		states = append(states, state)
	}
	sortStrings(states)
	for _, state := range states {
		fmt.Printf("%-10s %d\n", state, st.ByState[state])
	}
}

// printLimits reports the scheduler's effective limits, declared defaults and active overrides.
func printLimits(st *jobserver.SchedulerStatus) {
	if st.MaxConcurrentOverride != nil {
		fmt.Printf("max_jobs     %s (default %s, override %s)\n",
			fmtCap(st.MaxConcurrent), fmtCap(st.MaxConcurrentDeclared), fmtCap(*st.MaxConcurrentOverride))
	} else {
		fmt.Printf("max_jobs     %s (default %s)\n", fmtCap(st.MaxConcurrent), fmtCap(st.MaxConcurrentDeclared))
	}
	if st.BudgetOverride != nil {
		fmt.Printf("budget       %s (default %s, override %s)\n",
			fmtFloat(st.Budget), fmtBudgetDeclared(st.BudgetDeclared), fmtBudgetDeclared(*st.BudgetOverride))
	} else {
		fmt.Printf("budget       %s (default %s)\n", fmtFloat(st.Budget), fmtBudgetDeclared(st.BudgetDeclared))
	}
	if st.DefaultCostOverride != nil {
		fmt.Printf("default_cost %s (default %s, override %s)\n",
			fmtFloat(st.DefaultCost), fmtFloat(st.DefaultCostDeclared), fmtFloat(*st.DefaultCostOverride))
	} else {
		fmt.Printf("default_cost %s (default %s)\n", fmtFloat(st.DefaultCost), fmtFloat(st.DefaultCostDeclared))
	}
	for _, grp := range st.Groups {
		if grp.Override != nil {
			fmt.Printf("group %-6s %d (default %d, override %d)\n", grp.Name, grp.Limit, grp.Declared, *grp.Override)
		} else {
			fmt.Printf("group %-6s %d (default %d)\n", grp.Name, grp.Limit, grp.Declared)
		}
	}
}

func fmtCap(n int) string {
	if n <= 0 {
		return "unlimited"
	}
	return strconv.Itoa(n)
}

func fmtFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func fmtBudgetDeclared(v float64) string {
	if v <= 0 {
		return "auto"
	}
	return fmtFloat(v)
}

// printJSON writes a value as indented JSON.
func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

// sortStrings sorts a small slice in place.
func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for k := i; k > 0 && s[k] < s[k-1]; k-- {
			s[k], s[k-1] = s[k-1], s[k]
		}
	}
}
