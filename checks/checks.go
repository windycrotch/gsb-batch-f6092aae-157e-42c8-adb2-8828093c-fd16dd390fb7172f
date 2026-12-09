package checks

import (
	"fmt"
	"github.com/robert-kisteleki/netiscope/util"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

func init() {
	AllResults = make(chan ResultItem)
}

type NetiscopeCheck interface {
	configure()
	start()
	stop()
	log(level LogLevelType, mnemonic string, details string)
	finish()
	getNameAsMnemonic() string
}

type netiscopeCheckBase struct {
	name     string
	stopping atomic.Bool
	running  atomic.Bool
}

func (check *netiscopeCheckBase) configure() {
	check.log(
		LogLevelDetail,
		check.getNameAsMnemonic()+"_CONFIGURE",
		"Configuring check",
	)
}

func (check *netiscopeCheckBase) start() {
	check.log(
		LogLevelInfo,
		check.getNameAsMnemonic()+"_START",
		"Starting check",
	)
	check.running.Store(true)
}

func (check *netiscopeCheckBase) stop() {
	if check.running.Load() {
		check.log(
			LogLevelInfo,
			check.getNameAsMnemonic()+"_STOP",
			"Trying to stop the check",
		)
		check.stopping.Store(true)
	}
}

// IsStopping reports whether this check should wind down. It observes both the
// per-check cooperative flag set by stop() and the stop signal of the run
// that currently owns the process, closing the race between run creation and
// check registration.
func (check *netiscopeCheckBase) IsStopping() bool {
	if check.stopping.Load() {
		return true
	}
	if r := DefaultManager.Current(); r != nil {
		select {
		case <-r.StopCh():
			return true
		default:
		}
	}
	return false
}

func (check *netiscopeCheckBase) log(
	level LogLevelType,
	mnemonic string,
	details string,
) {
	publishFinding(NewFinding(check.name, level, mnemonic, details))
}

func (check *netiscopeCheckBase) finish() {
	check.log(
		LogLevelInfo,
		check.getNameAsMnemonic()+"_FINISH",
		"Finished",
	)
	check.running.Store(false)
}

func (check *netiscopeCheckBase) getNameAsMnemonic() string {
	return strings.ToUpper(check.name)
}

// what checks are available (names accepted by initializeCheckByName)
var knownChecks []string = []string{
	"network_interfaces",
	"dns_local_resolvers",
	"dns_open_resolvers",
	"dns_root_servers",
	"port_filtering",
	"doh_providers",
	"ssh_host_keys",
	"path_mtu_http",
}

// activeChecks are the check instances of the currently executing
// ExecuteChecks call. The mutex protects the slice against the Stop handler
// reading it while the run goroutine publishes/clears it.
var (
	checksMu     sync.Mutex
	activeChecks []NetiscopeCheck
)

// registerActiveChecks publishes the live check list for Stop signaling.
func registerActiveChecks(checks []NetiscopeCheck) {
	checksMu.Lock()
	activeChecks = checks
	checksMu.Unlock()
}

// clearActiveChecks removes the published list.
func clearActiveChecks() {
	checksMu.Lock()
	activeChecks = nil
	checksMu.Unlock()
}

// stopActiveChecks signals every currently registered check to stop.
func stopActiveChecks() {
	checksMu.Lock()
	list := make([]NetiscopeCheck, len(activeChecks))
	copy(list, activeChecks)
	checksMu.Unlock()

	for _, check := range list {
		check.stop()
	}
}

// ExecuteChecks runs all the defined checks
func ExecuteChecks(checksToDo []string) {
	if len(checksToDo) == 0 {
		AdminCheck.log(LogLevelWarning, "NO_CHECKS", "No checks defined")
		return
	}

	var wg sync.WaitGroup
	liveChecks := make([]NetiscopeCheck, 0, len(checksToDo))
	for i := range checksToDo {
		checkName := checksToDo[i]
		check, found := initializeCheckByName(checkName)
		if found {
			check.configure()
			liveChecks = append(liveChecks, check)
		} else {
			AdminCheck.log(LogLevelAdmin, "NO_SUCH_CHECK", fmt.Sprintf("No such check: %s", checksToDo[i]))
		}
	}

	// Publish before spawning so a concurrent Stop can always reach the checks.
	registerActiveChecks(liveChecks)
	defer clearActiveChecks()

	for _, check := range liveChecks {
		wg.Add(1)
		go func(check NetiscopeCheck) {
			defer wg.Done()
			// A panicking check must not take down the whole panel process:
			// record it and let the WaitGroup/run lifecycle converge.
			defer func() {
				if rec := recover(); rec != nil {
					AdminCheck.log(LogLevelError, "CHECK_PANIC",
						fmt.Sprintf("check %s panicked: %v", check.getNameAsMnemonic(), rec))
				}
			}()
			check.start()
		}(check)
	}
	wg.Wait()
}

func PrintResults() {
	jsonFormat := util.UseJSONFormat()
	levelCounter := make([]int, 7)
	for data := range AllResults {
		PrintResultItem(data, jsonFormat)
		levelCounter[data.Level]++
	}

	summary := fmt.Sprintf(
		"DETAIL=%d,INFO=%d,WARNING=%d,ERROR=%d",
		levelCounter[LogLevelDetail],
		levelCounter[LogLevelInfo],
		levelCounter[LogLevelWarning],
		levelCounter[LogLevelError],
	)
	PrintResultItem(NewFinding("admin", LogLevelAdmin, "SUMMARY", summary), jsonFormat)
}

func initializeCheckByName(name string) (NetiscopeCheck, bool) {
	// Construct the embedded base inline so the atomic state is never copied
	// after use (vet's copylocks check).
	var check NetiscopeCheck
	switch name {
	case "network_interfaces":
		check = &NetworkInterfacesCheck{netiscopeCheckBase: netiscopeCheckBase{name: name}}
	case "dns_local_resolvers":
		check = &DNSLocalResolversCheck{netiscopeCheckBase: netiscopeCheckBase{name: name}}
	case "dns_open_resolvers":
		check = &DNSOpenResolverCheck{netiscopeCheckBase: netiscopeCheckBase{name: name}}
	case "dns_root_servers":
		check = &DNSRootServersCheck{netiscopeCheckBase: netiscopeCheckBase{name: name}}
	case "port_filtering":
		check = &PortFilteringCheck{netiscopeCheckBase: netiscopeCheckBase{name: name}}
	case "doh_providers":
		check = &DNSOverHTTPSProvidersCheck{netiscopeCheckBase: netiscopeCheckBase{name: name}}
	case "ssh_host_keys":
		check = &SSHHostKeysCheck{netiscopeCheckBase: netiscopeCheckBase{name: name}}
	case "path_mtu_http":
		check = &PathMTUHTTPCheck{netiscopeCheckBase: netiscopeCheckBase{name: name}}
	default:
		return nil, false
	}
	return check, true
}

// version is the build version supplied by the entry point and used in a few
// check payloads (e.g. the port-filtering protocol greeting).
var version string

func Start(ver string) {
	version = ver
	AdminCheck.log(LogLevelAdmin, "START", fmt.Sprintf("Started (version %s, %s)", version, runtime.Version()))
}

func Finish(closeChannel bool) {
	AdminCheck.log(LogLevelAdmin, "FINISH", "Finished")
	if closeChannel {
		close(AllResults)
	}
}

// Stop requests cooperative termination of the active checks. In the GUI it
// also commits the active run's emission gate so no late findings from the
// stopped round reach subscribers. It is safe to call when nothing is running.
func Stop() {
	if r := DefaultManager.Current(); r != nil {
		r.RequestStop()
	}
	stopActiveChecks()
}

// CheckIPForNetwork makes log entries about an IP being in a network's CIDR list
func CheckIPForNetwork(
	check *netiscopeCheckBase,
	ip string,
	network string,
	checkCDN bool,
	logExtra string,
) {
	contains, err := util.IsIPInNetworkCIDRBlock(ip, network)
	switch {
	case err != nil:
		check.log(
			LogLevelError,
			"NETWORK_CIDR_CONFIG_ERROR",
			fmt.Sprintf("CIDR block list is unknown for %s (IP: %v)", network, ip),
		)
	case contains:
		check.log(
			LogLevelInfo,
			"NETWORK_CIDR_OK",
			fmt.Sprintf("The IP %s is in the CIDR block list for %s%s", ip, network, logExtra),
		)
	case !contains && !checkCDN:
		check.log(
			LogLevelError,
			"NETWORK_CIDR_NOT_OK",
			fmt.Sprintf("The IP %s is not in the CIDR block list for %s%s", ip, network, logExtra),
		)
	case !contains && checkCDN:
		// second try: check if it's hosted on a known CDN
		cdn, err := util.IsIpInCDNCIDRBlock(ip)
		switch {
		case err != nil:
			check.log(
				LogLevelError,
				"NETWORK_CIDR_UNKNOWN_CDN",
				err.Error(),
			)
		case cdn == "":
			check.log(
				LogLevelError,
				"NETWORK_CIDR_NOT_OK",
				fmt.Sprintf("The IP %s is not in the CIDR block list for %s%s", ip, network, logExtra),
			)
		default:
			check.log(
				LogLevelWarning,
				"NETWORK_CIDR_IN_CDN",
				fmt.Sprintf("The IP %s is in not in the the CIDR block list for %s but it is in the CDN %s%s", ip, network, cdn, logExtra),
			)
		}
	}
}
