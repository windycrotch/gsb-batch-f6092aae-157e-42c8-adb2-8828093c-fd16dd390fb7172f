package checks

import (
	"bufio"
	"fmt"
	"net"

	"github.com/robert-kisteleki/netiscope/util"
	"strings"
	"time"
)

const expectedReply = "Netiscope\n"

// CheckPortFiltering checks if outgoing connections to various ports are allowed or not
type PortFilteringCheck struct {
	netiscopeCheckBase
}

// Start executes the port filtering check
func (check *PortFilteringCheck) start() {
	check.netiscopeCheckBase.start()

	targets := util.GetTargetsToPortCheck()
	timeoutMS := util.GetPortFilteringTimeout()
	for _, target := range targets {
		if check.IsStopping() {
			return
		}
		for _, af := range [2]string{"4", "6"} {
			if check.IsStopping() {
				return
			}
			if (af == "4" && !util.SkipIPv4()) || (af == "6" && !util.SkipIPv6()) {
				check.checkPortTarget(target, af, timeoutMS)
			}
		}
	}

	check.netiscopeCheckBase.finish()
}

// checkPortTarget performs the dial/greet/read/verify sequence for one
// target/address-family combination. The connection is always closed, including
// on error paths, so repeated runs cannot leak sockets.
func (check *PortFilteringCheck) checkPortTarget(target []string, af string, timeoutMS int) {
	check.log(
		LogLevelDetail,
		"PORT_FILTER_IPV"+af+"_DIAL",
		fmt.Sprintf("Connecting to %s:%s on IPv"+af+" %s", target[0], target[1], target[2]),
	)

	// try to connect
	conn, err := net.DialTimeout(
		strings.ToLower(target[2])+af, // {ud,tcp}{4,6}
		target[0]+":"+target[1],       // host:port
		time.Duration(timeoutMS)*time.Millisecond,
	)
	if err != nil {
		check.log(
			LogLevelError,
			"PORT_FILTER_IPV"+af+"_DIAL_ERROR",
			fmt.Sprintf("Error connecting to %s:%s on IPv"+af+" %s: %v", target[0], target[1], target[2], err),
		)
		return
	}
	defer conn.Close()

	// connection succesful
	check.log(
		LogLevelInfo,
		"PORT_FILTER_IPV"+af+"_CONN_OK",
		fmt.Sprintf("Connection to %s:%s (%v) was successful on IPv"+af+" %s",
			target[0],
			target[1],
			conn.RemoteAddr().String(),
			target[2],
		),
	)

	// write & read. The configured timeout is in milliseconds (see
	// netiscope.ini); apply the same bound to the read deadline so a
	// non-responding peer cannot pin the check goroutine for hours.
	conn.SetDeadline(time.Now().Add(time.Duration(timeoutMS) * time.Millisecond))
	fmt.Fprintf(conn, "Netiscope v%s\n", version)
	reply, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		check.log(
			LogLevelError,
			"PORT_FILTER_IPV"+af+"_READ_ERROR",
			fmt.Sprintf("Error reading from %s:%s on IPv"+af+" %s: %v", target[0], target[1], target[2], err),
		)
		return
	}

	// reply check, if enabled
	if util.CheckPortFilteringResponse() {
		if reply == expectedReply {
			check.log(
				LogLevelInfo,
				"PORT_FILTER_IPV"+af+"_RESPONSE_GOOD",
				fmt.Sprintf("Got the expected reply from %s:%s on IPv"+af+" %s", target[0], target[1], target[2]),
			)
		} else {
			check.log(
				LogLevelError,
				"PORT_FILTER_IPV"+af+"_RESPONSE_WRONG",
				fmt.Sprintf("Got unexpected reply from %s:%s on IPv"+af+" %+q",
					target[0],
					target[1],
					target[2],
					reply,
				),
			)
		}
	}
}
