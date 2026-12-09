package util

import (
	"fmt"
	"log"
	"os/exec"
	"runtime"
)

// OpenBrowser opens the specified URL in the default web browser.
//
// It is best-effort: the GUI server must keep running even if no browser can
// be launched (e.g. headless/automated environments or a platform without a
// registered handler).
func OpenBrowser(url string) {
	var err error

	switch runtime.GOOS {
	case "linux":
		err = exec.Command("xdg-open", url).Start()
	case "windows":
		// The empty quoted argument is the window title for `start`; without
		// it a URL containing spaces or scheme quirks can be misparsed.
		err = exec.Command("cmd", "/c", "start", "", url).Start()
	case "darwin":
		err = exec.Command("open", url).Start()
	default:
		err = fmt.Errorf("unsupported platform")
	}
	if err != nil {
		log.Printf("could not open browser for %s: %v", url, err)
	}
}
