package ops

import (
	"fmt"
	"math/rand"
	"strings"
	"time"
)

var (
	sharedRegions = []string{"us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"}
	sharedActions = []string{"login", "logout", "create", "update", "delete", "read", "publish", "consume"}
)

func sharedXMLPayload(rng *rand.Rand, id int, service, level string, ts time.Time) string {
	var b strings.Builder

	fmt.Fprintf(&b, `<event id="%d" ts="%s">`, id, ts.Format(time.RFC3339))
	fmt.Fprintf(&b, `<service>%s</service>`, service)
	fmt.Fprintf(&b, `<level>%s</level>`, level)
	fmt.Fprintf(&b, `<action>%s</action>`, sharedActions[rng.Intn(len(sharedActions))])

	switch rng.Intn(4) {
	case 0:
	case 1:
		fmt.Fprintf(&b, `<requestId>req-%08x</requestId>`, rng.Uint32())
		fmt.Fprintf(&b, `<userId>user-%d</userId>`, rng.Intn(100_000))

	case 2:
		fmt.Fprintf(&b, `<requestId>req-%08x</requestId>`, rng.Uint32())
		fmt.Fprintf(&b, `<userId>user-%d</userId>`, rng.Intn(100_000))
		fmt.Fprintf(&b, `<metadata>`)
		fmt.Fprintf(&b, `<region>%s</region>`, sharedRegions[rng.Intn(len(sharedRegions))])
		fmt.Fprintf(&b, `<version>%d.%d.%d</version>`, rng.Intn(5)+1, rng.Intn(10), rng.Intn(100))
		fmt.Fprintf(&b, `<durationMs>%d</durationMs>`, rng.Intn(5000))
		fmt.Fprintf(&b, `</metadata>`)

	case 3:
		fmt.Fprintf(&b, `<requestId>req-%08x</requestId>`, rng.Uint32())
		fmt.Fprintf(&b, `<userId>user-%d</userId>`, rng.Intn(100_000))
		fmt.Fprintf(&b, `<metadata>`)
		fmt.Fprintf(&b, `<region>%s</region>`, sharedRegions[rng.Intn(len(sharedRegions))])
		fmt.Fprintf(&b, `<version>%d.%d.%d</version>`, rng.Intn(5)+1, rng.Intn(10), rng.Intn(100))
		fmt.Fprintf(&b, `<durationMs>%d</durationMs>`, rng.Intn(5000))
		fmt.Fprintf(&b, `<retryCount>%d</retryCount>`, rng.Intn(5))
		fmt.Fprintf(&b, `</metadata>`)
		fmt.Fprintf(&b, `<params>`)
		for j := 0; j < rng.Intn(8)+2; j++ {
			fmt.Fprintf(&b, `<param key="p%d">%08x</param>`, j, rng.Uint32())
		}
		fmt.Fprintf(&b, `</params>`)
	}

	b.WriteString(`</event>`)
	return b.String()
}
