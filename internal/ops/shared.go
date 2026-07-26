package ops

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"time"
	"unicode"

	"github.com/metricst/logexport/models"
)

// Pools below are drawn directly from a real WebLogs export sample
// (fake_data/fake.csv) — they're generic operation/server/product category
// labels, not secrets, so reusing them verbatim keeps generated data
// "similarly shaped" to the real system for slicing and dicing.
var (
	pages = []string{
		"/api/investmentstatement",
		"SaveUserRegistration.SaveUserRegistrationAsync",
		"ReportingOds.InvestmentStatement",
		"User.Login",
		"Unauthorised data access",
		"MaintainClient.SaveGetClient",
		"integrationV2.api.InstructionTracker.GetInstructions",
		"MaintainClient.ValidateDuplicatePassportOrIDAsync",
		"User.RefreshAuth",
		"/api/healthchecks",
		".api.AdviserAum",
		"MaintainBusiness.SaveBusinessAsync",
		"integrationV2.api.healthchecks",
		".api.InvestmentStatement",
		"GenerateInvestmentProposal",
	}

	servers = []string{
		"[V1] - PGIP2TRANWEB1",
		"[V1] - PGIP2TRANWEB3",
		"[Reporting.ODS]  PGIP2TRANWEB1",
		"[Reporting.ODS]  PGIP2TRANWEB3",
		"[V2] PGIP2TRANWEB1",
		"[V2] PGIP2TRANWEB3",
		"[Reporting.Proxy] - PGIP2TRANWEB3",
		"[Reporting.Proxy] - PGIP2TRANWEB1",
		"[Reporting] - PGIP2TRANWEB1",
		"[Reporting] - PGIP2TRANWEB3",
	}

	browserPool = []string{
		"*", "Chrome", "Edge", "Safari", "Chrome150; WinNT",
		"SA1471 Chrome", "SA6405 Chrome", "SA5442 Edge",
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:152.0) Gecko/20100101 Firefox/152.0",
	}

	error4xxPool = []string{
		"You are not allowed to perform this operation.",
		"Failed to authenticate user",
		"A client with the same ID number already exists.",
		"Client already exists. Please enter a unique ID number.",
		"The request was invalid or malformed.",
		"This token is being used in another session.",
	}
	error5xxPool = []string{
		"Object reference not set to an instance of an object.",
		"The operation was canceled.",
		"The request failed with an empty response.",
		"Execution timeout expired.",
		"An unhandled exception occurred while processing the request.",
		"The operation has timed out.",
	}

	journeyPool = []struct {
		name, product string
		maxStep       int
	}{
		{"Quick quote", "Invest Account", 3},
		{"New business", "Living Annuity", 8},
		{"Top up", "Ret Annuity", 3},
		{"Manage account relationships", "", 2},
		{"Manage assets", "Endowment", 4},
		{"Manage Regular Contribution", "Tax Free Sav", 3},
		{"Withdrawal", "Pension Pres", 5},
		{"Edit model portfolio", "", 3},
		{"Maintain adviser fees", "", 2},
		{"Manage Annuity Income", "Retirement Annuity", 4},
	}

	// statusWeights drives the broadened ResponseStatus mix: mostly healthy
	// calls, with a realistic spread of client and server errors so
	// response_status is a useful slicing dimension (status 0 means blank).
	statusWeights = []struct {
		status int
		weight int
	}{
		{0, 5},
		{200, 60}, {201, 5}, {304, 3},
		{400, 4}, {401, 4}, {403, 3}, {404, 3},
		{500, 9}, {502, 2}, {503, 2},
	}
)

// GenerateWebLog returns a synthetic web-log record shaped like a real
// WebLogs export (see fake_data/fake.csv), including IPAddress promoted
// from the RowData JSON it generates.
func GenerateWebLog(rng *rand.Rand, id int64, ts time.Time) models.LogRecord {
	status := pickResponseStatus(rng)
	isProblem := status == nil || *status >= 400

	page := pages[rng.Intn(len(pages))]
	server := servers[rng.Intn(len(servers))]
	browser := pickBrowser(rng)
	userID, createdBy := pickUserID(rng)
	compressed := rng.Intn(300) == 0 // ~0.3%, matches the observed sample proportion

	var errMsg, stackTrace string
	if isProblem && rng.Intn(10) < 9 { // ~90% of problem calls log an error message
		errMsg = pickErrorMessage(rng, status)
		if rng.Intn(10) < 7 { // ~70% of those also carry a stack trace
			stackTrace = genStackTrace(rng, page)
		}
	}

	rowData, ip := genRowData(rng, userID, compressed)
	journeyName, product, step := pickJourney(rng)

	return models.LogRecord{
		WebLogID:          id,
		UserID:            userID,
		WebCallID:         pickWebCallID(rng),
		CorrelationID:     pickCorrelationID(rng),
		Page:              page,
		Browser:           browser,
		ResponseStatus:    status,
		RowData:           rowData,
		ErrorMessage:      errMsg,
		StackTrace:        stackTrace,
		TransferredInd:    rng.Intn(4) == 0,
		TransferFailedInd: false,
		CreatedOn:         ts,
		CreatedBy:         createdBy,
		ServerName:        server,
		SbsResponses:      "",
		CleansedInd:       false,
		JourneyName:       journeyName,
		StepNumber:        step,
		Product:           product,
		CompressedInd:     compressed,
		IPAddress:         ip,
	}
}

func pickResponseStatus(rng *rand.Rand) *int64 {
	total := 0
	for _, sw := range statusWeights {
		total += sw.weight
	}
	n := rng.Intn(total)
	for _, sw := range statusWeights {
		if n < sw.weight {
			if sw.status == 0 {
				return nil
			}
			v := int64(sw.status)
			return &v
		}
		n -= sw.weight
	}
	return nil
}

func pickBrowser(rng *rand.Rand) string {
	if rng.Intn(20) == 0 {
		return ""
	}
	return browserPool[rng.Intn(len(browserPool))]
}

func pickUserID(rng *rand.Rand) (userID, createdBy string) {
	switch {
	case rng.Intn(10) < 3: // 30% blank (unauthenticated)
		return "", ""
	case rng.Intn(10) < 4: // 40% "0" (system/anonymous)
		return "0", "0"
	default: // 30% real-looking id
		id := fmt.Sprintf("1000%05d", rng.Intn(100000))
		return id, id
	}
}

func pickWebCallID(rng *rand.Rand) string {
	if rng.Intn(3) == 0 {
		return ""
	}
	return "0"
}

func pickCorrelationID(rng *rand.Rand) string {
	if rng.Intn(10) == 0 { // ~10% blank, close to the sample's ~7%
		return ""
	}
	return genGUID(rng)
}

func pickErrorMessage(rng *rand.Rand, status *int64) string {
	if status != nil && *status < 500 {
		return error4xxPool[rng.Intn(len(error4xxPool))]
	}
	return error5xxPool[rng.Intn(len(error5xxPool))]
}

func pickJourney(rng *rand.Rand) (name, product string, step int64) {
	switch {
	case rng.Intn(10) < 8: // 80% blank, matches the sample's heavily-blank distribution
		return "", "", 0
	case rng.Intn(10) < 9: // wildcard sentinel, same meaning as elsewhere in this schema
		return "*", "*", 0
	default:
		j := journeyPool[rng.Intn(len(journeyPool))]
		return j.name, j.product, int64(rng.Intn(j.maxStep + 1))
	}
}

// genRowData returns the RowData text and, when it's well-formed JSON, the
// IpAddress value promoted alongside it (see models.LogRecord.IPAddress).
func genRowData(rng *rand.Rand, userID string, compressed bool) (rowData, ip string) {
	if compressed {
		return "COMPRESSED:" + randomBase64(rng, 60), ""
	}
	switch rng.Intn(10) {
	case 0, 1, 2: // 30% wildcard sentinel, as seen throughout this schema
		return "*", ""
	case 3: // 10% empty
		return "", ""
	default: // 60% structured JSON
		// RFC 5737 TEST-NET-3 — reserved for documentation/examples, never a
		// real routable address, so generated data can't collide with or
		// resemble a genuine client IP.
		ipAddr := fmt.Sprintf("203.0.113.%d", rng.Intn(254)+1)
		reqObjBytes, _ := json.Marshal(genRequestObj(rng))
		obj := map[string]string{
			"UserID":     userID,
			"IpAddress":  ipAddr,
			"SbsRequest": "",
			"RequestObj": string(reqObjBytes),
		}
		b, _ := json.Marshal(obj)
		return string(b), ipAddr
	}
}

func genRequestObj(rng *rand.Rand) map[string]any {
	switch rng.Intn(3) {
	case 0:
		return map[string]any{"request": map[string]any{"documentId": rng.Intn(1000), "clientId": 100000000 + rng.Intn(100000)}}
	case 1:
		return map[string]any{"clientId": 100000000 + rng.Intn(100000), "accountNumber": fmt.Sprintf("ACC%06d", rng.Intn(999999))}
	default:
		return map[string]any{"page": rng.Intn(10), "pageSize": 20}
	}
}

// genStackTrace produces a plausible multi-frame .NET-style stack trace
// using an invented namespace derived from page — not any real internal
// source tree — so generated data never leaks real repository paths.
func genStackTrace(rng *rand.Rand, page string) string {
	class := classNameFor(page)
	var b strings.Builder
	fmt.Fprintf(&b, "   at App.Server.Handlers.%sHandler.Execute() in /src/Server/Handlers/%sHandler.cs:line %d\n", class, class, rng.Intn(400)+1)
	fmt.Fprintf(&b, "   at App.Server.Controllers.%sController.Handle(Request request) in /src/Server/Controllers/%sController.cs:line %d\n", class, class, rng.Intn(300)+1)
	b.WriteString("   at lambda_method(Closure , Object , Object[] )\n")
	b.WriteString("   at System.Web.Http.Controllers.ReflectedHttpActionDescriptor.ActionExecutor.<>c__DisplayClass6_0.<GetExecutor>b__2(Object instance, Object[] methodParameters)")
	if rng.Intn(2) == 0 {
		b.WriteString("\n--- End of stack trace from previous location where exception was thrown ---\n")
		b.WriteString("   at System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw()\n")
		b.WriteString("   at System.Runtime.CompilerServices.TaskAwaiter.HandleNonSuccessAndDebuggerNotification(Task task)")
	}
	return b.String()
}

// classNameFor turns a page/operation name into a PascalCase token suitable
// for use in a generated namespace, e.g. "/api/investmentstatement" ->
// "ApiInvestmentstatement".
func classNameFor(page string) string {
	var b strings.Builder
	upperNext := true
	for _, r := range page {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			if upperNext {
				b.WriteRune(unicode.ToUpper(r))
				upperNext = false
			} else {
				b.WriteRune(r)
			}
		default:
			upperNext = true
		}
	}
	if b.Len() == 0 {
		return "Unknown"
	}
	return b.String()
}

func genGUID(rng *rand.Rand) string {
	b := make([]byte, 16)
	rng.Read(b) //nolint:errcheck // math/rand.Rand.Read never errors
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func randomBase64(rng *rand.Rand, n int) string {
	b := make([]byte, n)
	rng.Read(b) //nolint:errcheck // math/rand.Rand.Read never errors
	return base64.StdEncoding.EncodeToString(b)
}
