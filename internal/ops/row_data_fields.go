package ops

import "encoding/json"

// rowDataJSON mirrors the well-formed JSON shape of RowData. Other shapes
// ("*", "COMPRESSED:...", free text, empty) simply fail to unmarshal, which
// correctly yields an empty IPAddress — there's nothing to promote.
type rowDataJSON struct {
	IpAddress string `json:"IpAddress"`
}

// ExtractRowDataFields returns the fields promoted from RowData at ingest
// time (see models.LogRecord.IPAddress). Used by RunExport and the CSV
// importer, where RowData comes from an external source and isn't
// necessarily well-formed JSON — a parse failure just means there's nothing
// to extract, not an error.
func ExtractRowDataFields(rowData string) (ipAddress string) {
	var parsed rowDataJSON
	if err := json.Unmarshal([]byte(rowData), &parsed); err != nil {
		return ""
	}
	return parsed.IpAddress
}
