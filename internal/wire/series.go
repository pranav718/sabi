package wire

type TimeSeries struct {
	Matched     int      `json:"matched"`
	StartNS     int64    `json:"start_ns,string"`
	BucketNS    int64    `json:"bucket_ns,string"`
	BucketCount int      `json:"bucket_count"`
	Aggregate   string   `json:"aggregate"`
	Field       string   `json:"field,omitempty"`
	GroupBy     string   `json:"group_by,omitempty"`
	Truncated   bool     `json:"truncated,omitempty"`
	Series      []Series `json:"series"`
}

type Series struct {
	Group  string  `json:"group"`
	Points []Point `json:"points"`
}

type Point struct {
	Count int `json:"count"`
	Value any `json:"value"`
}
