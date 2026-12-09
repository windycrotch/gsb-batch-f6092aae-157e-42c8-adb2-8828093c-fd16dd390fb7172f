package rules

// Re-exported rule vocabulary. Values match internal/models constants; kept
// local so the rules package has no dependency on the GORM model layer.
const (
	ModeBlacklist = "blacklist"
	ModeWhitelist = "whitelist"

	TypeName  = "name"
	TypeImage = "image"
	TypeID    = "id"
	TypeLabel = "label"

	MatchTypeInclude = "include"
	MatchTypeExclude = "exclude"
)
