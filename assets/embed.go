// Package assets embeds the dashboard and the supplied AntKV logo.
package assets

import _ "embed"

//go:embed antkv/AntKV-Light.svg
var Logo []byte

//go:embed dashboard.html
var Dashboard []byte
