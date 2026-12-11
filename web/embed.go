// Package web embeds the demo dashboard.
package web

import "embed"

// FS holds the dashboard's static files.
//
//go:embed index.html app.js style.css favicon.svg
var FS embed.FS
