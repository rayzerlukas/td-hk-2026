// Package ui holds the trader's page: one HTML document and the style sheet
// and scripts it loads, compiled into the binary so that the engine serves
// its UI from the executable alone.
package ui

import (
	"embed"
	"io/fs"
)

//go:embed index.html assets
var files embed.FS

// Index returns the page.
func Index() []byte {
	page, err := files.ReadFile("index.html")
	if err != nil {
		// The file is compiled in; if it is missing the build is broken.
		panic("ui: embedded index.html: " + err.Error())
	}
	return page
}

// Asset returns the file the page loads under name, e.g. "app.css". ok is
// false when there is no such file.
func Asset(name string) (content []byte, ok bool) {
	if !fs.ValidPath(name) {
		return nil, false
	}
	content, err := files.ReadFile("assets/" + name)
	return content, err == nil
}
