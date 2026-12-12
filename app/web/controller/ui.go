package controller

import (
	"net/http"
	"path"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/app/web/ui"
	"github.com/rayzerlukas/td-hk-2026/pkg/httpx"
)

// assetTypes are the content types of the page's assets by file extension.
// They are spelled out because the standard library's table can be changed
// by the mime files of the machine the engine runs on.
var assetTypes = map[string]string{
	".css": "text/css; charset=utf-8",
	".js":  "text/javascript; charset=utf-8",
	".svg": "image/svg+xml",
}

// serveUI writes an embedded file. The browser may keep it but has to ask
// whether it is still current, so a deploy shows up on the next load.
func serveUI(c *gin.Context, contentType string, content []byte) {
	c.Header("Cache-Control", "no-cache")
	c.Data(http.StatusOK, contentType, content)
}

func (ctl *Controller) index(c *gin.Context) {
	serveUI(c, "text/html; charset=utf-8", ui.Index())
}

func (ctl *Controller) asset(c *gin.Context) {
	name := c.Param("file")
	content, found := ui.Asset(name)
	contentType, known := assetTypes[path.Ext(name)]
	if !found || !known {
		httpx.Error(c, http.StatusNotFound, "no such endpoint: "+c.Request.Method+" "+c.Request.URL.Path)
		return
	}
	serveUI(c, contentType, content)
}
