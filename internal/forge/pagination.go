package forge

import (
	"net/http"
	"strings"
)

// Only inspect link relations. A repository name can itself contain "next".
func hasNext(header http.Header) bool {
	for _, link := range strings.Split(strings.Join(header.Values("Link"), ","), ",") {
		_, params, _ := strings.Cut(link, ">")
		for _, param := range strings.Split(params, ";") {
			key, value, _ := strings.Cut(param, "=")
			if strings.EqualFold(strings.TrimSpace(key), "rel") {
				for _, rel := range strings.Fields(strings.Trim(strings.TrimSpace(value), `"`)) {
					if strings.EqualFold(rel, "next") {
						return true
					}
				}
			}
		}
	}
	return false
}
