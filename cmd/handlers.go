package cmd

import (
	"sort"

	"github.com/gin-gonic/gin"
	"github.com/wujunwei928/parse-video/parser"
	"github.com/wujunwei928/parse-video/utils"
)

var (
	parseVideoShareURL = parser.ParseVideoShareUrlByRegexpContext
	parseVideoID       = parser.ParseVideoIdContext
)

func sendLegacyResponse(c *gin.Context, data *parser.VideoParseInfo, err error) {
	if err != nil {
		msg := parseErrorMessage(err)
		// 旧路由保持 HTTP 200 + code:201 的兼容约定，但停机排空取消时
		// 给出明确的中文失败原因，避免用户只看到笼统的解析失败。
		if v, ok := c.Get(lifecycleContextKey); ok {
			if life, ok := v.(*parseLifecycle); ok && life.drainDeadlineReached() {
				msg = "服务正在停机排空，解析请求未在排空窗口内完成，已取消上游请求，请稍后重试"
			}
		}
		c.JSON(200, gin.H{"code": 201, "msg": msg})
		return
	}
	c.JSON(200, gin.H{"code": 200, "msg": "解析成功", "data": data})
}

// platformNames 平台显示名称映射（按 source 字母序）
var platformNames = map[string]string{
	"acfun":        "AcFun",
	"bilibili":     "哔哩哔哩",
	"cctv":         "央视网",
	"doupai":       "逗拍",
	"douyin":       "抖音",
	"haokan":       "好看视频",
	"huoshan":      "火山",
	"huya":         "虎牙",
	"kuaishou":     "快手",
	"lishipin":     "梨视频",
	"lvzhou":       "绿洲",
	"meipai":       "美拍",
	"pipigaoxiao":  "皮皮搞笑",
	"qqvideo":      "腾讯视频",
	"pipixia":      "皮皮虾",
	"quanmin":      "度小视",
	"quanminkge":   "全民K歌",
	"redbook":      "小红书",
	"sixroom":      "六间房",
	"sohu":         "搜狐视频",
	"twitter":      "X/Twitter",
	"weibo":        "微博",
	"weishi":       "微视",
	"xigua":        "西瓜视频",
	"xinpianchang": "新片场",
	"zuiyou":       "最右",
}

type platformInfo struct {
	Source   string `json:"source"`
	Name     string `json:"name"`
	URLParse bool   `json:"url_parse"`
	IDParse  bool   `json:"id_parse"`
}

func healthHandler(c *gin.Context) {
	c.JSON(200, gin.H{
		"status":    "ok",
		"version":   Version,
		"platforms": len(parser.VideoSourceInfoMapping),
	})
}

func platformsHandler(c *gin.Context) {
	platforms := make([]platformInfo, 0, len(parser.VideoSourceInfoMapping))
	for source := range parser.VideoSourceInfoMapping {
		info := parser.VideoSourceInfoMapping[source]
		name := source
		if n, ok := platformNames[source]; ok {
			name = n
		}
		platforms = append(platforms, platformInfo{
			Source:   source,
			Name:     name,
			URLParse: info.VideoShareUrlParser != nil,
			IDParse:  info.VideoIdParser != nil,
		})
	}
	sort.Slice(platforms, func(i, j int) bool {
		return platforms[i].Source < platforms[j].Source
	})
	sendSuccess(c, platforms)
}

func v1ParseURLHandler(c *gin.Context) {
	rawURL := c.Query("url")
	if rawURL == "" {
		sendError(c, 400, ErrMissingParameter, "url 参数缺失")
		return
	}

	// URL 提取预验证
	extractedURL, err := utils.RegexpMatchUrlFromString(rawURL)
	if err != nil {
		sendError(c, 400, ErrUnsupportedURL, "无法从输入中提取有效链接")
		return
	}

	// 平台域名匹配预验证
	if !matchPlatform(extractedURL) {
		sendError(c, 400, ErrUnsupportedURL, "该链接无法识别对应平台")
		return
	}

	info, err := parseVideoShareURL(c.Request.Context(), rawURL)
	if err != nil {
		sendParseError(c, err)
		return
	}
	sendSuccess(c, info)
}

func v1ParseIDHandler(c *gin.Context) {
	source := c.Param("source")
	videoID := c.Param("video_id")

	info, exists := parser.VideoSourceInfoMapping[source]
	if !exists {
		sendError(c, 400, ErrUnsupportedSource, "未知的平台")
		return
	}
	if info.VideoIdParser == nil {
		sendError(c, 400, ErrIDParseNotSupported, "该平台暂不支持视频 ID 解析")
		return
	}

	parseInfo, err := parseVideoID(c.Request.Context(), source, videoID)
	if err != nil {
		sendParseError(c, err)
		return
	}
	sendSuccess(c, parseInfo)
}

func matchPlatform(rawURL string) bool {
	return parser.IsSupportedShareURL(rawURL)
}

func legacyParseURLHandler(c *gin.Context) {
	rawURL := c.Query("url")
	parseRes, err := parseVideoShareURL(c.Request.Context(), rawURL)
	sendLegacyResponse(c, parseRes, err)
}

func legacyParseIDHandler(c *gin.Context) {
	source := c.Query("source")
	videoID := c.Query("video_id")
	parseRes, err := parseVideoID(c.Request.Context(), source, videoID)
	sendLegacyResponse(c, parseRes, err)
}
