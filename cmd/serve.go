package cmd

import (
	"errors"
	"net/http"
	"os"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/spf13/cobra"
)

var serveCmd = &cobra.Command{
	Use:   "serve",
	Short: "启动 HTTP 解析服务",
	RunE:  runServe,
}

// runServe 是 Cobra 入口：读取命令行参数与环境变量，装配 serveConfig 后
// 交给 serve 完成路由装配、信号等待与停机排空。
func runServe(cmd *cobra.Command, args []string) error {
	port, _ := cmd.Flags().GetString("port")
	username := os.Getenv("PARSE_VIDEO_USERNAME")
	password := os.Getenv("PARSE_VIDEO_PASSWORD")
	if (username == "") != (password == "") {
		return errors.New("PARSE_VIDEO_USERNAME 和 PARSE_VIDEO_PASSWORD 必须同时设置或同时留空")
	}

	cfg := serveConfig{
		Addr:                  ":" + port,
		RateLimitRPM:          getEnvInt("RATE_LIMIT_RPM", 60),
		RateLimitBurst:        getEnvInt("RATE_LIMIT_BURST", 1),
		MaxConcurrencyPerIP:   getEnvInt("PARSE_MAX_CONCURRENCY_PER_IP", defaultMaxParseConcurrencyPerIP),
		ConcurrencyRetryAfter: defaultConcurrencyRetryAfter,
		DrainWindow:           drainWindowFromEnv(),
		CORSOrigins:           getEnvDefault("CORS_ORIGINS", "*"),
		Username:              username,
		Password:              password,
	}
	return serve(cfg)
}

// registerStaticRoutes 挂载静态资源路由；staticFS 为空时安全跳过。
func registerStaticRoutes(r *gin.Engine) {
	if staticFS == nil {
		return
	}
	r.StaticFS("/static", http.FS(staticFS))
}

func getEnvDefault(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	v := os.Getenv(key)
	if v == "" {
		return defaultVal
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return defaultVal
	}
	return n
}

func init() {
	rootCmd.AddCommand(serveCmd)
}
