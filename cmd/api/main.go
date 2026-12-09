package main

import (
	"blaze/internal/api"
	"net/http"
	"os"

	"github.com/rs/zerolog/log"
)

func main() {
	router := api.InitService()

	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
	}
	addr := "0.0.0.0:" + port

	log.Info().Msgf("Server started at http://localhost:%s", port)
	err := http.ListenAndServe(addr, router)
	if err != nil {
		log.Fatal().Msgf("Could not start http server: %v\n", err)
	}

}
