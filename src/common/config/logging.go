package config

import (
	"log/slog"
	"os"
)

// SetupLogging aplica el nivel de log de LOG_LEVEL (debug, info, warn o error). Sin la variable,
// o con un valor inválido, queda en Info: un error de tipeo no debe impedir que el nodo levante.
func SetupLogging() {
	value := os.Getenv("LOG_LEVEL")
	if value == "" {
		return
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(value)); err != nil {
		slog.Warn("Invalid LOG_LEVEL, using info", "value", value)
		return
	}
	slog.SetLogLoggerLevel(level)
}
