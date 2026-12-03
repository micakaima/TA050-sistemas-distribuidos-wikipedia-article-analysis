package config

import (
	"log/slog"
	"os"
)

// SetupLogging aplica el nivel de log de LOG_LEVEL (debug, info, warn o error).
func SetupLogging() {
	level := slog.LevelInfo
	if value := os.Getenv("LOG_LEVEL"); value != "" {
		var parsed slog.Level
		if err := parsed.UnmarshalText([]byte(value)); err != nil {
			slog.Warn("Invalid LOG_LEVEL, using info", "value", value)
		} else {
			level = parsed
		}
	}

	handler := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey && a.Value.Kind() == slog.KindTime {
				t := a.Value.Time()
				a.Value = slog.StringValue(t.Format("15:04:05.000"))
			}
			return a
		},
	})

	slog.SetDefault(slog.New(handler))
}
