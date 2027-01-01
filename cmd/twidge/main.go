package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"twidge/internal/account"
	"twidge/internal/auth"
	"twidge/internal/config"
	"twidge/internal/mqtt"
	"twidge/internal/web"
)

func main() {
	cfg := config.LoadFromEnv()

	store, err := config.NewStateStore(cfg.DataDir, cfg.SysTopic)
	if err != nil {
		log.Fatalf("[fatal] state store: %v", err)
	}
	if err := store.SeedTwitchAppFromEnv(cfg.ClientID, cfg.ClientSecret); err != nil {
		log.Fatalf("[fatal] seed twitch app: %v", err)
	}

	oauth := auth.NewManager(store.GetTwitchApp, cfg.PublicURL)

	var sup *account.Supervisor
	mq, err := mqtt.NewClient(cfg.MQTTURL, cfg.MQTTUser, cfg.MQTTPass, cfg.SysTopic, func() {
		if sup != nil {
			sup.PublishDocsSnapshot()
			sup.PublishSettingsSnapshot()
			sup.PublishAccountsSnapshot()
			sup.PublishServiceManifest()
		}
	})
	if err != nil {
		log.Fatalf("[fatal] mqtt: %v", err)
	}
	defer mq.Close()

	sup = account.NewSupervisor(cfg, store, oauth, mq)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := sup.Start(ctx); err != nil {
		log.Fatalf("[fatal] supervisor: %v", err)
	}

	srv, err := web.NewServer(cfg, oauth, sup)
	if err != nil {
		log.Fatalf("[fatal] web server: %v", err)
	}

	if err := srv.Start(ctx); err != nil {
		log.Fatalf("[fatal] web server exited: %v", err)
	}
	log.Println("[twidge] shutdown complete")
}
