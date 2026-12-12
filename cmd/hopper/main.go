package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"hash/maphash"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"
	"uuid"

	"github.com/neelalala/hopper/internal/batcher"
	"github.com/neelalala/hopper/internal/cache/ttl"
	"github.com/neelalala/hopper/internal/clickhouse"
	"github.com/neelalala/hopper/internal/config"
	"github.com/neelalala/hopper/internal/pipeline"
	"github.com/neelalala/hopper/internal/pipeline/processors"
	"github.com/neelalala/hopper/internal/transport/http/server"
)

func main() {
	configFlag := flag.String("config", "", "Path to YAML configuration. By default used only environment variables")
	flag.Parse()

	cfg, err := config.Parse(*configFlag)
	if err != nil {
		slog.Error("parse config", slog.String("error", err.Error()))
		return
	}

	log := mustMakeLogger(cfg.Logger)

	if err := run(cfg, log); err != nil {
		log.Error("running app", slog.String("error", err.Error()))
	}
}

func run(cfg config.Config, log *slog.Logger) error {
	log.Debug(fmt.Sprintf("config: %+v", cfg))

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, syscall.SIGINT, syscall.SIGTERM)

	evRepo, err := clickhouse.NewEventRepository(
		cfg.Clickhouse.Address,
		cfg.Clickhouse.Database,
		cfg.Clickhouse.Username,
		cfg.Clickhouse.Password,
		log,
	)
	if err != nil {
		return fmt.Errorf("create event repository: %w", err)
	}
	defer func() {
		if err := evRepo.Close(); err != nil {
			log.Warn("close event repository", slog.String("error", err.Error()))
		}
	}()

	batcherOpts := makeBatcherOptions(cfg.Batcher)
	batcherOpts = append(batcherOpts, batcher.WithLogger(log.With(slog.String("service", "batcher"))))
	b := batcher.New(evRepo, batcherOpts...)
	go b.Start()

	procs, startProcs, stopProcs, err := makeProcessors(cfg.Pipeline.Processors)
	if err != nil {
		return fmt.Errorf("make pipeline processors: %w", err)
	}
	startProcs()

	p := pipeline.New(procs, b.Add, pipeline.WithLogger(log.With(slog.String("service", "pipeline"))), pipeline.WithWorkerCount(4))
	go p.Start()

	s := server.New(cfg.HTTPServer.Address, p, log.With(slog.String("service", "http server")))
	go func() {
		if err := s.Start(); err != nil {
			log.Error("run http server", slog.String("error", err.Error()))
		}
	}()

	<-signalChan

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var shutdownErr error
	if err := s.Shutdown(ctx); err != nil {
		shutdownErr = errors.Join(fmt.Errorf("shutdown http server: %w", err))
	}

	if err := p.Shutdown(ctx); err != nil {
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("shutdown pipeline: %w", err))
	}

	stopProcs()
	if err := b.Shutdown(ctx); err != nil {
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("shutdown batcher: %w", err))
	}

	return shutdownErr
}

func mustMakeLogger(cfg config.LoggerConfig) *slog.Logger {
	var level slog.Level
	switch cfg.Level {
	case "DEBUG":
		level = slog.LevelDebug
	case "INFO":
		level = slog.LevelInfo
	case "WARN":
		level = slog.LevelWarn
	case "ERROR":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := slog.HandlerOptions{
		AddSource: cfg.AddSource,
		Level:     level,
	}
	handler := slog.NewJSONHandler(os.Stdout, &opts)
	return slog.New(handler)
}

func makeBatcherOptions(cfg config.BatcherConfig) []batcher.Option {
	var opts []batcher.Option
	if cfg.BatchSize != 0 {
		opts = append(opts, batcher.WithBatchSize(cfg.BatchSize))
	}
	if cfg.EventsBufferSize != 0 {
		opts = append(opts, batcher.WithEventsChanBufferSize(cfg.EventsBufferSize))
	}
	if cfg.FlushChannelSize != 0 {
		opts = append(opts, batcher.WithFlushChanBufferSize(cfg.FlushChannelSize))
	}
	if cfg.WorkerCount != 0 {
		opts = append(opts, batcher.WithWorkerCount(cfg.WorkerCount))
	}
	if cfg.SendTickerDuration != 0 {
		opts = append(opts, batcher.WithSendTickerDuration(cfg.SendTickerDuration))
	}
	if cfg.WorkerTimeout != 0 {
		opts = append(opts, batcher.WithWorkerTimeout(cfg.WorkerTimeout))
	}

	return opts
}

func makeProcessors(cfgs []config.ProcessorConfig) (
	res []pipeline.Processor,
	start func(),
	stop func(),
	err error,
) {
	var starts, stops []func()

	factory := processors.NewFactory()

	processors.Register[processors.ValidateConfig](factory, "validate", func(cfg processors.ValidateConfig) (processors.Processor, error) {
		return processors.NewValidate(cfg)
	})
	processors.Register[processors.UserAgentConfig](factory, "user_agent", func(cfg processors.UserAgentConfig) (processors.Processor, error) {
		return processors.NewUserAgent(cfg)
	})
	processors.Register[TTLCacheConfig](factory, "deduplicate", func(cfg TTLCacheConfig) (processors.Processor, error) {
		seed := maphash.MakeSeed()
		hash := func(key uuid.UUID) uint64 {
			return maphash.Comparable(seed, key)
		}
		c, err := ttl.NewTTLCache(
			hash,
			ttl.WithEntryTTL[uuid.UUID, struct{}](cfg.TTL),
			ttl.WithJanitorInterval[uuid.UUID, struct{}](cfg.JanitorInterval),
			ttl.WithShardsCount[uuid.UUID, struct{}](cfg.ShardsCount),
		)
		if err != nil {
			return nil, fmt.Errorf("create ttl cache for deduplicate processor: %w", err)
		}

		starts = append(starts, c.Start)
		stops = append(stops, c.Stop)
		p := processors.NewDeduplicate(c)
		return p, nil
	})

	procs, err := factory.Build(cfgs)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("create processors: %w", err)
	}

	res = make([]pipeline.Processor, 0, len(procs))
	for _, p := range procs {
		res = append(res, p)
	}

	start = func() {
		for _, fn := range starts {
			fn()
		}
	}
	stop = func() {
		for i := len(stops) - 1; i >= 0; i-- {
			stops[i]()
		}
	}
	return res, start, stop, nil
}

type TTLCacheConfig struct {
	TTL             time.Duration `yaml:"ttl"`
	ShardsCount     int           `yaml:"shards_count"`
	JanitorInterval time.Duration `yaml:"janitor_interval"`
}
