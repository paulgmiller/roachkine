package app

import (
	"fmt"
	"io/ioutil"
	"os"
	"sync"
	"time"

	"github.com/paulgmiller/roachkine/pkg/endpoint"
	"github.com/paulgmiller/roachkine/pkg/metrics"
	"github.com/paulgmiller/roachkine/pkg/signals"
	"github.com/paulgmiller/roachkine/pkg/version"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/writer"
	"github.com/urfave/cli/v2"
)

var (
	config                 endpoint.Config
	metricsConfig          metrics.Config
	metricsIgnoreTLSConfig bool
)

func New() *cli.App {
	app := cli.NewApp()
	app.Name = "roachkine"
	app.Usage = "Kubernetes etcd v3 endpoint backed by CockroachDB"
	app.Version = fmt.Sprintf("%s (%s)", version.Version, version.GitCommit)
	app.Flags = []cli.Flag{
		&cli.StringFlag{
			Name:        "listen-address",
			Usage:       "Address to listen on for connections from etcd clients.",
			Value:       "0.0.0.0:2379",
			Destination: &config.Listener,
			EnvVars:     []string{"KINE_LISTEN_ADDRESS"},
		},
		&cli.StringFlag{
			Name:        "endpoint",
			Usage:       "Required cockroach:// storage endpoint.",
			Destination: &config.Endpoint,
			EnvVars:     []string{"KINE_ENDPOINT"},
		},
		&cli.StringFlag{
			Name:        "ca-file",
			Usage:       "CA cert for DB connection.",
			Destination: &config.BackendTLSConfig.CAFile,
			EnvVars:     []string{"KINE_CA_FILE"},
		},
		&cli.StringFlag{
			Name:        "cert-file",
			Usage:       "Certificate for DB connection.",
			Destination: &config.BackendTLSConfig.CertFile,
			EnvVars:     []string{"KINE_CERT_FILE"},
		},
		&cli.StringFlag{
			Name:        "key-file",
			Usage:       "Key file for DB connection.",
			Destination: &config.BackendTLSConfig.KeyFile,
			EnvVars:     []string{"KINE_KEY_FILE"},
		},
		&cli.BoolFlag{
			Name:        "skip-verify",
			Usage:       "Whether the TLS client should verify the server certificate.",
			Destination: &config.BackendTLSConfig.SkipVerify,
			Value:       false,
			EnvVars:     []string{"KINE_SKIP_VERIFY"},
		},
		&cli.StringFlag{
			Name:        "log-format",
			Usage:       "Log format to use; options are 'plain' or 'json'.",
			Destination: &config.LogFormat,
			Value:       "plain",
			EnvVars:     []string{"KINE_LOG_FORMAT"},
		},
		&cli.StringFlag{
			Name:        "metrics-bind-address",
			Usage:       "The address the metric endpoint binds to. Default :8080, set 0 to disable metrics serving.",
			Destination: &metricsConfig.ServerAddress,
			Value:       ":8080",
			EnvVars:     []string{"KINE_METRICS_BIND_ADDRESS"},
		},
		&cli.StringFlag{
			Name:        "server-cert-file",
			Usage:       "Certificate for etcd connection.",
			Destination: &config.ServerTLSConfig.CertFile,
			EnvVars:     []string{"KINE_SERVER_CERT_FILE"},
		},
		&cli.StringFlag{
			Name:        "server-key-file",
			Usage:       "Key file for etcd connection.",
			Destination: &config.ServerTLSConfig.KeyFile,
			EnvVars:     []string{"KINE_SERVER_KEY_FILE"},
		},
		&cli.StringFlag{
			Name:        "trusted-ca-file",
			Usage:       "CA certificate for verifying client certificates.",
			Destination: &config.ServerTLSConfig.TrustedCAFile,
			EnvVars:     []string{"KINE_TRUSTED_CA_FILE"},
		},
		&cli.IntFlag{
			Name:        "datastore-max-open-connections",
			Usage:       "Maximum number of open connections used by datastore. Zero uses the pgx pool default.",
			Destination: &config.ConnectionPoolConfig.MaxOpen,
			Value:       0,
			EnvVars:     []string{"KINE_DATASTORE_MAX_OPEN_CONNECTIONS"},
		},
		&cli.DurationFlag{
			Name:        "datastore-connection-max-lifetime",
			Usage:       "Maximum amount of time a connection may be reused. If value <= 0, then there is no limit.",
			Destination: &config.ConnectionPoolConfig.MaxLifetime,
			Value:       0,
			EnvVars:     []string{"KINE_DATASTORE_CONNECTION_MAX_LIFETIME"},
		},
		&cli.DurationFlag{
			Name:        "datastore-connection-max-idle-time",
			Usage:       "Maximum amount of time a connection may remain idle before being closed. If value <= 0, then there is no limit.",
			Destination: &config.ConnectionPoolConfig.MaxIdleTime,
			Value:       time.Minute * 2,
			EnvVars:     []string{"KINE_DATASTORE_CONNECTION_MAX_IDLE_TIME"},
		},
		&cli.BoolFlag{
			Name:        "metrics-enable-profiling",
			Usage:       "Enable net/http/pprof handlers on the metrics bind address. Default is false.",
			Destination: &metricsConfig.EnableProfiling,
			EnvVars:     []string{"KINE_METRICS_ENABLE_PROFILING"},
		},
		&cli.BoolFlag{
			Name:        "metrics-ignore-tls-config",
			Usage:       "Ignore TLS config for metrics server. Default is false.",
			Destination: &metricsIgnoreTLSConfig,
			Value:       false,
			EnvVars:     []string{"KINE_METRICS_IGNORE_TLS_CONFIG"},
		},
		&cli.DurationFlag{
			Name:        "watch-progress-notify-interval",
			Usage:       "Interval between periodic watch progress notifications. Default is 5s to ensure support for watch progress notifications.",
			Destination: &config.NotifyInterval,
			Value:       time.Second * 5,
			EnvVars:     []string{"KINE_WATCH_PROGRESS_NOTIFY_INTERVAL"},
		},
		&cli.StringFlag{
			Name:        "emulated-etcd-version",
			Usage:       "The emulated etcd version to return on a call to the status endpoint. Defaults to 3.6.11, in order to indicate support for watch progress notifications.",
			Destination: &config.EmulatedETCDVersion,
			Value:       "3.6.11",
			EnvVars:     []string{"KINE_EMULATED_ETCD_VERSION"},
		},
		&cli.BoolFlag{
			Name:    "debug",
			Usage:   "Enable debug logging to stdout.",
			EnvVars: []string{"KINE_DEBUG"},
		},
	}
	app.Action = run
	return app
}

func run(c *cli.Context) (rerr error) {
	if c.Args().Len() != 0 {
		return fmt.Errorf("%s does not accept positional arguments, only flags", c.App.Name)
	}

	if config.LogFormat == "plain" {
		logrus.SetFormatter(&logrus.TextFormatter{
			ForceColors:     true,
			FullTimestamp:   true,
			TimestampFormat: time.RFC3339Nano,
		})
	} else if config.LogFormat == "json" {
		logrus.SetFormatter(&logrus.JSONFormatter{
			// To align with https://cloud.google.com/logging/docs/structured-logging
			TimestampFormat: time.RFC3339Nano,
			FieldMap: logrus.FieldMap{
				logrus.FieldKeyLevel: "severity",
				logrus.FieldKeyMsg:   "message",
			},
		})
	} else {
		return fmt.Errorf("invalid log format: %s", config.LogFormat)
	}

	// send info/error/warning to stderr
	logrus.SetOutput(ioutil.Discard)
	logrus.AddHook(&writer.Hook{Writer: os.Stderr, LogLevels: []logrus.Level{logrus.PanicLevel, logrus.FatalLevel, logrus.ErrorLevel, logrus.WarnLevel, logrus.InfoLevel}})

	if c.Bool("debug") {
		// send debug/trace to stdout
		logrus.SetLevel(logrus.TraceLevel)
		logrus.AddHook(&writer.Hook{Writer: os.Stdout, LogLevels: []logrus.Level{logrus.DebugLevel, logrus.TraceLevel}})
	}

	ctx := signals.SetupSignalContext()

	if !metricsIgnoreTLSConfig {
		metricsConfig.ServerTLSConfig = config.ServerTLSConfig
	}
	config.MetricsRegisterer = metrics.Registry
	metrics.RegisterCoreCollectors()

	config.WaitGroup = &sync.WaitGroup{}
	_, err := endpoint.Listen(ctx, config)
	if err != nil {
		return err
	}

	go metrics.Serve(ctx, metricsConfig)

	// Wait for WaitGroup to finish before exiting, and capture error from
	// context if it is not already set.
	defer func() {
		config.WaitGroup.Wait()
		if rerr == nil {
			rerr = ctx.Err()
		}
	}()

	return nil
}

// Config returns the endpoint config provided by parsing the provided CLI flags.
func Config(args []string) endpoint.Config {
	a := New()
	a.Action = func(*cli.Context) error { return nil }
	a.Run(append([]string{"roachkine"}, args...))
	return config
}
