// reflow — CLI for Reflow, reliable data backfills, migrations, recovery.
//
// CLI-first; machine-readable JSON output; meaningful exit codes; secrets are
// references (never printed); confirmation for expensive/destructive actions;
// useful in CI and scripts. Talks to a Reflow API server.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/HalxDocs/reflow/internal/api"
	"github.com/HalxDocs/reflow/internal/connectors"
	"github.com/HalxDocs/reflow/internal/jobs"
)

var version = "dev"

// ExitError carries a process exit code.
type ExitError struct {
	Code int
	Err  error
}

func (e *ExitError) Error() string { return e.Err.Error() }

func main() {
	if err := newRootCmd().Execute(); err != nil {
		var ee *ExitError
		code := 1
		if errors.As(err, &ee) {
			code = ee.Code
			err = ee.Err
		}
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(code)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func newRootCmd() *cobra.Command {
	var output string
	var apiURL, token, actor, projectID string
	var timeout time.Duration

	root := &cobra.Command{
		Use:           "reflow",
		Short:         "Reflow — reliable data backfills, migrations and recovery",
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       version,
	}
	root.PersistentFlags().StringVar(&output, "output", envOr("REFLOW_OUTPUT", "text"), "output format: text|json")
	root.PersistentFlags().StringVar(&apiURL, "api-url", envOr("REFLOW_API_URL", "http://localhost:8080"), "Reflow API base URL")
	root.PersistentFlags().StringVar(&token, "token", envOr("REFLOW_API_TOKEN", ""), "API bearer token (or REFLOW_API_TOKEN)")
	root.PersistentFlags().StringVar(&actor, "actor", envOr("REFLOW_ACTOR", "cli"), "actor recorded in audit events")
	root.PersistentFlags().StringVar(&projectID, "project", envOr("REFLOW_PROJECT_ID", "default"), "project id")
	root.PersistentFlags().DurationVar(&timeout, "timeout", 30*time.Second, "request timeout")

	client := func() *api.Client {
		return api.NewClient(apiURL, token, actor, projectID, timeout)
	}
	ctx := func(cmd *cobra.Command) context.Context { return cmd.Context() }

	emit := func(v any, human string) error {
		if output == "json" {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(v)
		}
		if human != "" {
			fmt.Println(human)
		}
		return nil
	}
	emitRaw := func(v any) error { return emit(v, renderText(v)) }

	// --- init --------------------------------------------------------------------
	initCmd := &cobra.Command{
		Use:   "init [directory]",
		Short: "Initialize a local Reflow workspace (.reflow + .env.example); optionally run migrations",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dir := "."
			if len(args) == 1 {
				dir = args[0]
			}
			migrate, _ := cmd.Flags().GetBool("migrate")
			if err := os.MkdirAll(dir+"/.reflow", 0o755); err != nil {
				return err
			}
			writeIfMissing(dir+"/.reflow/config.yaml", `# Reflow local workspace
project_id: default
api_url: http://localhost:8080
# Secrets are references (env://VAR, file:///path); never inline secrets.
`)
			writeIfMissing(dir+"/.env.example", `# Required
DATABASE_URL=postgres://postgres:postgres@localhost:5432/reflow?sslmode=disable
REFLOW_TEMPORAL_HOST_PORT=localhost:7233
REFLOW_TEMPORAL_NAMESPACE=default
REFLOW_TEMPORAL_TASK_QUEUE=reflow
REFLOW_API_ADDR=:8080
REFLOW_API_TOKEN=            # required in production
REFLOW_ACTOR=local-dev
REFLOW_PROJECT_ID=default

# Connection secrets (referenced from connections as env://NAME, not read here)
SOURCE_DB_DSN=
SNOWFLAKE_PASSWORD=
SNOWFLAKE_ACCOUNT=
SNOWFLAKE_USER=
`)
			if migrate {
				if err := runMigrations(ctx(cmd)); err != nil {
					return err
				}
			}
			return emit(map[string]any{"initialized": dir, "migrated": migrate}, "initialized "+dir)
		},
	}
	initCmd.Flags().Bool("migrate", false, "apply PostgreSQL migrations using DATABASE_URL / REFLOW_DATABASE_URL")

	// --- connections -----------------------------------------------------------------
	connCmd := &cobra.Command{Use: "connection", Aliases: []string{"connections"}, Short: "Manage connections (secret references only; never plaintext secrets)"}

	connAdd := &cobra.Command{
		Use:   "add KIND",
		Short: "Add a connection: reflow connection add postgres --name source-db",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			kind := args[0]
			name, _ := cmd.Flags().GetString("name")
			if name == "" {
				return usageErr("--name is required")
			}
			secretRef, _ := cmd.Flags().GetString("secret-ref")
			cfg := map[string]any{}
			switch kind {
			case "postgres":
				if v, _ := cmd.Flags().GetString("mode"); v != "" {
					cfg["mode"] = v
				}
				if v, _ := cmd.Flags().GetString("host"); v != "" {
					cfg["host"] = v
				}
				if v, _ := cmd.Flags().GetInt("port"); v != 0 {
					cfg["port"] = v
				}
				if v, _ := cmd.Flags().GetString("user"); v != "" {
					cfg["user"] = v
				}
				if v, _ := cmd.Flags().GetString("database"); v != "" {
					cfg["database"] = v
				}
				if v, _ := cmd.Flags().GetString("schema"); v != "" {
					cfg["schema"] = v
				}
				if v, _ := cmd.Flags().GetString("sslmode"); v != "" {
					cfg["sslmode"] = v
				}
			case "snowflake":
				if v, _ := cmd.Flags().GetString("account"); v != "" {
					cfg["account"] = v
				}
				if v, _ := cmd.Flags().GetString("user"); v != "" {
					cfg["user"] = v
				}
				if v, _ := cmd.Flags().GetString("role"); v != "" {
					cfg["role"] = v
				}
				if v, _ := cmd.Flags().GetString("warehouse"); v != "" {
					cfg["warehouse"] = v
				}
				if v, _ := cmd.Flags().GetString("database"); v != "" {
					cfg["database"] = v
				}
				if v, _ := cmd.Flags().GetString("schema"); v != "" {
					cfg["schema"] = v
				}
			case "memory":
			default:
				return usageErr("kind must be postgres|snowflake (memory for tests)")
			}

			body := api.CreateConnectionRequest{Name: name, Kind: kind, SecretRef: secretRef, Config: cfg, ProjectID: projectID}
			var created map[string]any
			if err := client().Do(ctx(cmd), "POST", "/v1/connections", body, &created); err != nil {
				return err
			}
			return emit(created, "connection added: "+name)
		},
	}
	connAdd.Flags().String("name", "", "connection name (required)")
	connAdd.Flags().String("secret-ref", "", "secret reference: env://VAR, file:///path, vault://... (never plaintext)")
	// postgres
	connAdd.Flags().String("mode", "", "dsn (secret_ref->full DSN) | fields (secret_ref->password)")
	connAdd.Flags().String("host", "", "postgres host (mode=fields)")
	connAdd.Flags().Int("port", 0, "postgres port (mode=fields)")
	connAdd.Flags().String("user", "", "database user")
	connAdd.Flags().String("database", "", "database name")
	connAdd.Flags().String("schema", "", "schema name")
	connAdd.Flags().String("sslmode", "", "postgres sslmode")
	// snowflake
	connAdd.Flags().String("account", "", "snowflake account identifier")
	connAdd.Flags().String("role", "", "snowflake role")
	connAdd.Flags().String("warehouse", "", "snowflake warehouse")

	connList := &cobra.Command{
		Use:   "list",
		Short: "List connections (no secrets)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			var resp map[string]any
			if err := client().Do(ctx(cmd), "GET", api.WithQuery("/v1/connections", map[string]string{"project_id": projectID}), nil, &resp); err != nil {
				return err
			}
			return emitRaw(resp)
		},
	}
	connCmd.AddCommand(connAdd, connList)

	// --- jobs --------------------------------------------------------------------
	jobCmd := &cobra.Command{Use: "job", Aliases: []string{"jobs"}, Short: "Manage + run backfill jobs"}

	jobCreate := &cobra.Command{
		Use:   "create NAME",
		Short: "Create a backfill job",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			f := cmd.Flags()
			srcConn, _ := f.GetString("source-connection")
			dstConn, _ := f.GetString("destination-connection")
			if srcConn == "" || dstConn == "" {
				return usageErr("--source-connection and --destination-connection are required")
			}
			sourceTable, _ := f.GetString("source-table")
			if sourceTable == "" {
				return usageErr("--source-table is required")
			}
			destTable, _ := f.GetString("destination-table")
			if destTable == "" {
				destTable = sourceTable
			}
			keyColumn, _ := f.GetString("key-column")
			keyType, _ := f.GetString("key-type")
			columns, _ := f.GetStringSlice("columns")
			sourceSchema, _ := f.GetString("source-schema")
			destSchema, _ := f.GetString("destination-schema")
			destDatabase, _ := f.GetString("destination-database")
			mergeKeys, _ := f.GetStringSlice("merge-keys")
			writeSemantics, _ := f.GetString("write-semantics")
			consistency, _ := f.GetString("consistency-model")
			batchSize, _ := f.GetInt("batch-size")
			concurrency, _ := f.GetInt("concurrency")
			maxAttempts, _ := f.GetInt("max-attempts")
			rateLimit, _ := f.GetFloat64("rate-limit")
			startKey, _ := f.GetString("start-key")
			endKey, _ := f.GetString("end-key")

			cfg := jobs.DefaultJobConfig()
			cfg.Source.Kind = "postgres"
			cfg.Source.Schema = sourceSchema
			cfg.Source.Table = sourceTable
			cfg.Source.KeyColumn = keyColumn
			cfg.Source.KeyType = connectors_keyType(keyType)
			cfg.Source.Columns = columns
			if startKey != "" {
				cfg.Source.StartKey = &startKey
			}
			if endKey != "" {
				cfg.Source.EndKey = &endKey
			}
			cfg.Destination.Kind = "snowflake"
			cfg.Destination.Database = destDatabase
			cfg.Destination.Schema = destSchema
			cfg.Destination.Table = destTable
			cfg.Destination.MergeKeys = mergeKeys
			cfg.BatchSize = batchSize
			cfg.Concurrency = concurrency
			cfg.MaxAttempts = maxAttempts
			cfg.WriteSemantics = writeSemantics
			cfg.ConsistencyModel = consistency
			cfg.RateLimitPerSec = rateLimit

			body := api.CreateJobRequest{
				Name:                      name,
				ProjectID:                 projectID,
				SourceConnectionName:      srcConn,
				DestinationConnectionName: dstConn,
				Config:                    cfg,
			}
			var created map[string]any
			if err := client().Do(ctx(cmd), "POST", "/v1/jobs", body, &created); err != nil {
				return err
			}
			return emit(created, "job created: "+name)
		},
	}
	jobCreate.Flags().String("source-connection", "", "source connection name/id (postgres)")
	jobCreate.Flags().String("destination-connection", "", "destination connection name/id (snowflake)")
	jobCreate.Flags().String("source-schema", "public", "source schema")
	jobCreate.Flags().String("source-table", "", "source table (required)")
	jobCreate.Flags().String("key-column", "id", "stable ordering key column")
	jobCreate.Flags().String("key-type", "integer", "key type: integer|text")
	jobCreate.Flags().StringSlice("columns", nil, "columns to copy (default: all)")
	jobCreate.Flags().String("start-key", "", "optional inclusive lower key bound")
	jobCreate.Flags().String("end-key", "", "optional exclusive upper key bound")
	jobCreate.Flags().String("destination-database", "", "destination database")
	jobCreate.Flags().String("destination-schema", "", "destination schema")
	jobCreate.Flags().String("destination-table", "", "destination table (default: source table name)")
	jobCreate.Flags().StringSlice("merge-keys", nil, "business key columns for merge_upsert")
	jobCreate.Flags().String("write-semantics", jobs.WriteSemanticsMergeUpsert, "append|merge_upsert|replace_partition")
	jobCreate.Flags().String("consistency-model", jobs.ConsistencyImmutableRange, "snapshot|high_water_mark|immutable_range")
	jobCreate.Flags().Int("batch-size", 1000, "records per bounded batch")
	jobCreate.Flags().Int("concurrency", 1, "bounded concurrency")
	jobCreate.Flags().Int("max-attempts", 5, "max attempts per batch")
	jobCreate.Flags().Float64("rate-limit", 0, "max source records/second (0 = unlimited)")

	jobList := &cobra.Command{Use: "list", Short: "List jobs", RunE: func(cmd *cobra.Command, _ []string) error {
		var resp map[string]any
		if err := client().Do(ctx(cmd), "GET", api.WithQuery("/v1/jobs", map[string]string{"project_id": projectID}), nil, &resp); err != nil {
			return err
		}
		return emitRaw(resp)
	}}
	jobShow := &cobra.Command{Use: "show NAME", Aliases: []string{"get", "inspect"}, Short: "Show a job", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		var resp map[string]any
		if err := client().Do(ctx(cmd), "GET", "/v1/jobs/"+api.Q(args[0]), nil, &resp); err != nil {
			return err
		}
		return emitRaw(resp)
	}}
	jobValidate := &cobra.Command{Use: "validate NAME", Short: "Validate configuration, credentials, connectivity, schema, permissions", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		var resp map[string]any
		if err := client().Do(ctx(cmd), "POST", "/v1/jobs/"+api.Q(args[0])+":validate", nil, &resp); err != nil {
			return err
		}
		// Exit non-zero when validation failed, for CI.
		if valid, ok := resp["valid"].(bool); ok && !valid {
			_ = emit(resp, renderValidate(resp))
			return &ExitError{Code: 2, Err: fmt.Errorf("validation failed")}
		}
		return emit(resp, renderValidate(resp))
	}}
	jobPlan := &cobra.Command{Use: "plan NAME", Short: "Show a non-destructive plan", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		var resp map[string]any
		if err := client().Do(ctx(cmd), "POST", "/v1/jobs/"+api.Q(args[0])+":plan", nil, &resp); err != nil {
			return err
		}
		return emitRaw(resp)
	}}
	jobRun := &cobra.Command{Use: "run NAME", Short: "Start an immutable run", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		yes, _ := cmd.Flags().GetBool("yes")
		if !yes {
			ok, err := confirm("Run backfill " + args[0] + "? This moves data to the destination. [y/N] ")
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
		var resp map[string]any
		if err := client().Do(ctx(cmd), "POST", "/v1/jobs/"+api.Q(args[0])+"/runs", nil, &resp); err != nil {
			return err
		}
		return emitRaw(resp)
	}}
	jobRun.Flags().BoolP("yes", "y", false, "skip confirmation (automation)")

	jobStatus := &cobra.Command{Use: "status NAME", Short: "Show status + progress for a job's latest run", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		runID, err := latestRunID(ctx(cmd), client(), args[0], projectID)
		if err != nil {
			return err
		}
		var run map[string]any
		if err := client().Do(ctx(cmd), "GET", "/v1/runs/"+api.Q(runID), nil, &run); err != nil {
			return err
		}
		return emitRaw(run)
	}}

	signalVerb := func(verb, short string) *cobra.Command {
		c := &cobra.Command{Use: verb + " NAME", Short: short, Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
			// Accept a run ID directly or a job name; resolve latest run.
			runID, err := resolveRunID(ctx(cmd), client(), args[0], projectID)
			if err != nil {
				return err
			}
			var resp map[string]any
			if err := client().Do(ctx(cmd), "POST", "/v1/runs/"+api.Q(runID)+":"+verb, nil, &resp); err != nil {
				return err
			}
			return emitRaw(resp)
		}}
		if verb == "cancel" {
			c.Flags().BoolP("yes", "y", false, "skip confirmation")
			// confirmation
			origRunE := c.RunE
			c.RunE = func(cmd *cobra.Command, args []string) error {
				yes, _ := cmd.Flags().GetBool("yes")
				if !yes {
					ok, err := confirm("Cancel run for " + args[0] + "? [y/N] ")
					if err != nil {
						return err
					}
					if !ok {
						return nil
					}
				}
				return origRunE(cmd, args)
			}
		}
		return c
	}

	jobPause := signalVerb("pause", "Request pause at next batch boundary")
	jobResume := signalVerb("resume", "Resume a paused run")
	jobCancel := signalVerb("cancel", "Request cancellation at next batch boundary")

	jobBatches := &cobra.Command{Use: "batches NAME", Short: "Inspect batch-level outcomes", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		runID, err := latestRunID(ctx(cmd), client(), args[0], projectID)
		if err != nil {
			return err
		}
		var resp map[string]any
		if err := client().Do(ctx(cmd), "GET", "/v1/runs/"+api.Q(runID)+"/batches", nil, &resp); err != nil {
			return err
		}
		return emitRaw(resp)
	}}
	jobEvents := &cobra.Command{Use: "events NAME", Short: "Read run event history", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		runID, err := latestRunID(ctx(cmd), client(), args[0], projectID)
		if err != nil {
			return err
		}
		var resp map[string]any
		if err := client().Do(ctx(cmd), "GET", "/v1/runs/"+api.Q(runID)+"/events", nil, &resp); err != nil {
			return err
		}
		return emitRaw(resp)
	}}

	jobCmd.AddCommand(jobCreate, jobList, jobShow, jobValidate, jobPlan, jobRun, jobStatus, jobPause, jobResume, jobCancel, jobBatches, jobEvents)

	// --- run aliases (source uses both job.* and run.* verbs) ----------------------------
	runCmd := &cobra.Command{Use: "run", Short: "Inspect + control runs by run ID"}
	runStatus := &cobra.Command{Use: "status RUN_ID", Short: "Read run status + progress", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		var run map[string]any
		if err := client().Do(ctx(cmd), "GET", "/v1/runs/"+api.Q(args[0]), nil, &run); err != nil {
			return err
		}
		return emitRaw(run)
	}}
	runBatches := &cobra.Command{Use: "batches RUN_ID", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		var resp map[string]any
		if err := client().Do(ctx(cmd), "GET", "/v1/runs/"+api.Q(args[0])+"/batches", nil, &resp); err != nil {
			return err
		}
		return emitRaw(resp)
	}}
	runEvents := &cobra.Command{Use: "events RUN_ID", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		var resp map[string]any
		if err := client().Do(ctx(cmd), "GET", "/v1/runs/"+api.Q(args[0])+"/events", nil, &resp); err != nil {
			return err
		}
		return emitRaw(resp)
	}}
	runPause := &cobra.Command{Use: "pause RUN_ID", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		var resp map[string]any
		if err := client().Do(ctx(cmd), "POST", "/v1/runs/"+api.Q(args[0])+":pause", nil, &resp); err != nil {
			return err
		}
		return emitRaw(resp)
	}}
	runResume := &cobra.Command{Use: "resume RUN_ID", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		var resp map[string]any
		if err := client().Do(ctx(cmd), "POST", "/v1/runs/"+api.Q(args[0])+":resume", nil, &resp); err != nil {
			return err
		}
		return emitRaw(resp)
	}}
	runCancel := &cobra.Command{Use: "cancel RUN_ID", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		var resp map[string]any
		if err := client().Do(ctx(cmd), "POST", "/v1/runs/"+api.Q(args[0])+":cancel", nil, &resp); err != nil {
			return err
		}
		return emitRaw(resp)
	}}
	runCmd.AddCommand(runStatus, runBatches, runEvents, runPause, runResume, runCancel)

	root.AddCommand(initCmd, connCmd, jobCmd, runCmd)
	return root
}

func connectors_keyType(s string) connectors.KeyType {
	if s == "text" {
		return connectors.KeyTypeText
	}
	return connectors.KeyTypeInteger
}

func usageErr(msg string) error { return &ExitError{Code: 2, Err: fmt.Errorf("%s", msg)} }

func writeIfMissing(path, content string) {
	if _, err := os.Stat(path); err == nil {
		return
	}
	_ = os.WriteFile(path, []byte(content), 0o644)
}

func confirm(prompt string) (bool, error) {
	fmt.Fprint(os.Stderr, prompt)
	line, err := bufio.NewReader(os.Stdin).ReadString('\n')
	if err != nil {
		// Non-interactive: require --yes.
		return false, fmt.Errorf("confirmation required; re-run with --yes in automation")
	}
	line = strings.ToLower(strings.TrimSpace(line))
	return line == "y" || line == "yes", nil
}

func renderValidate(resp map[string]any) string {
	var b strings.Builder
	if valid, _ := resp["valid"].(bool); valid {
		b.WriteString("valid\n")
	} else {
		b.WriteString("invalid\n")
	}
	if checks, ok := resp["checks"].([]any); ok {
		for _, c := range checks {
			fmt.Fprintf(&b, "  ok: %v\n", c)
		}
	}
	if errs, ok := resp["errors"].([]any); ok {
		for _, e := range errs {
			fmt.Fprintf(&b, "  error: %v\n", e)
		}
	}
	return b.String()
}

func renderText(v any) string {
	b, _ := json.MarshalIndent(v, "", "  ")
	return string(b)
}

func latestRunID(ctx context.Context, c *api.Client, jobName, projectID string) (string, error) {
	var resp struct {
		Runs []struct {
			ID string `json:"id"`
		} `json:"runs"`
	}
	q := api.WithQuery("/v1/jobs/"+api.Q(jobName)+"/runs", map[string]string{"project_id": projectID})
	if err := c.Do(ctx, "GET", q, nil, &resp); err != nil {
		return "", err
	}
	if len(resp.Runs) == 0 {
		return "", fmt.Errorf("no runs for job %q", jobName)
	}
	return resp.Runs[0].ID, nil
}

func resolveRunID(ctx context.Context, c *api.Client, idOrJobName, projectID string) (string, error) {
	// If it looks like a run id (uuid-ish), try directly.
	var run map[string]any
	if err := c.Do(ctx, "GET", "/v1/runs/"+api.Q(idOrJobName), nil, &run); err == nil {
		return idOrJobName, nil
	}
	return latestRunID(ctx, c, idOrJobName, projectID)
}

func runMigrations(ctx context.Context) error {
	// Small helper: run embedded migrations using DATABASE_URL.
	dsn := envOr("DATABASE_URL", os.Getenv("REFLOW_DATABASE_URL"))
	if dsn == "" {
		return fmt.Errorf("DATABASE_URL is required for --migrate")
	}
	return migrate(ctx, dsn)
}
