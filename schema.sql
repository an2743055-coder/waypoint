-- Waypoint schema. Three tables hold everything: runs, their append-only
-- histories, and the queue of ready work. Timers and retry delays are tasks
-- whose visible_at lies in the future, so they survive any restart.

CREATE TABLE IF NOT EXISTS workflows (
  id          TEXT PRIMARY KEY,               -- run ID chosen by the caller, e.g. 'order-42'
  type        TEXT NOT NULL,                  -- workflow name, e.g. 'demo.OrderWorkflow'
  status      TEXT NOT NULL,                  -- running | completed | failed
  input       JSONB,
  result      JSONB,
  error       TEXT,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS events (
  workflow_id TEXT NOT NULL REFERENCES workflows(id),
  seq         INT  NOT NULL,                  -- 1, 2, 3 ... per run
  type        TEXT NOT NULL,                  -- WorkflowStarted, ActivityScheduled, ...
  payload     JSONB NOT NULL DEFAULT '{}',
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (workflow_id, seq)              -- two writers can never both add event #5
);

CREATE TABLE IF NOT EXISTS tasks (
  id               BIGSERIAL PRIMARY KEY,
  workflow_id      TEXT NOT NULL REFERENCES workflows(id),
  kind             TEXT NOT NULL,             -- workflow | activity | timer
  activity_name    TEXT,
  event_seq        INT,                       -- the ActivityScheduled / TimerStarted event it belongs to
  attempt          INT  NOT NULL DEFAULT 1,
  payload          JSONB NOT NULL DEFAULT '{}',
  last_error       TEXT,
  visible_at       TIMESTAMPTZ NOT NULL DEFAULT now(),  -- not claimable before this
  lease_owner      TEXT,
  lease_expires_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS tasks_ready ON tasks (visible_at);

-- At most one "advance this workflow" task per run. New results upsert into it.
CREATE UNIQUE INDEX IF NOT EXISTS tasks_one_workflow_task ON tasks (workflow_id) WHERE kind = 'workflow';
