-- Project names are not globally unique in the Reflow model; tenancy scopes
-- uniqueness (jobs/connections are unique per project). Drop overly-strict
-- constraint added in an early draft.
ALTER TABLE projects DROP CONSTRAINT IF EXISTS projects_name_key;
